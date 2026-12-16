//! Writing git packfiles (version 2): a header, whole zlib-compressed objects or deltas, and the
//! SHA-1 of everything before the trailer.

use std::cell::RefCell;

use bytes::{BufMut, Bytes, BytesMut};
use flate2::{Compress, Compression, FlushCompress, Status};
use sha1::{Digest, Sha1};

/// git's object types, as numbered in pack entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Commit = 1,
    Tree = 2,
    Blob = 3,
    Tag = 4,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Commit => "commit",
            Kind::Tree => "tree",
            Kind::Blob => "blob",
            Kind::Tag => "tag",
        }
    }
}

/// Zlib-compresses `data` at fast level using a reusable per-thread deflate state so writing
/// tens of thousands of small objects does not allocate and zero a compressor for each one.
pub(crate) fn zlib_compress(data: &[u8]) -> Vec<u8> {
    thread_local! {
        // Fast compression: a clone spends its time reading objects, and level 1 already
        // shrinks source text to about a third.
        static COMPRESS: RefCell<Compress> = RefCell::new(Compress::new(Compression::fast(), true));
    }
    COMPRESS.with(|cell| {
        let mut c = cell.borrow_mut();
        c.reset();
        let mut out = Vec::with_capacity((data.len() / 2).max(64) + 32);
        let mut offset = 0usize;
        loop {
            let before_out = out.len();
            let status = c
                .compress_vec(&data[offset..], &mut out, FlushCompress::Finish)
                .expect("zlib into memory");
            offset = c.total_in() as usize;
            if status == Status::StreamEnd {
                return out;
            }
            if out.capacity() - out.len() < 64 || out.len() == before_out {
                out.reserve(out.capacity().max(64));
            }
        }
    })
}

/// A pack entry whose delta (if any) and zlib payload were computed off the writer task.
pub enum Prepared {
    Whole {
        kind: Kind,
        uncompressed_len: usize,
        compressed: Vec<u8>,
    },
    Delta {
        uncompressed_len: usize,
        compressed: Vec<u8>,
    },
}

impl Prepared {
    /// Computes a delta against `base` (when present and worthwhile) and zlib-compresses the
    /// resulting pack payload. Safe to run in parallel across worker threads.
    pub fn build(kind: Kind, content: &[u8], base: Option<&[u8]>) -> Self {
        if let Some(d) = base.and_then(|b| crate::delta::delta(b, content)) {
            Self::Delta {
                uncompressed_len: d.len(),
                compressed: zlib_compress(&d),
            }
        } else {
            Self::Whole {
                kind,
                uncompressed_len: content.len(),
                compressed: zlib_compress(content),
            }
        }
    }
}

/// Writes a pack piece by piece, hashing as it goes.
pub struct PackWriter {
    hash: Sha1,
    /// Where the next entry starts.
    offset: u64,
}

impl PackWriter {
    /// Starts a pack of `count` objects and returns its header.
    pub fn new(count: u32) -> (Self, Bytes) {
        let mut head = BytesMut::with_capacity(12);
        head.put_slice(b"PACK");
        head.put_u32(2);
        head.put_u32(count);
        let mut hash = Sha1::new();
        hash.update(&head);
        let w = Self {
            hash,
            offset: head.len() as u64,
        };
        (w, head.freeze())
    }

    /// Starts an offset-tracking section writer (starting at offset 0) for spooling a pack
    /// section whose internal `ofs-delta` distances are invariant to where the section lands.
    pub(crate) fn new_section() -> Self {
        Self {
            hash: Sha1::new(),
            offset: 0,
        }
    }

    /// Accounts for already-encoded pack entries (streamed from a spool) in the pack's running
    /// SHA-1 and byte offset.
    pub fn account_raw(&mut self, bytes: &[u8]) {
        self.hash.update(bytes);
        self.offset += bytes.len() as u64;
    }

    /// Where the next entry will start: what an ofs-delta names its base by.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// One whole object: its type and size header, then the compressed content.
    pub fn object(&mut self, kind: Kind, data: &[u8]) -> Bytes {
        self.entry(kind as u8, &[], data)
    }

    /// A delta against the entry at `base` (an offset this writer returned earlier).
    pub fn ofs_delta(&mut self, base: u64, delta: &[u8]) -> Bytes {
        let (buf, start) = encode_ofs(self.offset - base);
        self.entry(6, &buf[start..], delta)
    }

    /// A delta against the object with this git SHA, in the pack or (in a thin pack) on the client.
    pub fn ref_delta(&mut self, base: &[u8; 20], delta: &[u8]) -> Bytes {
        self.entry(7, base, delta)
    }

    /// Writes a pre-compressed entry produced by [`Prepared::build`]. For a delta, pass the base's
    /// pack offset (ofs-delta) or its git SHA (ref-delta).
    pub fn write_prepared(&mut self, prepared: &Prepared, ofs_base: Option<u64>, ref_sha: Option<&[u8; 20]>) -> Bytes {
        match prepared {
            Prepared::Whole {
                kind,
                uncompressed_len,
                compressed,
            } => self.entry_compressed(*kind as u8, &[], *uncompressed_len, compressed),
            Prepared::Delta {
                uncompressed_len,
                compressed,
            } => {
                if let Some(base) = ofs_base {
                    let (buf, start) = encode_ofs(self.offset - base);
                    self.entry_compressed(6, &buf[start..], *uncompressed_len, compressed)
                } else {
                    let sha = ref_sha.expect("ref-delta prepared without base SHA");
                    self.entry_compressed(7, sha, *uncompressed_len, compressed)
                }
            }
        }
    }

    fn entry(&mut self, kind: u8, extra: &[u8], data: &[u8]) -> Bytes {
        let compressed = zlib_compress(data);
        self.entry_compressed(kind, extra, data.len(), &compressed)
    }

    fn entry_compressed(&mut self, kind: u8, extra: &[u8], uncompressed_len: usize, compressed: &[u8]) -> Bytes {
        let mut out = BytesMut::with_capacity(10 + extra.len() + compressed.len());
        let mut size = uncompressed_len as u64;
        let mut byte = (kind << 4) | (size & 0x0f) as u8;
        size >>= 4;
        while size > 0 {
            out.put_u8(byte | 0x80);
            byte = (size & 0x7f) as u8;
            size >>= 7;
        }
        out.put_u8(byte);
        out.put_slice(extra);
        out.put_slice(compressed);
        self.hash.update(&out);
        self.offset += out.len() as u64;
        out.freeze()
    }

    /// The trailer: the SHA-1 of the pack so far.
    pub fn finish(self) -> Bytes {
        Bytes::copy_from_slice(&self.hash.finalize())
    }
}

fn encode_ofs(mut back: u64) -> ([u8; 10], usize) {
    let mut buf = [0u8; 10];
    let mut pos = buf.len() - 1;
    buf[pos] = (back & 0x7f) as u8;
    back >>= 7;
    while back > 0 {
        back -= 1;
        pos -= 1;
        buf[pos] = 0x80 | (back & 0x7f) as u8;
        back >>= 7;
    }
    (buf, pos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::ZlibDecoder;
    use std::io::Read;

    #[test]
    fn writes_a_pack() {
        let (mut w, head) = PackWriter::new(2);
        assert_eq!(&head[..], b"PACK\0\0\0\x02\0\0\0\x02");
        let small = w.object(Kind::Blob, b"hello\n");
        // type 3, size 6: one header byte
        assert_eq!(small[0], 0x36);
        let mut out = Vec::new();
        ZlibDecoder::new(&small[1..]).read_to_end(&mut out).expect("zlib");
        assert_eq!(out, b"hello\n");
        // 300 bytes: 0x2c with the continuation bit, then 300 >> 4 = 18
        let big = w.object(Kind::Tree, &[b'x'; 300]);
        assert_eq!(&big[..2], &[0x80 | 0x20 | 0x0c, 18]);
        let trailer = w.finish();
        let mut all = Sha1::new();
        all.update(&head);
        all.update(&small);
        all.update(&big);
        assert_eq!(&trailer[..], &all.finalize()[..]);
        assert_eq!(Kind::Commit.name(), "commit");
    }

    #[test]
    fn writes_deltas_that_unpack() {
        let base = b"0123456789abcdef0123456789abcdef the base".to_vec();
        let target = b"0123456789abcdef0123456789abcdef the target".to_vec();
        let d = crate::delta::delta(&base, &target).expect("delta");
        let target_sha = crate::unpack::object_sha(crate::unpack::ObjType::Blob, &target);
        let base_sha = crate::unpack::object_sha(crate::unpack::ObjType::Blob, &base);
        let (mut w, head) = PackWriter::new(3);
        let mut pack = head.to_vec();
        let at = w.offset();
        pack.extend_from_slice(&w.object(Kind::Blob, &base));
        pack.extend_from_slice(&w.ofs_delta(at, &d));
        let d2 = crate::delta::delta(&target, &base).expect("delta");
        pack.extend_from_slice(&w.ref_delta(&target_sha, &d2));
        assert_eq!(w.offset() as usize, pack.len());
        pack.extend_from_slice(&w.finish());
        let u = crate::unpack::unpack(&pack[..], 1 << 20).expect("unpack");
        assert_eq!(&u.get(&target_sha).expect("get").expect("target").1[..], &target[..]);
        assert_eq!(&u.get(&base_sha).expect("get").expect("base").1[..], &base[..]);
    }
}
