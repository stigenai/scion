//! Computing git deltas (the format [`crate::unpack::apply_delta`] reads): the base is indexed by
//! 16-byte blocks in a flat bucket table, the target is scanned for blocks it shares, and each
//! match is extended both ways into a copy; the bytes between matches are inserts.

/// Matches shorter than this are not worth a copy instruction.
const BLOCK: usize = 16;
/// Files larger than this are sent whole: their index would cost more memory than the delta saves.
pub const MAX_DELTA_INPUT: usize = 32 << 20;
/// A copy instruction carries at most three size bytes.
const MAX_COPY: usize = 0x00ff_ffff;
/// Candidates checked per bucket: enough for repeated text, bounded for pathological input.
const MAX_CANDIDATES: usize = 8;
const EMPTY: u32 = u32::MAX;

#[inline]
fn block_hash(b: &[u8]) -> u64 {
    let v = u128::from_le_bytes(b[..BLOCK].try_into().expect("a block"));
    let x = (v as u64) ^ ((v >> 64) as u64).rotate_left(29);
    x.wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

#[inline]
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let (a, b) = (&a[..n], &b[..n]);
    let mut off = 0;
    for (ca, cb) in a.as_chunks::<8>().0.iter().zip(b.as_chunks::<8>().0) {
        if ca != cb {
            return off + ca.iter().zip(cb).take_while(|(x, y)| x == y).count();
        }
        off += 8;
    }
    off + a[off..].iter().zip(&b[off..]).take_while(|(x, y)| x == y).count()
}

#[inline]
fn common_suffix_len(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let a = &a[a.len() - n..];
    let b = &b[b.len() - n..];
    let mut matched = 0;
    for (ca, cb) in a
        .as_rchunks::<8>()
        .1
        .iter()
        .rev()
        .zip(b.as_rchunks::<8>().1.iter().rev())
    {
        if ca != cb {
            return matched + ca.iter().rev().zip(cb.iter().rev()).take_while(|(x, y)| x == y).count();
        }
        matched += 8;
    }
    let rem = n - matched;
    matched
        + a[..rem]
            .iter()
            .rev()
            .zip(b[..rem].iter().rev())
            .take_while(|(x, y)| x == y)
            .count()
}

fn varint(out: &mut Vec<u8>, mut v: usize) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

fn flush_insert(out: &mut Vec<u8>, pending: &[u8]) {
    for chunk in pending.chunks(127) {
        out.push(chunk.len() as u8);
        out.extend_from_slice(chunk);
    }
}

fn copy(out: &mut Vec<u8>, mut off: usize, mut len: usize) {
    while len > 0 {
        let n = len.min(MAX_COPY);
        let mut op = 0x80u8;
        let mut args = [0u8; 7];
        let mut nargs = 0usize;
        for i in 0..4 {
            let b = ((off >> (8 * i)) & 0xff) as u8;
            if b != 0 {
                op |= 1 << i;
                args[nargs] = b;
                nargs += 1;
            }
        }
        // A size of 0x10000 is written as no size bytes
        if n != 0x10000 {
            for i in 0..3 {
                let b = ((n >> (8 * i)) & 0xff) as u8;
                if b != 0 {
                    op |= 1 << (4 + i);
                    args[nargs] = b;
                    nargs += 1;
                }
            }
        }
        out.push(op);
        out.extend_from_slice(&args[..nargs]);
        off += n;
        len -= n;
    }
}

/// A delta from `base` to `target`, or `None` when it would not be clearly smaller than the
/// target itself (or the input is too large to index).
pub fn delta(base: &[u8], target: &[u8]) -> Option<Vec<u8>> {
    if base.len() < BLOCK || target.len() < BLOCK || base.len() > MAX_DELTA_INPUT || target.len() > MAX_DELTA_INPUT {
        return None;
    }
    let mut out = Vec::with_capacity(64);
    varint(&mut out, base.len());
    varint(&mut out, target.len());
    // The budget: give up once the delta is no longer worth sending
    let limit = target.len() - target.len() / 8;

    // Strip matching prefix and suffix before indexing: localized edits in large files (such as
    // JSONL logs or generated files) then avoid allocating and hashing a multi-megabyte index.
    let raw_prefix = common_prefix_len(base, target);
    let prefix = if raw_prefix >= BLOCK { raw_prefix } else { 0 };
    let raw_suffix = common_suffix_len(&base[prefix..], &target[prefix..]);
    let suffix = if raw_suffix >= BLOCK { raw_suffix } else { 0 };

    if prefix > 0 {
        copy(&mut out, 0, prefix);
    }

    let base_mid = &base[prefix..base.len() - suffix];
    let target_mid = &target[prefix..target.len() - suffix];

    if target_mid.is_empty() {
        // Pure deletion in the middle.
    } else if base_mid.len() < BLOCK || target_mid.len() < BLOCK {
        flush_insert(&mut out, target_mid);
        if out.len() > limit {
            return None;
        }
    } else {
        let num_blocks = base_mid.len() / BLOCK;
        let buckets = (num_blocks * 2).next_power_of_two().max(16);
        let mask = buckets - 1;
        let mut head = vec![EMPTY; buckets];
        let mut next = vec![EMPTY; num_blocks];
        // Insert in reverse so bucket chains visit earlier offsets first.
        for bi in (0..num_blocks).rev() {
            let start = bi * BLOCK;
            let slot = (block_hash(&base_mid[start..]) as usize) & mask;
            next[bi] = head[slot];
            head[slot] = bi as u32;
        }
        let mut pending: Vec<u8> = Vec::new();
        let mut i = 0;
        while i < target_mid.len() {
            let mut best: Option<(usize, usize, usize)> = None; // (base_mid start, target_mid start, length)
            if i + BLOCK <= target_mid.len() {
                let slot = (block_hash(&target_mid[i..]) as usize) & mask;
                let mut idx = head[slot];
                let mut tried = 0usize;
                while idx != EMPTY && tried < MAX_CANDIDATES {
                    let bi = idx as usize;
                    idx = next[bi];
                    tried += 1;
                    let b = bi * BLOCK;
                    if base_mid[b..b + BLOCK] != target_mid[i..i + BLOCK] {
                        continue;
                    }
                    let len = BLOCK + common_prefix_len(&base_mid[b + BLOCK..], &target_mid[i + BLOCK..]);
                    // Extend backwards into bytes waiting to be inserted
                    let mut back = 0;
                    while back < pending.len() && back < b && base_mid[b - back - 1] == target_mid[i - back - 1] {
                        back += 1;
                    }
                    if best.is_none_or(|(_, _, l)| len + back > l) {
                        best = Some((b - back, i - back, len + back));
                    }
                }
            }
            match best {
                Some((b, t, len)) => {
                    pending.truncate(pending.len() - (i - t));
                    flush_insert(&mut out, &pending);
                    pending.clear();
                    copy(&mut out, prefix + b, len);
                    i = t + len;
                }
                None => {
                    pending.push(target_mid[i]);
                    i += 1;
                }
            }
            if out.len() + pending.len() > limit {
                return None;
            }
        }
        flush_insert(&mut out, &pending);
    }

    if suffix > 0 {
        copy(&mut out, base.len() - suffix, suffix);
    }
    (out.len() <= limit).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unpack::apply_delta;

    #[test]
    fn match_lengths_follow_bytes() {
        let check = |a: &[u8], b: &[u8]| {
            for (a, b) in [(a, b), (b, a)] {
                let prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
                let suffix = a.iter().rev().zip(b.iter().rev()).take_while(|(x, y)| x == y).count();
                assert_eq!(common_prefix_len(a, b), prefix);
                assert_eq!(common_suffix_len(a, b), suffix);
            }
        };
        let bytes = [0; 18];
        for len in [0, 7, 8, 9, 15, 16, 17] {
            let a = &bytes[..len];
            check(a, a);
            check(a, &bytes[..len + 1]);
            for index in 0..len {
                let mut b = bytes;
                b[index] = 1;
                check(a, &b[..len]);
                check(a, &b[..len + 1]);
            }
        }
        let mut mismatch = [0; 17];
        mismatch[1] = 1;
        assert_eq!(common_prefix_len(&bytes[..17], &mismatch), 1);
        assert_eq!(common_suffix_len(&bytes[..17], &mismatch), 15);
    }

    fn roundtrip(base: &[u8], target: &[u8]) -> Option<usize> {
        let d = delta(base, target)?;
        assert_eq!(apply_delta(base, &d, u64::MAX).expect("apply"), target);
        Some(d.len())
    }

    /// A deterministic pseudo-random byte stream.
    fn noise(seed: u64, n: usize) -> Vec<u8> {
        let mut x = seed | 1;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    #[test]
    fn small_edits_make_small_deltas() {
        let base: Vec<u8> = (0..2000).flat_map(|i| format!("line {i}\n").into_bytes()).collect();
        let mut target = base.clone();
        target.splice(5000..5010, b"an edit in the middle".iter().copied());
        target.extend_from_slice(b"and a new last line\n");
        let n = roundtrip(&base, &target).expect("a delta");
        assert!(n < 100, "{n} bytes");
        // Inserted at the very start, and deleted at the end
        let mut t2 = b"new first line\n".to_vec();
        t2.extend_from_slice(&base[..base.len() - 300]);
        assert!(roundtrip(&base, &t2).expect("a delta") < 100);
    }

    #[test]
    fn unrelated_or_tiny_content_is_sent_whole() {
        assert_eq!(delta(&noise(1, 4096), &noise(2, 4096)), None);
        assert_eq!(delta(b"short", b"short too"), None);
        assert_eq!(delta(&noise(1, 100), b"tiny"), None);
    }

    #[test]
    fn long_copies_and_offsets_are_encoded() {
        // A copy longer than 0x10000 and one of exactly 0x10000, at offsets needing 3 bytes
        let base = noise(7, 0x30000);
        let mut target = base[0x12345..0x12345 + 0x10000].to_vec();
        target.extend_from_slice(b"--");
        target.extend_from_slice(&base[0x100..0x100 + 0x18000]);
        assert!(roundtrip(&base, &target).expect("a delta") < 64);
        // Repeated content in the base keeps several candidates
        let rep: Vec<u8> = b"abcdefghijklmnop".repeat(64);
        let mut t = rep.clone();
        t.extend_from_slice(b"tail");
        assert!(roundtrip(&rep, &t).is_some());
    }

    #[test]
    fn copies_over_the_three_byte_limit_split() {
        let mut out = Vec::new();
        copy(&mut out, 0, MAX_COPY + 10);
        let mut d = Vec::new();
        varint(&mut d, MAX_COPY + 10);
        varint(&mut d, MAX_COPY + 10);
        d.extend_from_slice(&out);
        let base = vec![5u8; MAX_COPY + 10];
        assert_eq!(apply_delta(&base, &d, u64::MAX).expect("apply"), base);
    }

    #[test]
    fn localized_edits_in_large_files_make_tiny_deltas() {
        let base: Vec<u8> = (0..16_000)
            .flat_map(|i| format!("{{\"id\":{i},\"status\":\"open\"}}\n").into_bytes())
            .collect();
        // Middle replacement
        let mut edited = base.clone();
        let mid = base.len() / 2;
        edited.splice(mid..mid + 12, b"\"closed\"".iter().copied());
        assert!(roundtrip(&base, &edited).expect("edit delta") < 64);
        // Pure deletion in the middle
        let mut deleted = base.clone();
        deleted.drain(mid..mid + 500);
        assert!(roundtrip(&base, &deleted).expect("delete delta") < 32);
        // Pure insertion in the middle
        let mut inserted = base.clone();
        inserted.splice(mid..mid, b"{\"id\":999999}\n".iter().copied());
        assert!(roundtrip(&base, &inserted).expect("insert delta") < 64);
        // Identical content
        assert!(roundtrip(&base, &base).expect("identical delta") < 32);
    }
}
