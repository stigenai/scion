//! Searching file contents at a revision (`scn grep`): the files under the paths asked for are
//! read in batches and matched line by line, in path order, as `git grep` prints them.

use std::future::Future;
use std::pin::Pin;

use regex::bytes::{Regex, RegexBuilder};
use scion_object::{EntryMode, ObjectId, Tree};
use scion_store::BlobStore;

use crate::{QueryError, Result};

/// Files in the first batch and in the largest batch. The size doubles after each batch, so that a
/// low `max_matches` reads little.
const FIRST_BATCH: usize = 64;
const MAX_BATCH: usize = 1000;
/// The declared bytes of one batch. One larger file is a batch of its own.
const BATCH_BYTES: u64 = 16 << 20;
/// git calls a file binary when its first 8000 bytes hold a NUL.
const BINARY_PROBE: usize = 8000;
/// Longer lines are cut to this many bytes in a match.
pub const MAX_LINE: usize = 1000;

/// What to look for and how much of it.
#[derive(Debug, Clone)]
pub struct GrepOptions {
    pattern: Regex,
    /// The pattern is a literal, so a file that does not match has no matching line.
    fixed: bool,
    /// Stop after this many matching lines.
    pub max_matches: usize,
    /// Files larger than this are skipped.
    pub max_file_size: u64,
}

impl GrepOptions {
    /// `pattern` is a regular expression (Rust's `regex` syntax, close to git's `-E`), or with
    /// `fixed` a literal string. Refuses a pattern that does not compile, or matches empty lines,
    /// which would match every line.
    pub fn new(
        pattern: &str,
        fixed: bool,
        ignore_case: bool,
        max_matches: usize,
        max_file_size: u64,
    ) -> std::result::Result<Self, String> {
        let source = if fixed {
            regex::escape(pattern)
        } else {
            pattern.to_owned()
        };
        let pattern = RegexBuilder::new(&source)
            .case_insensitive(ignore_case)
            .build()
            .map_err(|e| e.to_string())?;
        if pattern.is_match(b"") {
            return Err("the pattern matches an empty line, so every line".into());
        }
        Ok(Self {
            pattern,
            fixed,
            max_matches,
            max_file_size,
        })
    }
}

/// A matching line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepMatch {
    pub path: String,
    /// 1-based.
    pub line: u64,
    /// The line without its end, cut to [`MAX_LINE`] bytes.
    pub text: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GrepResult {
    pub matches: Vec<GrepMatch>,
    /// It stopped at `max_matches`: there may be more.
    pub truncated: bool,
    /// Files searched, and files left out (binary, too large, redacted, or not regular files).
    pub searched: u64,
    pub skipped: u64,
}

/// A place to search: a directory (`mode` Tree) or one file, by its repository path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepStart {
    pub path: String,
    pub mode: EntryMode,
    pub id: ObjectId,
    pub size: u64,
}

/// Searches the files under `starts`, in order, for `opts`' pattern.
pub async fn grep(blobs: &dyn BlobStore, starts: &[GrepStart], opts: &GrepOptions) -> Result<GrepResult> {
    let mut files = Vec::new();
    let mut out = GrepResult::default();
    for s in starts {
        if s.mode == EntryMode::Tree {
            let base = if s.path.is_empty() {
                String::new()
            } else {
                format!("{}/", s.path)
            };
            collect(blobs, s.id, base, &mut files).await?;
        } else {
            files.push(s.clone());
        }
    }
    let wanted: Vec<GrepStart> = files
        .into_iter()
        .filter(|f| {
            let keep = matches!(f.mode, EntryMode::File | EntryMode::Executable) && f.size <= opts.max_file_size;
            if !keep {
                out.skipped += 1;
            }
            keep
        })
        .collect();
    let mut rest = wanted.as_slice();
    let mut limit = FIRST_BATCH;
    while !rest.is_empty() {
        let mut bytes = 0u64;
        let fits = rest.iter().take(limit).take_while(|f| {
            bytes = bytes.saturating_add(f.size);
            bytes <= BATCH_BYTES
        });
        let (batch, tail) = rest.split_at(fits.count().max(1));
        rest = tail;
        limit = (limit * 2).min(MAX_BATCH);
        let ids: Vec<ObjectId> = batch.iter().map(|f| f.id).collect();
        for (f, data) in batch.iter().zip(blobs.get_each(&ids).await?) {
            let data = match data {
                Ok(Some(d)) => d,
                Ok(None) => return Err(QueryError::MissingObject(f.id)),
                Err(scion_store::Error::Redacted { .. }) => {
                    out.skipped += 1;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            if memchr::memchr(0, &data[..data.len().min(BINARY_PROBE)]).is_some() {
                out.skipped += 1;
                continue;
            }
            out.searched += 1;
            if opts.fixed && !opts.pattern.is_match(&data) {
                continue;
            }
            for (i, line) in data.split(|b| *b == b'\n').enumerate() {
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                if !opts.pattern.is_match(line) {
                    continue;
                }
                if out.matches.len() == opts.max_matches {
                    out.truncated = true;
                    return Ok(out);
                }
                out.matches.push(GrepMatch {
                    path: f.path.clone(),
                    line: i as u64 + 1,
                    text: line[..line.len().min(MAX_LINE)].to_vec(),
                });
            }
        }
    }
    Ok(out)
}

/// The entries under directory `tree` (at repository path `base`, ending in `/` unless empty),
/// depth first in name order.
fn collect<'a>(
    blobs: &'a dyn BlobStore,
    tree: ObjectId,
    base: String,
    out: &'a mut Vec<GrepStart>,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let bytes = blobs.get(&tree).await?.ok_or(QueryError::MissingObject(tree))?;
        let t = Tree::decode(&bytes).map_err(|e| QueryError::Corrupt(tree, e.to_string()))?;
        for e in t.entries() {
            let path = format!("{base}{}", e.name);
            if e.mode == EntryMode::Tree {
                collect(blobs, e.id, format!("{path}/"), out).await?;
            } else {
                out.push(GrepStart {
                    path,
                    mode: e.mode,
                    id: e.id,
                    size: e.size,
                });
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bytes::Bytes;
    use scion_object::{ObjectKind, TreeEntry};
    use scion_store::{MemStore, MetaStore, RedactedBlobs, Redaction};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    async fn blob(s: &MemStore, data: &[u8]) -> (ObjectId, u64) {
        let id = ObjectId::of_blob(data);
        s.put(id, Bytes::copy_from_slice(data)).await.expect("put");
        (id, data.len() as u64)
    }

    async fn tree(s: &MemStore, entries: Vec<TreeEntry>) -> ObjectId {
        let t = Tree::new(entries).expect("tree");
        let bytes = t.encode();
        let id = ObjectId::hash(scion_object::ObjectKind::Tree, &bytes);
        s.put(id, bytes.into()).await.expect("put");
        id
    }

    fn entry(name: &str, mode: EntryMode, (id, size): (ObjectId, u64)) -> TreeEntry {
        TreeEntry {
            name: name.into(),
            mode,
            id,
            size,
        }
    }

    fn opts(p: &str, max: usize) -> GrepOptions {
        GrepOptions::new(p, false, false, max, 1 << 20).expect("pattern")
    }

    #[tokio::test]
    async fn finds_lines_in_path_order_and_skips_what_it_cannot_read() {
        let s = MemStore::new();
        let a = blob(&s, b"fn main() {\r\n    todo!()\n}\n").await;
        let b = blob(&s, b"// TODO: later\nfn b() {}\n").await;
        let bin = blob(&s, b"todo\0binary").await;
        let big = blob(&s, &[b'x'; 64]).await;
        let link = blob(&s, b"a.rs").await;
        let sub = tree(&s, vec![entry("b.rs", EntryMode::File, b)]).await;
        let root = tree(
            &s,
            vec![
                entry("a.rs", EntryMode::File, a),
                entry("big.txt", EntryMode::File, big),
                entry("bin.dat", EntryMode::File, bin),
                entry("link", EntryMode::Symlink, link),
                entry("sub", EntryMode::Tree, (sub, 0)),
            ],
        )
        .await;
        let all = GrepStart {
            path: String::new(),
            mode: EntryMode::Tree,
            id: root,
            size: 0,
        };
        let o = GrepOptions::new("todo|fn", false, true, 100, 32).expect("pattern");
        let r = grep(&s, std::slice::from_ref(&all), &o).await.expect("grep");
        let found: Vec<(&str, u64, &[u8])> = r
            .matches
            .iter()
            .map(|m| (m.path.as_str(), m.line, m.text.as_slice()))
            .collect();
        assert_eq!(
            found,
            [
                ("a.rs", 1, &b"fn main() {"[..]),
                ("a.rs", 2, b"    todo!()"),
                ("sub/b.rs", 1, b"// TODO: later"),
                ("sub/b.rs", 2, b"fn b() {}"),
            ]
        );
        assert_eq!((r.searched, r.skipped, r.truncated), (2, 3, false));

        // A cap, and a start that is a directory or a single file
        let r = grep(&s, std::slice::from_ref(&all), &opts("fn", 1))
            .await
            .expect("grep");
        assert_eq!((r.matches.len(), r.truncated), (1, true));
        let starts = [
            GrepStart {
                path: "sub".into(),
                mode: EntryMode::Tree,
                id: sub,
                size: 0,
            },
            GrepStart {
                path: "a.rs".into(),
                mode: EntryMode::File,
                id: a.0,
                size: a.1,
            },
        ];
        let r = grep(&s, &starts, &opts("^fn", 10)).await.expect("grep");
        let paths: Vec<&str> = r.matches.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(paths, ["sub/b.rs", "a.rs"]);

        // Literal strings, long lines cut, and patterns that cannot work
        let long = blob(&s, format!("{}a.b", "y".repeat(2000)).as_bytes()).await;
        let one = GrepStart {
            path: "long.txt".into(),
            mode: EntryMode::File,
            id: long.0,
            size: long.1,
        };
        let fixed = GrepOptions::new("a.b", true, false, 10, 1 << 20).expect("fixed");
        let r = grep(&s, std::slice::from_ref(&one), &fixed).await.expect("grep");
        assert_eq!(r.matches[0].text.len(), MAX_LINE);
        assert!(
            grep(&s, &[one], &opts("a\\.c", 10))
                .await
                .expect("grep")
                .matches
                .is_empty()
        );
        assert!(GrepOptions::new("(", false, false, 1, 1).is_err());
        assert!(
            GrepOptions::new("x*", false, false, 1, 1)
                .expect_err("matches empty lines")
                .contains("empty line")
        );
        let missing = GrepStart {
            path: "gone".into(),
            mode: EntryMode::File,
            id: ObjectId::of_blob(b"never stored"),
            size: 1,
        };
        assert!(matches!(
            grep(&s, &[missing], &opts("x", 1)).await,
            Err(QueryError::MissingObject(_))
        ));
    }

    /// A MemStore that records the size of each batch read, and the blobs read one by one.
    #[derive(Default)]
    struct Recording {
        inner: MemStore,
        batches: Mutex<Vec<usize>>,
        blob_gets: AtomicUsize,
        /// Fail the whole batch read, or each item of it.
        fail_call: bool,
        fail_item: bool,
    }

    #[async_trait]
    impl BlobStore for Recording {
        async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
            if id.kind() == ObjectKind::Blob {
                self.blob_gets.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.get(id).await
        }
        async fn get_each(&self, ids: &[ObjectId]) -> scion_store::Result<Vec<scion_store::Result<Option<Bytes>>>> {
            assert!(!ids.is_empty(), "an empty batch makes no progress");
            self.batches.lock().expect("lock").push(ids.len());
            let down = || scion_store::Error::Backend("down".into());
            if self.fail_call {
                return Err(down());
            }
            let mut out = Vec::new();
            for id in ids {
                if self.fail_item {
                    out.push(Err(down()));
                    continue;
                }
                out.push(Ok(self.inner.get(id).await?));
            }
            Ok(out)
        }
        async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    /// One directory of `files`, each with the declared size `size` (the real one when 0).
    async fn dir(s: &Recording, files: &[Vec<u8>], size: u64) -> GrepStart {
        let mut entries = Vec::new();
        for (i, data) in files.iter().enumerate() {
            let (id, len) = blob(&s.inner, data).await;
            let declared = if size == 0 { len } else { size };
            entries.push(entry(&format!("f{i:04}"), EntryMode::File, (id, declared)));
        }
        GrepStart {
            path: String::new(),
            mode: EntryMode::Tree,
            id: tree(&s.inner, entries).await,
            size: 0,
        }
    }

    #[tokio::test]
    async fn reads_files_in_growing_batches() {
        let files: Vec<Vec<u8>> = (0..3000)
            .map(|i| format!("{} {i}\n", if i < 2 { "needle" } else { "hay" }).into_bytes())
            .collect();
        let big: Vec<Vec<u8>> = (0..40).map(|i| format!("{i}\n").into_bytes()).collect();
        for (files, size, max, want) in [
            (&files, 0, 100, vec![64, 128, 256, 512, 1000, 1000, 40]),
            (&files, 0, 1, vec![64]),
            (&big, 1 << 20, 100, vec![16, 16, 8]),
        ] {
            let s = Recording::default();
            let start = dir(&s, files, size).await;
            grep(&s, &[start], &opts("needle", max)).await.expect("grep");
            assert_eq!(*s.batches.lock().expect("lock"), want);
            assert_eq!(s.blob_gets.load(Ordering::Relaxed), 0);
        }
        // A file over the batch size is a batch of its own
        let s = Recording::default();
        let start = dir(&s, &big[..2], 17 << 20).await;
        let o = GrepOptions::new("needle", false, false, 10, 32 << 20).expect("pattern");
        grep(&s, &[start], &o).await.expect("grep");
        assert_eq!(*s.batches.lock().expect("lock"), [1, 1]);
    }

    #[tokio::test]
    async fn a_failed_read_fails_the_search() {
        for (fail_call, fail_item) in [(true, false), (false, true)] {
            let s = Recording {
                fail_call,
                fail_item,
                ..Default::default()
            };
            let start = dir(&s, &[b"needle\n".to_vec()], 0).await;
            let err = grep(&s, &[start], &opts("needle", 10)).await.expect_err("read fails");
            assert!(err.to_string().contains("down"), "{fail_call} {fail_item}: {err}");
        }
    }

    #[tokio::test]
    async fn redacted_files_are_skipped_in_a_batch() {
        let s = Arc::new(MemStore::new());
        s.create_repo("r").await.expect("repo");
        let before = blob(&s, b"needle before\n").await;
        let secret = blob(&s, b"needle secret\n").await;
        let after = blob(&s, b"needle after\n").await;
        let root = tree(
            &s,
            vec![
                entry("a", EntryMode::File, before),
                entry("b", EntryMode::File, secret),
                entry("c", EntryMode::File, after),
                entry("d", EntryMode::File, secret),
            ],
        )
        .await;
        s.put_redactions(&[Redaction {
            repo: "r".into(),
            id: secret.0,
            redaction_id: "rd1".into(),
            reason: String::new(),
            created_by: String::new(),
            created_at_ms: 0,
            active: true,
            purge_after_ms: None,
            purged_at_ms: None,
            seq: 0,
        }])
        .await
        .expect("redact");
        let blobs = RedactedBlobs::new(s.clone(), s.clone(), "r");
        let start = GrepStart {
            path: String::new(),
            mode: EntryMode::Tree,
            id: root,
            size: 0,
        };
        let r = grep(&blobs, &[start], &opts("needle", 10)).await.expect("grep");
        let paths: Vec<&str> = r.matches.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(paths, ["a", "c"]);
        assert_eq!((r.searched, r.skipped), (2, 2));

        // Every file of the batch redacted
        let one = GrepStart {
            path: "b".into(),
            mode: EntryMode::File,
            id: secret.0,
            size: secret.1,
        };
        let r = grep(&blobs, &[one], &opts("needle", 10)).await.expect("grep");
        assert_eq!((r.matches.len(), r.searched, r.skipped), (0, 0, 1));
    }

    #[tokio::test]
    async fn literal_patterns_match_as_before() {
        let s = MemStore::new();
        let fixed = |p: &str, ignore_case| GrepOptions::new(p, true, ignore_case, 10, 1 << 20).expect("fixed");
        // (content, options, matching lines, searched, skipped)
        type Case<'a> = (&'a [u8], GrepOptions, Vec<u64>, u64, u64);
        let cases: [Case; 6] = [
            (b"one\r\ntwo a.b\r\n", fixed("a.b", false), vec![2], 1, 0),
            (b"Two A.B\r\n", fixed("a.b", true), vec![1], 1, 0),
            (b"one\ntwo\n", fixed("one\ntwo", false), vec![], 1, 0),
            (b"nothing\n", fixed("absent", false), vec![], 1, 0),
            (b"absent\0", fixed("absent", false), vec![], 0, 1),
            (b"x\nfn main\n", opts("^fn", 10), vec![2], 1, 0),
        ];
        for (data, o, lines, searched, skipped) in cases {
            let (id, size) = blob(&s, data).await;
            let start = GrepStart {
                path: "f".into(),
                mode: EntryMode::File,
                id,
                size,
            };
            let r = grep(&s, &[start], &o).await.expect("grep");
            let found: Vec<u64> = r.matches.iter().map(|m| m.line).collect();
            assert_eq!((found, r.searched, r.skipped), (lines, searched, skipped), "{data:?}");
        }
    }
}
