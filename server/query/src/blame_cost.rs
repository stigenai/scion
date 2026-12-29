//! Tests for the cost of a cold blame: no version is replayed again, and a redacted version
//! still fails.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use proptest::prelude::*;
use scion_object::ObjectId;
use scion_store::{BlobStore, IndexedObject, MemStore, MetaStore, PathChange, RedactedBlobs, Redaction};

use super::tests::REPO;
use super::tests::Repo;
use super::{Ctx, MEMO_BYTES, Memo, QueryError, blame, blame_at};
use crate::Graph;

/// A blob store that counts how often each object is read.
struct Counting {
    inner: Arc<MemStore>,
    reads: Mutex<HashMap<ObjectId, usize>>,
    /// Calls that ask for at least one tree: one `get` or one `get_many` is one call.
    tree_calls: AtomicUsize,
    /// Objects that this store does not have, whatever the inner store holds.
    hidden: Vec<ObjectId>,
    short_blobs_after: Option<usize>,
    short_changesets: bool,
    batch_calls: AtomicUsize,
    bad_object: Option<ObjectId>,
    fail_batch: bool,
    fail_tree_batch: bool,
}

impl Counting {
    fn new(inner: Arc<MemStore>) -> Self {
        Self {
            inner,
            reads: Mutex::default(),
            tree_calls: AtomicUsize::new(0),
            hidden: Vec::new(),
            short_blobs_after: None,
            short_changesets: false,
            batch_calls: AtomicUsize::new(0),
            bad_object: None,
            fail_batch: false,
            fail_tree_batch: false,
        }
    }

    fn count(&self, id: &ObjectId) {
        // Only file contents: the trees are objects of the same store
        if id.kind() == scion_object::ObjectKind::Blob {
            *self.reads.lock().expect("lock").entry(*id).or_default() += 1;
        }
    }

    fn total(&self) -> usize {
        self.reads.lock().expect("lock").values().sum()
    }
}

#[async_trait]
impl BlobStore for Counting {
    async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
        self.inner.put(id, data).await
    }

    async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
        if id.kind() == scion_object::ObjectKind::Tree {
            self.tree_calls.fetch_add(1, Ordering::SeqCst);
        }
        self.count(id);
        if self.hidden.contains(id) {
            return Ok(None);
        }
        if self.bad_object == Some(*id) {
            return Ok(Some(Bytes::new()));
        }
        self.inner.get(id).await
    }

    async fn get_many(&self, ids: &[ObjectId]) -> scion_store::Result<Vec<Option<Bytes>>> {
        self.batch_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_batch {
            return Err(scion_store::Error::Backend("test fault".into()));
        }
        if ids.iter().any(|id| id.kind() == scion_object::ObjectKind::Tree) {
            self.tree_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_tree_batch {
                return Err(scion_store::Error::Backend("test tree fault".into()));
            }
        }
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            self.count(id);
            out.push(if self.hidden.contains(id) {
                None
            } else if self.bad_object == Some(*id) {
                Some(Bytes::new())
            } else {
                self.inner.get(id).await?
            });
        }
        if (self.short_blobs_after.is_some_and(|n| ids.len() > n)
            && ids.iter().all(|id| id.kind() == scion_object::ObjectKind::Blob))
            || (self.short_changesets && ids.iter().all(|id| id.kind() == scion_object::ObjectKind::Changeset))
        {
            out.pop();
        }
        Ok(out)
    }

    async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
        self.inner.exists(id).await
    }
}

/// 60 rounds. Each round: one side commit and one main commit from the same tip, then a merge
/// that writes a line of its own. All three change `f`.
async fn merge_history(r: &mut Repo, rounds: usize) -> (ObjectId, usize) {
    let mut text = String::from("root\n");
    let mut tip = r.commit(&[], &[("f", Some(&text))]).await;
    let mut versions = 1;
    for i in 0..rounds {
        let main_text = format!("{text}main {i}\n");
        let side_text = format!("{text}side {i}\n");
        let both = format!("{text}main {i}\nside {i}\nmerge {i}\n");
        let main = r.commit(&[tip], &[("f", Some(&main_text))]).await;
        let side = r.commit(&[tip], &[("f", Some(&side_text))]).await;
        tip = r.commit(&[main, side], &[("f", Some(&both))]).await;
        text = both;
        versions += 3;
    }
    (tip, versions)
}

/// A cold blame reads the trees of the next versions in batches (ent-grdy AC3).
#[tokio::test]
async fn finding_versions_reads_trees_in_batches() {
    let mut r = Repo::new().await;
    let (tip, _) = merge_history(&mut r, 60).await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let blobs = Counting::new(store.clone());
    blame(&*store, &blobs, REPO, tip, "f").await.expect("blame");
    let calls = blobs.tree_calls.load(Ordering::SeqCst);
    eprintln!("store calls for trees: {calls} (limit 30)");
    assert!(calls <= 30, "{calls} store calls for trees");
}

/// a, b, c, d change `f` in one line. `x` has the parent a, is on no chain of d, and has a
/// content that no other commit has. A window of candidates includes x.
async fn side_history() -> (Repo, [ObjectId; 5]) {
    let mut r = Repo::new().await;
    let a = r.commit(&[], &[("f", Some("1\n"))]).await;
    let b = r.commit(&[a], &[("f", Some("1\n2\n"))]).await;
    let c = r.commit(&[b], &[("f", Some("1\n2\n3\n"))]).await;
    let d = r.commit(&[c], &[("f", Some("1\n2\n3\n4\n"))]).await;
    let x = r.commit(&[a], &[("f", Some("1\nx\n"))]).await;
    (r, [a, b, c, d, x])
}

async fn root_of(store: &MemStore, cs: ObjectId) -> ObjectId {
    store.get_changeset(REPO, &cs).await.expect("ok").expect("cs").root_tree
}

#[tokio::test]
async fn prefetch_files_matches_single_reads() {
    let mut r = Repo::new().await;
    let file = r.commit(&[], &[("d", Some("file"))]).await;
    let dir = r.commit(&[], &[("d/f", Some("nested"))]).await;
    let ids = [file, dir];
    let store = Arc::new(r.store);
    let nested = ObjectId::of_blob(b"nested");
    for (path, fail, bad) in [
        ("d/f", true, false),
        ("d/f", false, true),
        ("d/f", false, false),
        ("d", false, false),
    ] {
        let mut blobs = Counting::new(store.clone());
        blobs.fail_tree_batch = fail;
        blobs.bad_object = if bad { Some(root_of(&store, file).await) } else { None };
        let mut batch = Ctx::new(&*store, &blobs, REPO, Graph::new(&*store, REPO), 1, MEMO_BYTES);
        batch.prefetch_files(&ids, path).await;
        for id in ids {
            let want_entry = if fail || (bad && id == file) {
                None
            } else if path == "d/f" {
                Some((id == dir).then_some(nested))
            } else {
                Some((id == file).then_some(ObjectId::of_blob(b"file")))
            };
            assert_eq!(
                batch.files.get(path).and_then(|entries| entries.get(&id)).copied(),
                want_entry
            );

            let mut single = Ctx::new(&*store, &blobs, REPO, Graph::new(&*store, REPO), 1, MEMO_BYTES);
            let actual = batch.file_at(id, path).await;
            let expected = single.file_at(id, path).await;
            if bad && id == file {
                assert!(matches!(
                    actual,
                    Err(QueryError::Tree(scion_tree::TreeError::BadTree(..)))
                ));
                assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
            } else {
                let want = want_entry.flatten().or_else(|| (fail && id == dir).then_some(nested));
                assert_eq!(actual.expect("batch result"), want);
                assert_eq!(expected.expect("single result"), want);
            }
        }
    }
}

#[tokio::test]
async fn blame_short_get_many_is_corrupt() {
    for (after, missing) in [(0, "1\n2\n"), (1, "1\n2\n3\n4\n")] {
        let (r, [_, _, _, tip, _]) = side_history().await;
        let store = Arc::new(r.store);
        let mut blobs = Counting::new(store.clone());
        blobs.short_blobs_after = Some(after);
        let id = ObjectId::of_blob(missing.as_bytes());
        assert!(matches!(
            blame(&*store, &blobs, REPO, tip, "f").await,
            Err(QueryError::Corrupt(actual, _)) if actual == id
        ));
    }
}

#[tokio::test]
async fn load_changesets_checks_each_requested_id() {
    let (r, [a, b, _, _, _]) = side_history().await;
    let store = Arc::new(r.store);
    let mut blobs = Counting::new(store.clone());
    let actual = crate::load_changesets(&blobs, &[b, a]).await.expect("changesets");
    assert_eq!(
        actual.iter().map(scion_object::Changeset::id).collect::<Vec<_>>(),
        [b, a]
    );
    assert_eq!(blobs.batch_calls.load(Ordering::Relaxed), 1);
    assert!(crate::load_changesets(&blobs, &[]).await.expect("empty").is_empty());
    assert_eq!(blobs.batch_calls.load(Ordering::Relaxed), 1);

    blobs.hidden.push(a);
    assert!(matches!(
        crate::load_changesets(&blobs, &[b, a]).await,
        Err(QueryError::Corrupt(id, _)) if id == a
    ));
    blobs.hidden.clear();
    blobs.bad_object = Some(a);
    assert!(matches!(
        crate::load_changesets(&blobs, &[b, a]).await,
        Err(QueryError::Corrupt(id, _)) if id == a
    ));
    blobs.bad_object = None;
    blobs.fail_batch = true;
    assert!(matches!(
        crate::load_changesets(&blobs, &[b, a]).await,
        Err(QueryError::Store(_))
    ));
    blobs.fail_batch = false;
    blobs.short_changesets = true;
    assert!(matches!(
        crate::load_changesets(&blobs, &[b, a]).await,
        Err(QueryError::Corrupt(id, _)) if id == a
    ));
}

#[tokio::test]
async fn an_unreadable_tree_off_the_chain_does_not_fail_blame() {
    let (mut r, [a, b, c, d, x]) = side_history().await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let mut blobs = Counting::new(store.clone());
    blobs.hidden = vec![root_of(&store, x).await];
    let res = blame(&*store, &blobs, REPO, d, "f").await.expect("blame");
    assert_eq!(res.lines, vec![a, b, c, d]);
    // A tree on the chain that is missing fails the request. A new store: the first blame
    // saved its result.
    let (mut r, [_, b, _, d, _]) = side_history().await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let mut blobs = Counting::new(store.clone());
    blobs.hidden = vec![root_of(&store, b).await];
    assert!(blame(&*store, &blobs, REPO, d, "f").await.is_err());
}

#[tokio::test]
async fn merges_do_not_replay_versions_again() {
    let mut r = Repo::new().await;
    let (tip, versions) = merge_history(&mut r, 60).await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let blobs = Counting::new(store.clone());
    let res = blame(&*store, &blobs, REPO, tip, "f").await.expect("blame");
    assert_eq!(res.introduced_by, tip);
    let reads = blobs.total();
    eprintln!("blob reads of f: {reads} (limit {})", versions + 3 * 60);
    assert!(reads <= versions + 3 * 60, "{reads} blob reads for {versions} versions");
}

fn redaction(id: ObjectId, active: bool) -> Redaction {
    Redaction {
        repo: REPO.into(),
        id,
        redaction_id: "rd1".into(),
        reason: String::new(),
        created_by: String::new(),
        created_at_ms: 0,
        active,
        purge_after_ms: None,
        purged_at_ms: None,
        seq: 0,
    }
}

#[tokio::test]
async fn a_redacted_version_still_fails() {
    let mut r = Repo::new().await;
    let a = r.commit(&[], &[("f", Some("one\n"))]).await;
    let b = r.commit(&[a], &[("f", Some("one\ntwo\n"))]).await;
    let c = r.commit(&[b], &[("f", Some("one\ntwo\nthree\n"))]).await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let mut objects = Vec::new();
    for text in ["one\n", "one\ntwo\n", "one\ntwo\nthree\n"] {
        objects.push(IndexedObject {
            id: ObjectId::of_blob(text.as_bytes()),
            size: text.len() as u64,
        });
    }
    store.index_objects(REPO, &objects).await.expect("index");
    let blobs = RedactedBlobs::new(store.clone(), store.clone(), REPO);
    // The first blame persists the result of the tip
    let first = blame(&*store, &blobs, REPO, c, "f").await.expect("blame");
    assert_eq!(first.lines, vec![a, b, c]);
    // An older version that is redacted does not change a cached tip
    store
        .put_redactions(&[redaction(objects[0].id, true)])
        .await
        .expect("redact");
    assert_eq!(blame(&*store, &blobs, REPO, c, "f").await.expect("blame"), first);
    // The tip is cached, and its content is redacted: the blame must fail
    store
        .put_redactions(&[redaction(objects[2].id, true)])
        .await
        .expect("redact");
    let res = blame(&*store, &blobs, REPO, c, "f").await;
    assert!(
        matches!(res, Err(QueryError::Store(scion_store::Error::Redacted { .. }))),
        "{res:?}"
    );
}

async fn ctx_for<'a>(r: &'a Repo, top: ObjectId) -> Ctx<'a> {
    ctx_with(r, top, super::MEMO_BYTES).await
}

async fn ctx_with<'a>(r: &'a Repo, top: ObjectId, memo_limit: usize) -> Ctx<'a> {
    let mut g = Graph::new(&r.store, REPO);
    let top = g.get(top).await.expect("top").generation;
    Ctx::new(&r.store, &r.store, REPO, g, top, memo_limit)
}

#[tokio::test]
async fn path_history_is_read_once_per_request() {
    let mut r = Repo::new().await;
    let a = r.commit(&[], &[("f", Some("1\n"))]).await;
    let b = r.commit(&[a], &[("f", Some("1\n2\n"))]).await;
    let mut ctx = ctx_for(&r, b).await;
    let first = ctx.history("f").await.expect("history");
    assert_eq!(first.len(), 2);
    let row = [PathChange {
        path: "f".into(),
        deleted: false,
    }];
    let extra = ObjectId::hash(scion_object::ObjectKind::Changeset, b"extra");
    r.store.index_paths(REPO, extra, 1, &row).await.expect("index");
    let second = ctx.history("f").await.expect("history");
    assert!(Arc::ptr_eq(&first, &second), "the second call reads the index again");
}

#[tokio::test]
async fn a_history_loaded_for_a_low_commit_has_the_rows_of_a_higher_sibling() {
    let mut r = Repo::new().await;
    let a = r.commit(&[], &[("f", Some("1\n"))]).await;
    let low = r.commit(&[a], &[("f", Some("1\nlow\n"))]).await;
    let mut tip = a;
    for i in 0..3 {
        tip = r.commit(&[tip], &[("f", Some(&format!("1\nhigh {i}\n")))]).await;
    }
    let mut ctx = ctx_for(&r, tip).await;
    // The first call asks for the low commit. The history must still reach the generation of tip.
    assert_eq!(blame_at(&mut ctx, low, "f").await.expect("blame").lines.len(), 2);
    let rows = ctx.history("f").await.expect("history");
    assert!(rows.iter().any(|c| c.cs == tip), "the history stops at the low commit");
    assert_eq!(rows.len(), 5);
}

/// A history of about 30 commits: merges, a merge of 3 parents besides the first, a rename, a
/// file that one commit deletes and a later commit adds again, and the sequence of trap 3:
/// one commit adds `f` and `g`; the main branch deletes `f` and renames `g` to `f`; a side
/// branch edits the first `f`; a merge combines both and adds a line of its own.
async fn mixed_history(indexed: bool) -> (Repo, Vec<ObjectId>) {
    let mut r = Repo::with_index(indexed).await;
    let c0 = r
        .commit(
            &[],
            &[("f", Some("a\nb\nc\n")), ("g", Some("g1\ng2\n")), ("h", Some("h0\n"))],
        )
        .await;
    let c1 = r.commit(&[c0], &[("f", None)]).await;
    let c2 = r.commit(&[c1], &[("g", None), ("f", Some("g1\ng2\n"))]).await;
    let s1 = r
        .commit(&[c0], &[("f", Some("a\nB\nc\n")), ("h", Some("h0\ns1\n"))])
        .await;
    let m1 = r
        .commit(&[c2, s1], &[("f", Some("g1\ng2\nown\n")), ("h", Some("h0\ns1\nm1\n"))])
        .await;
    let d1 = r.commit(&[m1], &[("h", Some("h0\ns1\nm1\nd1\n"))]).await;
    let e1 = r.commit(&[m1], &[("k", Some("k0\n"))]).await;
    let e2 = r
        .commit(&[e1], &[("k", Some("k0\nk1\n")), ("h", Some("e2\nh0\ns1\nm1\n"))])
        .await;
    let m2 = r
        .commit(
            &[d1, e2],
            &[("h", Some("e2\nh0\ns1\nm1\nd1\nm2\n")), ("k", Some("k0\nk1\nown\n"))],
        )
        .await;
    let x1 = r
        .commit(&[m2], &[("f", None), ("dir/f2", Some("g1\ng2\nown\nmore\n"))])
        .await;
    let x2 = r.commit(&[x1], &[("dir/f2", Some("g0\ng1\ng2\nown\nmore\n"))]).await;
    let y1 = r.commit(&[x2], &[("h", None)]).await;
    let y2 = r.commit(&[y1], &[("h", Some("h0\nagain\n"))]).await;
    let y3 = r.commit(&[y2], &[("h", Some("h0\nagain\ny3\n"))]).await;
    let t1 = r.commit(&[y3], &[("k", Some("k0\nk1\nown\nt1\n"))]).await;
    let t2 = r.commit(&[y3], &[("k", Some("t2\nk0\nk1\nown\n"))]).await;
    let t3 = r.commit(&[y3], &[("k", Some("k0\nk1\nt3\nown\n"))]).await;
    let m3 = r
        .commit(&[y3, t1, t2, t3], &[("k", Some("t2\nk0\nk1\nt3\nown\nt1\nm3\n"))])
        .await;
    let mut all = vec![c0, c1, c2, s1, m1, d1, e1, e2, m2, x1, x2, y1, y2, y3, t1, t2, t3, m3];
    let mut tip = m3;
    let mut text = String::from("h0\nagain\ny3\n");
    for i in 0..8 {
        text = format!("{text}z{i}\n");
        tip = r.commit(&[tip], &[("h", Some(&text))]).await;
        all.push(tip);
    }
    (r, all)
}

struct Cold {
    result: String,
    reads: usize,
    entries: usize,
}

/// One cold blame on a new store, so that no persisted result of an earlier call helps.
async fn cold(indexed: bool, at: usize, path: &str, limit: usize) -> Cold {
    let (mut r, ids) = mixed_history(indexed).await;
    cold_in(&mut r, ids[at], path, limit).await
}

async fn cold_in(r: &mut Repo, cs: ObjectId, path: &str, limit: usize) -> Cold {
    let store = Arc::new(std::mem::take(&mut r.store));
    let blobs = Counting::new(store.clone());
    let mut g = Graph::new(&*store, REPO);
    let top = g.get(cs).await.expect("cs").generation;
    let mut ctx = Ctx::new(&*store, &blobs, REPO, g, top, limit);
    let result = format!("{:?}", blame_at(&mut ctx, cs, path).await);
    Cold {
        result,
        reads: blobs.total(),
        entries: ctx.memo.entries.len(),
    }
}

#[tokio::test]
async fn memo_does_not_change_the_result() {
    let count = mixed_history(true).await.1.len();
    assert!(count >= 26, "{count} commits");
    for at in 0..count {
        for path in ["f", "g", "h", "k", "dir/f2", "nope"] {
            let reference = cold(true, at, path, 0).await.result;
            for indexed in [true, false] {
                for limit in [0, 1024, MEMO_BYTES] {
                    let got = cold(indexed, at, path, limit).await.result;
                    assert_eq!(got, reference, "commit {at}, {path}, limit {limit}, indexed {indexed}");
                }
            }
        }
    }
    // The history of the replay test, at the tip, with the three limits: the same result, memo
    // hits at the default limit and evictions at 1 KiB
    let mut runs = Vec::new();
    for limit in [0, 1024, MEMO_BYTES] {
        let mut r = Repo::new().await;
        let (tip, _) = merge_history(&mut r, 12).await;
        runs.push(cold_in(&mut r, tip, "f", limit).await);
    }
    let [none, small, full] = &runs[..] else { unreachable!() };
    assert!(none.result == small.result && small.result == full.result);
    assert_eq!(none.entries, 0);
    assert!(
        full.reads < none.reads,
        "no memo hit: {} reads, {} without",
        full.reads,
        none.reads
    );
    assert!(
        small.entries > 0 && small.entries < full.entries,
        "no eviction at 1 KiB"
    );
}

#[test]
fn memo_stays_below_its_limit() {
    let mut memo = Memo::new(1000);
    let key = |i: u8| vec![i; 10];
    for i in 0..50u8 {
        memo.insert(key(i), vec![i; 90]);
        assert!(memo.bytes <= 1000, "{} bytes", memo.bytes);
    }
    assert!(memo.entries.contains_key(&key(49)), "the newest entry is missing");
    assert!(!memo.entries.contains_key(&key(0)), "the oldest entry is still there");
    assert_eq!(memo.entries.len(), 10);
    // Present key: no change. Value above the limit: not stored, nothing evicted.
    memo.insert(key(49), vec![0; 5]);
    assert_eq!(memo.bytes, 1000);
    memo.insert(key(99), vec![0; 2000]);
    assert!(!memo.entries.contains_key(&key(99)));
    assert_eq!(memo.entries.len(), 10);
}

/// A line of one of `alphabet` kinds, from a fixed pseudo-random sequence.
fn lines(seed: u64, count: usize, alphabet: u64, ending: &str) -> Vec<u8> {
    let mut x = seed;
    let mut out = String::new();
    for _ in 0..count {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        out.push_str(&format!("line {}{ending}", (x >> 33) % alphabet));
    }
    out.into_bytes()
}

#[test]
fn batch_ops_match_line_ops() {
    let big: Vec<Bytes> = (0..22).map(|i| Bytes::from(lines(i, 1500, 400, "\n"))).collect();
    assert!(big.iter().map(Bytes::len).sum::<usize>() > 256 << 10);
    let small: Vec<Bytes> = (0..6).map(|i| Bytes::from(lines(i, 30, 10, "\n"))).collect();
    for (prev, next) in [
        (Bytes::from_static(b"x\n"), big),
        (Bytes::new(), small),
        (Bytes::new(), Vec::new()),
    ] {
        let mut old = prev.clone();
        let mut serial = Vec::new();
        for n in &next {
            serial.push(super::line_ops(&old, n));
            old = n.clone();
        }
        assert_eq!(super::batch_ops(&prev, &next), serial);
        for workers in [1, 3] {
            assert_eq!(super::batch_ops_on(workers, &prev, &next), serial);
        }
    }
    assert!(super::batch_ops(&Bytes::new(), &[]).is_empty());
}

#[test]
fn tokens_match_similar() {
    use similar::DiffableStr;
    let mut cases: Vec<Vec<u8>> = [
        &b""[..],
        b"a",
        b"a\n",
        b"\n",
        b"\n\n",
        b"a\r\nb\r\n",
        b"a\rb\rc",
        b"a\r\r\nb",
        b"a\n\rb",
        b"a\r",
        b"\r",
        b"\r\n\r",
        b"a\xff\xfe\nb\x80\r\n",
        "a\u{2028}b\u{85}c\n".as_bytes(),
        "\u{2028}\r\u{85}\n".as_bytes(),
    ]
    .iter()
    .map(|c| c.to_vec())
    .collect();
    for ending in ["\n", "\r\n", "\r"] {
        cases.push(lines(5, 200, 7, ending));
    }
    for case in &cases {
        assert_eq!(
            super::tokens(case),
            case.tokenize_lines(),
            "{:?}",
            String::from_utf8_lossy(case)
        );
    }
}

fn diff_input() -> impl Strategy<Value = Vec<u8>> {
    const PIECES: &[&[u8]] = &[
        b"\n",
        b"\r\n",
        b"\r",
        b"a",
        b"b",
        b"\xff",
        b"\xe2\x80",
        "\u{2028}".as_bytes(),
        "\u{85}".as_bytes(),
    ];
    prop_oneof![
        proptest::collection::vec(any::<u8>(), 0..200),
        proptest::collection::vec(proptest::sample::select(PIECES), 0..300).prop_map(|pieces| pieces.concat()),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn tokens_match_similar_on_any_bytes(input in diff_input()) {
        use similar::DiffableStr;
        prop_assert_eq!(super::tokens(&input), input.tokenize_lines());
    }

    #[test]
    fn line_ops_match_text_diff_on_any_bytes(old in diff_input(), new in diff_input()) {
        let mut edited = old.clone();
        if !edited.is_empty() {
            let middle = edited.len() / 2;
            edited.splice(middle..middle + 1, [b'\r', b'\n', 0xff]);
        }
        for next in [&new, &edited] {
            let expected = similar::TextDiff::configure()
                .algorithm(super::diff_algorithm(&old, next))
                .diff_lines(old.as_slice(), next.as_slice())
                .ops()
                .to_vec();
            prop_assert_eq!(super::line_ops(&old, next), expected);
        }
    }
}

#[test]
fn line_ops_match_text_diff() {
    let base = |old: &[u8], new: &[u8]| {
        similar::TextDiff::configure()
            .algorithm(super::diff_algorithm(old, new))
            .diff_lines(old, new)
            .ops()
            .to_vec()
    };
    let mut cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (b"".to_vec(), b"".to_vec()),
        (b"".to_vec(), b"a\n".to_vec()),
        (b"a\n".to_vec(), b"".to_vec()),
        (b"a\nb".to_vec(), b"a\nb\n".to_vec()),
        (b"a\nb\nc".to_vec(), b"a\nc".to_vec()),
        (b"a\r\nb\r\n".to_vec(), b"a\r\nc\r\n".to_vec()),
        (b"a\rb\nc\n".to_vec(), b"a\rd\nc\n".to_vec()),
        (b"a\rb\rc\rd\n".to_vec(), b"a\rx\rc\ry\n".to_vec()),
        (b"a\nb\nb\nb\nc\n".to_vec(), b"a\nb\nc\nb\nb\n".to_vec()),
    ];
    // Repeated lines: small alphabets, so that the LCS has many choices
    for (seed, n, alphabet) in [(1, 10, 2), (2, 40, 3), (3, 150, 5), (4, 150, 40)] {
        cases.push((lines(seed, n, alphabet, "\n"), lines(seed + 100, n + 7, alphabet, "\n")));
        cases.push((lines(seed, n, alphabet, "\r\n"), lines(seed + 100, n, alphabet, "\r\n")));
    }
    // Cells just below and just above 100,000, and above 4,000,000
    for n in [316, 317, 1000, 2100] {
        cases.push((lines(7, n, 30, "\n"), lines(8, n, 30, "\n")));
    }
    for (old, new) in &cases {
        assert_eq!(
            super::line_ops(old, new),
            base(old, new),
            "{:?} -> {:?}",
            String::from_utf8_lossy(&old[..old.len().min(30)]),
            String::from_utf8_lossy(&new[..new.len().min(30)])
        );
    }
}

/// The memo must hold a merge version only after the other parents are applied (trap 2): a later
/// merge reads the version of the first merge from the memo through its second parent.
#[tokio::test]
async fn a_later_merge_reads_the_credit_of_an_earlier_merge_from_the_memo() {
    let mut r = Repo::new().await;
    let a = r.commit(&[], &[("f", Some("base\n"))]).await;
    let side = r.commit(&[a], &[("f", Some("base\nside\n"))]).await;
    let main = r.commit(&[a], &[("g", Some("g"))]).await;
    let m1 = r.commit(&[main, side], &[("f", Some("base\nside\n"))]).await;
    let s2 = r.commit(&[m1], &[("f", Some("base\nside\ns2\n"))]).await;
    let t = r.commit(&[m1], &[("f", Some("base\nt\n"))]).await;
    let tip = r.commit(&[t, s2], &[("f", Some("base\nt\nside\ns2\n"))]).await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let mut g = Graph::new(&*store, REPO);
    let top = g.get(tip).await.expect("tip").generation;
    let mut ctx = Ctx::new(&*store, &*store, REPO, g, top, MEMO_BYTES);
    let res = blame_at(&mut ctx, tip, "f").await.expect("blame");
    assert_eq!(res.lines, vec![a, t, side, s2]);
}
