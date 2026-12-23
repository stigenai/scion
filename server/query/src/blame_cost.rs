//! Tests for the cost of a cold blame: no version is replayed again, and a redacted version
//! still fails.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use scion_object::ObjectId;
use scion_store::{BlobStore, IndexedObject, MemStore, MetaStore, RedactedBlobs, Redaction};

use super::tests::REPO;
use super::tests::Repo;
use super::{QueryError, blame};

/// A blob store that counts how often each object is read.
struct Counting {
    inner: Arc<MemStore>,
    reads: Mutex<HashMap<ObjectId, usize>>,
}

impl Counting {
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
        *self.reads.lock().expect("lock").entry(*id).or_default() += 1;
        self.inner.get(id).await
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

#[tokio::test]
#[ignore = "red until the memo"]
async fn merges_do_not_replay_versions_again() {
    let mut r = Repo::new().await;
    let (tip, versions) = merge_history(&mut r, 60).await;
    let store = Arc::new(std::mem::take(&mut r.store));
    let blobs = Counting {
        inner: store.clone(),
        reads: Mutex::default(),
    };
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
