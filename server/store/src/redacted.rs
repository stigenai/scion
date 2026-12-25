//! 按仓库检查 redaction 的 [`BlobStore`] 包装（服务端设计文档 §9）。

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use scion_object::{ObjectId, ObjectKind};

use crate::{BlobStore, BlobWrite, Error, MetaStore, Redaction, Result};

/// 只有 blob（文件内容）可以 redact：目录树和提交对象是历史结构，redact 它们会让检出和查询失效。
pub fn redactable(id: &ObjectId) -> bool {
    id.kind() == ObjectKind::Blob
}

/// `records` 中第一条有效的 redaction 对应的错误。
pub fn redacted_error(records: &[Redaction]) -> Option<Error> {
    records.iter().find(|r| r.active).map(|r| Error::Redacted {
        id: r.id,
        redaction_id: r.redaction_id.clone(),
    })
}

/// 读取在 `repo` 中被 redact 的 blob 时返回 [`Error::Redacted`]，其余操作原样转发。
///
/// 查询（ReadFile、Blame）和合入时的三方合并经由它读取，redact 过的内容不会出现在应答里，
/// 也不会被合并进新的提交。批量读对象（GetObjects）自己批量检查，不经过这里。
pub struct RedactedBlobs {
    inner: Arc<dyn BlobStore>,
    meta: Arc<dyn MetaStore>,
    repo: String,
}

impl RedactedBlobs {
    pub fn new(inner: Arc<dyn BlobStore>, meta: Arc<dyn MetaStore>, repo: impl Into<String>) -> Self {
        Self {
            inner,
            meta,
            repo: repo.into(),
        }
    }
}

#[async_trait]
impl BlobStore for RedactedBlobs {
    async fn put(&self, id: ObjectId, data: Bytes) -> Result<()> {
        self.inner.put(id, data).await
    }

    async fn put_many(&self, objects: &[(ObjectId, Bytes)]) -> Result<()> {
        self.inner.put_many(objects).await
    }

    async fn put_many_with_bases(&self, objects: &[BlobWrite]) -> Result<()> {
        self.inner.put_many_with_bases(objects).await
    }

    async fn get(&self, id: &ObjectId) -> Result<Option<Bytes>> {
        if redactable(id)
            && let Some(e) = redacted_error(&self.meta.get_redactions(&self.repo, &[*id]).await?)
        {
            return Err(e);
        }
        self.inner.get(id).await
    }

    async fn get_many(&self, ids: &[ObjectId]) -> Result<Vec<Option<Bytes>>> {
        let check: Vec<ObjectId> = ids.iter().copied().filter(redactable).collect();
        for chunk in check.chunks(1000) {
            if let Some(e) = redacted_error(&self.meta.get_redactions(&self.repo, chunk).await?) {
                return Err(e);
            }
        }
        self.inner.get_many(ids).await
    }

    /// Checks all redactions in batches, then reads only the permitted blobs.
    async fn get_each(&self, ids: &[ObjectId]) -> Result<Vec<Result<Option<Bytes>>>> {
        let check: Vec<ObjectId> = ids.iter().copied().filter(redactable).collect();
        let mut denied = HashMap::new();
        for chunk in check.chunks(1000) {
            for r in self.meta.get_redactions(&self.repo, chunk).await? {
                if let Some(e) = redacted_error(std::slice::from_ref(&r)) {
                    denied.insert(r.id, e);
                }
            }
        }
        let allowed: Vec<ObjectId> = ids.iter().copied().filter(|id| !denied.contains_key(id)).collect();
        let mut data = self.inner.get_many(&allowed).await?.into_iter();
        Ok(ids
            .iter()
            .map(|id| match denied.get(id) {
                Some(e) => Err(e.clone()),
                None => Ok(data.next().flatten()),
            })
            .collect())
    }

    async fn prefetch(&self, ids: &[ObjectId]) -> Result<()> {
        self.inner.prefetch(ids).await
    }

    fn pack_order_hints(&self, ids: &[ObjectId]) -> Vec<Option<([u8; 32], u64)>> {
        self.inner.pack_order_hints(ids)
    }

    async fn exists(&self, id: &ObjectId) -> Result<bool> {
        self.inner.exists(id).await
    }

    async fn delete(&self, id: &ObjectId) -> Result<()> {
        self.inner.delete(id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ChangesetRecord, IdempotencyRecord, IndexedObject, LandedChange, Lease, MemStore, PathChange, PathHistoryEntry,
        RefExpect, RefState,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn rec(id: ObjectId, active: bool) -> Redaction {
        Redaction {
            repo: "r".into(),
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
    async fn redacted_blobs_are_refused_per_repo() {
        let store = Arc::new(MemStore::new());
        store.create_repo("r").await.expect("repo");
        store.create_repo("other").await.expect("repo");
        let secret = Bytes::from_static(b"secret");
        let id = ObjectId::of_blob(&secret);
        store.put(id, secret.clone()).await.expect("put");
        for repo in ["r", "other"] {
            store
                .index_objects(repo, &[IndexedObject { id, size: 6 }])
                .await
                .expect("index");
        }
        let r = RedactedBlobs::new(store.clone(), store.clone(), "r");
        let other = RedactedBlobs::new(store.clone(), store.clone(), "other");
        assert_eq!(r.get(&id).await, Ok(Some(secret.clone())));
        assert_eq!(r.get_many(&[id]).await, Ok(vec![Some(secret.clone())]));
        store.put_redactions(&[rec(id, true)]).await.expect("redact");
        assert_eq!(
            r.get(&id).await,
            Err(Error::Redacted {
                id,
                redaction_id: "rd1".into()
            })
        );
        assert_eq!(
            r.get_many(&[id]).await,
            Err(Error::Redacted {
                id,
                redaction_id: "rd1".into()
            })
        );
        assert_eq!(other.get(&id).await, Ok(Some(secret.clone())), "other repo unaffected");
        assert_eq!(r.exists(&id).await, Ok(true));
        // 撤销后恢复
        store.put_redactions(&[rec(id, false)]).await.expect("unredact");
        assert_eq!(r.get(&id).await, Ok(Some(secret)));
        // 写入与删除原样转发；目录树不查 redaction
        let tree = ObjectId::hash(ObjectKind::Tree, b"t");
        assert!(!redactable(&tree) && redactable(&id));
        assert_eq!(r.get(&tree).await, Ok(None));
        let new = Bytes::from_static(b"new");
        r.put(ObjectId::of_blob(&new), new.clone()).await.expect("put");
        r.delete(&id).await.expect("delete");
        assert_eq!(store.get(&id).await, Ok(None));
        assert_eq!(redacted_error(&[rec(id, false)]), None);
    }

    /// A MetaStore that counts redaction lookups and can make them fail.
    #[derive(Default)]
    struct Stub {
        inner: Arc<MemStore>,
        lookups: AtomicUsize,
        fail: bool,
    }

    #[async_trait]
    impl MetaStore for Stub {
        async fn create_repo(&self, repo: &str) -> Result<()> {
            self.inner.create_repo(repo).await
        }
        async fn repo_exists(&self, repo: &str) -> Result<bool> {
            self.inner.repo_exists(repo).await
        }
        async fn list_repos(&self) -> Result<Vec<String>> {
            self.inner.list_repos().await
        }
        async fn get_ref(&self, repo: &str, name: &str) -> Result<Option<RefState>> {
            self.inner.get_ref(repo, name).await
        }
        async fn land_commit_as(
            &self,
            repo: &str,
            name: &str,
            expect: RefExpect,
            target: ObjectId,
            landed: &[LandedChange],
            requests: &[IdempotencyRecord],
            actor: &str,
        ) -> Result<RefState> {
            self.inner
                .land_commit_as(repo, name, expect, target, landed, requests, actor)
                .await
        }

        async fn landed_changes(&self, repo: &str, name: &str, change_ids: &[[u8; 16]]) -> Result<Vec<LandedChange>> {
            self.inner.landed_changes(repo, name, change_ids).await
        }

        async fn get_idempotency(&self, repo: &str, request_id: &str) -> Result<Option<IdempotencyRecord>> {
            self.inner.get_idempotency(repo, request_id).await
        }

        async fn expire_idempotency(&self, before_ms: i64) -> Result<u64> {
            self.inner.expire_idempotency(before_ms).await
        }

        async fn acquire_lease(&self, scope: &str, holder: &str, ttl_ms: i64, now_ms: i64) -> Result<Lease> {
            self.inner.acquire_lease(scope, holder, ttl_ms, now_ms).await
        }

        async fn release_lease(&self, scope: &str, holder: &str) -> Result<()> {
            self.inner.release_lease(scope, holder).await
        }
        async fn index_objects(&self, repo: &str, objects: &[IndexedObject]) -> Result<()> {
            self.inner.index_objects(repo, objects).await
        }
        async fn missing_objects(&self, repo: &str, ids: &[ObjectId]) -> Result<Vec<ObjectId>> {
            self.inner.missing_objects(repo, ids).await
        }
        async fn object_sizes(&self, repo: &str, ids: &[ObjectId]) -> Result<HashMap<ObjectId, u64>> {
            self.inner.object_sizes(repo, ids).await
        }
        async fn put_changeset(&self, repo: &str, rec: &ChangesetRecord) -> Result<()> {
            self.inner.put_changeset(repo, rec).await
        }
        async fn get_changeset(&self, repo: &str, id: &ObjectId) -> Result<Option<ChangesetRecord>> {
            self.inner.get_changeset(repo, id).await
        }
        async fn list_refs(&self, repo: &str) -> Result<Vec<(String, RefState)>> {
            self.inner.list_refs(repo).await
        }
        async fn changeset_ids_in_range(
            &self,
            repo: &str,
            lower: &ObjectId,
            upper: &ObjectId,
        ) -> Result<Vec<ObjectId>> {
            self.inner.changeset_ids_in_range(repo, lower, upper).await
        }

        async fn changesets_below(
            &self,
            repo: &str,
            max_generation: u64,
            limit: usize,
        ) -> Result<Vec<ChangesetRecord>> {
            self.inner.changesets_below(repo, max_generation, limit).await
        }
        async fn repair_lineage(
            &self,
            repo: &str,
            id: &ObjectId,
            p: &[ObjectId],
            d: u64,
            j: Option<ObjectId>,
        ) -> Result<()> {
            self.inner.repair_lineage(repo, id, p, d, j).await
        }
        async fn index_paths(&self, repo: &str, cs: ObjectId, generation: u64, changes: &[PathChange]) -> Result<()> {
            self.inner.index_paths(repo, cs, generation, changes).await
        }
        async fn path_history(
            &self,
            repo: &str,
            path: &str,
            max_generation: u64,
            limit: usize,
        ) -> Result<Vec<PathHistoryEntry>> {
            self.inner.path_history(repo, path, max_generation, limit).await
        }
        async fn get_derived(&self, repo: &str, kind: &str, version: u32, key: &[u8]) -> Result<Option<Vec<u8>>> {
            self.inner.get_derived(repo, kind, version, key).await
        }
        async fn put_derived(&self, repo: &str, kind: &str, version: u32, key: &[u8], value: &[u8]) -> Result<()> {
            self.inner.put_derived(repo, kind, version, key, value).await
        }
        async fn put_redactions(&self, entries: &[Redaction]) -> Result<()> {
            self.inner.put_redactions(entries).await
        }
        async fn get_redactions(&self, repo: &str, ids: &[ObjectId]) -> Result<Vec<Redaction>> {
            self.lookups.fetch_add(1, Ordering::Relaxed);
            if self.fail {
                return Err(Error::Backend("down".into()));
            }
            self.inner.get_redactions(repo, ids).await
        }
    }

    /// A BlobStore that counts the ids asked of it.
    #[derive(Default)]
    struct Reads {
        inner: Arc<MemStore>,
        ids: AtomicUsize,
    }

    #[async_trait]
    impl BlobStore for Reads {
        async fn put(&self, id: ObjectId, data: Bytes) -> Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &ObjectId) -> Result<Option<Bytes>> {
            self.ids.fetch_add(1, Ordering::Relaxed);
            self.inner.get(id).await
        }
        async fn exists(&self, id: &ObjectId) -> Result<bool> {
            self.inner.exists(id).await
        }
    }

    async fn stored(s: &MemStore, data: &'static [u8]) -> ObjectId {
        let id = ObjectId::of_blob(data);
        s.put(id, Bytes::from_static(data)).await.expect("put");
        id
    }

    #[tokio::test]
    async fn get_each_checks_redactions_in_batches() {
        let meta = Arc::new(Stub::default());
        meta.create_repo("r").await.expect("repo");
        let ids: Vec<ObjectId> = (0..2500u32).map(|n| ObjectId::of_blob(&n.to_be_bytes())).collect();
        let r = RedactedBlobs::new(Arc::new(MemStore::new()), meta.clone(), "r");
        assert_eq!(r.get_each(&ids).await.expect("each"), vec![Ok(None); 2500]);
        assert_eq!(meta.lookups.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn get_each_withholds_only_redacted_blobs() {
        let store = Arc::new(MemStore::new());
        let meta = Arc::new(Stub {
            inner: store.clone(),
            ..Default::default()
        });
        for repo in ["r", "other"] {
            meta.create_repo(repo).await.expect("repo");
        }
        let a = stored(&store, b"a").await;
        let secret = stored(&store, b"secret").await;
        let revoked = stored(&store, b"revoked").await;
        let elsewhere = stored(&store, b"elsewhere").await;
        let missing = ObjectId::of_blob(b"never stored");
        meta.put_redactions(&[
            rec(secret, true),
            rec(revoked, false),
            Redaction {
                repo: "other".into(),
                ..rec(elsewhere, true)
            },
        ])
        .await
        .expect("redact");
        let denied = || {
            Err(Error::Redacted {
                id: secret,
                redaction_id: "rd1".into(),
            })
        };
        let r = RedactedBlobs::new(store.clone(), meta.clone(), "r");
        let data = |d: &'static [u8]| Ok(Some(Bytes::from_static(d)));
        assert_eq!(
            r.get_each(&[a, secret, revoked, secret, elsewhere, missing]).await,
            Ok(vec![
                data(b"a"),
                denied(),
                data(b"revoked"),
                denied(),
                data(b"elsewhere"),
                Ok(None),
            ])
        );
        assert_eq!(r.get_each(&[secret]).await, Ok(vec![denied()]));

        // A failed lookup reads nothing.
        let down = Arc::new(Stub {
            fail: true,
            ..Default::default()
        });
        let reads = Arc::new(Reads {
            inner: store.clone(),
            ..Default::default()
        });
        let r = RedactedBlobs::new(reads.clone(), down, "r");
        assert_eq!(r.get_each(&[a]).await, Err(Error::Backend("down".into())));
        assert_eq!(reads.ids.load(Ordering::Relaxed), 0);
    }
}
