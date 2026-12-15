//! ObjectService：按 id 读取对象、FindMissing。

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use scion_object::ObjectId;
use scion_proto::v1::object_service_server::ObjectService;
use scion_proto::v1::{
    Encoding, GetObjectsRequest, GetObjectsResponse, HasObjectsRequest, HasObjectsResponse, ListRedactedObjectsRequest,
    ListRedactedObjectsResponse, RedactedObject,
};
use scion_store::{BlobStore, MetaStore, RedactionFilter, redactable};
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use crate::auth::{authorize, authorize_any, principal};
use crate::config::ServerConfig;
use crate::service::support::{check_repo, parse_id};
use crate::status;
use crate::streams::{self, StreamLimits};
use scion_auth::{Action, Guard, Request as AuthRequest};

/// `ListRedactedObjects` 默认与最大的每页条数。
const REDACTIONS_PAGE: u32 = 1_000;
const MAX_REDACTIONS_PAGE: u32 = 10_000;
/// Concurrent blob reads inside one `GetObjects` stream, preserving request order.
const GET_OBJECTS_CONCURRENCY: usize = 16;

pub type GetObjectsStream = Pin<Box<dyn Stream<Item = Result<GetObjectsResponse, Status>> + Send>>;

/// Stops polling the inner stream after the first `Err`, dropping it so in-flight reads cancel.
struct StopOnErr<S> {
    inner: Option<S>,
}

impl<T, E, S> Stream for StopOnErr<S>
where
    S: Stream<Item = Result<T, E>> + Unpin,
{
    type Item = Result<T, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(inner) = self.inner.as_mut() else {
            return Poll::Ready(None);
        };
        match Pin::new(inner).poll_next(cx) {
            Poll::Ready(Some(Err(e))) => {
                self.inner = None;
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                self.inner = None;
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

fn stream_objects(
    blobs: Arc<dyn BlobStore>,
    repo: String,
    wants: Vec<(ObjectId, u64)>,
    chunk: usize,
) -> GetObjectsStream {
    use futures::{FutureExt as _, StreamExt as _};

    if wants.is_empty() {
        return Box::pin(tokio_stream::empty());
    }
    let ids: Vec<ObjectId> = wants.iter().map(|(id, _)| *id).collect();
    let stream = async move {
        if let Err(e) = blobs.prefetch(&ids).await {
            return futures::stream::once(async move { Err(status::from_store(e)) }).left_stream();
        }
        futures::stream::iter(wants)
            .map(move |(id, offset)| {
                let blobs = blobs.clone();
                let repo = repo.clone();
                async move {
                    let data = match blobs.get(&id).await.map_err(status::from_store)? {
                        Some(data) => data,
                        // 索引里有但字节不在：违反写入顺序不变式，属于数据损坏，需要运维介入
                        None => {
                            tracing::error!(%id, %repo, "indexed object missing from blob store");
                            return Err(Status::internal(format!(
                                "object {id} is indexed but its bytes are missing"
                            )));
                        }
                    };
                    if offset > data.len() as u64 {
                        return Err(Status::out_of_range(format!(
                            "offset {offset} beyond size {} of {id}",
                            data.len()
                        )));
                    }
                    Ok(chunk_object(id, data, offset as usize, chunk))
                }
            })
            .buffered(GET_OBJECTS_CONCURRENCY)
            .flat_map(|res| match res {
                Ok(chunks) => futures::stream::iter(chunks.into_iter().map(Ok)).left_stream(),
                Err(e) => futures::stream::once(async move { Err(e) }).right_stream(),
            })
            .right_stream()
    }
    .flatten_stream();
    Box::pin(StopOnErr {
        inner: Some(Box::pin(stream)),
    })
}

pub struct ObjectSvc {
    config: Arc<ServerConfig>,
    meta: Arc<dyn MetaStore>,
    blobs: Arc<dyn BlobStore>,
    guard: Arc<Guard>,
    streams: StreamLimits,
}

impl ObjectSvc {
    pub fn new(config: Arc<ServerConfig>, meta: Arc<dyn MetaStore>, blobs: Arc<dyn BlobStore>) -> Self {
        Self {
            config,
            meta,
            blobs,
            guard: Guard::disabled(),
            streams: StreamLimits::default(),
        }
    }

    pub fn with_stream_limits(mut self, streams: StreamLimits) -> Self {
        self.streams = streams;
        self
    }

    pub fn with_guard(mut self, guard: Arc<Guard>) -> Self {
        self.guard = guard;
        self
    }

    fn check_batch(&self, n: usize) -> Result<(), Status> {
        let max = self.config.limits.max_batch_objects as usize;
        if n > max {
            return Err(status::limit_exceeded("max_batch_objects", n, max));
        }
        Ok(())
    }
}

/// 选择传输编码。目前只实现 IDENTITY；未知的枚举值忽略。
fn negotiate_encoding(accept: &[i32]) -> Result<Encoding, Status> {
    if accept.is_empty() || accept.contains(&(Encoding::Identity as i32)) {
        Ok(Encoding::Identity)
    } else {
        Err(Status::failed_precondition(
            "none of accept_encodings is supported; IDENTITY is always supported",
        ))
    }
}

/// 把一个对象从 `start` 开始切成若干分块。`start == len` 时返回一个空的结尾块。
fn chunk_object(id: ObjectId, data: Bytes, start: usize, chunk: usize) -> Vec<GetObjectsResponse> {
    let total = data.len();
    let id_bytes = Bytes::copy_from_slice(&id.to_bytes());
    let mut out = Vec::with_capacity((total - start).div_ceil(chunk).max(1));
    let mut off = start;
    loop {
        let end = (off + chunk).min(total);
        out.push(GetObjectsResponse {
            id: id_bytes.clone(),
            offset: off as u64,
            data: data.slice(off..end),
            encoding: Encoding::Identity.into(),
            last: end == total,
            total_size: total as u64,
        });
        if end == total {
            return out;
        }
        off = end;
    }
}

#[tonic::async_trait]
impl ObjectService for ObjectSvc {
    type GetObjectsStream = GetObjectsStream;

    async fn get_objects(
        &self,
        request: Request<GetObjectsRequest>,
    ) -> Result<Response<Self::GetObjectsStream>, Status> {
        let p = principal(&request);
        let caller = streams::caller(&request);
        let req = request.into_inner();
        // 按 id 读对象无法按路径限制：需要整个仓库的读权限
        authorize(&self.guard, &p, AuthRequest::repo(&req.repo, Action::Read)).await?;
        check_repo(self.meta.as_ref(), &req.repo).await?;
        let ticket = self.streams.open(&caller)?;
        self.check_batch(req.wants.len())?;
        negotiate_encoding(&req.accept_encodings)?;

        let ids = req
            .wants
            .iter()
            .map(|w| parse_id(&w.id))
            .collect::<Result<Vec<_>, _>>()?;
        // 先按仓库的对象索引确认全部可见与大小，再开始流式发送：缺失、redact 与越界偏移一开始就报错
        let sizes = self
            .meta
            .object_sizes(&req.repo, &ids)
            .await
            .map_err(status::from_store)?;
        let mut seen = HashSet::with_capacity(ids.len());
        let missing: Vec<ObjectId> = ids
            .iter()
            .filter(|id| !sizes.contains_key(id) && seen.insert(**id))
            .copied()
            .collect();
        if !missing.is_empty() {
            return Err(status::object_missing(&missing));
        }
        // redact 过的 blob：整个请求失败（先于 offset 校验，避免泄露被 redact 对象的大小）
        let blobs: Vec<ObjectId> = ids.iter().filter(|id| redactable(id)).copied().collect();
        if !blobs.is_empty() {
            let redacted: Vec<(ObjectId, String)> = self
                .meta
                .get_redactions(&req.repo, &blobs)
                .await
                .map_err(status::from_store)?
                .into_iter()
                .filter(|r| r.active)
                .map(|r| (r.id, r.redaction_id))
                .collect();
            if !redacted.is_empty() {
                return Err(status::redacted(&redacted));
            }
        }
        let mut wants = Vec::with_capacity(ids.len());
        for (id, want) in ids.into_iter().zip(&req.wants) {
            let size = sizes.get(&id).copied().unwrap_or(0);
            if want.offset > size {
                return Err(Status::out_of_range(format!(
                    "offset {} beyond size {size} of {id}",
                    want.offset
                )));
            }
            wants.push((id, want.offset));
        }

        let chunk = usize::try_from(self.config.limits.max_chunk_bytes)
            .unwrap_or(usize::MAX)
            .max(1);
        let stream = stream_objects(self.blobs.clone(), req.repo, wants, chunk);
        Ok(Response::new(Box::pin(self.streams.bound(ticket, stream))))
    }

    async fn has_objects(&self, request: Request<HasObjectsRequest>) -> Result<Response<HasObjectsResponse>, Status> {
        let p = principal(&request);
        let req = request.into_inner();
        // 写入前查询缺失对象：只限某些路径的写入者也需要
        if !self
            .guard
            .check_any(&p, &req.repo, Action::Write)
            .await
            .map_err(crate::auth::to_status)?
        {
            authorize(&self.guard, &p, AuthRequest::repo(&req.repo, Action::Read)).await?;
        }
        check_repo(self.meta.as_ref(), &req.repo).await?;
        self.check_batch(req.ids.len())?;
        let ids = req.ids.iter().map(|b| parse_id(b)).collect::<Result<Vec<_>, _>>()?;
        let missing = self
            .meta
            .missing_objects(&req.repo, &ids)
            .await
            .map_err(status::from_store)?;
        Ok(Response::new(HasObjectsResponse {
            missing_ids: missing
                .iter()
                .map(|id| Bytes::copy_from_slice(&id.to_bytes()))
                .collect(),
        }))
    }

    async fn list_redacted_objects(
        &self,
        request: Request<ListRedactedObjectsRequest>,
    ) -> Result<Response<ListRedactedObjectsResponse>, Status> {
        let p = principal(&request);
        let req = request.into_inner();
        // 只列出对象 id：仓库中任意读权限即可（缓存层用调用者的令牌同步）
        authorize_any(&self.guard, &p, &req.repo, Action::Read).await?;
        check_repo(self.meta.as_ref(), &req.repo).await?;
        let page = match req.page_size {
            0 => REDACTIONS_PAGE,
            n => n.min(MAX_REDACTIONS_PAGE),
        } as usize;
        let mut rows = self
            .meta
            .list_redactions(&RedactionFilter {
                repo: Some(req.repo.clone()),
                after_seq: req.after_seq,
                limit: page + 1,
                ..RedactionFilter::default()
            })
            .await
            .map_err(status::from_store)?;
        let more = rows.len() > page;
        rows.truncate(page);
        Ok(Response::new(ListRedactedObjectsResponse {
            next_seq: rows.last().map_or(req.after_seq, |r| r.seq),
            more,
            objects: rows
                .into_iter()
                .map(|r| RedactedObject {
                    id: Bytes::copy_from_slice(&r.id.to_bytes()),
                    redaction_id: r.redaction_id,
                    active: r.active,
                    seq: r.seq,
                })
                .collect(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scion_proto::v1::ObjectWant;
    use scion_store::{IndexedObject, MemStore};
    use tokio_stream::StreamExt;
    use tonic::Code;
    use tonic_types::StatusExt;

    const REPO: &str = "r";

    async fn svc_with(limits: crate::config::Limits, blobs: &[&[u8]]) -> ObjectSvc {
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        for b in blobs {
            let id = ObjectId::of_blob(b);
            store.put(id, Bytes::copy_from_slice(b)).await.expect("put");
            store
                .index_objects(
                    REPO,
                    &[IndexedObject {
                        id,
                        size: b.len() as u64,
                    }],
                )
                .await
                .expect("index");
        }
        let cfg = ServerConfig {
            limits,
            ..ServerConfig::default()
        };
        ObjectSvc::new(Arc::new(cfg), store.clone(), store)
    }

    fn want(data: &[u8], offset: u64) -> ObjectWant {
        ObjectWant {
            id: Bytes::copy_from_slice(&ObjectId::of_blob(data).to_bytes()),
            offset,
        }
    }

    async fn collect(svc: &ObjectSvc, req: GetObjectsRequest) -> Result<Vec<GetObjectsResponse>, Status> {
        let stream = svc.get_objects(Request::new(req)).await?.into_inner();
        stream.collect::<Result<Vec<_>, _>>().await
    }

    fn small_chunks(n: u64) -> crate::config::Limits {
        crate::config::Limits {
            max_chunk_bytes: n,
            ..Default::default()
        }
    }

    #[test]
    fn chunk_object_splits_and_marks_last() {
        let id = ObjectId::of_blob(b"abcdefg");
        let parts = chunk_object(id, Bytes::from_static(b"abcdefg"), 0, 3);
        let data: Vec<_> = parts.iter().map(|p| p.data.as_ref()).collect();
        assert_eq!(data, [&b"abc"[..], b"def", b"g"]);
        assert_eq!(parts.iter().map(|p| p.offset).collect::<Vec<_>>(), [0, 3, 6]);
        assert_eq!(parts.iter().map(|p| p.last).collect::<Vec<_>>(), [false, false, true]);
        assert!(parts.iter().all(|p| p.total_size == 7));
    }

    #[test]
    fn chunk_object_exact_multiple() {
        let parts = chunk_object(ObjectId::of_blob(b"abcd"), Bytes::from_static(b"abcd"), 0, 2);
        assert_eq!(parts.len(), 2);
        assert!(parts[1].last);
    }

    #[test]
    fn chunk_object_empty_and_resume_at_end() {
        let empty = chunk_object(ObjectId::of_blob(b""), Bytes::new(), 0, 4);
        assert_eq!(empty.len(), 1);
        assert!(empty[0].last && empty[0].data.is_empty());
        let at_end = chunk_object(ObjectId::of_blob(b"ab"), Bytes::from_static(b"ab"), 2, 4);
        assert_eq!(at_end.len(), 1);
        assert_eq!((at_end[0].offset, at_end[0].last), (2, true));
    }

    #[test]
    fn chunk_object_resume_mid_object() {
        let parts = chunk_object(ObjectId::of_blob(b"abcdef"), Bytes::from_static(b"abcdef"), 4, 10);
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].data.as_ref(), b"ef");
        assert_eq!(parts[0].offset, 4);
    }

    #[test]
    fn negotiate_encoding_cases() {
        assert_eq!(negotiate_encoding(&[]).ok(), Some(Encoding::Identity));
        assert_eq!(
            negotiate_encoding(&[Encoding::Zstd as i32, Encoding::Identity as i32]).ok(),
            Some(Encoding::Identity)
        );
        assert_eq!(
            negotiate_encoding(&[Encoding::Zstd as i32]).map_err(|s| s.code()),
            Err(Code::FailedPrecondition)
        );
        assert_eq!(
            negotiate_encoding(&[99]).map_err(|s| s.code()),
            Err(Code::FailedPrecondition)
        );
    }

    #[tokio::test]
    async fn get_objects_returns_all_chunks_in_order() {
        let svc = svc_with(small_chunks(2), &[b"hello", b"xy"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"hello", 0), want(b"xy", 0)],
            accept_encodings: vec![],
        };
        let parts = collect(&svc, req).await.expect("ok");
        let joined: Vec<u8> = parts.iter().flat_map(|p| p.data.to_vec()).collect();
        assert_eq!(joined, b"helloxy");
        assert_eq!(parts.iter().filter(|p| p.last).count(), 2);
    }

    #[tokio::test]
    async fn get_objects_resume_from_offset() {
        let svc = svc_with(small_chunks(1 << 20), &[b"hello"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"hello", 3)],
            accept_encodings: vec![],
        };
        let parts = collect(&svc, req).await.expect("ok");
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].data.as_ref(), b"lo");
    }

    #[tokio::test]
    async fn get_objects_offset_beyond_size_out_of_range() {
        let svc = svc_with(small_chunks(1 << 20), &[b"hello"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"hello", 6)],
            accept_encodings: vec![],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::OutOfRange)
        );
    }

    #[tokio::test]
    async fn get_objects_missing_reports_all_missing_ids() {
        let svc = svc_with(Default::default(), &[b"have"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"have", 0), want(b"nope1", 0), want(b"nope2", 0)],
            accept_encodings: vec![],
        };
        let err = collect(&svc, req).await.expect_err("missing");
        assert_eq!(err.code(), Code::NotFound);
        assert!(err.message().starts_with("2 object(s)"));
    }

    #[tokio::test]
    async fn get_objects_unknown_repo_not_found() {
        let svc = svc_with(Default::default(), &[]).await;
        let req = GetObjectsRequest {
            repo: "other".into(),
            wants: vec![],
            accept_encodings: vec![],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::NotFound)
        );
    }

    #[tokio::test]
    async fn get_objects_batch_limit_enforced() {
        let limits = crate::config::Limits {
            max_batch_objects: 1,
            ..Default::default()
        };
        let svc = svc_with(limits, &[b"a", b"b"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"a", 0), want(b"b", 0)],
            accept_encodings: vec![],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::InvalidArgument)
        );
    }

    #[tokio::test]
    async fn get_objects_bad_id_invalid_argument() {
        let svc = svc_with(Default::default(), &[]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![ObjectWant {
                id: Bytes::from_static(b"short"),
                offset: 0,
            }],
            accept_encodings: vec![],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::InvalidArgument)
        );
    }

    #[tokio::test]
    async fn get_objects_unsupported_encoding_rejected() {
        let svc = svc_with(Default::default(), &[b"a"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"a", 0)],
            accept_encodings: vec![Encoding::Zstd as i32],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::FailedPrecondition)
        );
    }

    #[tokio::test]
    async fn get_objects_zero_chunk_limit_still_progresses() {
        let svc = svc_with(small_chunks(0), &[b"ab"]).await;
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"ab", 0)],
            accept_encodings: vec![],
        };
        assert_eq!(collect(&svc, req).await.expect("ok").len(), 2);
    }

    #[tokio::test]
    async fn get_objects_bytes_in_other_repo_not_visible() {
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        // 字节存在于全局存储，但本仓库没有登记：不可见
        store
            .put(ObjectId::of_blob(b"secret"), Bytes::from_static(b"secret"))
            .await
            .expect("put");
        let svc = ObjectSvc::new(Arc::new(ServerConfig::default()), store.clone(), store);
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"secret", 0)],
            accept_encodings: vec![],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::NotFound)
        );
    }

    #[tokio::test]
    async fn get_objects_indexed_but_missing_bytes_is_internal() {
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        let id = ObjectId::of_blob(b"lost");
        store
            .index_objects(REPO, &[IndexedObject { id, size: 4 }])
            .await
            .expect("index");
        let svc = ObjectSvc::new(Arc::new(ServerConfig::default()), store.clone(), store);
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(b"lost", 0)],
            accept_encodings: vec![],
        };
        assert_eq!(
            collect(&svc, req).await.map_err(|s| s.code()).err(),
            Some(Code::Internal)
        );
    }

    fn redaction(id: ObjectId, rid: &str, active: bool) -> scion_store::Redaction {
        scion_store::Redaction {
            repo: REPO.into(),
            id,
            redaction_id: rid.into(),
            reason: "leak".into(),
            created_by: "root".into(),
            created_at_ms: 1,
            active,
            purge_after_ms: None,
            purged_at_ms: None,
            seq: 0,
        }
    }

    #[tokio::test]
    async fn get_objects_refuses_redacted_blobs() {
        let svc = svc_with(Default::default(), &[b"public", b"secret"]).await;
        let secret = ObjectId::of_blob(b"secret");
        svc.meta
            .put_redactions(&[redaction(secret, "rd1", true)])
            .await
            .expect("redact");
        let req = |wants| GetObjectsRequest {
            repo: REPO.into(),
            wants,
            accept_encodings: vec![],
        };
        let err = collect(&svc, req(vec![want(b"public", 0), want(b"secret", 0)]))
            .await
            .expect_err("redacted");
        assert_eq!(err.code(), Code::NotFound);
        let info = err.get_error_details().error_info().cloned().expect("info");
        assert_eq!(info.reason, "REDACTED");
        assert_eq!(info.metadata["ids"], secret.to_string());
        assert_eq!(info.metadata["redaction_ids"], "rd1");
        assert_eq!(collect(&svc, req(vec![want(b"public", 0)])).await.expect("ok").len(), 1);
        // 撤销后恢复读取
        svc.meta
            .put_redactions(&[redaction(secret, "rd1", false)])
            .await
            .expect("unredact");
        assert_eq!(collect(&svc, req(vec![want(b"secret", 0)])).await.expect("ok").len(), 1);
    }

    #[tokio::test]
    async fn list_redacted_objects_pages_by_seq() {
        let svc = svc_with(Default::default(), &[b"a", b"b", b"c"]).await;
        let ids: Vec<ObjectId> = [b"a", b"b", b"c"].iter().map(|d| ObjectId::of_blob(*d)).collect();
        svc.meta
            .put_redactions(&ids.iter().map(|id| redaction(*id, "rd1", true)).collect::<Vec<_>>())
            .await
            .expect("redact");
        let list = |after_seq, page_size| {
            svc.list_redacted_objects(Request::new(ListRedactedObjectsRequest {
                repo: REPO.into(),
                after_seq,
                page_size,
            }))
        };
        let first = list(0, 2).await.expect("page").into_inner();
        assert_eq!(first.objects.len(), 2);
        assert!(first.more);
        assert_eq!(first.next_seq, first.objects[1].seq);
        assert!(first.objects.iter().all(|o| o.active && o.redaction_id == "rd1"));
        let rest = list(first.next_seq, 0).await.expect("rest").into_inner();
        assert_eq!(rest.objects.len(), 1);
        assert!(!rest.more);
        assert_eq!(rest.objects[0].id.as_ref(), ids[2].to_bytes().as_slice());
        // 没有新变化：next_seq 保持不变
        let none = list(rest.next_seq, 0).await.expect("none").into_inner();
        assert!(none.objects.is_empty() && !none.more);
        assert_eq!(none.next_seq, rest.next_seq);
        // 撤销也是一次变化
        svc.meta
            .put_redactions(&[redaction(ids[0], "rd1", false)])
            .await
            .expect("unredact");
        let undo = list(rest.next_seq, 0).await.expect("undo").into_inner();
        assert_eq!(undo.objects.len(), 1);
        assert!(!undo.objects[0].active);
        let err = svc
            .list_redacted_objects(Request::new(ListRedactedObjectsRequest {
                repo: "nope".into(),
                after_seq: 0,
                page_size: 0,
            }))
            .await
            .expect_err("no repo");
        assert_eq!(err.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn has_objects_returns_missing_in_order() {
        let svc = svc_with(Default::default(), &[b"have"]).await;
        let ids = [b"z".as_slice(), b"have", b"a"]
            .iter()
            .map(|d| Bytes::copy_from_slice(&ObjectId::of_blob(d).to_bytes()))
            .collect::<Vec<_>>();
        let resp = svc
            .has_objects(Request::new(HasObjectsRequest {
                repo: REPO.into(),
                ids: ids.clone(),
            }))
            .await
            .expect("ok")
            .into_inner();
        assert_eq!(resp.missing_ids, vec![ids[0].clone(), ids[2].clone()]);
    }

    #[tokio::test]
    async fn has_objects_errors() {
        let limits = crate::config::Limits {
            max_batch_objects: 1,
            ..Default::default()
        };
        let svc = svc_with(limits, &[]).await;
        let two = vec![Bytes::from_static(&[0; 34]), Bytes::from_static(&[0; 34])];
        let code = |r: Result<Response<HasObjectsResponse>, Status>| r.map(|_| ()).map_err(|s| s.code());
        assert_eq!(
            code(
                svc.has_objects(Request::new(HasObjectsRequest {
                    repo: REPO.into(),
                    ids: two
                }))
                .await
            ),
            Err(Code::InvalidArgument)
        );
        assert_eq!(
            code(
                svc.has_objects(Request::new(HasObjectsRequest {
                    repo: "x".into(),
                    ids: vec![]
                }))
                .await
            ),
            Err(Code::NotFound)
        );
        assert_eq!(
            code(
                svc.has_objects(Request::new(HasObjectsRequest {
                    repo: REPO.into(),
                    ids: vec![Bytes::from_static(b"bad")]
                }))
                .await
            ),
            Err(Code::InvalidArgument)
        );
    }

    struct ProbeBlobs {
        inner: Arc<MemStore>,
        gets: Arc<std::sync::atomic::AtomicUsize>,
        in_flight: Arc<std::sync::atomic::AtomicUsize>,
        max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
        prefetched: Arc<std::sync::Mutex<Vec<Vec<ObjectId>>>>,
        delay: std::time::Duration,
        gate: Option<(Arc<std::sync::atomic::AtomicBool>, Arc<tokio::sync::Notify>)>,
    }

    impl ProbeBlobs {
        fn new(inner: Arc<MemStore>) -> Self {
            Self {
                inner,
                gets: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                max_in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                prefetched: Arc::new(std::sync::Mutex::new(Vec::new())),
                delay: std::time::Duration::ZERO,
                gate: None,
            }
        }
    }

    #[tonic::async_trait]
    impl BlobStore for ProbeBlobs {
        async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }

        async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
            use std::sync::atomic::Ordering;
            self.gets.fetch_add(1, Ordering::SeqCst);
            if let Some((open, notify)) = &self.gate {
                while !open.load(Ordering::SeqCst) {
                    let notified = notify.notified();
                    if open.load(Ordering::SeqCst) {
                        break;
                    }
                    notified.await;
                }
            }
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(cur, Ordering::SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let res = self.inner.get(id).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            res
        }

        async fn prefetch(&self, ids: &[ObjectId]) -> scion_store::Result<()> {
            self.prefetched.lock().expect("lock").push(ids.to_vec());
            Ok(())
        }

        async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    #[tokio::test]
    async fn get_objects_returns_stream_headers_before_reading_blobs() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        let blobs_data: Vec<Vec<u8>> = (0..4u8).map(|i| vec![b'a' + i; 16]).collect();
        for b in &blobs_data {
            let id = ObjectId::of_blob(b);
            store.put(id, Bytes::copy_from_slice(b)).await.expect("put");
            store
                .index_objects(
                    REPO,
                    &[IndexedObject {
                        id,
                        size: b.len() as u64,
                    }],
                )
                .await
                .expect("index");
        }
        let open = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(tokio::sync::Notify::new());
        let mut probe = ProbeBlobs::new(store.clone());
        probe.gate = Some((open.clone(), notify.clone()));
        let gets = probe.gets.clone();
        let svc = ObjectSvc::new(Arc::new(ServerConfig::default()), store, Arc::new(probe));
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: blobs_data.iter().map(|b| want(b, 0)).collect(),
            accept_encodings: vec![],
        };
        let resp = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            svc.get_objects(Request::new(req)),
        )
        .await
        .expect("headers must return before blob reads finish")
        .expect("ok");
        assert_eq!(gets.load(Ordering::SeqCst), 0, "no blob read before headers");
        open.store(true, Ordering::SeqCst);
        notify.notify_waiters();
        let parts: Vec<GetObjectsResponse> = resp.into_inner().collect::<Result<Vec<_>, _>>().await.expect("stream");
        let joined: Vec<u8> = parts.iter().flat_map(|p| p.data.to_vec()).collect();
        let expected: Vec<u8> = blobs_data.into_iter().flatten().collect();
        assert_eq!(joined, expected);
    }

    #[tokio::test]
    async fn get_objects_prefetches_and_fetches_blobs_concurrently_in_order() {
        use std::sync::atomic::Ordering;
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        let blobs_data: Vec<Vec<u8>> = (0..16u8).map(|i| vec![i; 32]).collect();
        let mut expected_ids = Vec::new();
        for b in &blobs_data {
            let id = ObjectId::of_blob(b);
            expected_ids.push(id);
            store.put(id, Bytes::copy_from_slice(b)).await.expect("put");
            store
                .index_objects(
                    REPO,
                    &[IndexedObject {
                        id,
                        size: b.len() as u64,
                    }],
                )
                .await
                .expect("index");
        }
        let mut probe = ProbeBlobs::new(store.clone());
        probe.delay = std::time::Duration::from_millis(20);
        let max_in_flight = probe.max_in_flight.clone();
        let prefetched = probe.prefetched.clone();
        let svc = ObjectSvc::new(Arc::new(ServerConfig::default()), store, Arc::new(probe));
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: blobs_data.iter().map(|b| want(b, 0)).collect(),
            accept_encodings: vec![],
        };
        let parts = collect(&svc, req).await.expect("ok");
        assert_eq!(parts.len(), blobs_data.len());
        for (part, expected) in parts.iter().zip(&blobs_data) {
            assert_eq!(part.data.as_ref(), expected.as_slice());
        }
        let calls = prefetched.lock().expect("lock").clone();
        assert_eq!(calls.len(), 1, "prefetch called once for the batch");
        assert_eq!(calls[0], expected_ids);
        assert!(
            max_in_flight.load(Ordering::SeqCst) >= 4,
            "expected concurrent blob reads, got max_in_flight={}",
            max_in_flight.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn get_objects_validates_offset_before_reading_blobs() {
        use std::sync::atomic::Ordering;
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        for b in [b"hello".as_slice(), b"secret".as_slice()] {
            let id = ObjectId::of_blob(b);
            store.put(id, Bytes::copy_from_slice(b)).await.expect("put");
            store
                .index_objects(
                    REPO,
                    &[IndexedObject {
                        id,
                        size: b.len() as u64,
                    }],
                )
                .await
                .expect("index");
        }
        let secret = ObjectId::of_blob(b"secret");
        store
            .put_redactions(&[redaction(secret, "rd1", true)])
            .await
            .expect("redact");
        let probe = ProbeBlobs::new(store.clone());
        let gets = probe.gets.clone();
        let svc = ObjectSvc::new(Arc::new(ServerConfig::default()), store, Arc::new(probe));

        let err = svc
            .get_objects(Request::new(GetObjectsRequest {
                repo: REPO.into(),
                wants: vec![want(b"hello", 6)],
                accept_encodings: vec![],
            }))
            .await
            .err()
            .expect("out of range");
        assert_eq!(err.code(), Code::OutOfRange);
        assert_eq!(
            gets.load(Ordering::SeqCst),
            0,
            "offset checked from index without reading blob"
        );

        let err = svc
            .get_objects(Request::new(GetObjectsRequest {
                repo: REPO.into(),
                wants: vec![want(b"secret", 999)],
                accept_encodings: vec![],
            }))
            .await
            .err()
            .expect("redacted");
        assert_eq!(err.code(), Code::NotFound);
        let info = err.get_error_details().error_info().cloned().expect("info");
        assert_eq!(info.reason, "REDACTED");
        assert_eq!(gets.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn get_objects_stops_stream_after_first_missing_blob_error() {
        let store = Arc::new(MemStore::new());
        store.create_repo(REPO).await.expect("repo");
        let a = b"first";
        let lost = b"lost";
        let c = b"third";
        for b in [a.as_slice(), c.as_slice()] {
            store
                .put(ObjectId::of_blob(b), Bytes::copy_from_slice(b))
                .await
                .expect("put");
        }
        for b in [a.as_slice(), lost.as_slice(), c.as_slice()] {
            store
                .index_objects(
                    REPO,
                    &[IndexedObject {
                        id: ObjectId::of_blob(b),
                        size: b.len() as u64,
                    }],
                )
                .await
                .expect("index");
        }
        let svc = ObjectSvc::new(Arc::new(ServerConfig::default()), store.clone(), store);
        let req = GetObjectsRequest {
            repo: REPO.into(),
            wants: vec![want(a, 0), want(lost, 0), want(c, 0)],
            accept_encodings: vec![],
        };
        let mut stream = svc.get_objects(Request::new(req)).await.expect("stream").into_inner();
        let mut items = Vec::new();
        while let Some(item) = stream.next().await {
            items.push(item);
        }
        assert_eq!(items.len(), 2, "must stop after error, not send third object");
        assert_eq!(items[0].as_ref().expect("first").data.as_ref(), a);
        assert_eq!(items[1].as_ref().expect_err("second").code(), Code::Internal);
    }
}
