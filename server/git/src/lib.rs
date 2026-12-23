//! The git gateway: git's smart HTTP protocol on Scion repositories ([design](../../../docs/design/git-gateway.md)).
//!
//! [`Gateway::serve`] answers `GET /<repo>/info/refs?service=…` and `POST /<repo>/git-upload-pack`
//! (protocol v0 and v2) and, with a [`receive::PushBackend`], `POST /<repo>/git-receive-pack`.

pub mod delta;
pub mod objects;
pub mod pack;
pub mod pkt;
pub mod receive;
pub mod unpack;
pub mod upload;

use std::convert::Infallible;
use std::sync::Arc;

use base64::Engine;
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, Method, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited, StreamBody, combinators::BoxBody};
use scion_auth::{Action, AuthError, Guard, Principal, Request as AuthRequest};
use scion_object::ObjectId;
use scion_store::{BlobStore, MetaStore};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::upload::{Advertised, FetchRequest, Out};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Query(#[from] scion_query::QueryError),
    #[error(transparent)]
    Store(#[from] scion_store::Error),
    /// The repository holds something git cannot be given (design §7).
    #[error("{0}")]
    Unservable(String),
    /// A feature of the protocol this gateway does not offer yet.
    #[error("{0}")]
    Unsupported(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("{0}")]
    Internal(String),
}

impl From<pkt::PktError> for Error {
    fn from(e: pkt::PktError) -> Self {
        Error::Protocol(e.0)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// The response body: whole for advertisements and errors, streamed for packs.
pub type Body = BoxBody<Bytes, Infallible>;

/// The largest fetch request accepted: wants and haves, after gzip.
const MAX_REQUEST: usize = 16 << 20;
/// The largest push accepted: the commands and the pack, spooled to a temporary file.
const MAX_PUSH: usize = 16 << 30;
/// How long an upload-pack response may stay silent before emitting an empty side-band-2 keepalive
/// packet (`0005\x02`), matching git's default `uploadpack.keepAlive` (5 s) so HTTP/2 proxies and
/// gateways do not reset the stream with `INTERNAL_ERROR` during slow planning or pack streaming.
const UPLOAD_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(5);

/// The endpoints of the smart HTTP protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    InfoRefs,
    UploadPack,
    ReceivePack,
}

/// The repository and endpoint of a git request, or `None` for any other request (gRPC among
/// them, whose paths are `/package.Service/Method`). A `.git` suffix on the repository is dropped.
pub fn route(method: &Method, path: &str, headers: &HeaderMap) -> Option<(String, Endpoint)> {
    let grpc = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/grpc"));
    if grpc {
        return None;
    }
    let (repo, endpoint) = if *method == Method::GET {
        (path.strip_suffix("/info/refs")?, Endpoint::InfoRefs)
    } else if *method == Method::POST {
        if let Some(r) = path.strip_suffix("/git-upload-pack") {
            (r, Endpoint::UploadPack)
        } else {
            (path.strip_suffix("/git-receive-pack")?, Endpoint::ReceivePack)
        }
    } else {
        return None;
    };
    let repo = repo.strip_prefix('/')?;
    let repo = repo.strip_suffix(".git").unwrap_or(repo);
    (!repo.is_empty()).then(|| (repo.to_string(), endpoint))
}

/// Serves git's smart HTTP protocol from Scion's storage.
pub struct Gateway {
    meta: Arc<dyn MetaStore>,
    blobs: Arc<dyn BlobStore>,
    guard: Arc<Guard>,
    agent: String,
    /// Where pushes go, and the largest file a push may hold; without it pushes are refused.
    push: Option<(Arc<dyn receive::PushBackend>, u64)>,
}

// Deliberately no Debug: the credential must never enter request logs or Principal.
struct PushIdentity<'a> {
    principal: &'a Principal,
    credential: Option<&'a str>,
}

impl Gateway {
    pub fn new(meta: Arc<dyn MetaStore>, blobs: Arc<dyn BlobStore>, guard: Arc<Guard>, version: &str) -> Self {
        Self {
            meta,
            blobs,
            guard,
            agent: format!("scion/{version}"),
            push: None,
        }
    }

    /// Accepts pushes, written through `backend`, with files up to `max_file` bytes.
    pub fn with_push(mut self, backend: Arc<dyn receive::PushBackend>, max_file: u64) -> Self {
        self.push = Some((backend, max_file));
        self
    }

    /// Answers one git request (one that [`route`] recognized).
    pub async fn serve<B>(&self, req: http::Request<B>, repo: String, endpoint: Endpoint) -> Response<Body>
    where
        B: http_body::Body<Data = Bytes> + Send,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = req.into_parts();
        let service = match endpoint {
            Endpoint::InfoRefs => parts
                .uri
                .query()
                .unwrap_or_default()
                .split('&')
                .find_map(|kv| kv.strip_prefix("service=")),
            Endpoint::UploadPack => Some("git-upload-pack"),
            Endpoint::ReceivePack => Some("git-receive-pack"),
        };
        let push = match service {
            Some("git-upload-pack") => false,
            Some("git-receive-pack") if self.push.is_some() => true,
            Some("git-receive-pack") => {
                return text(
                    StatusCode::FORBIDDEN,
                    "this server does not accept git pushes; push with scn",
                );
            }
            _ => return text(StatusCode::FORBIDDEN, "only git's smart HTTP protocol is supported"),
        };
        let action = if push { Action::Write } else { Action::Read };
        let principal = match self.check(&parts.headers, &repo, action).await {
            Ok(p) => p,
            Err(r) => return *r,
        };
        let default = match self.meta.get_repo(&repo).await {
            Ok(Some(info)) if info.deleted_at_ms.is_none() => info.default_branch,
            Ok(_) => return text(StatusCode::NOT_FOUND, &format!("repository {repo} not found")),
            Err(e) => return failed(&e.into()),
        };
        let v2 = parts
            .headers
            .get("git-protocol")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split(':').any(|p| p == "version=2"));
        tracing::debug!(%repo, subject = %principal.subject, ?endpoint, v2, "git request");
        if endpoint == Endpoint::InfoRefs {
            return if push {
                self.receive_refs(&repo, &default).await
            } else {
                self.info_refs(&repo, &default, v2).await
            };
        }
        if push {
            let stats = Arc::new(scion_store::PushStats::default());
            let response = scion_store::push_scope(stats.clone(), async {
                let spooled = scion_store::timed("spool", spool_body(&parts.headers, body, MAX_PUSH)).await;
                let file = match spooled {
                    Ok(f) => f,
                    Err(r) => return *r,
                };
                let credential = credentials(&parts.headers);
                let identity = PushIdentity {
                    principal: &principal,
                    credential: credential.as_deref(),
                };
                self.receive_pack(&identity, &repo, &default, file).await
            })
            .await;
            tracing::info!(%repo, "push timing {}", stats.summary());
            return response;
        }
        let body = match read_body(&parts.headers, body, MAX_REQUEST).await {
            Ok(b) => b,
            Err(r) => return *r,
        };
        self.upload_pack(repo, default, v2, body).await
    }

    /// Authenticates the request and checks it may read (or write) the repository. Missing or bad
    /// credentials get a 401 that makes git ask for them.
    async fn check(
        &self,
        headers: &HeaderMap,
        repo: &str,
        action: Action,
    ) -> std::result::Result<Principal, Box<Response<Body>>> {
        let token = credentials(headers);
        let p = match self.guard.authenticate(token.as_deref()).await {
            Ok(p) => p,
            Err(e) => return Err(Box::new(auth_error(e, true))),
        };
        let checked = if action == Action::Read {
            self.guard.authorize(&p, &AuthRequest::repo(repo, action)).await
        } else {
            // Writing may be allowed on some paths only: each commit is checked when it is made
            self.guard.authorize_any(&p, repo, action).await
        };
        match checked {
            Ok(()) => Ok(p),
            Err(e) => Err(Box::new(auth_error(e, token.is_none()))),
        }
    }

    async fn advertised(&self, repo: &str, default: &str) -> Result<Advertised> {
        upload::advertised(self.meta.as_ref(), self.blobs.as_ref(), repo, default).await
    }

    async fn info_refs(&self, repo: &str, default: &str, v2: bool) -> Response<Body> {
        let mut out = BytesMut::new();
        if v2 {
            // As git http-backend: no service line before a v2 advertisement
            out = upload::advertise_v2(&self.agent);
        } else {
            let adv = match self.advertised(repo, default).await {
                Ok(a) => a,
                Err(e) => return failed(&e),
            };
            pkt::put_line(&mut out, "# service=git-upload-pack");
            out.extend_from_slice(pkt::FLUSH);
            out.extend_from_slice(&upload::advertise_v0(&adv, &self.agent));
        }
        git_response("application/x-git-upload-pack-advertisement", full(out.freeze()))
    }

    async fn receive_refs(&self, repo: &str, default: &str) -> Response<Body> {
        let adv = match self.advertised(repo, default).await {
            Ok(a) => a,
            Err(e) => return failed(&e),
        };
        let mut out = BytesMut::new();
        pkt::put_line(&mut out, "# service=git-receive-pack");
        out.extend_from_slice(pkt::FLUSH);
        out.extend_from_slice(&receive::advertise(&adv, &self.agent));
        git_response("application/x-git-receive-pack-advertisement", full(out.freeze()))
    }

    /// A push: unpacks, turns the new commits into Scion commits, updates each ref and reports.
    async fn receive_pack(
        &self,
        identity: &PushIdentity<'_>,
        repo: &str,
        default: &str,
        body: std::fs::File,
    ) -> Response<Body> {
        const RESULT: &str = "application/x-git-receive-pack-result";
        let Some((backend, max_file)) = &self.push else {
            return text(StatusCode::FORBIDDEN, "this server does not accept git pushes");
        };
        // Reading the pack is blocking work: files and inflating
        let max_file = *max_file;
        let parsed = scion_store::timed(
            "unpack",
            tokio::task::spawn_blocking(move || {
                use std::io::BufRead;
                let mut r = std::io::BufReader::with_capacity(1 << 16, body);
                let req = receive::parse_request(&mut r)?;
                let empty = r.fill_buf().map(|b| b.is_empty()).unwrap_or(true);
                let unpacked = if empty && req.commands.iter().all(|c| c.new == receive::ZERO) {
                    Ok(unpack::Unpacked::default())
                } else {
                    unpack::unpack(r, max_file)
                };
                Ok::<_, Error>((req, unpacked))
            }),
        )
        .await;
        let (req, unpacked) = match parsed {
            Ok(Ok(p)) => p,
            Ok(Err(e)) => return git_response(RESULT, full(err_pkt(&e))),
            Err(e) => return failed(&Error::Internal(format!("reading the push: {e}"))),
        };
        let (unpack_status, results) = match &unpacked {
            Ok(pack) => {
                let mut conv = receive::Converter::new(self.meta.as_ref(), self.blobs.as_ref(), repo, pack);
                let mut results = Vec::with_capacity(req.commands.len());
                for c in &req.commands {
                    let r = self.apply(identity, repo, backend.as_ref(), &mut conv, c).await;
                    if let Err(e) = &r {
                        tracing::info!(%repo, git_ref = %c.git_ref, error = %e, "git push refused");
                    }
                    results.push((c.git_ref.clone(), r));
                }
                (Ok(()), results)
            }
            Err(e) => (
                Err(e.to_string()),
                req.commands
                    .iter()
                    .map(|c| (c.git_ref.clone(), Err("unpacker error".to_string())))
                    .collect(),
            ),
        };
        tracing::info!(%repo, subject = %identity.principal.subject, default, commands = results.len(), "git push");
        let report = receive::report(unpack_status, &results);
        let body = if req.side_band {
            let mut out = BytesMut::new();
            for chunk in report.chunks(pkt::MAX_BAND_DATA) {
                out.extend_from_slice(&pkt::band(1, chunk));
            }
            out.extend_from_slice(pkt::FLUSH);
            out.freeze()
        } else {
            report.freeze()
        };
        git_response(RESULT, full(body))
    }

    /// One ref command: checks the old value, converts the new commits, updates the ref.
    async fn apply(
        &self,
        identity: &PushIdentity<'_>,
        repo: &str,
        backend: &dyn receive::PushBackend,
        conv: &mut receive::Converter<'_>,
        c: &receive::Command,
    ) -> std::result::Result<(), String> {
        let name = receive::scion_ref_name(&c.git_ref)?;
        let current = self.meta.get_ref(repo, &name).await.map_err(|e| e.to_string())?;
        let current_sha = match &current {
            Some(state) => {
                let mut objects = objects::Objects::new(self.meta.as_ref(), self.blobs.as_ref(), repo);
                // An annotated tag is known to git by its tag object
                let refs = [(name.clone(), *state)];
                match upload::annotated_tags(&mut objects, &refs)
                    .await
                    .map_err(|e| e.to_string())?
                    .remove(&name)
                {
                    Some(t) => t.sha,
                    None => objects.commit_sha(state.target).await.map_err(|e| e.to_string())?,
                }
            }
            None => receive::ZERO,
        };
        if c.old != current_sha {
            return Err("fetch first".into());
        }
        if c.new == receive::ZERO {
            let state = current.ok_or("no such ref")?;
            return backend
                .update(
                    identity.principal,
                    identity.credential,
                    repo,
                    receive::RefUpdate::Delete {
                        name,
                        version: state.version,
                    },
                )
                .await;
        }
        let (tip, annotation) = match conv.pushed_tag(&c.new).map_err(|e| e.to_string())? {
            Some(_) if !name.starts_with(upload::TAG_PREFIX) => {
                return Err("an annotated tag can only be pushed to refs/tags/".into());
            }
            Some((commit, raw)) => (commit, Some(raw)),
            None => (c.new, None),
        };
        let allow_tip_gitlinks = name.starts_with(upload::TAG_PREFIX);
        let (new, ff_in_memory) = conv
            .convert_for_ref_with_base(
                identity.principal,
                backend,
                tip,
                allow_tip_gitlinks,
                current.map(|s| s.target),
            )
            .await
            .map_err(|e| e.to_string())?;
        let update = match current {
            None => receive::RefUpdate::Create { name, new, annotation },
            Some(state) => {
                let ff = if ff_in_memory {
                    true
                } else {
                    scion_query::is_ancestor(self.meta.as_ref(), repo, state.target, new)
                        .await
                        .map_err(|e| e.to_string())?
                };
                if ff {
                    receive::RefUpdate::Land { name, new }
                } else {
                    receive::RefUpdate::Move {
                        name,
                        new,
                        version: state.version,
                    }
                }
            }
        };
        scion_store::timed(
            "ref_update",
            backend.update(identity.principal, identity.credential, repo, update),
        )
        .await
    }

    async fn upload_pack(&self, repo: String, default: String, v2: bool, body: Bytes) -> Response<Body> {
        const RESULT: &str = "application/x-git-upload-pack-result";
        if v2 {
            let req = match upload::parse_v2(&body) {
                Ok(r) => r,
                Err(e) => return git_response(RESULT, full(err_pkt(&e))),
            };
            match req.command.as_str() {
                "ls-refs" => match self.advertised(&repo, &default).await {
                    Ok(adv) => git_response(RESULT, full(upload::ls_refs(&adv, &req.args).freeze())),
                    Err(e) => git_response(RESULT, full(err_pkt(&e))),
                },
                "fetch" => match upload::parse_fetch_v2(&req.args) {
                    Ok(f) => git_response(RESULT, self.fetch(repo, f, true)),
                    Err(e) => git_response(RESULT, full(err_pkt(&e))),
                },
                other => git_response(
                    RESULT,
                    full(err_pkt(&Error::Unsupported(format!("unknown command {other:?}")))),
                ),
            }
        } else {
            match upload::parse_fetch_v0(&body) {
                Ok(f) => git_response(RESULT, self.fetch(repo, f, false)),
                Err(e) => git_response(RESULT, full(err_pkt(&e))),
            }
        }
    }

    /// Negotiates and, once ready, streams the pack.
    fn fetch(&self, repo: String, req: FetchRequest, v2: bool) -> Body {
        let (tx, rx) = mpsc::channel::<Bytes>(16);
        let meta = self.meta.clone();
        let blobs = self.blobs.clone();
        tokio::spawn(async move {
            let stats = Arc::new(scion_store::PushStats::default());
            scion_store::push_scope(stats.clone(), async {
                fetch(meta.as_ref(), blobs.as_ref(), &repo, &req, v2, &tx).await;
            })
            .await;
            tracing::info!(%repo, "upload timing {}", stats.summary());
        });
        let stream = ReceiverStream::new(rx).map(|b| Ok::<_, Infallible>(http_body::Frame::data(b)));
        BoxBody::new(StreamBody::new(stream))
    }
}

/// Answers a fetch request into `tx`. An error before the pack starts goes to the client as an
/// `ERR` packet, in place of the acknowledgments, so that git prints just that; once the pack (or
/// a side-band keepalive while planning) has started, errors go on side band 3 (without side bands
/// the pack just ends). The plan and the commits are built before answering for fast fetches, while
/// slow fetches flush the section header and emit empty side-band-2 keepalives (`0005\x02`) so
/// intermediate HTTP/2 proxies do not reset idle streams.
async fn fetch(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    req: &FetchRequest,
    v2: bool,
    tx: &mpsc::Sender<Bytes>,
) {
    if req.wants.is_empty() {
        return;
    }
    let opts = upload::PackOptions {
        thin: req.thin_pack,
        ofs: req.ofs_delta,
    };
    let (head, sel) = match negotiate(meta, blobs, repo, req, v2).await {
        Ok((head, None)) => {
            let _ = tx.send(head.freeze()).await;
            return;
        }
        Ok((head, Some(sel))) => (head.freeze(), sel),
        Err(e) => {
            tracing::warn!(%repo, error = %e, "git fetch failed");
            let _ = tx.send(err_pkt(&e)).await;
            return;
        }
    };
    let mut head = Some(head);
    let mut last_sent = tokio::time::Instant::now();
    let mut tick = if req.side_band {
        let mut t = tokio::time::interval(UPLOAD_KEEPALIVE);
        t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Skip the immediate t=0 tick so fast errors still go out as top-level `ERR` packets.
        t.tick().await;
        Some(t)
    } else {
        None
    };
    let start_res = {
        let fut = start_pack(meta, blobs, repo, &sel, opts);
        tokio::pin!(fut);
        if let Some(tick) = tick.as_mut() {
            loop {
                tokio::select! {
                    res = &mut fut => break Some(res),
                    _ = tx.closed() => break None,
                    _ = tick.tick() => {
                        if let Some(h) = head.take()
                            && tx.send(h).await.is_err()
                        {
                            break None;
                        }
                        if tx.send(pkt::band(2, b"")).await.is_err() {
                            break None;
                        }
                        last_sent = tokio::time::Instant::now();
                    }
                }
            }
        } else {
            tokio::select! {
                res = &mut fut => Some(res),
                _ = tx.closed() => None,
            }
        }
    };
    let Some(start_res) = start_res else {
        return;
    };
    let started = match start_res {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(%repo, error = %e, "git fetch failed");
            if head.is_some() {
                let _ = tx.send(err_pkt(&e)).await;
            } else {
                let out = Out::new(tx.clone(), req.side_band, !req.no_progress);
                out.error(&e.to_string()).await;
            }
            return;
        }
    };
    if let Some(h) = head.take() {
        if tx.send(h).await.is_err() {
            return;
        }
        last_sent = tokio::time::Instant::now();
        if let Some(tick) = tick.as_mut() {
            tick.reset();
        }
    }
    let out = Out::with_started(tx.clone(), req.side_band, !req.no_progress, last_sent);
    let write_res = if let Some(tick) = tick.as_mut() {
        let mut write_fut = std::pin::pin!(upload::write_pack(started, &out, opts));
        loop {
            tokio::select! {
                res = &mut write_fut => break res,
                _ = tx.closed() => return,
                _ = tick.tick() => {
                    if out.idle_for() >= UPLOAD_KEEPALIVE {
                        out.try_keepalive();
                    }
                }
            }
        }
    } else {
        tokio::select! {
            res = upload::write_pack(started, &out, opts) => res,
            _ = tx.closed() => return,
        }
    };
    match write_res {
        Ok(()) => out.flush().await,
        Err(e) => {
            tracing::warn!(%repo, error = %e, "git fetch failed");
            out.error(&e.to_string()).await;
        }
    }
}

/// What the pack is to hold: the wanted and common commits, and the shallow boundary.
struct Selection {
    wants: upload::Wants,
    haves: Vec<ObjectId>,
    cut: std::collections::HashSet<ObjectId>,
    filter: upload::Filter,
}

/// The selection once ready to send the pack (`None` when the client should send more haves).
type Found = Option<Selection>;

/// The acknowledgments, and what the pack is to hold. Wants this repository does not have are
/// refused before anything else is sent.
async fn negotiate(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    req: &FetchRequest,
    v2: bool,
) -> Result<(BytesMut, Found)> {
    let mut wants = upload::resolve_wants(meta, blobs, repo, &req.wants).await?;
    let client_shallow = upload::common(meta, repo, &req.shallow).await?;
    let shallow = upload::shallow(meta, blobs, repo, &wants.commits, &client_shallow, req.deepen).await?;
    wants.commits.extend(shallow.more_wants.iter().copied());
    let mut shallow_lines = Vec::new();
    for s in &shallow.shallow {
        shallow_lines.push(format!("shallow {}", hex::encode(s)));
    }
    for s in &shallow.unshallow {
        shallow_lines.push(format!("unshallow {}", hex::encode(s)));
    }
    let common = upload::common(meta, repo, &req.haves).await?;
    let ready = req.done || upload::ready(req, common.len());
    let ids = common.iter().map(|(_, id)| *id).collect();
    let mut head = BytesMut::new();
    if v2 {
        if !req.done {
            pkt::put_line(&mut head, "acknowledgments");
            if common.is_empty() {
                pkt::put_line(&mut head, "NAK");
            }
            for (sha, _) in &common {
                pkt::put_line(&mut head, &format!("ACK {}", hex::encode(sha)));
            }
            if !ready {
                head.extend_from_slice(pkt::FLUSH);
                return Ok((head, None));
            }
            pkt::put_line(&mut head, "ready");
            head.extend_from_slice(pkt::DELIM);
        }
        if req.deepen.is_some() {
            pkt::put_line(&mut head, "shallow-info");
            for l in &shallow_lines {
                pkt::put_line(&mut head, l);
            }
            head.extend_from_slice(pkt::DELIM);
        }
        pkt::put_line(&mut head, "packfile");
        return Ok((
            head,
            Some(Selection {
                wants,
                haves: ids,
                cut: shallow.cut,
                filter: req.filter,
            }),
        ));
    }
    // v0: the shallow update comes first, in every response of a stateless exchange
    if req.deepen.is_some() {
        for l in &shallow_lines {
            pkt::put_line(&mut head, l);
        }
        head.extend_from_slice(pkt::FLUSH);
        if req.wants_only {
            return Ok((head, None));
        }
    }
    let last = common.last().map(|(s, _)| hex::encode(s));
    if req.multi_ack {
        for (sha, _) in &common {
            pkt::put_line(&mut head, &format!("ACK {} common", hex::encode(sha)));
        }
        if let Some(l) = last.as_ref().filter(|_| ready) {
            pkt::put_line(&mut head, &format!("ACK {l} ready"));
        }
    }
    if !(req.done || (req.no_done && ready && req.multi_ack)) {
        pkt::put_line(&mut head, "NAK");
        return Ok((head, None));
    }
    match &last {
        Some(l) => pkt::put_line(&mut head, &format!("ACK {l}")),
        None => pkt::put_line(&mut head, "NAK"),
    }
    Ok((
        head,
        Some(Selection {
            wants,
            haves: ids,
            cut: shallow.cut,
            filter: req.filter,
        }),
    ))
}

/// Plans the pack of a selection and builds its first commits.
async fn start_pack<'a>(
    meta: &'a dyn MetaStore,
    blobs: &'a dyn BlobStore,
    repo: &'a str,
    sel: &Selection,
    opts: upload::PackOptions,
) -> Result<upload::Started<'a>> {
    let plan = scion_store::timed(
        "plan",
        upload::plan_with_options(meta, blobs, repo, &sel.wants, &sel.haves, &sel.cut, sel.filter, opts),
    )
    .await?;
    scion_store::timed("redactions", upload::check_redactions(meta, repo, &plan.files)).await?;
    scion_store::timed("start", upload::start(meta, blobs, repo, plan, upload::COMMIT_BUFFER)).await
}

/// The token in `Authorization`: the password of Basic credentials, or a Bearer token.
fn credentials(headers: &HeaderMap) -> Option<String> {
    let v = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = v.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        return Some(rest.trim().to_string());
    }
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let raw = base64::engine::general_purpose::STANDARD.decode(rest.trim()).ok()?;
    let pair = String::from_utf8(raw).ok()?;
    let (_, password) = pair.split_once(':')?;
    (!password.is_empty()).then(|| password.to_string())
}

/// 401 asks git for credentials; 403 when the credentials it sent cannot read the repository.
fn auth_error(e: AuthError, anonymous: bool) -> Response<Body> {
    match e {
        AuthError::Missing | AuthError::Expired | AuthError::Invalid(_) => unauthorized(&e.to_string()),
        AuthError::Denied { .. } if anonymous => unauthorized("authentication required"),
        AuthError::Denied { .. } => text(StatusCode::FORBIDDEN, &e.to_string()),
        AuthError::Unavailable(_) => text(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
        AuthError::BadRequest(_) => text(StatusCode::BAD_REQUEST, &e.to_string()),
    }
}

fn unauthorized(msg: &str) -> Response<Body> {
    let mut r = text(StatusCode::UNAUTHORIZED, msg);
    r.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        http::HeaderValue::from_static("Basic realm=\"Scion\""),
    );
    r
}

/// The request body, gunzipped when git compressed it.
async fn read_body<B>(headers: &HeaderMap, body: B, limit: usize) -> std::result::Result<Bytes, Box<Response<Body>>>
where
    B: http_body::Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let raw = match Limited::new(body, limit).collect().await {
        Ok(c) => c.to_bytes(),
        Err(e) => {
            return Err(Box::new(text(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!("request body: {e}"),
            )));
        }
    };
    let gzip = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));
    if !gzip {
        return Ok(raw);
    }
    use std::io::Read;
    let mut out = Vec::new();
    let mut dec = flate2::read::GzDecoder::new(&raw[..]).take(limit as u64 + 1);
    if let Err(e) = dec.read_to_end(&mut out) {
        return Err(Box::new(text(
            StatusCode::BAD_REQUEST,
            &format!("gzip request body: {e}"),
        )));
    }
    if out.len() > limit {
        scion_obs::metrics().reject(scion_obs::reason::DECOMPRESSED_SIZE);
        return Err(Box::new(text(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")));
    }
    Ok(Bytes::from(out))
}

/// A writer that fails with `FileTooLarge` once more than `left` more bytes arrive.
struct Capped<W> {
    inner: W,
    left: usize,
}

impl<W: std::io::Write> std::io::Write for Capped<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > self.left {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        let n = self.inner.write(buf)?;
        self.left -= n;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn write_failed(e: &std::io::Error) -> Response<Body> {
    if e.kind() == std::io::ErrorKind::FileTooLarge {
        scion_obs::metrics().reject(scion_obs::reason::DECOMPRESSED_SIZE);
        return text(StatusCode::PAYLOAD_TOO_LARGE, "the push is too large");
    }
    text(StatusCode::BAD_REQUEST, &format!("request body: {e}"))
}

/// Writes a push's body to a temporary file, gunzipped when git compressed it, and returns
/// it rewound. More than `limit` bytes is refused.
async fn spool_body<B>(
    headers: &HeaderMap,
    body: B,
    limit: usize,
) -> std::result::Result<std::fs::File, Box<Response<Body>>>
where
    B: http_body::Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    use std::io::{Seek, Write};
    let io = |e: std::io::Error| Box::new(failed(&Error::Internal(format!("spooling the push: {e}"))));
    let file = tempfile::tempfile().map_err(io)?;
    let gzip = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));
    // The cap counts the bytes written to disk, so a small gzip body cannot inflate past `limit`.
    let sink = Capped {
        inner: file.try_clone().map_err(io)?,
        left: limit,
    };
    let mut out: Box<dyn Write + Send> = if gzip {
        Box::new(flate2::write::GzDecoder::new(sink))
    } else {
        Box::new(sink)
    };
    let mut body = std::pin::pin!(body);
    let mut total = 0usize;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| {
            let e: Box<dyn std::error::Error + Send + Sync> = e.into();
            Box::new(text(StatusCode::BAD_REQUEST, &format!("request body: {e}")))
        })?;
        let Ok(data) = frame.into_data() else { continue };
        total += data.len();
        if total > limit {
            return Err(Box::new(text(StatusCode::PAYLOAD_TOO_LARGE, "the push is too large")));
        }
        if let Err(e) = out.write_all(&data) {
            return Err(Box::new(write_failed(&e)));
        }
    }
    if let Err(e) = out.flush() {
        return Err(Box::new(write_failed(&e)));
    }
    drop(out);
    let mut file = file;
    file.rewind().map_err(io)?;
    Ok(file)
}

fn full(b: Bytes) -> Body {
    BoxBody::new(Full::new(b))
}

fn err_pkt(e: &Error) -> Bytes {
    let mut out = BytesMut::new();
    pkt::put_line(&mut out, &format!("ERR {e}"));
    out.freeze()
}

fn git_response(content_type: &'static str, body: Body) -> Response<Body> {
    let mut r = Response::new(body);
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, http::HeaderValue::from_static(content_type));
    h.insert(header::CACHE_CONTROL, http::HeaderValue::from_static("no-cache"));
    r
}

/// A plain-text error, which git prints as `remote: …`.
fn text(status: StatusCode, msg: &str) -> Response<Body> {
    let mut r = Response::new(full(Bytes::from(format!("{msg}\n"))));
    *r.status_mut() = status;
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    r
}

fn failed(e: &Error) -> Response<Body> {
    tracing::warn!(error = %e, "git request failed");
    text(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, v.parse().expect("value"));
        }
        h
    }

    fn gzip(data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        e.write_all(data).expect("write");
        e.finish().expect("finish")
    }

    fn decompressed_hits() -> u64 {
        scion_obs::metrics()
            .encode()
            .lines()
            .find_map(|l| l.strip_prefix("scion_rejected_requests_total{reason=\"decompressed_size\"} "))
            .map_or(0, |v| v.trim().parse().expect("counter"))
    }

    #[tokio::test]
    async fn spool_counts_inflated_bytes() {
        use std::io::Read;
        let limit = 64 << 10;
        let gz = headers(&[("content-encoding", "gzip")]);
        let bomb = Full::new(Bytes::from(gzip(&vec![0u8; 1 << 20])));
        let before = decompressed_hits();
        let r = spool_body(&gz, bomb, limit).await.expect_err("bomb refused");
        assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(decompressed_hits(), before + 1);

        let one_over = Full::new(Bytes::from(gzip(&vec![7u8; limit + 1])));
        let r = spool_body(&gz, one_over, limit).await.expect_err("one byte over");
        assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let edge = vec![7u8; limit];
        let mut f = spool_body(&gz, Full::new(Bytes::from(gzip(&edge))), limit)
            .await
            .expect("exact gzip");
        let mut got = Vec::new();
        f.read_to_end(&mut got).expect("read");
        assert_eq!(got, edge);
        let plain = HeaderMap::new();
        spool_body(&plain, Full::new(Bytes::from(edge)), limit)
            .await
            .expect("exact plain");
        assert_eq!(decompressed_hits(), before + 2);

        // The other inflate site shares the counter, so it is tested here: the counter is global.
        let bomb = Full::new(Bytes::from(gzip(&vec![0u8; limit + 1])));
        let r = read_body(&gz, bomb, limit).await.expect_err("bomb refused");
        assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(decompressed_hits(), before + 3);
        let at_limit = Full::new(Bytes::from(gzip(&vec![7u8; limit])));
        read_body(&gz, at_limit, limit).await.expect("exact gzip");
        assert_eq!(decompressed_hits(), before + 3);

        // A body shorter than a gzip header is not an error to the decoder, so use a longer one.
        let bad = Full::new(Bytes::from_static(b"this is not a gzip body"));
        let r = spool_body(&gz, bad, limit).await.expect_err("corrupt gzip");
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(decompressed_hits(), before + 3);
    }

    #[test]
    fn routes_git_requests_only() {
        let none = HeaderMap::new();
        assert_eq!(
            route(&Method::GET, "/agentlab/app/info/refs", &none),
            Some(("agentlab/app".into(), Endpoint::InfoRefs))
        );
        assert_eq!(
            route(&Method::POST, "/agentlab/app.git/git-upload-pack", &none),
            Some(("agentlab/app".into(), Endpoint::UploadPack))
        );
        assert_eq!(
            route(&Method::POST, "/mono/git-receive-pack", &none),
            Some(("mono".into(), Endpoint::ReceivePack))
        );
        let grpc = headers(&[("content-type", "application/grpc")]);
        assert_eq!(route(&Method::POST, "/x/git-upload-pack", &grpc), None);
        assert_eq!(route(&Method::POST, "/scion.v1.QueryService/Log", &none), None);
        assert_eq!(route(&Method::GET, "/info/refs", &none), None);
        assert_eq!(route(&Method::PUT, "/x/info/refs", &none), None);
        assert_eq!(route(&Method::GET, "/x/git-upload-pack", &none), None);
    }

    #[test]
    fn reads_credentials() {
        // "git:scn_pat_x" and ":scn_pat_x"
        let basic = headers(&[("authorization", "Basic Z2l0OnNjbl9wYXRfeA==")]);
        assert_eq!(credentials(&basic).as_deref(), Some("scn_pat_x"));
        let no_user = headers(&[("authorization", "basic OnNjbl9wYXRfeA==")]);
        assert_eq!(credentials(&no_user).as_deref(), Some("scn_pat_x"));
        let bearer = headers(&[("authorization", "Bearer abc")]);
        assert_eq!(credentials(&bearer).as_deref(), Some("abc"));
        // "git:" has no password; garbage and other schemes are no credentials
        for bad in ["Basic Z2l0Og==", "Basic !!!", "Digest x", "Basic"] {
            assert_eq!(credentials(&headers(&[("authorization", bad)])), None, "{bad}");
        }
    }

    #[test]
    fn auth_errors_ask_for_credentials() {
        let denied = || AuthError::Denied {
            repo: "r".into(),
            action: "read",
            reference: None,
            path: None,
        };
        let r = auth_error(denied(), true);
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert!(r.headers().contains_key(header::WWW_AUTHENTICATE));
        assert_eq!(auth_error(denied(), false).status(), StatusCode::FORBIDDEN);
        assert_eq!(auth_error(AuthError::Expired, false).status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            auth_error(AuthError::Unavailable("x".into()), false).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            auth_error(AuthError::BadRequest("x".into()), false).status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn reads_gzipped_bodies() {
        use std::io::Write;
        let mut z = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        z.write_all(b"0009done\n").expect("gzip");
        let gz = z.finish().expect("gzip");
        let h = headers(&[("content-encoding", "gzip")]);
        let body = read_body(&h, Full::new(Bytes::from(gz)), MAX_REQUEST)
            .await
            .expect("body");
        assert_eq!(&body[..], b"0009done\n");
        let plain = read_body(&HeaderMap::new(), Full::new(Bytes::from_static(b"x")), MAX_REQUEST).await;
        assert_eq!(plain.expect("body"), Bytes::from_static(b"x"));
        let bad = read_body(&h, Full::new(Bytes::from_static(b"not gzip")), MAX_REQUEST).await;
        assert_eq!(bad.expect_err("bad gzip").status(), StatusCode::BAD_REQUEST);
    }

    async fn gateway() -> Gateway {
        let s = Arc::new(scion_store::MemStore::new());
        s.create_repo("r").await.expect("repo");
        Gateway::new(s.clone(), s, Guard::disabled(), "0.0.0")
    }

    async fn call(g: &Gateway, method: Method, uri: &str, v2: bool, body: &'static [u8]) -> (StatusCode, Bytes) {
        let mut b = http::Request::builder().method(method).uri(uri);
        if v2 {
            b = b.header("git-protocol", "version=2");
        }
        let req = b.body(Full::new(Bytes::from_static(body))).expect("request");
        let (repo, endpoint) = route(req.method(), req.uri().path(), req.headers()).expect("git request");
        let resp = g.serve(req, repo, endpoint).await;
        let status = resp.status();
        (status, resp.into_body().collect().await.expect("body").to_bytes())
    }

    #[tokio::test]
    async fn answers_requests_it_cannot_serve() {
        let g = gateway().await;
        let (st, body) = call(&g, Method::GET, "/r/info/refs", false, b"").await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        assert!(String::from_utf8_lossy(&body).contains("smart HTTP"));
        let (st, _) = call(&g, Method::GET, "/r/info/refs?service=git-receive-pack", false, b"").await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        let (st, _) = call(
            &g,
            Method::GET,
            "/missing/info/refs?service=git-upload-pack",
            false,
            b"",
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        // An empty repository advertises no refs, with v0 and v2
        let (st, body) = call(&g, Method::GET, "/r/info/refs?service=git-upload-pack", false, b"").await;
        assert_eq!(st, StatusCode::OK);
        assert!(String::from_utf8_lossy(&body).contains("capabilities^{}"));
        let (_, body) = call(&g, Method::GET, "/r/info/refs?service=git-upload-pack", true, b"").await;
        assert!(body.starts_with(b"000eversion 2\n"), "{body:?}");
    }

    #[tokio::test]
    async fn reports_protocol_errors_as_err_packets() {
        let g = gateway().await;
        let cases: [(bool, &'static [u8], &str); 5] = [
            (true, b"0011command=nope\n0000", "unknown command"),
            (true, b"zzzz", "bad length"),
            (true, b"0011command=fetch00010014deepen-relative\n0000", "--deepen"),
            (false, b"0014deepen-relative\n0000", "--deepen"),
            (true, b"0014command=ls-refs\n0000", ""),
        ];
        for (v2, body, want) in cases {
            let (st, got) = call(&g, Method::POST, "/r/git-upload-pack", v2, body).await;
            assert_eq!(st, StatusCode::OK);
            let got = String::from_utf8_lossy(&got).into_owned();
            if want.is_empty() {
                assert_eq!(got, "0000");
            } else {
                assert!(got.contains("ERR ") && got.contains(want), "{want}: {got}");
            }
        }
        // No wants: nothing to send
        let (_, got) = call(&g, Method::POST, "/r/git-upload-pack", false, b"0000").await;
        assert!(got.is_empty());
        // A want this repository does not have
        let (_, got) = call(
            &g,
            Method::POST,
            "/r/git-upload-pack",
            false,
            b"0032want 0101010101010101010101010101010101010101\n00000009done\n",
        )
        .await;
        assert!(String::from_utf8_lossy(&got).contains("not our ref"), "{got:?}");
    }

    #[tokio::test]
    async fn reports_unservable_commits_before_the_pack() {
        use scion_object::{Changeset, Signature};
        let (g, stub) = pushing().await;
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 1_700_000_000_000,
            tz_offset_minutes: 0,
        };
        // An imported commit whose git SHA its fields do not rebuild, as a signed one without
        // its raw object
        let ext = [("git.sha1".to_string(), vec![0xee; 20])].into_iter().collect();
        let cs = Changeset::new(vec![], sig.clone(), sig, "signed\n", [4; 16], vec![], ext).expect("cs");
        let rec = stub.writer.create("r", &cs).await.expect("create");
        g.meta
            .cas_ref("r", "main", scion_store::RefExpect::Absent, rec.id)
            .await
            .expect("ref");
        let want = "want eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee side-band-64k";
        let mut v0 = BytesMut::new();
        pkt::put_line(&mut v0, want);
        v0.extend_from_slice(pkt::FLUSH);
        pkt::put_line(&mut v0, "done");
        let mut v2 = BytesMut::new();
        pkt::put_line(&mut v2, "command=fetch");
        v2.extend_from_slice(pkt::DELIM);
        pkt::put_line(&mut v2, "want eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
        pkt::put_line(&mut v2, "done");
        v2.extend_from_slice(pkt::FLUSH);
        for (v2, body) in [(false, v0), (true, v2)] {
            let body: &'static [u8] = Box::leak(body.to_vec().into_boxed_slice());
            let (_, got) = call(&g, Method::POST, "/r/git-upload-pack", v2, body).await;
            // Just the error, with no acknowledgments before it
            let got = String::from_utf8_lossy(&got).into_owned();
            assert!(got[4..].starts_with("ERR git commit eeee"), "{got}");
            assert!(
                got.contains("without its raw git object") && got.contains("scn 0.1.11"),
                "{got}"
            );
        }
        // A commit past the budget fails once the pack has started: on side band 3
        let sel = Selection {
            wants: upload::resolve_wants(g.meta.as_ref(), g.blobs.as_ref(), "r", &[[0xee; 20]])
                .await
                .expect("wants"),
            haves: vec![],
            cut: Default::default(),
            filter: upload::Filter::None,
        };
        let plan = upload::plan(
            g.meta.as_ref(),
            g.blobs.as_ref(),
            "r",
            &sel.wants,
            &[],
            &sel.cut,
            sel.filter,
        )
        .await
        .expect("plan");
        let started = upload::start(g.meta.as_ref(), g.blobs.as_ref(), "r", plan, 0)
            .await
            .expect("start");
        let (tx, mut rx) = mpsc::channel(16);
        let out = Out::new(tx, true, false);
        let e = upload::write_pack(started, &out, upload::PackOptions::default())
            .await
            .expect_err("unservable");
        assert!(e.to_string().contains("without its raw git object"));
        drop(out);
        let mut sent = Vec::new();
        while let Some(b) = rx.recv().await {
            sent.extend_from_slice(&b);
        }
        // Only the pack header went out
        assert_eq!(&sent[4..9], b"\x01PACK", "{sent:?}");
    }

    /// A blob store that takes a moment per read and notes peak concurrency and total reads.
    struct Slow {
        inner: Arc<dyn BlobStore>,
        now: std::sync::atomic::AtomicUsize,
        peak: std::sync::atomic::AtomicUsize,
        gets: std::sync::atomic::AtomicUsize,
    }

    impl Slow {
        /// The most reads at once since the last call.
        fn take_peak(&self) -> usize {
            self.peak.swap(0, std::sync::atomic::Ordering::SeqCst)
        }

        /// Total `get` calls since the last call.
        fn take_gets(&self) -> usize {
            self.gets.swap(0, std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl BlobStore for Slow {
        async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
            use std::sync::atomic::Ordering::SeqCst;
            self.gets.fetch_add(1, SeqCst);
            let n = self.now.fetch_add(1, SeqCst) + 1;
            self.peak.fetch_max(n, SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            let got = self.inner.get(id).await;
            self.now.fetch_sub(1, SeqCst);
            got
        }
        async fn get_many(&self, ids: &[ObjectId]) -> scion_store::Result<Vec<Option<Bytes>>> {
            use futures::{StreamExt as _, TryStreamExt as _};
            futures::StreamExt::map(futures::stream::iter(ids.iter().copied()), |id| async move {
                self.get(&id).await
            })
            .buffered(16)
            .try_collect()
            .await
        }
        async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    /// A pack of a long history reads its commits, trees and files in parallel, reads each file
    /// at most once even when used as a delta base, and holds every object with the SHAs git expects.
    #[tokio::test]
    async fn reads_a_history_in_parallel() {
        use scion_object::{Changeset, EntryMode, FileChange, Signature};
        let (g, stub) = pushing().await;
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 1_700_000_000_000,
            tz_offset_minutes: 0,
        };
        let mut parents = vec![];
        let mut tip = None;
        for i in 0..24u8 {
            // One new file in its own directory, and one file that grows (creating 23 delta bases)
            let new = format!("file {i}\n").into_bytes();
            let grown: Vec<u8> = (0..=i)
                .flat_map(|n| format!("line number {n} of the shared file\n").into_bytes())
                .collect();
            let mut changes = vec![];
            let mut blobs = vec![];
            for (path, bytes) in [
                (format!("d{}/sub/f{i}.txt", i % 4), new),
                ("shared/s.txt".to_string(), grown),
            ] {
                let id = ObjectId::of_blob(&bytes);
                changes.push(FileChange::put(path, EntryMode::File, id, bytes.len() as u64));
                blobs.push((id, Bytes::from(bytes)));
            }
            stub.writer.store("r", &blobs).await.expect("store");
            let cs = Changeset::new(
                parents.clone(),
                sig.clone(),
                sig.clone(),
                format!("c{i}\n"),
                [i; 16],
                changes,
                Default::default(),
            )
            .expect("cs");
            let rec = stub.writer.create("r", &cs).await.expect("create");
            parents = vec![rec.id];
            tip = Some(rec.id);
        }
        let tip = tip.expect("tip");
        let slow = Arc::new(Slow {
            inner: g.blobs.clone(),
            now: Default::default(),
            peak: Default::default(),
            gets: Default::default(),
        });
        let wants = upload::Wants {
            commits: vec![tip],
            ..Default::default()
        };
        let plan = upload::plan(
            g.meta.as_ref(),
            slow.as_ref(),
            "r",
            &wants,
            &[],
            &Default::default(),
            upload::Filter::None,
        )
        .await
        .expect("plan");
        assert!(slow.take_peak() > 1, "the plan read one tree at a time");
        let (commits, trees, files) = (plan.commits.len(), plan.trees.len(), plan.files.len());
        assert_eq!((commits, files), (24, 48));
        // Pre-derive commit/tree SHAs so `start` measures changeset loading
        scion_query::derive_git_sha(g.meta.as_ref(), g.blobs.as_ref(), "r", tip)
            .await
            .expect("derive");
        slow.take_gets();
        slow.take_peak();
        let started = upload::start(g.meta.as_ref(), slow.as_ref(), "r", plan, upload::COMMIT_BUFFER)
            .await
            .expect("start");
        assert!(slow.take_peak() > 1, "the commits were read one at a time");
        slow.take_gets();
        let (tx, mut rx) = mpsc::channel(1024);
        let out = Out::new(tx, false, false);
        upload::write_pack(started, &out, upload::PackOptions { thin: false, ofs: true })
            .await
            .expect("pack");
        assert!(slow.take_peak() > 1, "the trees or files were read one at a time");
        let pack_gets = slow.take_gets();
        assert!(
            pack_gets <= trees + files,
            "write_pack re-read delta bases: {pack_gets} gets for {trees} trees + {files} files"
        );
        drop(out);
        let mut sent = Vec::new();
        while let Some(b) = rx.recv().await {
            sent.extend_from_slice(&b);
        }
        let unpacked = unpack::unpack(std::io::Cursor::new(sent), 1 << 20).expect("a pack git can read");
        assert_eq!(unpacked.len(), commits + trees + files);
        let tip_sha = scion_query::derive_git_sha(g.meta.as_ref(), g.blobs.as_ref(), "r", tip)
            .await
            .expect("sha");
        let (kind, body) = unpacked.get(&tip_sha).expect("read").expect("the tip commit");
        assert!(matches!(kind, unpack::ObjType::Commit) && body.starts_with(b"tree "));
    }

    /// Writes through the store directly and records ref updates.
    struct Stub {
        writer: scion_land::ChangesetWriter,
        updates: std::sync::Mutex<Vec<receive::RefUpdate>>,
    }

    #[async_trait::async_trait]
    impl receive::PushBackend for Stub {
        async fn store(
            &self,
            _: &Principal,
            repo: &str,
            objects: Vec<(ObjectId, Bytes)>,
        ) -> std::result::Result<(), String> {
            self.writer.store(repo, &objects).await.map_err(|e| e.to_string())
        }
        async fn create(
            &self,
            _: &Principal,
            repo: &str,
            cs: &scion_object::Changeset,
        ) -> std::result::Result<scion_store::ChangesetRecord, String> {
            self.writer.create(repo, cs).await.map_err(|e| e.to_string())
        }
        async fn create_many(
            &self,
            _: &Principal,
            repo: &str,
            files: Vec<(ObjectId, Bytes)>,
            css: &[scion_object::Changeset],
            known_trees: Arc<std::collections::HashMap<ObjectId, Bytes>>,
        ) -> std::result::Result<Vec<receive::Created>, String> {
            let built = self
                .writer
                .create_many_with_trees(repo, &files, css, known_trees)
                .await
                .map_err(|e| e.to_string())?;
            Ok(built
                .into_iter()
                .map(|b| receive::Created {
                    record: b.record,
                    trees: b
                        .objects
                        .into_iter()
                        .filter(|(id, _)| id.kind() == scion_object::ObjectKind::Tree)
                        .collect(),
                    decoded_trees: b.decoded_trees,
                })
                .collect())
        }
        async fn update(
            &self,
            _: &Principal,
            _: Option<&str>,
            _: &str,
            u: receive::RefUpdate,
        ) -> std::result::Result<(), String> {
            self.updates.lock().expect("lock").push(u);
            Ok(())
        }
    }

    async fn pushing() -> (Gateway, Arc<Stub>) {
        let s = Arc::new(scion_store::MemStore::new());
        s.create_repo("r").await.expect("repo");
        let stub = Arc::new(Stub {
            writer: scion_land::ChangesetWriter::new(s.clone(), s.clone()),
            updates: Default::default(),
        });
        let g = Gateway::new(s.clone(), s, Guard::disabled(), "0.0.0").with_push(stub.clone(), 1 << 20);
        (g, stub)
    }

    async fn push(g: &Gateway, body: Vec<u8>) -> String {
        let req = http::Request::builder()
            .method(Method::POST)
            .uri("/r/git-receive-pack")
            .body(Full::new(Bytes::from(body)))
            .expect("request");
        let resp = g.serve(req, "r".into(), Endpoint::ReceivePack).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let b = resp.into_body().collect().await.expect("body").to_bytes();
        String::from_utf8_lossy(&b).into_owned()
    }

    fn commands(lines: &[String], pack: &[u8]) -> Vec<u8> {
        let mut b = BytesMut::new();
        for (i, l) in lines.iter().enumerate() {
            let l = if i == 0 {
                format!("{l}\0report-status")
            } else {
                l.clone()
            };
            pkt::put_line(&mut b, &l);
        }
        b.extend_from_slice(pkt::FLUSH);
        b.extend_from_slice(pack);
        b.to_vec()
    }

    #[tokio::test]
    async fn reports_each_ref_of_a_push() {
        let (g, stub) = pushing().await;
        let (st, adv) = call(&g, Method::GET, "/r/info/refs?service=git-receive-pack", false, b"").await;
        assert_eq!(st, StatusCode::OK);
        assert!(String::from_utf8_lossy(&adv).contains("report-status"));
        let zero = "0".repeat(40);
        // A pack that is not one: every ref fails
        let out = push(
            &g,
            commands(&[format!("{zero} {} refs/heads/main", "ab".repeat(20))], b"PACKjunk"),
        )
        .await;
        assert!(
            out.contains("unpack protocol error: bad pack") && out.contains("ng refs/heads/main unpacker error"),
            "{out}"
        );
        // Deletes need no pack; stale old values, missing refs and other namespaces are refused
        let out = push(
            &g,
            commands(
                &[
                    format!("{zero} {zero} refs/heads/gone"),
                    format!("{} {zero} refs/heads/stale", "01".repeat(20)),
                    format!("{zero} {zero} refs/notes/x"),
                ],
                b"",
            ),
        )
        .await;
        assert!(out.contains("unpack ok"), "{out}");
        assert!(out.contains("ng refs/heads/gone no such ref"), "{out}");
        assert!(out.contains("ng refs/heads/stale fetch first"), "{out}");
        assert!(out.contains("ng refs/notes/x only refs/heads/*"), "{out}");
        // A real commit: a file, a tree and the commit, then the same commit on a second branch
        let blob = b"hello\n";
        let blob_sha = unpack::object_sha(unpack::ObjType::Blob, blob);
        let mut tree = b"100644 a.txt\0".to_vec();
        tree.extend_from_slice(&blob_sha);
        let tree_sha = unpack::object_sha(unpack::ObjType::Tree, &tree);
        let commit = format!(
            "tree {}\nauthor A <a@x> 1700000000 +0000\ncommitter A <a@x> 1700000000 +0000\n\nfirst\n",
            hex::encode(tree_sha)
        );
        let commit_sha = hex::encode(unpack::object_sha(unpack::ObjType::Commit, commit.as_bytes()));
        let (mut w, head) = pack::PackWriter::new(3);
        let mut p = head.to_vec();
        p.extend_from_slice(&w.object(pack::Kind::Blob, blob));
        p.extend_from_slice(&w.object(pack::Kind::Tree, &tree));
        p.extend_from_slice(&w.object(pack::Kind::Commit, commit.as_bytes()));
        p.extend_from_slice(&w.finish());
        let out = push(
            &g,
            commands(
                &[
                    format!("{zero} {commit_sha} refs/heads/main"),
                    format!("{zero} {commit_sha} refs/tags/v1"),
                ],
                &p,
            ),
        )
        .await;
        assert!(
            out.contains("ok refs/heads/main") && out.contains("ok refs/tags/v1"),
            "{out}"
        );
        let updates = stub.updates.lock().expect("lock").clone();
        assert!(
            matches!(&updates[..], [
            receive::RefUpdate::Create { name: a, .. },
            receive::RefUpdate::Create { name: b, .. },
        ] if a == "main" && b == "tags/v1"),
            "{updates:?}"
        );
        // A malformed request
        let (_, out) = call(&g, Method::POST, "/r/git-receive-pack", false, b"zzzz").await;
        assert!(String::from_utf8_lossy(&out).contains("ERR "));
    }

    /// A tree derived before the reverse mappings existed: a push that renames its directory
    /// sends neither the directory nor its file, and the gateway indexes the parent to find them.
    #[tokio::test]
    async fn finds_unsent_objects_in_trees_derived_without_reverse_mappings() {
        use scion_object::{Changeset, EntryMode, FileChange, Signature, Tree};
        use scion_query::{
            GIT_BLOB_KIND, GIT_COMMIT_KIND, GIT_OBJECT_VERSION, GIT_TREE_KIND, GITSHA_KIND, GITSHA_VERSION,
        };
        let (g, stub) = pushing().await;
        let meta = g.meta.clone();
        let content = b"a\n";
        let file = ObjectId::of_blob(content);
        stub.writer
            .store("r", &[(file, Bytes::from_static(content))])
            .await
            .expect("store");
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 1_700_000_000_000,
            tz_offset_minutes: 0,
        };
        let cs = Changeset::new(
            vec![],
            sig.clone(),
            sig,
            "base\n",
            [3; 16],
            vec![FileChange::put("docs/a.txt", EntryMode::File, file, 2)],
            Default::default(),
        )
        .expect("cs");
        let rec = stub.writer.create("r", &cs).await.expect("create");
        meta.cas_ref("r", "main", scion_store::RefExpect::Absent, rec.id)
            .await
            .expect("ref");
        // The old derivation: forward entries only
        let root = Tree::decode(&g.blobs.get(&rec.root_tree).await.expect("get").expect("root")).expect("tree");
        let docs = root.entries()[0].id;
        let blob_sha = scion_query::git_hash("blob", content);
        let docs_sha = scion_query::git_hash(
            "tree",
            &scion_query::git_tree_body(&[("a.txt".into(), EntryMode::File, blob_sha)]),
        );
        let root_sha = scion_query::git_hash(
            "tree",
            &scion_query::git_tree_body(&[("docs".into(), EntryMode::Tree, docs_sha)]),
        );
        let base_sha = scion_query::git_hash("commit", &scion_query::git_commit_body(rec.id, &cs, &root_sha, &[]));
        for (kind, key, value) in [
            (GIT_BLOB_KIND, file.to_bytes().to_vec(), blob_sha.to_vec()),
            (GIT_TREE_KIND, docs.to_bytes().to_vec(), docs_sha.to_vec()),
            (GIT_TREE_KIND, rec.root_tree.to_bytes().to_vec(), root_sha.to_vec()),
            (GIT_COMMIT_KIND, rec.id.to_bytes().to_vec(), base_sha.to_vec()),
        ] {
            meta.put_derived("r", kind, GIT_OBJECT_VERSION, &key, &value)
                .await
                .expect("put");
        }
        meta.put_derived("r", GITSHA_KIND, GITSHA_VERSION, &base_sha, &rec.id.to_bytes())
            .await
            .expect("put");
        // The push: a new root naming the same directory "manual"
        let tree = {
            let mut t = b"40000 manual\0".to_vec();
            t.extend_from_slice(&docs_sha);
            t
        };
        let tree_sha = unpack::object_sha(unpack::ObjType::Tree, &tree);
        let commit = format!(
            "tree {}\nparent {}\nauthor A <a@x> 1700000001 +0000\ncommitter A <a@x> 1700000001 +0000\n\nrename\n",
            hex::encode(tree_sha),
            hex::encode(base_sha)
        );
        let new_sha = hex::encode(unpack::object_sha(unpack::ObjType::Commit, commit.as_bytes()));
        let (mut w, head) = pack::PackWriter::new(2);
        let mut p = head.to_vec();
        p.extend_from_slice(&w.object(pack::Kind::Tree, &tree));
        p.extend_from_slice(&w.object(pack::Kind::Commit, commit.as_bytes()));
        p.extend_from_slice(&w.finish());
        let out = push(
            &g,
            commands(&[format!("{} {new_sha} refs/heads/main", hex::encode(base_sha))], &p),
        )
        .await;
        assert!(out.contains("ok refs/heads/main"), "{out}");
        let updates = stub.updates.lock().expect("lock").clone();
        let [receive::RefUpdate::Land { new, .. }] = &updates[..] else {
            panic!("{updates:?}")
        };
        let made = meta.get_changeset("r", new).await.expect("get").expect("record");
        let root = Tree::decode(&g.blobs.get(&made.root_tree).await.expect("get").expect("root")).expect("tree");
        assert_eq!(root.entries()[0].name, "manual");
        assert_eq!(root.entries()[0].id, docs);
    }

    /// A partial clone asks for a file by SHA in a repository derived before the reverse
    /// mappings existed: the refs' trees are indexed once, and the file is found.
    #[tokio::test]
    async fn finds_wanted_files_in_trees_derived_without_reverse_mappings() {
        use scion_object::{Changeset, EntryMode, FileChange, Signature};
        use scion_query::{GIT_BLOB_KIND, GIT_OBJECT_VERSION, GIT_TREE_KIND};
        let (g, stub) = pushing().await;
        let content = b"wanted\n";
        let file = ObjectId::of_blob(content);
        stub.writer
            .store("r", &[(file, Bytes::from_static(content))])
            .await
            .expect("store");
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 0,
            tz_offset_minutes: 0,
        };
        let cs = Changeset::new(
            vec![],
            sig.clone(),
            sig,
            "m\n",
            [4; 16],
            vec![FileChange::put("f.txt", EntryMode::File, file, content.len() as u64)],
            Default::default(),
        )
        .expect("cs");
        let rec = stub.writer.create("r", &cs).await.expect("create");
        g.meta
            .cas_ref("r", "main", scion_store::RefExpect::Absent, rec.id)
            .await
            .expect("ref");
        let blob_sha = scion_query::git_hash("blob", content);
        let root_sha = scion_query::git_hash(
            "tree",
            &scion_query::git_tree_body(&[("f.txt".into(), EntryMode::File, blob_sha)]),
        );
        for (kind, key, value) in [
            (GIT_BLOB_KIND, file.to_bytes().to_vec(), blob_sha.to_vec()),
            (GIT_TREE_KIND, rec.root_tree.to_bytes().to_vec(), root_sha.to_vec()),
        ] {
            g.meta
                .put_derived("r", kind, GIT_OBJECT_VERSION, &key, &value)
                .await
                .expect("put");
        }
        let w = upload::resolve_wants(g.meta.as_ref(), g.blobs.as_ref(), "r", &[blob_sha, root_sha])
            .await
            .expect("wants");
        assert_eq!((w.files, w.trees), (vec![file], vec![rec.root_tree]));
        // Indexed once: an unknown SHA now fails without walking again
        let e = upload::resolve_wants(g.meta.as_ref(), g.blobs.as_ref(), "r", &[[9; 20]]).await;
        assert!(matches!(e, Err(Error::Protocol(m)) if m.contains("not our ref")));
    }

    /// A blob store that sleeps on every read (including `get_many`), used with paused tokio time
    /// to test upload-pack stream keepalives during slow planning and pack streaming.
    struct DelayedBlobs {
        inner: Arc<dyn BlobStore>,
        delay: std::time::Duration,
    }

    #[async_trait::async_trait]
    impl BlobStore for DelayedBlobs {
        async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
            tokio::time::sleep(self.delay).await;
            self.inner.get(id).await
        }
        async fn get_many(&self, ids: &[ObjectId]) -> scion_store::Result<Vec<Option<Bytes>>> {
            tokio::time::sleep(self.delay).await;
            self.inner.get_many(ids).await
        }
        async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    /// A shallow `git clone --depth 1` whose planning and blob reads exceed a proxy's stream idle
    /// timeout must flush `shallow-info` + `packfile` and emit empty side-band-2 keepalive frames
    /// (`0005\x02`) so HTTP/2 proxies do not reset the stream with `INTERNAL_ERROR`.
    #[tokio::test(start_paused = true)]
    async fn shallow_upload_pack_emits_keepalive_during_slow_plan_and_write() {
        use scion_object::{Changeset, EntryMode, FileChange, Signature};
        use std::time::Duration;

        let store = Arc::new(scion_store::MemStore::new());
        store.create_repo("r").await.expect("repo");
        let writer = scion_land::ChangesetWriter::new(store.clone(), store.clone());
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 1_700_000_000_000,
            tz_offset_minutes: 0,
        };
        let f1 = Bytes::from_static(b"parent file\n");
        let f2 = Bytes::from(vec![b'z'; 16_384]);
        let (id1, id2) = (ObjectId::of_blob(&f1), ObjectId::of_blob(&f2));
        writer
            .store("r", &[(id1, f1.clone()), (id2, f2.clone())])
            .await
            .expect("store");
        let c1 = Changeset::new(
            vec![],
            sig.clone(),
            sig.clone(),
            "first\n",
            [1; 16],
            vec![FileChange::put("a/one.txt", EntryMode::File, id1, f1.len() as u64)],
            Default::default(),
        )
        .expect("c1");
        let r1 = writer.create("r", &c1).await.expect("r1");
        let c2 = Changeset::new(
            vec![r1.id],
            sig.clone(),
            sig,
            "second\n",
            [2; 16],
            vec![FileChange::put("a/b/c/big.bin", EntryMode::File, id2, f2.len() as u64)],
            Default::default(),
        )
        .expect("c2");
        let r2 = writer.create("r", &c2).await.expect("r2");
        store
            .cas_ref("r", "main", scion_store::RefExpect::Absent, r2.id)
            .await
            .expect("ref");
        let tip_sha = scion_query::derive_git_sha(store.as_ref(), store.as_ref(), "r", r2.id)
            .await
            .expect("derive");

        // Each tree level and blob batch sleeps 6 s (> 5 s keepalive, > 5.5 s proxy idle limit).
        let delayed: Arc<dyn BlobStore> = Arc::new(DelayedBlobs {
            inner: store.clone(),
            delay: Duration::from_secs(6),
        });
        let g = Gateway::new(store.clone(), delayed, Guard::disabled(), "0.0.0");

        let mut req_body = BytesMut::new();
        pkt::put_line(&mut req_body, "command=fetch");
        pkt::put_line(&mut req_body, "agent=git/2.54.0");
        req_body.extend_from_slice(pkt::DELIM);
        pkt::put_line(&mut req_body, "thin-pack");
        pkt::put_line(&mut req_body, "ofs-delta");
        pkt::put_line(&mut req_body, "no-progress");
        pkt::put_line(&mut req_body, &format!("want {}", hex::encode(tip_sha)));
        pkt::put_line(&mut req_body, "deepen 1");
        pkt::put_line(&mut req_body, "done");
        req_body.extend_from_slice(pkt::FLUSH);

        let req = http::Request::builder()
            .method(Method::POST)
            .uri("/r/git-upload-pack")
            .header("git-protocol", "version=2")
            .body(Full::new(req_body.freeze()))
            .expect("req");
        let resp = g.serve(req, "r".into(), Endpoint::UploadPack).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let mut body = resp.into_body();
        let mut raw = Vec::new();
        let mut keepalives = 0usize;
        let idle_limit = Duration::from_millis(5500);
        while let Some(frame) = tokio::time::timeout(idle_limit, body.frame())
            .await
            .expect("HTTP/2 stream stayed idle past proxy timeout during upload-pack")
        {
            let data = frame.expect("frame").into_data().expect("data frame");
            if data.as_ref() == b"0005\x02" {
                keepalives += 1;
            }
            raw.extend_from_slice(&data);
        }
        assert!(
            keepalives >= 2,
            "expected side-band-2 keepalives during both planning and pack streaming, got {keepalives}"
        );

        let mut reader = pkt::Reader::new(&raw);
        assert_eq!(reader.read().expect("pkt"), Some(pkt::Pkt::Data(b"shallow-info")));
        let expected_shallow = format!("shallow {}", hex::encode(tip_sha));
        assert_eq!(
            reader.read().expect("pkt"),
            Some(pkt::Pkt::Data(expected_shallow.as_bytes()))
        );
        assert_eq!(reader.read().expect("pkt"), Some(pkt::Pkt::Delim));
        assert_eq!(reader.read().expect("pkt"), Some(pkt::Pkt::Data(b"packfile")));

        let mut pack = Vec::new();
        while let Some(p) = reader.read().expect("pkt") {
            match p {
                pkt::Pkt::Data(d) if d.first() == Some(&1) => pack.extend_from_slice(&d[1..]),
                pkt::Pkt::Data(d) if d.first() == Some(&2) => {}
                pkt::Pkt::Flush => break,
                other => panic!("unexpected packet after packfile: {other:?}"),
            }
        }
        let unpacked = unpack::unpack(std::io::Cursor::new(pack), 1 << 20).expect("valid shallow pack");
        let (kind, _) = unpacked.get(&tip_sha).expect("read").expect("tip commit in pack");
        assert!(matches!(kind, unpack::ObjType::Commit));
    }

    /// When a fetch fails after a keepalive has already flushed `packfile`, the error must go on
    /// side-band 3 rather than emitting an invalid top-level `ERR` packet inside the packfile section.
    #[tokio::test(start_paused = true)]
    async fn slow_plan_error_after_keepalive_reports_on_sideband_3() {
        use scion_object::{Changeset, EntryMode, FileChange, Signature};
        use std::time::Duration;

        let store = Arc::new(scion_store::MemStore::new());
        store.create_repo("r").await.expect("repo");
        let writer = scion_land::ChangesetWriter::new(store.clone(), store.clone());
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 1_700_000_000_000,
            tz_offset_minutes: 0,
        };
        let f = Bytes::from_static(b"secret\n");
        let fid = ObjectId::of_blob(&f);
        writer.store("r", &[(fid, f.clone())]).await.expect("store");
        let cs = Changeset::new(
            vec![],
            sig.clone(),
            sig,
            "c\n",
            [7; 16],
            vec![FileChange::put("a/b/secret.txt", EntryMode::File, fid, f.len() as u64)],
            Default::default(),
        )
        .expect("cs");
        let rec = writer.create("r", &cs).await.expect("rec");
        store
            .cas_ref("r", "main", scion_store::RefExpect::Absent, rec.id)
            .await
            .expect("ref");
        let tip_sha = scion_query::derive_git_sha(store.as_ref(), store.as_ref(), "r", rec.id)
            .await
            .expect("derive");
        store
            .put_redactions(&[scion_store::Redaction {
                id: fid,
                repo: "r".into(),
                redaction_id: "red-slow".into(),
                reason: String::new(),
                created_by: "root".into(),
                created_at_ms: 0,
                active: true,
                purge_after_ms: None,
                purged_at_ms: None,
                seq: 0,
            }])
            .await
            .expect("redact");

        let delayed: Arc<dyn BlobStore> = Arc::new(DelayedBlobs {
            inner: store.clone(),
            delay: Duration::from_secs(6),
        });
        let g = Gateway::new(store.clone(), delayed, Guard::disabled(), "0.0.0");

        let mut req_body = BytesMut::new();
        pkt::put_line(&mut req_body, "command=fetch");
        req_body.extend_from_slice(pkt::DELIM);
        pkt::put_line(&mut req_body, &format!("want {}", hex::encode(tip_sha)));
        pkt::put_line(&mut req_body, "done");
        req_body.extend_from_slice(pkt::FLUSH);

        let req = http::Request::builder()
            .method(Method::POST)
            .uri("/r/git-upload-pack")
            .header("git-protocol", "version=2")
            .body(Full::new(req_body.freeze()))
            .expect("req");
        let resp = g.serve(req, "r".into(), Endpoint::UploadPack).await;
        let raw = resp.into_body().collect().await.expect("body").to_bytes();

        let mut reader = pkt::Reader::new(&raw);
        assert_eq!(reader.read().expect("pkt"), Some(pkt::Pkt::Data(b"packfile")));
        let mut saw_keepalive = false;
        let mut saw_band3 = String::new();
        while let Some(p) = reader.read().expect("pkt") {
            match p {
                pkt::Pkt::Data(d) if d == b"\x02" => saw_keepalive = true,
                pkt::Pkt::Data(d) if d.first() == Some(&3) => {
                    saw_band3.push_str(&String::from_utf8_lossy(&d[1..]));
                }
                other => panic!("unexpected packet: {other:?}"),
            }
        }
        assert!(saw_keepalive, "expected keepalive before delayed error");
        assert!(
            saw_band3.contains("red-slow"),
            "expected redaction error on side-band 3: {saw_band3:?}"
        );
    }
}
