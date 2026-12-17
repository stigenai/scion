//! `git-upload-pack` (design §4): ref advertisement, negotiation, choosing objects and the pack.

use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::io::{Read, Seek, Write};
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use scion_object::{Changeset, EntryMode, ObjectId, Tree, TreeEntry};
use scion_query::{GIT_OBJECT_VERSION, GITSHA_KIND, GITSHA_VERSION};
use scion_store::{BlobStore, ChangesetRecord, MetaStore, RefState};
use tokio::sync::mpsc;

use crate::objects::{GIT_GITLINKS_KIND, GitlinkNode, Objects, check_blob, decode_gitlinks};
use crate::pack::{Kind, PackWriter, Prepared};
use crate::pkt::{self, MAX_BAND_DATA, Pkt, Reader};
use crate::{Error, Result};

/// The tag prefix of Scion ref names.
pub const TAG_PREFIX: &str = "tags/";
/// How many haves without a common commit end the negotiation: the client is then sent
/// everything its wants need.
const GIVE_UP_HAVES: usize = 256;
/// Commits processed together in one planning window so consecutive commits share decoded trees
/// and load each tree level in batched [`BlobStore::get_many`] calls.
const COMMIT_WINDOW: usize = 256;
/// Maximum trees fetched in one [`BlobStore::get_many`] call.
const TREE_GET_BATCH: usize = 512;
/// Maximum commits fetched in one [`BlobStore::get_many`] call.
const COMMIT_GET_BATCH: usize = 512;
/// Maximum files fetched in one [`BlobStore::get_many`] call.
const FILE_BATCH_MAX_COUNT: usize = 256;
/// Byte budget for uncompressed file sizes fetched together in one [`BlobStore::get_many`] batch.
const FILE_BATCH_MAX_BYTES: u64 = 12 << 20;
/// Files (and bases) at or below this size are delta/zlib-prepared inline to avoid blocking-pool
/// mutex contention on thousands of tiny source files.
const INLINE_PREPARE_BYTES: usize = 4096;
/// How many trees of a pack share one batched lookup of their entries' git SHAs.
const TREE_BATCH: usize = 512;
/// How many trees each blocking CPU task deltas and compresses together.
const TREE_CPU_CHUNK: usize = 64;
/// Maximum spooled tree pack bytes kept in memory before spilling to an unlinked temporary file.
const TREE_SPOOL_MEM_LIMIT: usize = 4 << 20;
/// Bounded base-body cache kept during online tree spooling (dropped before commits/files).
const TREE_BASE_BYTES: usize = 16 << 20;
/// How many bytes of compressed commits a fetch builds before it answers: enough for every
/// commit of most repositories, at a few hundred bytes each.
pub const COMMIT_BUFFER: usize = 16 << 20;

fn cpu_workers() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(2, 4)
}

/// The git name of a Scion ref.
pub fn git_ref_name(name: &str) -> String {
    match name.strip_prefix(TAG_PREFIX) {
        Some(tag) => format!("refs/tags/{tag}"),
        None => format!("refs/heads/{name}"),
    }
}

/// The refs to advertise: sorted by git name, and the default branch if it exists.
pub struct Advertised {
    pub refs: Vec<(String, [u8; 20])>,
    /// `HEAD`: the default branch's git name and SHA.
    pub head: Option<(String, [u8; 20])>,
    /// Annotated tags (by git name): the commit their tag object names, git's `^{}`.
    pub peeled: HashMap<String, [u8; 20]>,
}

/// An annotated tag as git sees it: a tag object naming a commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnotatedTag {
    pub sha: [u8; 20],
    pub body: Bytes,
    pub commit: ObjectId,
    pub commit_sha: [u8; 20],
}

/// The repository's annotated tags by Scion ref name, those still on the commit they were
/// annotated on: the git object they were pushed or imported as, else one made from what the
/// tag says.
pub async fn annotated_tags(
    objects: &mut Objects<'_>,
    refs: &[(String, RefState)],
) -> Result<HashMap<String, AnnotatedTag>> {
    let mut out = HashMap::new();
    if !refs.iter().any(|(n, _)| n.starts_with(TAG_PREFIX)) {
        return Ok(out);
    }
    let notes = objects.meta.tag_annotations(objects.repo).await?;
    for (name, state) in refs {
        let (Some(note), Some(tag)) = (notes.get(name), name.strip_prefix(TAG_PREFIX)) else {
            continue;
        };
        if note.target != state.target {
            continue;
        }
        let commit_sha = objects.commit_sha(state.target).await?;
        let body = match &note.git_object {
            Some(raw) => Bytes::from(raw.clone()),
            None => Bytes::from(scion_object::git::tag_body(
                &commit_sha,
                tag,
                &note.tagger,
                &note.message,
            )),
        };
        let sha = scion_query::git_hash("tag", &body);
        out.insert(
            name.clone(),
            AnnotatedTag {
                sha,
                body,
                commit: state.target,
                commit_sha,
            },
        );
    }
    Ok(out)
}

pub async fn advertised(meta: &dyn MetaStore, blobs: &dyn BlobStore, repo: &str, default: &str) -> Result<Advertised> {
    let refs = meta.list_refs(repo).await?;
    let mut objects = Objects::new(meta, blobs, repo);
    let targets: Vec<ObjectId> = refs.iter().map(|(_, s)| s.target).collect();
    objects.prefetch(&targets, &[]).await?;
    let tags = annotated_tags(&mut objects, &refs).await?;
    let mut out = Vec::with_capacity(refs.len());
    let mut head = None;
    let mut peeled = HashMap::new();
    for (name, state) in &refs {
        let sha = objects.commit_sha(state.target).await?;
        let git = git_ref_name(name);
        if name == default {
            head = Some((git.clone(), sha));
        }
        match tags.get(name) {
            Some(t) => {
                peeled.insert(git.clone(), sha);
                out.push((git, t.sha));
            }
            None => out.push((git, sha)),
        }
    }
    out.sort();
    Ok(Advertised {
        refs: out,
        head,
        peeled,
    })
}

/// The v0 advertisement after the service line: refs with capabilities on the first line.
pub fn advertise_v0(adv: &Advertised, agent: &str) -> BytesMut {
    let mut caps = String::from(
        "multi_ack_detailed no-done side-band-64k thin-pack ofs-delta shallow deepen-since filter allow-tip-sha1-in-want allow-reachable-sha1-in-want object-format=sha1",
    );
    if let Some((target, _)) = &adv.head {
        caps.push_str(&format!(" symref=HEAD:{target}"));
    }
    caps.push_str(&format!(" agent={agent}"));
    let mut lines: Vec<(String, [u8; 20])> = Vec::new();
    if let Some((_, sha)) = &adv.head {
        lines.push(("HEAD".into(), *sha));
    }
    for (name, sha) in &adv.refs {
        lines.push((name.clone(), *sha));
        if let Some(commit) = adv.peeled.get(name) {
            lines.push((format!("{name}^{{}}"), *commit));
        }
    }
    let mut out = BytesMut::new();
    if lines.is_empty() {
        pkt::put(
            &mut out,
            format!("{} capabilities^{{}}\0{caps}\n", "0".repeat(40)).as_bytes(),
        );
    }
    for (i, (name, sha)) in lines.iter().enumerate() {
        let line = if i == 0 {
            format!("{} {name}\0{caps}\n", hex::encode(sha))
        } else {
            format!("{} {name}\n", hex::encode(sha))
        };
        pkt::put(&mut out, line.as_bytes());
    }
    out.extend_from_slice(pkt::FLUSH);
    out
}

/// The v2 capability advertisement.
pub fn advertise_v2(agent: &str) -> BytesMut {
    let mut out = BytesMut::new();
    for line in [
        "version 2",
        &format!("agent={agent}"),
        "ls-refs",
        "fetch=shallow filter",
        "object-format=sha1",
    ] {
        pkt::put_line(&mut out, line);
    }
    out.extend_from_slice(pkt::FLUSH);
    out
}

/// One v2 request: the command and its arguments.
pub struct V2Request<'a> {
    pub command: String,
    pub args: Vec<&'a [u8]>,
}

pub fn parse_v2(body: &[u8]) -> Result<V2Request<'_>> {
    let mut r = Reader::new(body);
    let mut command = None;
    // Capabilities until the delimiter, then arguments until the flush
    loop {
        match r.read()? {
            Some(Pkt::Data(l)) => {
                if let Some(c) = l.strip_prefix(b"command=") {
                    command = Some(String::from_utf8_lossy(c).into_owned());
                }
            }
            Some(Pkt::Delim) => break,
            Some(Pkt::Flush) | None => {
                return Ok(V2Request {
                    command: command.unwrap_or_default(),
                    args: Vec::new(),
                });
            }
            Some(Pkt::End) => return Err(Error::Protocol("unexpected response-end packet".into())),
        }
    }
    let mut args = Vec::new();
    while let Some(p) = r.read()? {
        match p {
            Pkt::Data(l) => args.push(l),
            Pkt::Flush => break,
            Pkt::Delim | Pkt::End => return Err(Error::Protocol("unexpected packet in arguments".into())),
        }
    }
    Ok(V2Request {
        command: command.ok_or_else(|| Error::Protocol("no command".into()))?,
        args,
    })
}

/// `ls-refs`: the refs matching the prefixes, with `HEAD`'s target when asked for.
pub fn ls_refs(adv: &Advertised, args: &[&[u8]]) -> BytesMut {
    let symrefs = args.contains(&&b"symrefs"[..]);
    let peel = args.contains(&&b"peel"[..]);
    let prefixes: Vec<&[u8]> = args.iter().filter_map(|a| a.strip_prefix(b"ref-prefix ")).collect();
    let wanted = |name: &str| prefixes.is_empty() || prefixes.iter().any(|p| name.as_bytes().starts_with(p));
    let mut out = BytesMut::new();
    if let Some((target, sha)) = adv.head.as_ref().filter(|_| wanted("HEAD")) {
        let mut line = format!("{} HEAD", hex::encode(sha));
        if symrefs {
            line.push_str(&format!(" symref-target:{target}"));
        }
        pkt::put_line(&mut out, &line);
    }
    for (name, sha) in &adv.refs {
        if wanted(name) {
            let mut line = format!("{} {name}", hex::encode(sha));
            if let Some(commit) = adv.peeled.get(name).filter(|_| peel) {
                line.push_str(&format!(" peeled:{}", hex::encode(commit)));
            }
            pkt::put_line(&mut out, &line);
        }
    }
    out.extend_from_slice(pkt::FLUSH);
    out
}

/// What a fetch asks for, from either protocol version.
#[derive(Debug, Default)]
pub struct FetchRequest {
    pub wants: Vec<[u8; 20]>,
    pub haves: Vec<[u8; 20]>,
    pub done: bool,
    pub side_band: bool,
    pub no_progress: bool,
    /// v0: `multi_ack_detailed` and `no-done`.
    pub multi_ack: bool,
    pub no_done: bool,
    /// The client's shallow commits: it has them, but not their parents.
    pub shallow: Vec<[u8; 20]>,
    pub deepen: Option<Deepen>,
    /// v0: the request ended with its wants, before any haves. A shallow client asks this
    /// first, and expects only the shallow update back.
    pub wants_only: bool,
    /// Deltas may name objects the client has (`thin-pack`), and earlier entries by offset.
    pub thin_pack: bool,
    pub ofs_delta: bool,
    /// A partial clone's filter: files left out, fetched later by SHA.
    pub filter: Filter,
}

/// Which files a partial clone leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Filter {
    #[default]
    None,
    /// `blob:none`: every file.
    BlobNone,
    /// `blob:limit=N`: files of more than N bytes.
    BlobLimit(u64),
}

impl Filter {
    fn parse(spec: &[u8]) -> Result<Filter> {
        let spec = String::from_utf8_lossy(spec);
        if spec == "blob:none" {
            return Ok(Filter::BlobNone);
        }
        if let Some(n) = spec.strip_prefix("blob:limit=") {
            let (digits, unit) = match n.char_indices().last() {
                Some((i, c)) if c.is_ascii_alphabetic() => (&n[..i], c.to_ascii_lowercase()),
                _ => (n, ' '),
            };
            let mult: u64 = match unit {
                ' ' => 1,
                'k' => 1 << 10,
                'm' => 1 << 20,
                'g' => 1 << 30,
                _ => 0,
            };
            if let (Ok(v), true) = (digits.parse::<u64>(), mult > 0) {
                return Ok(Filter::BlobLimit(v.saturating_mul(mult)));
            }
        }
        Err(Error::Unsupported(format!(
            "filter {spec:?} is not supported; use blob:none or blob:limit=<n>"
        )))
    }

    /// Whether a file of this size is sent.
    pub fn keeps(self, size: u64) -> bool {
        match self {
            Filter::None => true,
            Filter::BlobNone => false,
            Filter::BlobLimit(n) => size <= n,
        }
    }
}

/// How deep a shallow fetch goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deepen {
    /// `--depth N`: the wants and N - 1 generations of parents.
    Depth(u32),
    /// `--shallow-since`: the commits committed at or after this time (seconds).
    Since(i64),
}

fn oid(s: &[u8]) -> Result<[u8; 20]> {
    let s = s.get(..40).ok_or_else(|| Error::Protocol("short object id".into()))?;
    let mut out = [0u8; 20];
    hex::decode_to_slice(s, &mut out).map_err(|_| Error::Protocol("bad object id".into()))?;
    Ok(out)
}

/// Refuses what this gateway does not do yet: deepening by excluded refs or relative to the
/// current boundary.
fn unsupported(line: &[u8]) -> Option<&'static str> {
    if line.starts_with(b"deepen-not ") {
        Some("--shallow-exclude is not supported; use --depth or --shallow-since")
    } else if line == b"deepen-relative" {
        Some("git fetch --deepen is not supported; use --depth or --unshallow")
    } else {
        None
    }
}

/// `shallow`, `deepen` and `deepen-since` lines, in either protocol version.
fn shallow_arg(req: &mut FetchRequest, line: &[u8]) -> Result<bool> {
    let number = |v: &[u8]| -> Result<i64> {
        std::str::from_utf8(v)
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .ok_or_else(|| Error::Protocol(format!("bad deepen {:?}", String::from_utf8_lossy(v))))
    };
    if let Some(f) = line.strip_prefix(b"filter ") {
        req.filter = Filter::parse(f)?;
    } else if let Some(s) = line.strip_prefix(b"shallow ") {
        req.shallow.push(oid(s)?);
    } else if let Some(n) = line.strip_prefix(b"deepen-since ") {
        req.deepen = Some(Deepen::Since(number(n)?));
    } else if let Some(n) = line.strip_prefix(b"deepen ") {
        let n = u32::try_from(number(n)?.max(1)).unwrap_or(u32::MAX);
        req.deepen = Some(Deepen::Depth(n));
    } else {
        return Ok(false);
    }
    Ok(true)
}

/// The arguments of a v2 `fetch`.
pub fn parse_fetch_v2(args: &[&[u8]]) -> Result<FetchRequest> {
    let mut req = FetchRequest {
        side_band: true,
        ..Default::default()
    };
    for a in args {
        if let Some(m) = unsupported(a) {
            return Err(Error::Unsupported(m.into()));
        }
        if shallow_arg(&mut req, a)? {
            continue;
        }
        if let Some(w) = a.strip_prefix(b"want ") {
            req.wants.push(oid(w)?);
        } else if let Some(h) = a.strip_prefix(b"have ") {
            req.haves.push(oid(h)?);
        } else if *a == b"done" {
            req.done = true;
        } else if *a == b"no-progress" {
            req.no_progress = true;
        } else if *a == b"thin-pack" {
            req.thin_pack = true;
        } else if *a == b"ofs-delta" {
            req.ofs_delta = true;
        }
    }
    Ok(req)
}

/// A v0 request: wants (the first with capabilities), a flush, haves, and `done` or a flush.
pub fn parse_fetch_v0(body: &[u8]) -> Result<FetchRequest> {
    let mut req = FetchRequest {
        wants_only: true,
        ..Default::default()
    };
    let mut r = Reader::new(body);
    let mut first = true;
    let mut flushes = 0;
    while let Some(p) = r.read()? {
        if flushes > 0 {
            req.wants_only = false;
        }
        let Pkt::Data(l) = p else {
            flushes += 1;
            continue;
        };
        if let Some(m) = unsupported(l) {
            return Err(Error::Unsupported(m.into()));
        }
        if shallow_arg(&mut req, l)? {
            continue;
        }
        if let Some(w) = l.strip_prefix(b"want ") {
            req.wants.push(oid(w)?);
            if first {
                let caps = String::from_utf8_lossy(w.get(40..).unwrap_or_default()).into_owned();
                for c in caps.split_whitespace() {
                    match c {
                        "side-band-64k" | "side-band" => req.side_band = true,
                        "no-progress" => req.no_progress = true,
                        "thin-pack" => req.thin_pack = true,
                        "ofs-delta" => req.ofs_delta = true,
                        "multi_ack_detailed" => req.multi_ack = true,
                        "no-done" => req.no_done = true,
                        _ => {}
                    }
                }
                first = false;
            }
        } else if let Some(h) = l.strip_prefix(b"have ") {
            req.haves.push(oid(h)?);
        } else if l == b"done" {
            req.done = true;
        }
    }
    Ok(req)
}

/// The haves that name commits of this repository, in request order.
pub async fn common(meta: &dyn MetaStore, repo: &str, haves: &[[u8; 20]]) -> Result<Vec<([u8; 20], ObjectId)>> {
    let mut out = Vec::new();
    for chunk in haves.chunks(1000) {
        let keys: Vec<Vec<u8>> = chunk.iter().map(|h| h.to_vec()).collect();
        let found = meta.get_derived_many(repo, GITSHA_KIND, GITSHA_VERSION, &keys).await?;
        for (sha, v) in chunk.iter().zip(found) {
            if let Some(id) = v.and_then(|v| ObjectId::from_bytes(&v).ok()) {
                out.push((*sha, id));
            }
        }
    }
    Ok(out)
}

/// Whether to stop negotiating and send the pack: a common commit was found, or the client has
/// nothing, or it has sent so many haves without one that it is unlikely to share history.
pub fn ready(req: &FetchRequest, common: usize) -> bool {
    common > 0 || req.haves.is_empty() || req.haves.len() >= GIVE_UP_HAVES
}

/// The wants' Scion commits; a want this repository does not have is an error.
/// What a fetch wants: commits, and (for a partial clone filling in) directories and files.
#[derive(Debug, Default, Clone)]
pub struct Wants {
    pub commits: Vec<ObjectId>,
    pub trees: Vec<ObjectId>,
    pub files: Vec<ObjectId>,
    /// Annotated tags' objects; their commits are in `commits`.
    pub tags: Vec<Bytes>,
}

async fn reverse(meta: &dyn MetaStore, repo: &str, kind: &str, sha: &[u8; 20]) -> Result<Option<ObjectId>> {
    Ok(meta
        .get_derived(repo, kind, scion_query::GIT_OBJECT_VERSION, sha)
        .await?
        .and_then(|v| ObjectId::from_bytes(&v).ok()))
}

/// The wants' Scion objects; a want this repository does not have is an error. A tree or file
/// want (a partial clone fetching what it left out) is found through the reverse git SHA
/// mappings, written for the refs' trees first when data derived before them misses it.
pub async fn resolve_wants(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    wants: &[[u8; 20]],
) -> Result<Wants> {
    let found: HashMap<[u8; 20], ObjectId> = common(meta, repo, wants).await?.into_iter().collect();
    let mut out = Wants::default();
    let mut indexed = false;
    let mut tags: Option<HashMap<[u8; 20], AnnotatedTag>> = None;
    for w in wants {
        if let Some(id) = found.get(w) {
            out.commits.push(*id);
            continue;
        }
        if tags.is_none() {
            let refs = meta.list_refs(repo).await?;
            let mut objects = Objects::new(meta, blobs, repo);
            let by_name = annotated_tags(&mut objects, &refs).await?;
            tags = Some(by_name.into_values().map(|t| (t.sha, t)).collect());
        }
        if let Some(t) = tags.as_ref().and_then(|t| t.get(w)) {
            out.tags.push(t.body.clone());
            out.commits.push(t.commit);
            continue;
        }
        loop {
            if let Some(id) = reverse(meta, repo, scion_query::GIT_TREE_ID_KIND, w).await? {
                out.trees.push(id);
                break;
            }
            if let Some(id) = reverse(meta, repo, scion_query::GIT_BLOB_ID_KIND, w).await? {
                out.files.push(id);
                break;
            }
            if indexed {
                return Err(Error::Protocol(format!("not our ref {}", hex::encode(w))));
            }
            let mut objects = Objects::new(meta, blobs, repo);
            for (_, state) in meta.list_refs(repo).await? {
                let root = record(meta, repo, state.target).await?.root_tree;
                objects.index_reverse(root).await?;
            }
            indexed = true;
        }
    }
    Ok(out)
}

/// Pre-built compressed tree pack entries spooled during planning so trees are read from storage
/// once instead of twice. Small spools stay in memory; larger ones spill to an unlinked temp file.
enum TreeSpoolStorage {
    Mem(Vec<u8>),
    File(std::io::BufWriter<std::fs::File>),
}

struct TreeSpool {
    storage: TreeSpoolStorage,
    bytes: u64,
}

impl std::fmt::Debug for TreeSpool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TreeSpool")
            .field("bytes", &self.bytes)
            .field("spilled", &matches!(self.storage, TreeSpoolStorage::File(_)))
            .finish()
    }
}

impl TreeSpool {
    fn new() -> Self {
        Self {
            storage: TreeSpoolStorage::Mem(Vec::new()),
            bytes: 0,
        }
    }

    fn write(&mut self, chunk: &[u8]) -> Result<()> {
        let io_err = |e: std::io::Error| Error::Internal(format!("spooling pack trees: {e}"));
        match &mut self.storage {
            TreeSpoolStorage::Mem(buf) => {
                if buf.len() + chunk.len() <= TREE_SPOOL_MEM_LIMIT {
                    buf.extend_from_slice(chunk);
                } else {
                    let file = tempfile::tempfile().map_err(io_err)?;
                    let mut writer = std::io::BufWriter::with_capacity(64 << 10, file);
                    writer.write_all(buf).map_err(io_err)?;
                    writer.write_all(chunk).map_err(io_err)?;
                    self.storage = TreeSpoolStorage::File(writer);
                }
            }
            TreeSpoolStorage::File(writer) => {
                writer.write_all(chunk).map_err(io_err)?;
            }
        }
        self.bytes += chunk.len() as u64;
        Ok(())
    }

    async fn stream_to(self, w: &mut PackWriter, out: &Out) -> Result<bool> {
        let io_err = |e: std::io::Error| Error::Internal(format!("reading spooled pack trees: {e}"));
        match self.storage {
            TreeSpoolStorage::Mem(buf) => {
                for chunk in buf.chunks(64 << 10) {
                    w.account_raw(chunk);
                    if !out.data(Bytes::copy_from_slice(chunk)).await {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            TreeSpoolStorage::File(mut writer) => {
                writer.flush().map_err(io_err)?;
                let mut file = writer.into_inner().map_err(|e| io_err(e.into_error()))?;
                file.rewind().map_err(io_err)?;
                let mut buf = vec![0u8; 64 << 10];
                loop {
                    let n = file.read(&mut buf).map_err(io_err)?;
                    if n == 0 {
                        break;
                    }
                    let slice = &buf[..n];
                    w.account_raw(slice);
                    if !out.data(Bytes::copy_from_slice(slice)).await {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }
}

/// What a pack holds: commits newest first, then trees, then files. Each tree and file comes
/// with a base object at the same path to send it as a delta against.
#[derive(Debug, Default)]
pub struct Plan {
    pub commits: Vec<ChangesetRecord>,
    pub trees: Vec<(ObjectId, Option<ObjectId>)>,
    /// Gitlink-overlaid git tree objects (`(sha1, raw_tree_body)`) for commits carrying `git.gitlinks`.
    pub extra_trees: Vec<([u8; 20], Bytes)>,
    pub files: Vec<(ObjectId, Option<ObjectId>)>,
    /// Annotated tags' objects, written after the commits.
    pub tags: Vec<Bytes>,
    /// Uncompressed sizes of `files`, in order, used to bound in-flight batch memory.
    file_sizes: Vec<u64>,
    /// When planning spooled trees in one pass, the compressed tree section and its object count.
    tree_spool: Option<TreeSpool>,
    spooled_trees: usize,
    /// Pre-computed overlaid git root tree SHAs for commits carrying `git.gitlinks`.
    overlaid_roots: HashMap<ObjectId, [u8; 20]>,
}

impl Plan {
    pub fn len(&self) -> usize {
        self.commits.len()
            + self.trees.len().max(self.spooled_trees)
            + self.extra_trees.len()
            + self.files.len()
            + self.tags.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

const WANTED: u8 = 1;
const HAVE: u8 = 2;

/// The commits reachable from `wants` and not from `haves`, newest first, taking the commits in
/// `cut` as having no parents (the shallow boundary). A walk in generation order: a commit is
/// popped only after every commit of a higher generation, so by then any path from a have has
/// marked it.
async fn commits(
    recs: &mut Records<'_>,
    wants: &[ObjectId],
    haves: &[ObjectId],
    cut: &HashSet<ObjectId>,
) -> Result<Vec<ChangesetRecord>> {
    let mut flags: HashMap<ObjectId, u8> = HashMap::new();
    let mut records: HashMap<ObjectId, ChangesetRecord> = HashMap::new();
    let mut queue: BinaryHeap<(u64, ObjectId)> = BinaryHeap::new();
    // Queued commits still wanted: the walk ends when none is left
    let mut wanted = 0usize;
    for (ids, flag) in [(haves, HAVE), (wants, WANTED)] {
        for id in ids {
            let f = flags.entry(*id).or_insert(0);
            if *f == 0 {
                let rec = recs.get(*id).await?;
                queue.push((rec.generation, *id));
                records.insert(*id, rec);
            }
            *f |= flag;
        }
    }
    wanted += flags.values().filter(|f| **f == WANTED).count();
    let mut out = Vec::new();
    while wanted > 0 {
        let Some((_, id)) = queue.pop() else { break };
        let f = flags[&id];
        if f == WANTED {
            wanted -= 1;
        }
        let rec = records.remove(&id).expect("queued commits have records");
        let parents: &[ObjectId] = if cut.contains(&id) { &[] } else { &rec.parents };
        for p in parents {
            let old = flags.get(p).copied();
            let new = old.unwrap_or(0) | if f & HAVE != 0 { HAVE } else { WANTED };
            if old == Some(new) {
                continue;
            }
            flags.insert(*p, new);
            match old {
                None => {
                    // A parent is a generation below its child
                    let prec = recs.below(*p, rec.generation.saturating_sub(1)).await?;
                    queue.push((prec.generation, *p));
                    records.insert(*p, prec);
                    if new == WANTED {
                        wanted += 1;
                    }
                }
                // A wanted commit still queued turns out to be had
                Some(WANTED) => wanted -= 1,
                Some(_) => {}
            }
        }
        if f == WANTED {
            out.push(rec);
        }
    }
    Ok(out)
}

/// Commit records of one fetch. A walk down the history reads them in windows of
/// [`scion_query::PREFETCH_WINDOW`] (`changesets_below`), not one at a time.
struct Records<'a> {
    meta: &'a dyn MetaStore,
    repo: &'a str,
    map: HashMap<ObjectId, ChangesetRecord>,
}

impl<'a> Records<'a> {
    fn new(meta: &'a dyn MetaStore, repo: &'a str) -> Self {
        Self {
            meta,
            repo,
            map: HashMap::new(),
        }
    }

    async fn get(&mut self, id: ObjectId) -> Result<ChangesetRecord> {
        if let Some(rec) = self.map.get(&id) {
            return Ok(rec.clone());
        }
        let rec = record(self.meta, self.repo, id).await?;
        self.map.insert(id, rec.clone());
        Ok(rec)
    }

    /// The record of `id`, whose generation is at most `below`: on a miss, reads the window of
    /// records from `below` down, unless the store has it cached.
    async fn below(&mut self, id: ObjectId, below: u64) -> Result<ChangesetRecord> {
        if !self.map.contains_key(&id) {
            if let Some(rec) = self.meta.cached_changeset(self.repo, &id) {
                self.map.insert(id, rec);
            } else {
                let window = self
                    .meta
                    .changesets_below(self.repo, below, scion_query::PREFETCH_WINDOW)
                    .await?;
                for rec in window {
                    self.map.entry(rec.id).or_insert(rec);
                }
            }
        }
        self.get(id).await
    }
}

async fn record(meta: &dyn MetaStore, repo: &str, id: ObjectId) -> Result<ChangesetRecord> {
    meta.get_changeset(repo, &id)
        .await?
        .ok_or_else(|| Error::Internal(format!("commit {id} has no record")))
}

async fn load_tree(blobs: &dyn BlobStore, id: ObjectId) -> Result<Tree> {
    let bytes = blobs
        .get(&id)
        .await?
        .ok_or_else(|| Error::Internal(format!("tree {id} is missing")))?;
    Tree::decode(&bytes).map_err(|e| Error::Internal(format!("tree {id}: {e}")))
}

async fn load_trees_batch(blobs: &dyn BlobStore, ids: &[ObjectId]) -> Result<Vec<(ObjectId, Arc<Tree>)>> {
    let mut out = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(TREE_GET_BATCH) {
        let fetched = blobs.get_many(chunk).await?;
        for (&id, data) in chunk.iter().zip(fetched) {
            let bytes = data.ok_or_else(|| Error::Internal(format!("tree {id} is missing")))?;
            let tree = Tree::decode(&bytes).map_err(|e| Error::Internal(format!("tree {id}: {e}")))?;
            out.push((id, Arc::new(tree)));
        }
    }
    Ok(out)
}

/// Bounded FIFO base cache used while spooling compressed trees during [`plan_with_options`].
struct OnlineBaseCache {
    data: HashMap<ObjectId, Bytes>,
    order: VecDeque<ObjectId>,
    bytes: usize,
    limit: usize,
}

impl OnlineBaseCache {
    fn new(limit: usize) -> Self {
        Self {
            data: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            limit,
        }
    }

    fn get(&self, id: &ObjectId) -> Option<Bytes> {
        self.data.get(id).cloned()
    }

    fn insert(&mut self, id: ObjectId, content: Bytes) {
        if content.len() > crate::delta::MAX_DELTA_INPUT || content.len() > self.limit {
            return;
        }
        if self.data.contains_key(&id) {
            return;
        }
        self.bytes += content.len();
        self.data.insert(id, content);
        self.order.push_back(id);
        while self.bytes > self.limit {
            let Some(old) = self.order.pop_front() else { break };
            if let Some(c) = self.data.remove(&old) {
                self.bytes -= c.len();
            }
        }
    }
}

/// Encodes and spools trees in one pass during [`plan_with_options`] so trees are never read
/// from storage a second time during [`write_pack`].
struct TreeSpoolBuilder<'a> {
    spool: TreeSpool,
    writer: PackWriter,
    objects: Objects<'a>,
    opts: PackOptions,
    depth: HashMap<ObjectId, u8>,
    written: HashMap<ObjectId, u64>,
    bases: OnlineBaseCache,
    count: usize,
    workers: usize,
}

impl<'a> TreeSpoolBuilder<'a> {
    fn new(meta: &'a dyn MetaStore, blobs: &'a dyn BlobStore, repo: &'a str, opts: PackOptions) -> Self {
        Self {
            spool: TreeSpool::new(),
            writer: PackWriter::new_section(),
            objects: Objects::new(meta, blobs, repo),
            opts,
            depth: HashMap::new(),
            written: HashMap::new(),
            bases: OnlineBaseCache::new(TREE_BASE_BYTES),
            count: 0,
            workers: cpu_workers(),
        }
    }

    async fn flush(&mut self, items: Vec<PendingTree>, window_trees: &HashMap<ObjectId, Arc<Tree>>) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut iter = items.into_iter();
        loop {
            let batch: Vec<_> = iter.by_ref().take(TREE_BATCH).collect();
            if batch.is_empty() {
                break;
            }
            let mut outside_ids: Vec<ObjectId> = batch
                .iter()
                .filter_map(|(_, base, _)| base.filter(|(_, is_out)| self.opts.thin && *is_out).map(|(b, _)| b))
                .collect();
            outside_ids.sort_unstable();
            outside_ids.dedup();
            let mut outside_trees: Vec<(ObjectId, Arc<Tree>)> = Vec::with_capacity(outside_ids.len());
            let mut missing_outside: Vec<ObjectId> = Vec::new();
            for id in outside_ids {
                if let Some(t) = window_trees.get(&id) {
                    outside_trees.push((id, t.clone()));
                } else {
                    missing_outside.push(id);
                }
            }
            if !missing_outside.is_empty() {
                outside_trees.extend(load_trees_batch(self.objects.blobs, &missing_outside).await?);
            }
            let all_trees: Vec<&Tree> = batch
                .iter()
                .map(|(_, _, t)| t.as_ref())
                .chain(outside_trees.iter().map(|(_, t)| t.as_ref()))
                .collect();
            let sha_bases: Vec<ObjectId> = batch
                .iter()
                .filter_map(|(_, base, _)| {
                    base.and_then(|(b, is_out)| {
                        if (is_out && self.opts.thin) || (!is_out && !self.opts.ofs) {
                            Some(b)
                        } else {
                            None
                        }
                    })
                })
                .collect();
            self.objects.prefetch_entries(&all_trees, &sha_bases).await?;
            let mut outside_bodies: HashMap<ObjectId, (Bytes, [u8; 20])> = HashMap::with_capacity(outside_trees.len());
            for (b, tree) in &outside_trees {
                let bytes = Bytes::from(self.objects.tree(*b, tree).await?);
                let sha = self.objects.tree_sha(*b).await?;
                outside_bodies.insert(*b, (bytes, sha));
            }
            type SpoolTreeJob = (ObjectId, Bytes, Option<(ObjectId, Bytes, Option<[u8; 20]>, u8)>);
            let mut jobs: Vec<SpoolTreeJob> = Vec::with_capacity(batch.len());
            // Track depths optimistically within this batch; corrected to 0 if Prepared::Whole.
            for (t, base, tree) in batch {
                let body = Bytes::from(self.objects.tree(t, &tree).await?);
                let base_info = match base {
                    Some((b, true)) if self.opts.thin => outside_bodies
                        .get(&b)
                        .map(|(bytes, sha)| (b, bytes.clone(), Some(*sha), 1u8)),
                    Some((b, false)) => {
                        let parent_depth = self.depth.get(&b).copied();
                        if let Some(d) = parent_depth
                            && (d as usize) < MAX_DELTA_DEPTH
                            && let Some(bytes) = self.bases.get(&b)
                        {
                            let sha = match self.opts.ofs {
                                true => None,
                                false => Some(self.objects.tree_sha(b).await?),
                            };
                            Some((b, bytes, sha, d + 1))
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                let next_depth = base_info.as_ref().map_or(0, |(_, _, _, d)| *d);
                self.depth.insert(t, next_depth);
                self.bases.insert(t, body.clone());
                jobs.push((t, body, base_info));
            }
            let mut subchunks: Vec<Vec<SpoolTreeJob>> = Vec::with_capacity(jobs.len().div_ceil(TREE_CPU_CHUNK));
            let mut it = jobs.into_iter();
            loop {
                let chunk: Vec<SpoolTreeJob> = it.by_ref().take(TREE_CPU_CHUNK).collect();
                if chunk.is_empty() {
                    break;
                }
                subchunks.push(chunk);
            }
            let mut prepared_batches = std::pin::pin!(
                futures::stream::iter(subchunks)
                    .map(|chunk| async move {
                        tokio::task::spawn_blocking(move || {
                            chunk
                                .into_iter()
                                .map(|(t, body, base_info)| {
                                    let prepared = Prepared::build(
                                        Kind::Tree,
                                        &body,
                                        base_info.as_ref().map(|(_, bytes, _, _)| &bytes[..]),
                                    );
                                    let meta = base_info.map(|(b, _, sha, _)| (b, sha));
                                    (t, prepared, meta)
                                })
                                .collect::<Vec<_>>()
                        })
                        .await
                        .map_err(|e| Error::Internal(format!("tree pack worker failed: {e}")))
                    })
                    .buffered(self.workers)
            );
            while let Some(prepared_chunk) = prepared_batches.try_next().await? {
                for (t, prepared, base_meta) in prepared_chunk {
                    if matches!(prepared, Prepared::Whole { .. }) {
                        self.depth.insert(t, 0);
                    }
                    let at = self.writer.offset();
                    let (ofs_base, ref_sha) = match base_meta {
                        Some((bid, sha)) => {
                            let off = self.written.get(&bid).copied().filter(|_| self.opts.ofs);
                            (off, sha)
                        }
                        None => (None, None),
                    };
                    let entry = self.writer.write_prepared(&prepared, ofs_base, ref_sha.as_ref());
                    self.written.insert(t, at);
                    self.spool.write(&entry)?;
                    self.count += 1;
                }
            }
        }
        Ok(())
    }
}

/// Deduplication and base-pairing state for the newest-first tree walk.
///
/// Walking newest commits first matches Scion's repacked delta layout (newer versions whole,
/// older versions as deltas against newer ones). Tracking `fully_walked` separately from
/// `compared_one` / `compared_many` guarantees that reverted trees are still walked against any
/// older parent or empty base set without missing reachable objects.
#[derive(Default)]
struct WalkState {
    emitted_trees: HashSet<ObjectId>,
    emitted_files: HashSet<ObjectId>,
    fully_walked: HashSet<ObjectId>,
    compared_one: HashSet<(ObjectId, ObjectId)>,
    compared_many: HashSet<(ObjectId, Vec<ObjectId>)>,
    /// Older in-pack tree -> newer in-pack tree already emitted earlier.
    tree_delta_base: HashMap<ObjectId, ObjectId>,
    /// Older in-pack file -> newer in-pack file already emitted earlier.
    file_delta_base: HashMap<ObjectId, ObjectId>,
}

type TreeBase = (ObjectId, bool, Option<Arc<GitlinkNode>>);
type TreeWalkJob = (ObjectId, Vec<TreeBase>, Option<Arc<GitlinkNode>>);
type BaseEntryMap<'a> = (HashMap<&'a str, &'a TreeEntry>, bool, Option<&'a Arc<GitlinkNode>>);

impl WalkState {
    fn normalized_bases(bases: &[TreeBase]) -> Vec<ObjectId> {
        let mut ids: Vec<ObjectId> = bases.iter().map(|(id, _, _)| *id).collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    fn already_walked(&self, tree: ObjectId, bases: &[TreeBase]) -> bool {
        if self.fully_walked.contains(&tree) {
            return true;
        }
        if bases.is_empty() {
            return false;
        }
        if bases.len() == 1 {
            return self.compared_one.contains(&(tree, bases[0].0));
        }
        let ids = Self::normalized_bases(bases);
        if ids.len() == 1 {
            self.compared_one.contains(&(tree, ids[0]))
        } else {
            self.compared_many.contains(&(tree, ids))
        }
    }

    fn mark_walked(&mut self, tree: ObjectId, bases: &[TreeBase]) -> bool {
        if self.fully_walked.contains(&tree) {
            return false;
        }
        if bases.is_empty() {
            return self.fully_walked.insert(tree);
        }
        if bases.len() == 1 {
            return self.compared_one.insert((tree, bases[0].0));
        }
        let ids = Self::normalized_bases(bases);
        if ids.len() == 1 {
            self.compared_one.insert((tree, ids[0]))
        } else {
            self.compared_many.insert((tree, ids))
        }
    }
}

/// Loads all trees needed by a window of commits level by level using batched [`BlobStore::get_many`],
/// sharing decoded trees across commits in the window and skipping subtrees already walked.
async fn prefetch_window_trees(
    blobs: &dyn BlobStore,
    window: &[TreeWalkJob],
    walk: &WalkState,
) -> Result<HashMap<ObjectId, Arc<Tree>>> {
    let mut loaded: HashMap<ObjectId, Arc<Tree>> = HashMap::new();
    let mut seen_full: HashSet<ObjectId> = HashSet::new();
    let mut seen_one: HashSet<(ObjectId, ObjectId)> = HashSet::new();
    let mut seen_many: HashSet<(ObjectId, Vec<ObjectId>)> = HashSet::new();
    let mut level: Vec<TreeWalkJob> = window.to_vec();
    while !level.is_empty() {
        let mut active: Vec<TreeWalkJob> = Vec::new();
        let mut to_load: Vec<ObjectId> = Vec::new();
        let mut queued: HashSet<ObjectId> = HashSet::new();
        for (tree, bases, overlay) in level {
            if bases
                .iter()
                .any(|(b, _, b_ov)| *b == tree && GitlinkNode::covers_tree(overlay.as_deref(), b_ov.as_deref()))
            {
                continue;
            }
            let has_overlay = overlay.is_some() || bases.iter().any(|(_, _, b_ov)| b_ov.is_some());
            if !has_overlay && walk.already_walked(tree, &bases) {
                continue;
            }
            if !has_overlay {
                let fresh = if bases.is_empty() {
                    seen_full.insert(tree)
                } else if bases.len() == 1 {
                    !seen_full.contains(&tree) && seen_one.insert((tree, bases[0].0))
                } else {
                    let ids = WalkState::normalized_bases(&bases);
                    if seen_full.contains(&tree) {
                        false
                    } else if ids.len() == 1 {
                        seen_one.insert((tree, ids[0]))
                    } else {
                        seen_many.insert((tree, ids))
                    }
                };
                if !fresh {
                    continue;
                }
            }
            if !loaded.contains_key(&tree) && queued.insert(tree) {
                to_load.push(tree);
            }
            for (b, _, _) in &bases {
                if !loaded.contains_key(b) && queued.insert(*b) {
                    to_load.push(*b);
                }
            }
            active.push((tree, bases, overlay));
        }
        if !to_load.is_empty() {
            for (id, t) in load_trees_batch(blobs, &to_load).await? {
                loaded.insert(id, t);
            }
        }
        let mut next: Vec<TreeWalkJob> = Vec::new();
        for (tree, bases, overlay) in active {
            let t = &loaded[&tree];
            let mut base_entries: Vec<BaseEntryMap<'_>> = Vec::with_capacity(bases.len());
            for (b, is_have, b_ov) in &bases {
                let bt = &loaded[b];
                base_entries.push((
                    bt.entries().iter().map(|e| (e.name.as_str(), e)).collect(),
                    *is_have,
                    b_ov.as_ref(),
                ));
            }
            for e in t.entries() {
                if e.mode != EntryMode::Tree {
                    continue;
                }
                let child_ov = overlay.as_ref().and_then(|n| n.dirs.get(&e.name)).cloned();
                let same: Vec<(&TreeEntry, bool, Option<Arc<GitlinkNode>>)> = base_entries
                    .iter()
                    .filter_map(|(m, is_have, b_ov)| {
                        m.get(e.name.as_str())
                            .copied()
                            .map(|te| (te, *is_have, b_ov.and_then(|n| n.dirs.get(&e.name)).cloned()))
                    })
                    .collect();
                if same.iter().any(|(b, _, b_child_ov)| {
                    b.id == e.id
                        && b.mode == EntryMode::Tree
                        && GitlinkNode::covers_tree(child_ov.as_deref(), b_child_ov.as_deref())
                }) {
                    continue;
                }
                let sub: Vec<TreeBase> = same
                    .into_iter()
                    .filter(|(b, _, _)| b.mode == EntryMode::Tree)
                    .map(|(b, is_have, b_child_ov)| (b.id, is_have, b_child_ov))
                    .collect();
                next.push((e.id, sub, child_ov));
            }
        }
        level = next;
    }
    Ok(loaded)
}

type PendingTree = (ObjectId, Option<(ObjectId, bool)>, Arc<Tree>);

/// Walks one commit's trees newest-first against `window_trees`, collecting newly emitted trees
/// (for spooling or `plan.trees`) and files (for `plan.files`).
#[allow(clippy::too_many_arguments)]
async fn walk_tree_newest_first(
    blobs: &dyn BlobStore,
    window_trees: &mut HashMap<ObjectId, Arc<Tree>>,
    root: ObjectId,
    root_bases: Vec<TreeBase>,
    root_overlay: Option<Arc<GitlinkNode>>,
    filter: Filter,
    walk: &mut WalkState,
    plan: &mut Plan,
    pending_trees: Option<&mut Vec<PendingTree>>,
) -> Result<()> {
    let mut pending_trees = pending_trees;
    let mut stack = vec![(root, root_bases, root_overlay)];
    while let Some((tree, bases, overlay)) = stack.pop() {
        if bases
            .iter()
            .any(|(b, _, b_ov)| *b == tree && GitlinkNode::covers_tree(overlay.as_deref(), b_ov.as_deref()))
        {
            continue;
        }
        let any_base_overlay = bases.iter().any(|(_, _, b_ov)| b_ov.is_some());
        if overlay.is_none() && !any_base_overlay && !walk.mark_walked(tree, &bases) {
            continue;
        }
        let t = match window_trees.get(&tree) {
            Some(t) => t.clone(),
            None => {
                let loaded = Arc::new(load_tree(blobs, tree).await?);
                window_trees.insert(tree, loaded.clone());
                loaded
            }
        };
        if overlay.is_none() {
            // Record this newer tree as the in-pack delta base for any older in-pack parent tree
            // that is also emitted as a normal (non-overlaid) Scion tree.
            for (b, is_have, b_ov) in &bases {
                if !is_have && b_ov.is_none() && *b != tree && !walk.emitted_trees.contains(b) {
                    walk.tree_delta_base.entry(*b).or_insert(tree);
                }
            }
            if walk.emitted_trees.insert(tree) {
                let chosen_base = match walk.tree_delta_base.remove(&tree) {
                    Some(b) => Some((b, false)),
                    None => bases
                        .iter()
                        .find(|(b, is_have, b_ov)| *is_have && b_ov.is_none() && !walk.emitted_trees.contains(b))
                        .map(|(b, _, _)| (*b, true)),
                };
                if let Some(pending) = pending_trees.as_mut() {
                    pending.push((tree, chosen_base, t.clone()));
                } else {
                    plan.trees.push((tree, chosen_base.map(|(b, _)| b)));
                }
            }
        }
        let mut base_trees: Vec<(Arc<Tree>, bool, Option<Arc<GitlinkNode>>)> = Vec::with_capacity(bases.len());
        for (b, is_have, b_ov) in bases {
            let bt = match window_trees.get(&b) {
                Some(bt) => bt.clone(),
                None => {
                    let loaded = Arc::new(load_tree(blobs, b).await?);
                    window_trees.insert(b, loaded.clone());
                    loaded
                }
            };
            base_trees.push((bt, is_have, b_ov));
        }
        let base_maps: Vec<BaseEntryMap<'_>> = base_trees
            .iter()
            .map(|(bt, is_have, b_ov)| {
                (
                    bt.entries().iter().map(|e| (e.name.as_str(), e)).collect(),
                    *is_have,
                    b_ov.as_ref(),
                )
            })
            .collect();
        for e in t.entries() {
            if e.mode == EntryMode::Tree {
                let child_ov = overlay.as_ref().and_then(|n| n.dirs.get(&e.name)).cloned();
                let same: Vec<(&TreeEntry, bool, Option<Arc<GitlinkNode>>)> = base_maps
                    .iter()
                    .filter_map(|(m, is_have, b_ov)| {
                        m.get(e.name.as_str())
                            .copied()
                            .map(|te| (te, *is_have, b_ov.and_then(|n| n.dirs.get(&e.name)).cloned()))
                    })
                    .collect();
                if same.iter().any(|(b, _, b_child_ov)| {
                    b.id == e.id
                        && b.mode == EntryMode::Tree
                        && GitlinkNode::covers_tree(child_ov.as_deref(), b_child_ov.as_deref())
                }) {
                    continue;
                }
                let sub: Vec<TreeBase> = same
                    .into_iter()
                    .filter(|(b, _, _)| b.mode == EntryMode::Tree)
                    .map(|(b, is_have, b_child_ov)| (b.id, is_have, b_child_ov))
                    .collect();
                stack.push((e.id, sub, child_ov));
            } else {
                let same: Vec<(&TreeEntry, bool)> = base_maps
                    .iter()
                    .filter_map(|(m, is_have, _)| m.get(e.name.as_str()).copied().map(|te| (te, *is_have)))
                    .collect();
                if same.iter().any(|(b, _)| b.id == e.id && b.mode != EntryMode::Tree) {
                    continue;
                }
                if filter.keeps(e.size) {
                    for &(b, is_have) in &same {
                        if !is_have && b.mode != EntryMode::Tree && b.id != e.id && !walk.emitted_files.contains(&b.id)
                        {
                            walk.file_delta_base.entry(b.id).or_insert(e.id);
                        }
                    }
                    if walk.emitted_files.insert(e.id) {
                        check_blob(e.id)?;
                        let base = walk.file_delta_base.remove(&e.id).or_else(|| {
                            same.iter()
                                .find(|(b, is_have)| *is_have && b.mode != EntryMode::Tree)
                                .map(|(b, _)| b.id)
                        });
                        plan.files.push((e.id, base));
                        plan.file_sizes.push(e.size);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Batched lookup of derived `git-gitlinks` entries for commits in this fetch.
async fn load_commit_gitlinks(
    meta: &dyn MetaStore,
    repo: &str,
    ids: &[ObjectId],
) -> Result<HashMap<ObjectId, Arc<GitlinkNode>>> {
    let mut out = HashMap::new();
    for chunk in ids.chunks(1000) {
        let keys: Vec<Vec<u8>> = chunk.iter().map(|id| id.to_bytes().to_vec()).collect();
        let values = meta
            .get_derived_many(repo, GIT_GITLINKS_KIND, GIT_OBJECT_VERSION, &keys)
            .await?;
        for (&id, value) in chunk.iter().zip(values) {
            if let Some(raw) = value {
                let map = decode_gitlinks(&raw)?;
                if !map.is_empty() {
                    out.insert(id, Arc::new(GitlinkNode::from_map(&map)));
                }
            }
        }
    }
    Ok(out)
}

/// Chooses the objects to send (design §4), newest commit first, matching Scion's repacked delta
/// order.
pub async fn plan(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    wants: &Wants,
    haves: &[ObjectId],
    cut: &HashSet<ObjectId>,
    filter: Filter,
) -> Result<Plan> {
    plan_inner(meta, blobs, repo, wants, haves, cut, filter, None).await
}

/// Like [`plan`], and encodes/spools trees in the same pass using `opts` so [`write_pack`]
/// streams them directly without re-reading every tree from storage.
#[allow(clippy::too_many_arguments)]
pub async fn plan_with_options(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    wants: &Wants,
    haves: &[ObjectId],
    cut: &HashSet<ObjectId>,
    filter: Filter,
    opts: PackOptions,
) -> Result<Plan> {
    plan_inner(meta, blobs, repo, wants, haves, cut, filter, Some(opts)).await
}

#[allow(clippy::too_many_arguments)]
async fn plan_inner(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    wants: &Wants,
    haves: &[ObjectId],
    cut: &HashSet<ObjectId>,
    filter: Filter,
    spool_opts: Option<PackOptions>,
) -> Result<Plan> {
    let mut recs = Records::new(meta, repo);
    let commits = commits(&mut recs, &wants.commits, haves, cut).await?;
    // The packs of the commits and their root trees mostly hold the rest of what they changed.
    let ids: Vec<ObjectId> = commits.iter().flat_map(|c| [c.id, c.root_tree]).collect();
    blobs.prefetch(&ids).await?;
    let wanted_commits: HashSet<ObjectId> = commits.iter().map(|c| c.id).collect();
    let roots: HashMap<ObjectId, ObjectId> = commits.iter().map(|c| (c.id, c.root_tree)).collect();
    let mut gitlink_lookup_ids: Vec<ObjectId> = commits
        .iter()
        .flat_map(|c| {
            let ps: &[ObjectId] = if cut.contains(&c.id) { &[] } else { &c.parents };
            std::iter::once(c.id).chain(ps.iter().copied())
        })
        .collect();
    gitlink_lookup_ids.sort_unstable();
    gitlink_lookup_ids.dedup();
    let commit_gitlinks = load_commit_gitlinks(meta, repo, &gitlink_lookup_ids).await?;
    let mut have_gitlink_roots: HashMap<ObjectId, ObjectId> = HashMap::new();
    let mut jobs: Vec<TreeWalkJob> = Vec::with_capacity(commits.len());
    for c in &commits {
        // A shallow commit's parents are not on the client: its whole tree goes.
        let parents: &[ObjectId] = if cut.contains(&c.id) { &[] } else { &c.parents };
        let mut parent_trees: Vec<TreeBase> = Vec::with_capacity(parents.len());
        for p in parents {
            let is_have = !wanted_commits.contains(p);
            let root = match roots.get(p) {
                Some(r) => *r,
                None => recs.get(*p).await?.root_tree,
            };
            let p_ov = commit_gitlinks.get(p).cloned();
            if is_have && p_ov.is_some() {
                have_gitlink_roots.insert(*p, root);
            }
            parent_trees.push((root, is_have, p_ov));
        }
        jobs.push((c.root_tree, parent_trees, commit_gitlinks.get(&c.id).cloned()));
    }
    drop(recs);
    drop(roots);
    drop(wanted_commits);

    let mut plan = Plan {
        tags: wants.tags.clone(),
        ..Plan::default()
    };
    let mut walk = WalkState::default();
    let mut spooler = spool_opts.map(|opts| TreeSpoolBuilder::new(meta, blobs, repo, opts));

    // Trees a partial clone asks for go whole, as roots without parents.
    if !wants.trees.is_empty() {
        let roots_wanted: Vec<TreeWalkJob> = wants.trees.iter().map(|t| (*t, Vec::new(), None)).collect();
        let mut window_trees = prefetch_window_trees(blobs, &roots_wanted, &walk).await?;
        let mut pending = spooler.as_ref().map(|_| Vec::new());
        for (tree, bases, overlay) in roots_wanted {
            walk_tree_newest_first(
                blobs,
                &mut window_trees,
                tree,
                bases,
                overlay,
                filter,
                &mut walk,
                &mut plan,
                pending.as_mut(),
            )
            .await?;
        }
        if let (Some(s), Some(items)) = (spooler.as_mut(), pending) {
            s.flush(items, &window_trees).await?;
        }
    }
    for f in &wants.files {
        if walk.emitted_files.insert(*f) {
            check_blob(*f)?;
            plan.files.push((*f, None));
            plan.file_sizes.push(0);
        }
    }
    for chunk in jobs.chunks(COMMIT_WINDOW) {
        let mut window_trees = prefetch_window_trees(blobs, chunk, &walk).await?;
        let mut pending = spooler.as_ref().map(|_| Vec::new());
        for (root, bases, overlay) in chunk {
            walk_tree_newest_first(
                blobs,
                &mut window_trees,
                *root,
                bases.clone(),
                overlay.clone(),
                filter,
                &mut walk,
                &mut plan,
                pending.as_mut(),
            )
            .await?;
        }
        if let (Some(s), Some(items)) = (spooler.as_mut(), pending) {
            s.flush(items, &window_trees).await?;
        }
    }
    if !commit_gitlinks.is_empty() {
        let mut fallback_objects;
        let objects = match spooler.as_mut() {
            Some(s) => &mut s.objects,
            None => {
                fallback_objects = Objects::new(meta, blobs, repo);
                &mut fallback_objects
            }
        };
        let mut seen_extra: HashSet<[u8; 20]> = HashSet::new();
        for (have_id, have_root) in have_gitlink_roots {
            if let Some(node) = commit_gitlinks.get(&have_id) {
                let (_, built) = objects.overlaid_trees(have_root, node).await?;
                for (sha, _) in built {
                    seen_extra.insert(sha);
                }
            }
        }
        for c in &commits {
            if let Some(node) = commit_gitlinks.get(&c.id) {
                let (root_sha, built) = objects.overlaid_trees(c.root_tree, node).await?;
                plan.overlaid_roots.insert(c.id, root_sha);
                for (sha, body) in built {
                    if seen_extra.insert(sha) {
                        plan.extra_trees.push((sha, Bytes::from(body)));
                    }
                }
            }
        }
    }
    if let Some(s) = spooler {
        plan.spooled_trees = s.count;
        plan.tree_spool = Some(s.spool);
    }
    plan.commits = commits;
    Ok(plan)
}

/// The shallow boundary of a fetch: the commits whose parents are not sent, and the
/// `shallow` and `unshallow` lines that tell the client.
#[derive(Debug, Default)]
pub struct Shallow {
    /// Commits whose parents the walk does not follow: the new boundary, and every shallow
    /// commit of the client (it has no parents of them, whatever the haves say).
    pub cut: HashSet<ObjectId>,
    /// The parents of client commits that stop being shallow: wanted too.
    pub more_wants: Vec<ObjectId>,
    pub shallow: Vec<[u8; 20]>,
    pub unshallow: Vec<[u8; 20]>,
}

/// Computes the boundary. A client's shallow commit that `deepen` reaches past is an
/// `unshallow` line, and its parents are wanted; a new boundary commit with parents is a
/// `shallow` line.
pub async fn shallow(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    wants: &[ObjectId],
    client: &[([u8; 20], ObjectId)],
    deepen: Option<Deepen>,
) -> Result<Shallow> {
    let client_ids: HashSet<ObjectId> = client.iter().map(|(_, id)| *id).collect();
    let Some(deepen) = deepen else {
        return Ok(Shallow {
            cut: client_ids,
            ..Default::default()
        });
    };
    // A walk from the wants, level by level: `inside` are the commits whose parents are sent
    let mut inside: HashSet<ObjectId> = HashSet::new();
    let mut boundary: Vec<ObjectId> = Vec::new();
    let mut seen: HashSet<ObjectId> = wants.iter().copied().collect();
    let mut level: Vec<ObjectId> = wants.to_vec();
    let mut depth = 1u32;
    while !level.is_empty() {
        let mut next = Vec::new();
        for id in level {
            let rec = record(meta, repo, id).await?;
            let keep = match deepen {
                Deepen::Depth(n) => depth < n,
                Deepen::Since(t) => {
                    let mut all = true;
                    for p in &rec.parents {
                        let cs = scion_query::load_changeset(blobs, *p).await?;
                        all &= cs.committer.time_ms.div_euclid(1000) >= t;
                    }
                    all
                }
            };
            if !keep {
                if !rec.parents.is_empty() {
                    boundary.push(id);
                }
                continue;
            }
            inside.insert(id);
            for p in &rec.parents {
                if seen.insert(*p) {
                    next.push(*p);
                }
            }
        }
        level = next;
        depth = depth.saturating_add(1);
    }
    let mut objects = Objects::new(meta, blobs, repo);
    objects.prefetch(&boundary, &[]).await?;
    let mut out = Shallow::default();
    for id in boundary {
        out.cut.insert(id);
        if !client_ids.contains(&id) {
            out.shallow.push(objects.commit_sha(id).await?);
        }
    }
    for (sha, id) in client {
        out.cut.insert(*id);
        if inside.contains(id) {
            out.unshallow.push(*sha);
            out.more_wants.extend(record(meta, repo, *id).await?.parents);
        }
    }
    Ok(out)
}

/// Refuses a pack with redacted files: their git SHAs cover content nobody may read any more.
pub async fn check_redactions(meta: &dyn MetaStore, repo: &str, files: &[(ObjectId, Option<ObjectId>)]) -> Result<()> {
    let files: Vec<ObjectId> = files.iter().map(|(id, _)| *id).collect();
    for chunk in files.chunks(1000) {
        let found = meta.get_redactions(repo, chunk).await?;
        if let Some(r) = found.iter().find(|r| r.active) {
            return Err(Error::Unservable(format!(
                "file {} was redacted ({}); git cannot fetch history that contains it, use scn",
                r.id, r.redaction_id
            )));
        }
    }
    Ok(())
}

/// Sends pack data, coalescing small entries into full 64 KiB side-band packets when the client
/// asked for side bands.
pub struct Out {
    tx: mpsc::Sender<Bytes>,
    side_band: bool,
    progress: bool,
    buf: Mutex<BytesMut>,
    started: tokio::time::Instant,
    last_sent_ms: std::sync::atomic::AtomicU64,
}

impl Out {
    pub fn new(tx: mpsc::Sender<Bytes>, side_band: bool, progress: bool) -> Self {
        Self::with_started(tx, side_band, progress, tokio::time::Instant::now())
    }

    pub fn with_started(
        tx: mpsc::Sender<Bytes>,
        side_band: bool,
        progress: bool,
        started: tokio::time::Instant,
    ) -> Self {
        Self {
            tx,
            side_band,
            progress,
            buf: Mutex::new(if side_band {
                BytesMut::with_capacity(MAX_BAND_DATA)
            } else {
                BytesMut::new()
            }),
            started,
            last_sent_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn mark_sent(&self) {
        self.last_sent_ms
            .store(self.elapsed_ms(), std::sync::atomic::Ordering::Relaxed);
    }

    /// How long since the last frame was queued onto the response stream.
    pub fn idle_for(&self) -> std::time::Duration {
        let last = self.last_sent_ms.load(std::sync::atomic::Ordering::Relaxed);
        std::time::Duration::from_millis(self.elapsed_ms().saturating_sub(last))
    }

    /// Emits an empty side-band-2 keepalive packet (`0005\x02`) if side-bands are active and the
    /// channel is not already backpressured with queued pack data.
    pub fn try_keepalive(&self) {
        if !self.side_band {
            return;
        }
        if self.tx.try_send(pkt::band(2, b"")).is_ok() {
            self.mark_sent();
        }
    }

    /// Sends bytes as they are (`false` when the client went away).
    pub async fn raw(&self, b: Bytes) -> bool {
        let ok = self.tx.send(b).await.is_ok();
        if ok {
            self.mark_sent();
        }
        ok
    }

    pub async fn data(&self, b: Bytes) -> bool {
        if !self.side_band {
            return self.raw(b).await;
        }
        let frames: Vec<Bytes> = {
            let mut buf = self.buf.lock().unwrap_or_else(|e| e.into_inner());
            buf.extend_from_slice(&b);
            let mut ready = Vec::new();
            while buf.len() >= MAX_BAND_DATA {
                let chunk = buf.split_to(MAX_BAND_DATA);
                ready.push(pkt::band(1, &chunk));
            }
            ready
        };
        for frame in frames {
            if !self.raw(frame).await {
                return false;
            }
        }
        true
    }

    /// Flushes any buffered side-band pack data before sending progress, error, or flush packets.
    pub async fn flush_data(&self) -> bool {
        if !self.side_band {
            return true;
        }
        let rest = {
            let mut buf = self.buf.lock().unwrap_or_else(|e| e.into_inner());
            if buf.is_empty() {
                return true;
            }
            buf.split().freeze()
        };
        for chunk in rest.chunks(MAX_BAND_DATA) {
            if !self.raw(pkt::band(1, chunk)).await {
                return false;
            }
        }
        true
    }

    pub async fn progress(&self, msg: &str) -> bool {
        if !self.side_band || !self.progress {
            return true;
        }
        if !self.flush_data().await {
            return false;
        }
        self.raw(pkt::band(2, msg.as_bytes())).await
    }

    /// Reports an error the client prints as `remote: …`; without side bands the pack just ends.
    pub async fn error(&self, msg: &str) {
        if self.side_band {
            let _ = self.flush_data().await;
            let _ = self.raw(pkt::band(3, format!("{msg}\n").as_bytes())).await;
        }
    }

    pub async fn flush(&self) {
        if self.side_band {
            let _ = self.flush_data().await;
            let _ = self.raw(Bytes::from_static(pkt::FLUSH)).await;
        }
    }
}

/// Cached git blob SHAs from derived metadata, in one batched metadata lookup.
async fn cached_blob_shas(
    meta: &dyn MetaStore,
    repo: &str,
    ids: &[ObjectId],
) -> scion_store::Result<HashMap<ObjectId, [u8; 20]>> {
    let mut out = HashMap::new();
    for chunk in ids.chunks(1000) {
        let keys: Vec<Vec<u8>> = chunk.iter().map(|id| id.to_bytes().to_vec()).collect();
        let values = meta
            .get_derived_many(repo, scion_query::GIT_BLOB_KIND, scion_query::GIT_OBJECT_VERSION, &keys)
            .await?;
        for (&id, v) in chunk.iter().zip(values) {
            if let Some(sha) = v.and_then(|v| <[u8; 20]>::try_from(v.as_slice()).ok()) {
                out.insert(id, sha);
            }
        }
    }
    Ok(out)
}

/// How a pack may refer to other objects.
#[derive(Debug, Clone, Copy, Default)]
pub struct PackOptions {
    /// Deltas against objects the client has.
    pub thin: bool,
    /// Deltas naming earlier entries by offset (otherwise by SHA).
    pub ofs: bool,
}

/// What the cache of base contents may hold.
const RECENT_BYTES: usize = 48 << 20;
/// Maximum delta chain depth emitted in a pack (matching git's default `pack.depth = 50`), so
/// `git index-pack` resolves chains in parallel rather than chasing thousand-deep linear chains.
const MAX_DELTA_DEPTH: usize = 50;

/// Filters `(id, base)` pairs so no base appears later in the pack and no delta chain exceeds
/// [`MAX_DELTA_DEPTH`].
fn cap_delta_depth(
    items: &[(ObjectId, Option<ObjectId>)],
    planned: &HashSet<ObjectId>,
    thin: bool,
) -> Vec<(ObjectId, Option<ObjectId>)> {
    let mut depth: HashMap<ObjectId, usize> = HashMap::with_capacity(items.len());
    let mut out = Vec::with_capacity(items.len());
    for &(id, base) in items {
        let chosen = match base {
            Some(b) => match depth.get(&b).copied() {
                Some(d) if d < MAX_DELTA_DEPTH => Some((b, d + 1)),
                Some(_) => None,
                None if thin && !planned.contains(&b) => Some((b, 1)),
                None => None,
            },
            None => None,
        };
        match chosen {
            Some((b, d)) => {
                depth.insert(id, d);
                out.push((id, Some(b)));
            }
            None => {
                depth.insert(id, 0);
                out.push((id, None));
            }
        }
    }
    out
}

/// Reorders `(id, base)` file entries using Kahn's topological sort keyed by storage
/// `(pack_rank, offset)` so packs are scanned sequentially once while strictly preserving every
/// in-pack delta edge (`base` emitted before dependent).
fn order_files_by_pack(
    items: Vec<(ObjectId, Option<ObjectId>)>,
    sizes: &[u64],
    hints: &[Option<([u8; 32], u64)>],
) -> (Vec<(ObjectId, Option<ObjectId>)>, Vec<u64>) {
    if items.len() <= 1 || hints.iter().all(Option::is_none) {
        return (items, sizes.to_vec());
    }
    let n = items.len();
    let mut index_of: HashMap<ObjectId, usize> = HashMap::with_capacity(n);
    for (i, &(id, _)) in items.iter().enumerate() {
        index_of.insert(id, i);
    }
    let mut pack_rank: HashMap<[u8; 32], usize> = HashMap::new();
    for (i, hint) in hints.iter().enumerate() {
        if let Some((pack, _)) = hint {
            pack_rank.entry(*pack).or_insert(i);
        }
    }
    let key_of = |i: usize| -> (u8, usize, u64, usize) {
        match hints.get(i).and_then(|h| *h) {
            Some((pack, offset)) => (0, pack_rank[&pack], offset, i),
            None => (1, usize::MAX, i as u64, i),
        }
    };
    let mut in_deg = vec![0u32; n];
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, &(_, base)) in items.iter().enumerate() {
        if let Some(b) = base
            && let Some(&bi) = index_of.get(&b)
            && bi != i
        {
            in_deg[i] += 1;
            children[bi].push(i);
        }
    }
    let mut heap: BinaryHeap<std::cmp::Reverse<(u8, usize, u64, usize)>> = BinaryHeap::new();
    for (i, &deg) in in_deg.iter().enumerate() {
        if deg == 0 {
            heap.push(std::cmp::Reverse(key_of(i)));
        }
    }
    let mut out_items = Vec::with_capacity(n);
    let mut out_sizes = Vec::with_capacity(n);
    let mut emitted = vec![false; n];
    while let Some(std::cmp::Reverse((_, _, _, i))) = heap.pop() {
        emitted[i] = true;
        out_items.push(items[i]);
        out_sizes.push(sizes.get(i).copied().unwrap_or(0));
        for &c in &children[i] {
            in_deg[c] -= 1;
            if in_deg[c] == 0 {
                heap.push(std::cmp::Reverse(key_of(c)));
            }
        }
    }
    for (i, &done) in emitted.iter().enumerate() {
        if !done {
            out_items.push(items[i]);
            out_sizes.push(sizes.get(i).copied().unwrap_or(0));
        }
    }
    (out_items, out_sizes)
}

/// Holds recently read/built contents that a later entry in the same pack will delta against,
/// freeing each entry as soon as its last dependent consumes it, within a byte budget.
struct BaseCache {
    remaining: HashMap<ObjectId, usize>,
    data: HashMap<ObjectId, Bytes>,
    order: VecDeque<ObjectId>,
    bytes: usize,
}

impl BaseCache {
    fn for_plan(items: &[(ObjectId, Option<ObjectId>)]) -> Self {
        let mut seen = HashSet::with_capacity(items.len());
        let mut remaining = HashMap::new();
        for &(id, base) in items {
            if let Some(b) = base
                && seen.contains(&b)
            {
                *remaining.entry(b).or_insert(0) += 1;
            }
            seen.insert(id);
        }
        Self {
            remaining,
            data: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
        }
    }

    fn has_dependents(&self, id: &ObjectId) -> bool {
        self.remaining.contains_key(id)
    }

    fn insert(&mut self, id: ObjectId, content: Bytes) {
        if !self.remaining.contains_key(&id) || content.len() > crate::delta::MAX_DELTA_INPUT {
            return;
        }
        self.bytes += content.len();
        self.data.insert(id, content);
        self.order.push_back(id);
        while self.bytes > RECENT_BYTES {
            let Some(old) = self.order.pop_front() else { break };
            if let Some(c) = self.data.remove(&old) {
                self.bytes -= c.len();
            }
        }
    }

    fn take(&mut self, id: &ObjectId) -> Option<Bytes> {
        let left = self.remaining.get_mut(id)?;
        *left -= 1;
        if *left == 0 {
            self.remaining.remove(id);
            let c = self.data.remove(id)?;
            self.bytes -= c.len();
            Some(c)
        } else {
            self.data.get(id).cloned()
        }
    }
}

/// Tracks written pack offsets so deltas name only earlier entries (or thin-pack bases).
struct Deltas {
    opts: PackOptions,
    /// Everything the pack holds: a delta names one of them once it is written.
    planned: HashSet<ObjectId>,
    written: HashMap<ObjectId, u64>,
}

impl Deltas {
    /// Writes a pre-compressed entry for `id` and records its pack offset when `record_offset` is true.
    fn write_prepared_opt(
        &mut self,
        w: &mut PackWriter,
        id: ObjectId,
        prepared: &Prepared,
        base: Option<(ObjectId, Option<[u8; 20]>)>,
        record_offset: bool,
    ) -> Bytes {
        let at = w.offset();
        let (ofs_base, ref_sha) = match base {
            Some((bid, sha)) => {
                let off = self.written.get(&bid).copied().filter(|_| self.opts.ofs);
                (off, sha)
            }
            None => (None, None),
        };
        let entry = w.write_prepared(prepared, ofs_base, ref_sha.as_ref());
        if record_offset {
            self.written.insert(id, at);
        }
        entry
    }

    /// Writes a pre-compressed entry for `id` and records its pack offset.
    fn write_prepared(
        &mut self,
        w: &mut PackWriter,
        id: ObjectId,
        prepared: &Prepared,
        base: Option<(ObjectId, Option<[u8; 20]>)>,
    ) -> Bytes {
        self.write_prepared_opt(w, id, prepared, base, true)
    }

    /// Whether a delta may name `base`: it is in the pack (once written), or the client has it
    /// and takes a thin pack.
    fn can_name(&self, base: ObjectId) -> bool {
        self.planned.contains(&base) || self.opts.thin
    }

    /// Whether a delta against `base` names it by git SHA: a base in the pack is named by
    /// offset when the client takes ofs-deltas, so its SHA is not needed.
    fn by_ref(&self, base: ObjectId) -> bool {
        !(self.opts.ofs && self.planned.contains(&base))
    }
}

/// Loads a batch of changesets in one [`BlobStore::get_many`] call.
async fn load_changesets_batch(blobs: &dyn BlobStore, ids: &[ObjectId]) -> Result<Vec<Changeset>> {
    let fetched = blobs.get_many(ids).await?;
    let mut out = Vec::with_capacity(ids.len());
    for (&id, data) in ids.iter().zip(fetched) {
        let bytes = data.ok_or(Error::Query(scion_query::QueryError::MissingObject(id)))?;
        let cs =
            Changeset::decode(&bytes).map_err(|e| Error::Query(scion_query::QueryError::Corrupt(id, e.to_string())))?;
        out.push(cs);
    }
    Ok(out)
}

/// For any commits missing from `objects`'s derived SHA cache (for example repositories pushed
/// before `GIT_COMMIT_KIND` was written at push time), loads their changesets in batches and
/// extracts `git.sha1` into `objects` so `start` and `write_pack` avoid per-commit DB writes.
async fn populate_missing_commit_shas(
    blobs: &dyn BlobStore,
    objects: &mut Objects<'_>,
    commits: &[ChangesetRecord],
) -> Result<()> {
    let mut missing: Vec<ObjectId> = commits
        .iter()
        .flat_map(|c| std::iter::once(c.id).chain(c.parents.iter().copied()))
        .filter(|id| !objects.has_commit_sha(id))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    missing.sort_unstable();
    missing.dedup();
    for chunk in missing.chunks(COMMIT_GET_BATCH) {
        let loaded = load_changesets_batch(blobs, chunk).await?;
        for (&id, cs) in chunk.iter().zip(loaded) {
            if let Some(sha) = scion_query::git_sha_of(&cs) {
                objects.insert_commit_sha(id, sha);
            }
        }
    }
    Ok(())
}

/// A pack whose commits are built, up to a budget, before anything is
/// sent: a commit git cannot be given then fails the fetch with a plain error, not a broken pack.
pub struct Started<'a> {
    plan: Plan,
    objects: Objects<'a>,
    writer: PackWriter,
    head: Bytes,
    commits: Vec<Bytes>,
}

/// Starts the pack for this plan: builds its first commits, `budget` bytes of them.
pub async fn start<'a>(
    meta: &'a dyn MetaStore,
    blobs: &'a dyn BlobStore,
    repo: &'a str,
    plan: Plan,
    budget: usize,
) -> Result<Started<'a>> {
    let total = u32::try_from(plan.len()).map_err(|_| Error::Internal("too many objects".into()))?;
    let (mut writer, head) = PackWriter::new(total);
    let mut objects = Objects::new(meta, blobs, repo);
    let mut ids: Vec<ObjectId> = plan
        .commits
        .iter()
        .flat_map(|c| std::iter::once(c.id).chain(c.parents.iter().copied()))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let roots: Vec<ObjectId> = plan.commits.iter().map(|c| c.root_tree).collect();
    objects.prefetch(&ids, &roots).await?;
    for (&id, &sha) in &plan.overlaid_roots {
        objects.insert_overlaid_root_sha(id, sha);
    }
    populate_missing_commit_shas(blobs, &mut objects, &plan.commits).await?;
    let mut commits = Vec::new();
    let mut size = 0;
    if budget > 0 {
        for chunk in plan.commits.chunks(COMMIT_GET_BATCH) {
            if size >= budget {
                break;
            }
            let batch_ids: Vec<ObjectId> = chunk.iter().map(|c| c.id).collect();
            let loaded = load_changesets_batch(blobs, &batch_ids).await?;
            for (c, cs) in chunk.iter().zip(loaded) {
                if size >= budget {
                    break;
                }
                let entry = writer.object(Kind::Commit, &objects.commit_of(c, &cs).await?);
                size += entry.len();
                commits.push(entry);
            }
        }
    }
    Ok(Started {
        plan,
        objects,
        writer,
        head,
        commits,
    })
}

/// How a file entry's delta base (if any) will be obtained.
enum FileBasePlan {
    None,
    /// Earlier in `plan.files`: body comes from [`BaseCache`]; `need_sha` is true for ref-deltas.
    InPack {
        id: ObjectId,
        need_sha: bool,
    },
    /// Thin-pack base not in this pack: body and SHA are fetched from storage.
    Outside(ObjectId),
}

/// Writes a started pack. Returns early, with no error, when the client goes away.
pub async fn write_pack(started: Started<'_>, out: &Out, opts: PackOptions) -> Result<()> {
    let res = write_pack_inner(started, out, opts).await;
    let _ = out.flush_data().await;
    res
}

async fn write_pack_inner(started: Started<'_>, out: &Out, opts: PackOptions) -> Result<()> {
    let Started {
        mut plan,
        mut objects,
        writer: mut w,
        head,
        commits,
    } = started;
    let (meta, blobs, repo) = (objects.meta, objects.blobs, objects.repo);
    if !out
        .progress(&format!("Counting objects: {}, done.\n", plan.len()))
        .await
    {
        return Ok(());
    }
    if !out.data(head).await {
        return Ok(());
    }
    let built = commits.len();
    for entry in commits {
        if !out.data(entry).await {
            return Ok(());
        }
    }
    if built < plan.commits.len() {
        for chunk in plan.commits[built..].chunks(COMMIT_GET_BATCH) {
            let batch_ids: Vec<ObjectId> = chunk.iter().map(|c| c.id).collect();
            let loaded = load_changesets_batch(blobs, &batch_ids).await?;
            for (c, cs) in chunk.iter().zip(loaded) {
                let body = objects.commit_of(c, &cs).await?;
                if !out.data(w.object(Kind::Commit, &body)).await {
                    return Ok(());
                }
            }
        }
    }
    for t in &plan.tags {
        if !out.data(w.object(Kind::Tag, t)).await {
            return Ok(());
        }
    }
    // Commits are done; free commit records immediately.
    plan.commits.clear();
    plan.commits.shrink_to_fit();

    let workers = cpu_workers();
    let tree_spool = plan.tree_spool.take();
    if let Some(spool) = tree_spool {
        // Trees were already encoded and spooled during `plan_with_options`: drop `objects` now
        // so all SHA caches are freed before streaming trees and files.
        drop(objects);
        let trees_ok = scion_store::timed("trees", spool.stream_to(&mut w, out)).await?;
        if !trees_ok {
            return Ok(());
        }
    } else {
        // Fallback path when a caller constructed `Plan` via `upload::plan` without spooling.
        scion_store::timed("prefetch", async {
            let ids: Vec<ObjectId> = plan
                .trees
                .iter()
                .flat_map(|(id, base)| std::iter::once(*id).chain(*base))
                .collect();
            blobs.prefetch(&ids).await
        })
        .await?;
        let planned_trees: HashSet<ObjectId> = plan.trees.iter().map(|(id, _)| *id).collect();
        let mut d = Deltas {
            opts,
            planned: planned_trees,
            written: HashMap::new(),
        };
        let capped_trees = cap_delta_depth(&plan.trees, &d.planned, opts.thin);
        let mut tree_bases = BaseCache::for_plan(&capped_trees);
        let mut trees_seen: HashSet<ObjectId> = HashSet::with_capacity(capped_trees.len());
        let trees_ok = scion_store::timed("trees", async {
            for chunk in capped_trees.chunks(TREE_BATCH) {
                let ids: Vec<ObjectId> = chunk.iter().map(|(t, _)| *t).collect();
                let mut outside_ids: Vec<ObjectId> = chunk
                    .iter()
                    .filter_map(|(_, b)| b.filter(|b| opts.thin && !d.planned.contains(b)))
                    .collect();
                outside_ids.sort_unstable();
                outside_ids.dedup();
                let mut all_ids = ids.clone();
                all_ids.extend_from_slice(&outside_ids);
                let fetched_map: HashMap<ObjectId, Arc<Tree>> =
                    load_trees_batch(blobs, &all_ids).await?.into_iter().collect();
                let loaded: Vec<Arc<Tree>> = ids.iter().map(|id| fetched_map[id].clone()).collect();
                let outside_loaded: Vec<(ObjectId, Arc<Tree>)> =
                    outside_ids.iter().map(|id| (*id, fetched_map[id].clone())).collect();
                let all_trees: Vec<&Tree> = loaded
                    .iter()
                    .map(Arc::as_ref)
                    .chain(outside_loaded.iter().map(|(_, t)| t.as_ref()))
                    .collect();
                let sha_bases: Vec<ObjectId> = chunk
                    .iter()
                    .filter_map(|(_, b)| b.filter(|b| d.can_name(*b) && d.by_ref(*b)))
                    .collect();
                objects.prefetch_entries(&all_trees, &sha_bases).await?;
                let mut outside_bodies: HashMap<ObjectId, (Bytes, [u8; 20])> =
                    HashMap::with_capacity(outside_loaded.len());
                for (b, tree) in &outside_loaded {
                    let bytes = Bytes::from(objects.tree(*b, tree).await?);
                    let sha = objects.tree_sha(*b).await?;
                    outside_bodies.insert(*b, (bytes, sha));
                }
                type TreeJob = (ObjectId, Bytes, Option<(ObjectId, Bytes, Option<[u8; 20]>)>);
                let mut jobs: Vec<TreeJob> = Vec::with_capacity(chunk.len());
                for ((t, base), tree) in chunk.iter().zip(loaded) {
                    let body = Bytes::from(objects.tree(*t, &tree).await?);
                    let base_info = match base.filter(|b| d.can_name(*b)) {
                        Some(b) => {
                            if let Some((bytes, sha)) = outside_bodies.get(&b) {
                                Some((b, bytes.clone(), Some(*sha)))
                            } else if trees_seen.contains(&b) {
                                match tree_bases.take(&b) {
                                    Some(bytes) => {
                                        let sha = match d.by_ref(b) {
                                            true => Some(objects.tree_sha(b).await?),
                                            false => None,
                                        };
                                        Some((b, bytes, sha))
                                    }
                                    None => None,
                                }
                            } else {
                                None
                            }
                        }
                        None => None,
                    };
                    trees_seen.insert(*t);
                    tree_bases.insert(*t, body.clone());
                    jobs.push((*t, body, base_info));
                }
                let mut subchunks: Vec<Vec<TreeJob>> = Vec::with_capacity(jobs.len().div_ceil(TREE_CPU_CHUNK));
                let mut it = jobs.into_iter();
                loop {
                    let batch: Vec<TreeJob> = it.by_ref().take(TREE_CPU_CHUNK).collect();
                    if batch.is_empty() {
                        break;
                    }
                    subchunks.push(batch);
                }
                let mut prepared_batches = std::pin::pin!(
                    futures::stream::iter(subchunks)
                        .map(|batch| async move {
                            tokio::task::spawn_blocking(move || {
                                batch
                                    .into_iter()
                                    .map(|(t, body, base_info)| {
                                        let prepared = Prepared::build(
                                            Kind::Tree,
                                            &body,
                                            base_info.as_ref().map(|(_, bytes, _)| &bytes[..]),
                                        );
                                        let meta = base_info.map(|(b, _, sha)| (b, sha));
                                        (t, prepared, meta)
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .await
                            .map_err(|e| Error::Internal(format!("tree pack worker failed: {e}")))
                        })
                        .buffered(workers)
                );
                while let Some(batch) = prepared_batches.try_next().await? {
                    for (t, prepared, base_meta) in batch {
                        let entry = d.write_prepared(&mut w, t, &prepared, base_meta);
                        if !out.data(entry).await {
                            return Ok(false);
                        }
                    }
                }
            }
            Ok::<_, Error>(true)
        })
        .await?;
        if !trees_ok {
            return Ok(());
        }
        drop(objects);
        drop(tree_bases);
        plan.trees.clear();
        plan.trees.shrink_to_fit();
    }

    for (_, body) in &plan.extra_trees {
        if !out.data(w.object(Kind::Tree, body)).await {
            return Ok(());
        }
    }
    plan.extra_trees.clear();
    plan.extra_trees.shrink_to_fit();

    if plan.files.is_empty() {
        out.data(w.finish()).await;
        return Ok(());
    }

    scion_store::timed("prefetch", async {
        let ids: Vec<ObjectId> = plan
            .files
            .iter()
            .flat_map(|(id, base)| std::iter::once(*id).chain(*base))
            .collect();
        blobs.prefetch(&ids).await
    })
    .await?;

    // Files: reorder in pack-offset locality order (preserving every in-pack delta dependency),
    // prefetch 1 byte-bounded `get_many` batch ahead of bounded CPU compression workers.
    let planned_files: HashSet<ObjectId> = plan.files.iter().map(|(id, _)| *id).collect();
    let capped_files = cap_delta_depth(&plan.files, &planned_files, opts.thin);
    let file_ids: Vec<ObjectId> = capped_files.iter().map(|(id, _)| *id).collect();
    let hints = blobs.pack_order_hints(&file_ids);
    drop(file_ids);
    let (ordered_files, ordered_sizes) = order_files_by_pack(capped_files, &plan.file_sizes, &hints);
    drop(hints);
    let mut file_bases = BaseCache::for_plan(&ordered_files);
    let mut d = Deltas {
        opts,
        planned: planned_files,
        written: HashMap::new(),
    };
    let mut seen_files: HashSet<ObjectId> = HashSet::with_capacity(ordered_files.len());
    let mut wanted: Vec<(ObjectId, u64, bool, FileBasePlan)> = Vec::with_capacity(ordered_files.len());
    for (idx, &(id, base)) in ordered_files.iter().enumerate() {
        let base_plan = match base {
            Some(b) if seen_files.contains(&b) => FileBasePlan::InPack {
                id: b,
                need_sha: !opts.ofs,
            },
            Some(b) if opts.thin && !d.planned.contains(&b) => FileBasePlan::Outside(b),
            _ => FileBasePlan::None,
        };
        seen_files.insert(id);
        let size = ordered_sizes.get(idx).copied().unwrap_or(0);
        let record_offset = opts.ofs && file_bases.has_dependents(&id);
        wanted.push((id, size, record_offset, base_plan));
    }
    drop(seen_files);
    drop(ordered_files);
    drop(ordered_sizes);
    plan.files.clear();
    plan.files.shrink_to_fit();
    plan.file_sizes.clear();
    plan.file_sizes.shrink_to_fit();

    let mut batches: Vec<Vec<(ObjectId, bool, FileBasePlan)>> = Vec::new();
    let mut cur_batch: Vec<(ObjectId, bool, FileBasePlan)> = Vec::new();
    let mut batch_bytes = 0u64;
    for (id, sz, record_offset, base_plan) in wanted {
        if !cur_batch.is_empty()
            && (cur_batch.len() >= FILE_BATCH_MAX_COUNT || batch_bytes.saturating_add(sz) > FILE_BATCH_MAX_BYTES)
        {
            batches.push(std::mem::take(&mut cur_batch));
            batch_bytes = 0;
        }
        batch_bytes = batch_bytes.saturating_add(sz);
        cur_batch.push((id, record_offset, base_plan));
    }
    if !cur_batch.is_empty() {
        batches.push(cur_batch);
    }

    let files_ok = scion_store::timed("files", async {
        let mut sent = 0usize;
        let need_ref_sha = !opts.ofs;
        for slice in batches {
            let mut fetch_ids: Vec<ObjectId> = Vec::with_capacity(slice.len());
            let mut sha_ids: Vec<ObjectId> = Vec::new();
            for (id, _, base_plan) in &slice {
                fetch_ids.push(*id);
                match *base_plan {
                    FileBasePlan::None => {}
                    FileBasePlan::InPack { id: b, need_sha } => {
                        if need_sha {
                            sha_ids.push(b);
                        }
                    }
                    FileBasePlan::Outside(b) => {
                        fetch_ids.push(b);
                        sha_ids.push(b);
                    }
                }
            }
            let fetched = blobs.get_many(&fetch_ids).await?;
            let mut by_id: HashMap<ObjectId, Bytes> = HashMap::with_capacity(fetch_ids.len());
            for (id, data) in fetch_ids.into_iter().zip(fetched) {
                if let Some(bytes) = data {
                    by_id.insert(id, bytes);
                }
            }
            let cached_shas = if sha_ids.is_empty() {
                HashMap::new()
            } else {
                sha_ids.sort_unstable();
                sha_ids.dedup();
                cached_blob_shas(meta, repo, &sha_ids).await?
            };
            type FileJob = (ObjectId, bool, Bytes, Option<(ObjectId, Bytes, Option<[u8; 20]>)>);
            let mut jobs: Vec<FileJob> = Vec::with_capacity(slice.len());
            let mut heavy_count = 0usize;
            for (id, record_offset, base_plan) in &slice {
                let content = by_id
                    .get(id)
                    .cloned()
                    .ok_or_else(|| Error::Unservable(format!("the content of file {id} is missing (purged?)")))?;
                let base = match *base_plan {
                    FileBasePlan::None => None,
                    FileBasePlan::InPack { id: b, need_sha } => {
                        let sha_opt = if need_sha { cached_shas.get(&b).copied() } else { None };
                        file_bases.take(&b).map(|bytes| (b, bytes, sha_opt))
                    }
                    FileBasePlan::Outside(b) => by_id
                        .get(&b)
                        .filter(|_| content.len() <= crate::delta::MAX_DELTA_INPUT)
                        .map(|bytes| {
                            let sha = cached_shas
                                .get(&b)
                                .copied()
                                .unwrap_or_else(|| scion_query::git_hash("blob", bytes));
                            (b, bytes.clone(), Some(sha))
                        }),
                };
                file_bases.insert(*id, content.clone());
                if content.len() > INLINE_PREPARE_BYTES
                    || base.as_ref().is_some_and(|(_, b, _)| b.len() > INLINE_PREPARE_BYTES)
                {
                    heavy_count += 1;
                }
                jobs.push((*id, *record_offset, content, base));
            }
            drop(by_id);

            let build_one = move |(id, record_offset, content, base): FileJob| {
                let base_meta = base.as_ref().map(|(b, bytes, sha_opt)| {
                    let sha = if need_ref_sha || sha_opt.is_some() {
                        Some(sha_opt.unwrap_or_else(|| scion_query::git_hash("blob", bytes)))
                    } else {
                        None
                    };
                    (*b, sha)
                });
                let prepared = Prepared::build(Kind::Blob, &content, base.as_ref().map(|(_, bytes, _)| &bytes[..]));
                (id, record_offset, prepared, base_meta)
            };

            type PreparedFile = (ObjectId, bool, Prepared, Option<(ObjectId, Option<[u8; 20]>)>);
            let prepared_list: Vec<PreparedFile> = if heavy_count == 0 {
                jobs.into_iter().map(build_one).collect()
            } else if jobs.len() == 1 || heavy_count == 1 {
                tokio::task::spawn_blocking(move || jobs.into_iter().map(build_one).collect::<Vec<_>>())
                    .await
                    .map_err(|e| Error::Internal(format!("file pack worker failed: {e}")))?
            } else {
                // Split into at most `workers` chunks so we bound blocking-pool thread count.
                let chunk_len = jobs.len().div_ceil(workers);
                let mut subchunks: Vec<Vec<FileJob>> = Vec::with_capacity(workers);
                let mut it = jobs.into_iter();
                loop {
                    let c: Vec<FileJob> = it.by_ref().take(chunk_len).collect();
                    if c.is_empty() {
                        break;
                    }
                    subchunks.push(c);
                }
                let mut stream = std::pin::pin!(
                    futures::stream::iter(subchunks)
                        .map(|chunk| async move {
                            tokio::task::spawn_blocking(move || chunk.into_iter().map(build_one).collect::<Vec<_>>())
                                .await
                                .map_err(|e| Error::Internal(format!("file pack worker failed: {e}")))
                        })
                        .buffered(workers)
                );
                let mut out_vec = Vec::with_capacity(slice.len());
                while let Some(part) = stream.try_next().await? {
                    out_vec.extend(part);
                }
                out_vec
            };

            for (id, record_offset, prepared, base_meta) in prepared_list {
                let entry = d.write_prepared_opt(&mut w, id, &prepared, base_meta, record_offset);
                if !out.data(entry).await {
                    return Ok(false);
                }
                sent += 1;
                if sent.is_multiple_of(10_000) && !out.progress(&format!("Writing files: {sent}\r")).await {
                    return Ok(false);
                }
            }
        }
        Ok::<_, Error>(true)
    })
    .await?;
    if !files_ok {
        return Ok(());
    }
    out.data(w.finish()).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deltas_name_only_bases_already_written() {
        let old = Bytes::from("0123456789abcdef".repeat(8));
        let new = Bytes::from(format!("{}tail", "0123456789abcdef".repeat(8)));
        let (a, b) = (ObjectId::of_blob(&old), ObjectId::of_blob(&new));
        let items = vec![(b, Some(a)), (a, Some(b))];
        let mut cache = BaseCache::for_plan(&items);
        let mut d = Deltas {
            opts: PackOptions { thin: false, ofs: true },
            planned: [a, b].into_iter().collect(),
            written: HashMap::new(),
        };
        let (mut w, _) = PackWriter::new(2);
        // The base `a` comes later in the pack: not in cache, so sent whole (type 3, a blob)
        assert!(cache.take(&a).is_none());
        let p1 = Prepared::build(Kind::Blob, &new, None);
        let first = d.write_prepared(&mut w, b, &p1, None);
        assert_eq!(first[0] >> 4 & 7, 3);
        cache.insert(b, new.clone());
        // Now `b` is written and cached: an ofs-delta (type 6), and cache frees `b` after use
        let base_b = cache.take(&b).expect("cached base");
        let p2 = Prepared::build(Kind::Blob, &old, Some(&base_b));
        let second = d.write_prepared(&mut w, a, &p2, Some((b, None)));
        assert_eq!(second[0] >> 4 & 7, 6);
        assert!(cache.data.is_empty());
    }

    fn sha(b: u8) -> [u8; 20] {
        [b; 20]
    }

    fn adv() -> Advertised {
        Advertised {
            refs: vec![("refs/heads/main".into(), sha(1)), ("refs/tags/v1".into(), sha(2))],
            head: Some(("refs/heads/main".into(), sha(1))),
            // v1 is an annotated tag of commit 9
            peeled: HashMap::from([("refs/tags/v1".to_string(), sha(9))]),
        }
    }

    fn lines(b: &[u8]) -> Vec<String> {
        let mut r = Reader::new(b);
        let mut out = Vec::new();
        while let Some(p) = r.read().expect("pkt") {
            out.push(match p {
                Pkt::Data(d) => String::from_utf8_lossy(d).into_owned(),
                Pkt::Flush => "0000".into(),
                Pkt::Delim => "0001".into(),
                Pkt::End => "0002".into(),
            });
        }
        out
    }

    #[test]
    fn names_refs_for_git() {
        assert_eq!(git_ref_name("main"), "refs/heads/main");
        assert_eq!(git_ref_name("feature/x"), "refs/heads/feature/x");
        assert_eq!(git_ref_name("tags/v1"), "refs/tags/v1");
    }

    #[test]
    fn advertises_v0_refs_and_an_empty_repository() {
        let got = lines(&advertise_v0(&adv(), "scion/1"));
        assert!(got[0].starts_with(&format!("{} HEAD\0multi_ack_detailed", "01".repeat(20))));
        assert!(got[0].ends_with("symref=HEAD:refs/heads/main agent=scion/1"));
        assert_eq!(got[1], format!("{} refs/heads/main", "01".repeat(20)));
        assert_eq!(got[2], format!("{} refs/tags/v1", "02".repeat(20)));
        assert_eq!(got[3], format!("{} refs/tags/v1^{{}}", "09".repeat(20)));
        assert_eq!(got[4], "0000");
        let empty = Advertised {
            refs: vec![],
            head: None,
            peeled: HashMap::new(),
        };
        let got = lines(&advertise_v0(&empty, "scion/1"));
        assert!(got[0].starts_with(&format!("{} capabilities^{{}}\0", "0".repeat(40))));
        assert!(!got[0].contains("symref"));
        assert_eq!(lines(&advertise_v2("scion/1"))[0], "version 2");
    }

    #[test]
    fn lists_refs_by_prefix() {
        let all = lines(&ls_refs(&adv(), &[b"symrefs"]));
        assert_eq!(
            all[0],
            format!("{} HEAD symref-target:refs/heads/main", "01".repeat(20))
        );
        assert_eq!(all.len(), 4);
        let tags = lines(&ls_refs(&adv(), &[b"ref-prefix refs/tags/"]));
        assert_eq!(tags, [format!("{} refs/tags/v1", "02".repeat(20)), "0000".into()]);
        let peeled = lines(&ls_refs(&adv(), &[b"ref-prefix refs/tags/", b"peel"]));
        assert_eq!(
            peeled[0],
            format!("{} refs/tags/v1 peeled:{}", "02".repeat(20), "09".repeat(20))
        );
        let head = lines(&ls_refs(&adv(), &[b"ref-prefix HEAD"]));
        assert_eq!(head, [format!("{} HEAD", "01".repeat(20)), "0000".into()]);
    }

    #[test]
    fn parses_v2_requests() {
        let mut body = BytesMut::new();
        pkt::put_line(&mut body, "command=fetch");
        pkt::put_line(&mut body, "agent=git/2");
        body.extend_from_slice(pkt::DELIM);
        pkt::put_line(&mut body, &format!("want {}", "ab".repeat(20)));
        pkt::put_line(&mut body, &format!("have {}", "cd".repeat(20)));
        pkt::put_line(&mut body, "no-progress");
        pkt::put_line(&mut body, "done");
        body.extend_from_slice(pkt::FLUSH);
        let req = parse_v2(&body).expect("parse");
        assert_eq!(req.command, "fetch");
        let f = parse_fetch_v2(&req.args).expect("fetch");
        assert_eq!(f.wants, [[0xab; 20]]);
        assert_eq!(f.haves, [[0xcd; 20]]);
        assert!(f.done && f.no_progress && f.side_band);

        // A command with no arguments; no command at all; a stray packet
        let mut b = BytesMut::new();
        pkt::put_line(&mut b, "command=ls-refs");
        b.extend_from_slice(pkt::FLUSH);
        let r = parse_v2(&b).expect("parse");
        assert_eq!((r.command.as_str(), r.args.len()), ("ls-refs", 0));
        assert!(parse_v2(b"00010000").is_err());
        assert!(parse_v2(b"0002").is_err());
        let mut b = BytesMut::new();
        pkt::put_line(&mut b, "command=fetch");
        b.extend_from_slice(pkt::DELIM);
        b.extend_from_slice(pkt::DELIM);
        assert!(parse_v2(&b).is_err());
    }

    #[test]
    fn parses_v0_requests() {
        let mut body = BytesMut::new();
        pkt::put_line(
            &mut body,
            &format!(
                "want {} multi_ack_detailed side-band-64k no-done no-progress ofs-delta",
                "ab".repeat(20)
            ),
        );
        pkt::put_line(&mut body, &format!("want {}", "ac".repeat(20)));
        body.extend_from_slice(pkt::FLUSH);
        pkt::put_line(&mut body, &format!("have {}", "cd".repeat(20)));
        pkt::put_line(&mut body, "done");
        let f = parse_fetch_v0(&body).expect("parse");
        assert_eq!(f.wants, [[0xab; 20], [0xac; 20]]);
        assert_eq!(f.haves, [[0xcd; 20]]);
        assert!(f.done && f.side_band && f.no_progress && f.multi_ack && f.no_done);
    }

    #[test]
    fn parses_shallow_requests() {
        let shallow = format!("shallow {}", "ab".repeat(20));
        let f = parse_fetch_v2(&[shallow.as_bytes(), b"deepen 3"]).expect("parse");
        assert_eq!(
            (f.shallow.clone(), f.deepen),
            (vec![[0xab; 20]], Some(Deepen::Depth(3)))
        );
        let f = parse_fetch_v2(&[b"deepen-since 1700000000"]).expect("parse");
        assert_eq!(f.deepen, Some(Deepen::Since(1_700_000_000)));
        // --unshallow asks for the largest depth; 0 means 1
        let f = parse_fetch_v2(&[b"deepen 2147483647"]).expect("parse");
        assert_eq!(f.deepen, Some(Deepen::Depth(2_147_483_647)));
        assert_eq!(
            parse_fetch_v2(&[b"deepen 0"]).expect("parse").deepen,
            Some(Deepen::Depth(1))
        );
        let mut b = BytesMut::new();
        pkt::put_line(&mut b, &format!("want {} shallow", "cd".repeat(20)));
        pkt::put_line(&mut b, &shallow);
        pkt::put_line(&mut b, "deepen 1");
        let f = parse_fetch_v0(&b).expect("parse");
        assert_eq!((f.shallow.len(), f.deepen), (1, Some(Deepen::Depth(1))));
        assert!(parse_fetch_v2(&[b"deepen soon"]).is_err());
        assert!(parse_fetch_v2(&[b"shallow abc"]).is_err());
    }

    #[test]
    fn parses_filters() {
        for (spec, want) in [
            ("blob:none", Filter::BlobNone),
            ("blob:limit=100", Filter::BlobLimit(100)),
            ("blob:limit=2k", Filter::BlobLimit(2048)),
            ("blob:limit=1M", Filter::BlobLimit(1 << 20)),
            ("blob:limit=1g", Filter::BlobLimit(1 << 30)),
        ] {
            let line = format!("filter {spec}");
            assert_eq!(parse_fetch_v2(&[line.as_bytes()]).expect(spec).filter, want, "{spec}");
        }
        for bad in ["blob:limit=x", "blob:limit=1q", "sparse:oid=abc"] {
            assert!(parse_fetch_v2(&[format!("filter {bad}").as_bytes()]).is_err(), "{bad}");
        }
        assert!(Filter::None.keeps(u64::MAX));
        assert!(!Filter::BlobNone.keeps(0));
        assert!(Filter::BlobLimit(10).keeps(10) && !Filter::BlobLimit(10).keeps(11));
    }

    #[test]
    fn refuses_unsupported_requests_and_bad_ids() {
        for line in ["deepen-not main", "deepen-relative", "filter tree:0"] {
            let e = parse_fetch_v2(&[line.as_bytes()]).expect_err(line);
            assert!(matches!(e, Error::Unsupported(_)), "{line}");
            let mut b = BytesMut::new();
            pkt::put_line(&mut b, line);
            assert!(parse_fetch_v0(&b).is_err(), "{line}");
        }
        assert!(parse_fetch_v2(&[b"want abc"]).is_err());
        assert!(parse_fetch_v2(&[format!("want {}", "zz".repeat(20)).as_bytes()]).is_err());
    }

    #[test]
    fn decides_when_to_send_the_pack() {
        let mut req = FetchRequest::default();
        assert!(ready(&req, 0));
        req.haves = vec![sha(1); 3];
        assert!(!ready(&req, 0));
        assert!(ready(&req, 1));
        req.haves = vec![sha(1); GIVE_UP_HAVES];
        assert!(ready(&req, 0));
        let p = Plan::default();
        assert!(p.is_empty());
    }

    #[tokio::test]
    async fn refuses_redacted_files_and_unknown_wants() {
        let s = scion_store::MemStore::new();
        s.create_repo("r").await.expect("repo");
        let id = ObjectId::of_blob(b"secret");
        assert_eq!(check_redactions(&s, "r", &[(id, None)]).await, Ok(()));
        s.put_redactions(&[scion_store::Redaction {
            id,
            repo: "r".into(),
            redaction_id: "red-1".into(),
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
        let e = check_redactions(&s, "r", &[(id, None)]).await.expect_err("redacted");
        assert!(e.to_string().contains("red-1"), "{e}");
        let e = resolve_wants(&s, &s, "r", &[sha(7)]).await.expect_err("unknown");
        assert!(e.to_string().contains(&"07".repeat(20)), "{e}");
    }

    #[tokio::test]
    async fn side_band_batches_small_entries() {
        let (tx, mut rx) = mpsc::channel(256);
        let out = Out::new(tx, true, false);
        for _ in 0..64 {
            assert!(out.data(Bytes::from_static(&[b'x'; 100])).await);
        }
        out.flush().await;
        drop(out);
        let mut frames = 0usize;
        let mut payload = Vec::new();
        while let Some(b) = rx.recv().await {
            frames += 1;
            payload.extend_from_slice(&b);
        }
        // 64 * 100 = 6400 bytes fits in one 64 KiB side-band packet + flush packet
        assert!(frames <= 4, "expected coalesced side-band frames, got {frames}");
        let mut r = Reader::new(&payload);
        let mut decoded = Vec::new();
        while let Some(p) = r.read().expect("pkt") {
            match p {
                Pkt::Data(d) => {
                    assert_eq!(d[0], 1);
                    decoded.extend_from_slice(&d[1..]);
                }
                Pkt::Flush => break,
                other => panic!("unexpected packet {other:?}"),
            }
        }
        assert_eq!(decoded.len(), 6400);
    }

    #[test]
    fn caps_delta_chain_depth() {
        let ids: Vec<ObjectId> = (0..120u32)
            .map(|i| ObjectId::of_blob(format!("rev-{i}").as_bytes()))
            .collect();
        let items: Vec<(ObjectId, Option<ObjectId>)> = ids
            .iter()
            .enumerate()
            .map(|(i, &id)| (id, (i > 0).then(|| ids[i - 1])))
            .collect();
        let planned: HashSet<ObjectId> = ids.iter().copied().collect();
        let capped = cap_delta_depth(&items, &planned, false);
        let mut depth: HashMap<ObjectId, usize> = HashMap::new();
        let mut max_depth = 0usize;
        for (id, base) in capped {
            let d = match base {
                Some(b) => depth[&b] + 1,
                None => 0,
            };
            max_depth = max_depth.max(d);
            depth.insert(id, d);
        }
        assert_eq!(max_depth, MAX_DELTA_DEPTH);
        // 120 revisions reset at 0, 51, 102 -> 3 whole roots
        let roots = depth.values().filter(|&&d| d == 0).count();
        assert_eq!(roots, 3);
    }

    #[tokio::test]
    async fn tree_spool_spills_past_memory_limit_and_preserves_pack_hash() {
        let mut spool = TreeSpool::new();
        let chunk = vec![0x5au8; 512 << 10];
        let mut expected = Vec::new();
        for _ in 0..10 {
            spool.write(&chunk).expect("write");
            expected.extend_from_slice(&chunk);
        }
        assert!(matches!(spool.storage, TreeSpoolStorage::File(_)));
        let (mut w_spool, head) = PackWriter::new(1);
        let (tx, mut rx) = mpsc::channel(256);
        let out = Out::new(tx, false, false);
        assert!(out.data(head.clone()).await);
        assert!(spool.stream_to(&mut w_spool, &out).await.expect("stream"));
        let trailer = w_spool.finish();
        assert!(out.data(trailer.clone()).await);
        drop(out);

        let mut received = Vec::new();
        while let Some(b) = rx.recv().await {
            received.extend_from_slice(&b);
        }
        assert_eq!(received.len(), head.len() + expected.len() + trailer.len());
        assert_eq!(&received[head.len()..head.len() + expected.len()], &expected[..]);

        let mut w_direct = PackWriter::new(1).0;
        w_direct.account_raw(&expected);
        assert_eq!(trailer, w_direct.finish());
    }

    #[tokio::test]
    async fn plan_with_options_spools_trees_once_handles_reverts_and_bounds_blob_gets() {
        use scion_object::{FileChange, Signature};
        let store = Arc::new(scion_store::MemStore::new());
        store.create_repo("r").await.expect("repo");
        let writer = scion_land::ChangesetWriter::new(store.clone(), store.clone());
        let sig = Signature {
            name: "A".into(),
            email: "a@x".into(),
            time_ms: 1_700_000_000_000,
            tz_offset_minutes: 0,
        };
        let put_file = |content: &[u8]| {
            let id = ObjectId::of_blob(content);
            (id, Bytes::copy_from_slice(content))
        };
        // Commit 0: a/keep.txt (unchanged across later commits) + b/var.txt v0
        // Commit 1..15: edit b/var.txt
        // Commit 16: revert b/var.txt back to v0 (root tree equals commit 0's root tree!)
        let keep = put_file(b"unchanged file under a/\n");
        let v0 = put_file(b"version 0 of b/var.txt with enough bytes for a delta\n");
        writer.store("r", &[keep.clone(), v0.clone()]).await.expect("store");
        let c0 = Changeset::new(
            vec![],
            sig.clone(),
            sig.clone(),
            "c0\n",
            [0; 16],
            vec![
                FileChange::put("a/keep.txt", EntryMode::File, keep.0, keep.1.len() as u64),
                FileChange::put("b/var.txt", EntryMode::File, v0.0, v0.1.len() as u64),
            ],
            Default::default(),
        )
        .expect("cs");
        let mut parent = writer.create("r", &c0).await.expect("create c0").id;
        for i in 1..=15u8 {
            let body = format!("version {i} of b/var.txt with enough bytes for a delta\n");
            let f = put_file(body.as_bytes());
            writer.store("r", std::slice::from_ref(&f)).await.expect("store");
            let cs = Changeset::new(
                vec![parent],
                sig.clone(),
                sig.clone(),
                format!("c{i}\n"),
                [i; 16],
                vec![FileChange::put("b/var.txt", EntryMode::File, f.0, f.1.len() as u64)],
                Default::default(),
            )
            .expect("cs");
            parent = writer.create("r", &cs).await.expect("create").id;
        }
        // Revert back to commit 0's exact content so root tree matches c0's root tree.
        let revert = Changeset::new(
            vec![parent],
            sig.clone(),
            sig.clone(),
            "revert to c0\n",
            [99; 16],
            vec![FileChange::put("b/var.txt", EntryMode::File, v0.0, v0.1.len() as u64)],
            Default::default(),
        )
        .expect("cs");
        let tip = writer.create("r", &revert).await.expect("create revert").id;

        // Pre-derive SHAs as git push does.
        scion_query::derive_git_sha(store.as_ref(), store.as_ref(), "r", tip)
            .await
            .expect("derive");

        let counted: Arc<dyn BlobStore> = Arc::new(scion_store::CountedBlobs(store.clone()));
        let stats = Arc::new(scion_store::PushStats::default());
        let opts = PackOptions { thin: false, ofs: true };
        let wants = Wants {
            commits: vec![tip],
            ..Default::default()
        };
        let pack_bytes = scion_store::push_scope(stats.clone(), async {
            let plan = plan_with_options(
                store.as_ref(),
                counted.as_ref(),
                "r",
                &wants,
                &[],
                &HashSet::new(),
                Filter::None,
                opts,
            )
            .await
            .expect("plan");
            assert!(plan.tree_spool.is_some());
            assert!(plan.trees.is_empty());
            let started = start(store.as_ref(), counted.as_ref(), "r", plan, COMMIT_BUFFER)
                .await
                .expect("start");
            let (tx, mut rx) = mpsc::channel(256);
            let out = Out::new(tx, false, false);
            write_pack(started, &out, opts).await.expect("write_pack");
            drop(out);
            let mut buf = Vec::new();
            while let Some(b) = rx.recv().await {
                buf.extend_from_slice(&b);
            }
            buf
        })
        .await;

        let unpacked = crate::unpack::unpack(&pack_bytes[..], 16 << 20).expect("unpack valid pack");
        // Verify a/keep.txt is present despite the revert!
        let keep_sha = scion_query::git_hash("blob", &keep.1);
        assert_eq!(
            unpacked.get(&keep_sha).expect("get").expect("keep.txt present").1,
            keep.1
        );
        // 17 commits + ~33 trees + 17 files = ~67 objects, fetched in <= 10 batched get_many calls!
        let [gets, _, _] = stats.counts();
        assert!(gets <= 10, "expected batched blob_get <= 10, got {gets}");
    }

    #[test]
    fn order_files_by_pack_preserves_deltas_and_groups_packs() {
        let a = ObjectId::of_blob(b"a");
        let b = ObjectId::of_blob(b"b");
        let c = ObjectId::of_blob(b"c");
        let d = ObjectId::of_blob(b"d");
        let loose = ObjectId::of_blob(b"loose");
        let p0 = [0x11; 32];
        let p1 = [0x22; 32];
        // `c` deltas on `a`; `a` and `b` are in p0 (out of offset order), `d` in p1, `loose` unpacked.
        let items = vec![(a, None), (d, None), (b, None), (c, Some(a)), (loose, None)];
        let sizes = vec![10, 20, 30, 40, 50];
        let hints = vec![Some((p0, 500)), Some((p1, 100)), Some((p0, 100)), Some((p0, 200)), None];
        let (ordered, ord_sizes) = order_files_by_pack(items, &sizes, &hints);
        let ids: Vec<ObjectId> = ordered.iter().map(|(id, _)| *id).collect();
        // p0 (first seen at index 0) comes before p1, then loose. Within p0: b (100), a (500),
        // then c (200, unlocked only after its base `a` is emitted!).
        assert_eq!(ids, vec![b, a, c, d, loose]);
        assert_eq!(ord_sizes, vec![30, 10, 40, 20, 50]);
    }
}
