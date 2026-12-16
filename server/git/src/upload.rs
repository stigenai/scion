//! `git-upload-pack` (design §4): ref advertisement, negotiation, choosing objects and the pack.

use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use scion_object::{Changeset, EntryMode, ObjectId, Tree, TreeEntry};
use scion_query::{GITSHA_KIND, GITSHA_VERSION};
use scion_store::{BlobStore, ChangesetRecord, MetaStore, RefState};
use tokio::sync::mpsc;

use crate::objects::{Objects, check_blob};
use crate::pack::{Kind, PackWriter, Prepared};
use crate::pkt::{self, MAX_BAND_DATA, Pkt, Reader};
use crate::{Error, Result};

/// The tag prefix of Scion ref names.
pub const TAG_PREFIX: &str = "tags/";
/// How many haves without a common commit end the negotiation: the client is then sent
/// everything its wants need.
const GIVE_UP_HAVES: usize = 256;
/// How many objects (commits, trees) are read at once while planning or writing a pack.
const READ_AHEAD: usize = 32;
/// Maximum files read ahead in flight (bounded by [`FILE_INFLIGHT_KIB`] bytes).
const FILE_READ_AHEAD: usize = 128;
/// Byte budget (in KiB) for file blobs held in flight between storage read and pack compression.
const FILE_INFLIGHT_KIB: u32 = 48 * 1024;
/// Files (and bases) at or below this size are delta/zlib-prepared inline to avoid blocking-pool
/// mutex contention on thousands of tiny source files.
const INLINE_PREPARE_BYTES: usize = 4096;
/// How many trees of a pack share one batched lookup of their entries' git SHAs.
const TREE_BATCH: usize = 2000;
/// How many trees each blocking CPU task deltas and compresses together.
const TREE_CPU_CHUNK: usize = 64;
/// How many bytes of compressed commits a fetch builds before it answers: enough for every
/// commit of most repositories, at a few hundred bytes each.
pub const COMMIT_BUFFER: usize = 16 << 20;

fn cpu_workers() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(2, 16)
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

/// What a pack holds: commits newest first, then trees, then files. Each tree and file comes
/// with the object at the same path in a parent, a base to send it as a delta against.
#[derive(Debug, Default)]
pub struct Plan {
    pub commits: Vec<ChangesetRecord>,
    pub trees: Vec<(ObjectId, Option<ObjectId>)>,
    pub files: Vec<(ObjectId, Option<ObjectId>)>,
    /// Annotated tags' objects, written after the commits.
    pub tags: Vec<Bytes>,
    /// Uncompressed sizes of `files`, in order, used to bound in-flight read-ahead memory.
    file_sizes: Vec<u64>,
}

impl Plan {
    pub fn len(&self) -> usize {
        self.commits.len() + self.trees.len() + self.files.len() + self.tags.len()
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

/// The trees one walk has read, so a base is not read again.
struct Trees<'a> {
    blobs: &'a dyn BlobStore,
    loaded: HashMap<ObjectId, Arc<Tree>>,
}

impl<'a> Trees<'a> {
    fn new(blobs: &'a dyn BlobStore) -> Self {
        Self {
            blobs,
            loaded: HashMap::new(),
        }
    }

    async fn get(&mut self, id: ObjectId) -> Result<Arc<Tree>> {
        if let Some(t) = self.loaded.get(&id) {
            return Ok(t.clone());
        }
        let t = Arc::new(load_tree(self.blobs, id).await?);
        self.loaded.insert(id, t.clone());
        Ok(t)
    }
}

/// Prefetches all trees that `walk_tree` will visit for `(root, root_bases)`, loading each level
/// in parallel so both multi-commit histories and wide single-commit trees overlap storage reads.
async fn prefetch_tree(blobs: &dyn BlobStore, root: ObjectId, root_bases: Vec<ObjectId>) -> Result<Trees<'_>> {
    let mut trees = Trees::new(blobs);
    let mut seen: HashSet<ObjectId> = HashSet::new();
    let mut level = vec![(root, root_bases)];
    while !level.is_empty() {
        let mut active = Vec::new();
        let mut to_load: Vec<ObjectId> = Vec::new();
        let mut queued: HashSet<ObjectId> = HashSet::new();
        for (tree, bases) in level {
            if bases.contains(&tree) || !seen.insert(tree) {
                continue;
            }
            if !trees.loaded.contains_key(&tree) && queued.insert(tree) {
                to_load.push(tree);
            }
            for &b in &bases {
                if !trees.loaded.contains_key(&b) && queued.insert(b) {
                    to_load.push(b);
                }
            }
            active.push((tree, bases));
        }
        if !to_load.is_empty() {
            let fetched: Vec<(ObjectId, Arc<Tree>)> = futures::stream::iter(to_load)
                .map(|id| async move { Ok::<_, Error>((id, Arc::new(load_tree(blobs, id).await?))) })
                .buffered(READ_AHEAD)
                .try_collect()
                .await?;
            for (id, t) in fetched {
                trees.loaded.insert(id, t);
            }
        }
        let mut next = Vec::new();
        for (tree, bases) in active {
            let t = trees.loaded[&tree].clone();
            let mut base_entries: Vec<HashMap<&str, &TreeEntry>> = Vec::with_capacity(bases.len());
            for b in &bases {
                let bt = &trees.loaded[b];
                base_entries.push(bt.entries().iter().map(|e| (e.name.as_str(), e)).collect());
            }
            for e in t.entries() {
                if e.mode != EntryMode::Tree {
                    continue;
                }
                let same: Vec<&TreeEntry> = base_entries
                    .iter()
                    .filter_map(|m| m.get(e.name.as_str()).copied())
                    .collect();
                if same.iter().any(|b| b.id == e.id && b.mode == EntryMode::Tree) {
                    continue;
                }
                let sub: Vec<ObjectId> = same
                    .iter()
                    .filter(|b| b.mode == EntryMode::Tree)
                    .map(|b| b.id)
                    .collect();
                next.push((e.id, sub));
            }
        }
        level = next;
    }
    Ok(trees)
}

/// Adds a tree and what it holds that the bases (the same path's trees in the parents) do not.
async fn walk_tree(
    trees: &mut Trees<'_>,
    root: ObjectId,
    root_bases: Vec<ObjectId>,
    filter: Filter,
    seen: &mut HashSet<ObjectId>,
    plan: &mut Plan,
) -> Result<()> {
    // An explicit stack of (tree, the same path's trees in the parents)
    let mut stack = vec![(root, root_bases)];
    while let Some((tree, bases)) = stack.pop() {
        if bases.contains(&tree) || !seen.insert(tree) {
            continue;
        }
        plan.trees.push((tree, bases.first().copied()));
        let t = trees.get(tree).await?;
        let mut base_entries: Vec<HashMap<String, TreeEntry>> = Vec::with_capacity(bases.len());
        for b in &bases {
            let bt = trees.get(*b).await?;
            base_entries.push(bt.entries().iter().map(|e| (e.name.clone(), e.clone())).collect());
        }
        for e in t.entries() {
            let same: Vec<&TreeEntry> = base_entries.iter().filter_map(|m| m.get(&e.name)).collect();
            if same
                .iter()
                .any(|b| b.id == e.id && (b.mode == EntryMode::Tree) == (e.mode == EntryMode::Tree))
            {
                continue;
            }
            if e.mode == EntryMode::Tree {
                let sub: Vec<ObjectId> = same
                    .iter()
                    .filter(|b| b.mode == EntryMode::Tree)
                    .map(|b| b.id)
                    .collect();
                stack.push((e.id, sub));
            } else if filter.keeps(e.size) && seen.insert(e.id) {
                check_blob(e.id)?;
                let base = same.iter().find(|b| b.mode != EntryMode::Tree).map(|b| b.id);
                plan.files.push((e.id, base));
                plan.file_sizes.push(e.size);
            }
        }
    }
    Ok(())
}

/// Chooses the objects to send (design §4), oldest commit first. A tree or file whose id equals
/// the entry at the same path in one of the commit's parents is skipped: the parent was walked
/// before it, or the client has it. Walking the newest first would break that when a change is
/// reverted: the reverted tree, already seen, would not be walked again for the older commit.
pub async fn plan(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    wants: &Wants,
    haves: &[ObjectId],
    cut: &HashSet<ObjectId>,
    filter: Filter,
) -> Result<Plan> {
    let mut recs = Records::new(meta, repo);
    let commits = commits(&mut recs, &wants.commits, haves, cut).await?;
    // The packs of the commits and their root trees mostly hold the rest of what they changed
    let ids: Vec<ObjectId> = commits.iter().flat_map(|c| [c.id, c.root_tree]).collect();
    blobs.prefetch(&ids).await?;
    let mut roots: HashMap<ObjectId, ObjectId> = HashMap::new();
    let mut plan = Plan {
        tags: wants.tags.clone(),
        ..Plan::default()
    };
    let mut seen: HashSet<ObjectId> = HashSet::new();
    // Trees a partial clone asks for go whole, as roots without parents
    let roots_wanted: Vec<(ObjectId, Vec<ObjectId>)> = wants.trees.iter().map(|t| (*t, Vec::new())).collect();
    for (tree, bases) in roots_wanted {
        let mut trees = prefetch_tree(blobs, tree, bases.clone()).await?;
        walk_tree(&mut trees, tree, bases, filter, &mut seen, &mut plan).await?;
    }
    for f in &wants.files {
        if seen.insert(*f) {
            check_blob(*f)?;
            plan.files.push((*f, None));
            plan.file_sizes.push(0);
        }
    }
    let mut jobs: Vec<(ObjectId, Vec<ObjectId>)> = Vec::with_capacity(commits.len());
    for c in commits.iter().rev() {
        // A shallow commit's parents are not on the client: its whole tree goes
        let parents: &[ObjectId] = if cut.contains(&c.id) { &[] } else { &c.parents };
        let mut parent_trees = Vec::with_capacity(parents.len());
        for p in parents {
            let root = match roots.get(p) {
                Some(r) => *r,
                None => recs.get(*p).await?.root_tree,
            };
            parent_trees.push(root);
        }
        roots.insert(c.id, c.root_tree);
        jobs.push((c.root_tree, parent_trees));
    }
    // Reading a commit's trees takes a few reads one after the other (a tree names the next),
    // and the walk below needs the commits in order. So the reads of the next commits run ahead
    // of it, each commit's own level-parallel prefetch in the stream.
    let mut ahead = std::pin::pin!(
        futures::stream::iter(jobs.iter().cloned())
            .map(|(root, bases)| prefetch_tree(blobs, root, bases))
            .buffered(READ_AHEAD)
    );
    for (root, bases) in &jobs {
        let mut trees = ahead.try_next().await?.expect("a read for each commit");
        walk_tree(&mut trees, *root, bases.clone(), filter, &mut seen, &mut plan).await?;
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
}

impl Out {
    pub fn new(tx: mpsc::Sender<Bytes>, side_band: bool, progress: bool) -> Self {
        Self {
            tx,
            side_band,
            progress,
            buf: Mutex::new(if side_band {
                BytesMut::with_capacity(MAX_BAND_DATA)
            } else {
                BytesMut::new()
            }),
        }
    }

    /// Sends bytes as they are (`false` when the client went away).
    pub async fn raw(&self, b: Bytes) -> bool {
        self.tx.send(b).await.is_ok()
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

/// A file's cached git blob SHA from derived metadata, if stored.
async fn cached_blob_sha(meta: &dyn MetaStore, repo: &str, id: ObjectId) -> scion_store::Result<Option<[u8; 20]>> {
    let found = meta
        .get_derived(
            repo,
            scion_query::GIT_BLOB_KIND,
            scion_query::GIT_OBJECT_VERSION,
            &id.to_bytes(),
        )
        .await?;
    Ok(found.and_then(|v| <[u8; 20]>::try_from(v.as_slice()).ok()))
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
const RECENT_BYTES: usize = 64 << 20;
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
    /// Writes a pre-compressed entry for `id` and records its pack offset.
    fn write_prepared(
        &mut self,
        w: &mut PackWriter,
        id: ObjectId,
        prepared: &Prepared,
        base: Option<(ObjectId, Option<[u8; 20]>)>,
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
        self.written.insert(id, at);
        entry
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

/// The changesets of these commits, in order, read in parallel.
fn changesets<'a>(
    blobs: &'a dyn BlobStore,
    commits: &'a [ChangesetRecord],
) -> impl futures::Stream<Item = Result<Changeset>> + 'a {
    futures::stream::iter(commits)
        .map(move |c| async move { Ok(scion_query::load_changeset(blobs, c.id).await?) })
        .buffered(READ_AHEAD)
}

/// For any commits missing from `objects`'s derived SHA cache (for example repositories pushed
/// before `GIT_COMMIT_KIND` was written at push time), loads their changesets in parallel and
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
    let mut stream = std::pin::pin!(
        futures::stream::iter(missing)
            .map(|id| async move { Ok::<_, Error>((id, scion_query::load_changeset(blobs, id).await?)) })
            .buffered(READ_AHEAD)
    );
    while let Some((id, cs)) = stream.try_next().await? {
        if let Some(sha) = scion_query::git_sha_of(&cs) {
            objects.insert_commit_sha(id, sha);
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
    populate_missing_commit_shas(blobs, &mut objects, &plan.commits).await?;
    let mut commits = Vec::new();
    let mut size = 0;
    {
        let mut sets = std::pin::pin!(changesets(blobs, &plan.commits));
        for c in &plan.commits {
            if size >= budget {
                break;
            }
            let cs = sets.try_next().await?.expect("a changeset for each commit");
            let entry = writer.object(Kind::Commit, &objects.commit_of(c, &cs).await?);
            size += entry.len();
            commits.push(entry);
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

enum FileBaseFetched {
    None,
    InPack(ObjectId, Option<[u8; 20]>),
    Outside(ObjectId, Bytes, [u8; 20]),
}

/// Writes a started pack. Trees and files go in the plan's order, oldest first, so that a
/// delta's base comes before it. Returns early, with no error, when the client goes away.
pub async fn write_pack(started: Started<'_>, out: &Out, opts: PackOptions) -> Result<()> {
    let res = write_pack_inner(started, out, opts).await;
    let _ = out.flush_data().await;
    res
}

async fn write_pack_inner(started: Started<'_>, out: &Out, opts: PackOptions) -> Result<()> {
    let Started {
        plan,
        mut objects,
        writer: mut w,
        head,
        commits,
    } = started;
    let (meta, blobs, repo) = (objects.meta, objects.blobs, objects.repo);
    let plan = &plan;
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
        let mut sets = std::pin::pin!(changesets(blobs, &plan.commits[built..]));
        for c in &plan.commits[built..] {
            let cs = sets.try_next().await?.expect("a changeset for each commit");
            let body = objects.commit_of(c, &cs).await?;
            if !out.data(w.object(Kind::Commit, &body)).await {
                return Ok(());
            }
        }
    }
    for t in &plan.tags {
        if !out.data(w.object(Kind::Tag, t)).await {
            return Ok(());
        }
    }
    scion_store::timed("prefetch", async {
        let ids: Vec<ObjectId> = plan
            .trees
            .iter()
            .chain(&plan.files)
            .flat_map(|(id, base)| std::iter::once(*id).chain(*base))
            .collect();
        blobs.prefetch(&ids).await
    })
    .await?;
    let mut d = Deltas {
        opts,
        planned: plan.trees.iter().chain(&plan.files).map(|(id, _)| *id).collect(),
        written: HashMap::new(),
    };
    let workers = cpu_workers();

    // Trees: load in batches of TREE_BATCH, prefetch entry SHAs in one batch per kind, then
    // compute deltas and zlib compression across worker threads.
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
            let (loaded, outside_loaded): (Vec<Tree>, Vec<(ObjectId, Tree)>) = tokio::try_join!(
                futures::stream::iter(ids)
                    .map(|t| load_tree(blobs, t))
                    .buffered(READ_AHEAD)
                    .try_collect(),
                futures::stream::iter(outside_ids)
                    .map(|b| async move { Ok::<_, Error>((b, load_tree(blobs, b).await?)) })
                    .buffered(READ_AHEAD)
                    .try_collect(),
            )?;
            let all_trees: Vec<&Tree> = loaded.iter().chain(outside_loaded.iter().map(|(_, t)| t)).collect();
            let sha_bases: Vec<ObjectId> = chunk
                .iter()
                .filter_map(|(_, b)| b.filter(|b| d.can_name(*b) && d.by_ref(*b)))
                .collect();
            objects.prefetch_entries(&all_trees, &sha_bases).await?;
            let mut outside_bodies: HashMap<ObjectId, (Bytes, [u8; 20])> = HashMap::with_capacity(outside_loaded.len());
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
            // Delta + zlib-compress sub-chunks in parallel on the blocking thread pool.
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
    drop(tree_bases);

    // Files: read each file once in parallel (reusing earlier files from BaseCache as delta bases),
    // and compute deltas + zlib compression across worker threads in parallel with I/O.
    // A byte-weighted semaphore lets scattered large files overlap across a wide window without
    // letting consecutive multi-megabyte files exhaust memory.
    let capped_files = cap_delta_depth(&plan.files, &d.planned, opts.thin);
    let mut file_bases = BaseCache::for_plan(&capped_files);
    let mut seen_files: HashSet<ObjectId> = HashSet::with_capacity(capped_files.len());
    let mut wanted: Vec<(ObjectId, u32, FileBasePlan)> = Vec::with_capacity(capped_files.len());
    for (idx, &(id, base)) in capped_files.iter().enumerate() {
        let base_plan = match base {
            Some(b) if seen_files.contains(&b) => FileBasePlan::InPack {
                id: b,
                need_sha: !opts.ofs,
            },
            Some(b) if opts.thin && !d.planned.contains(&b) => FileBasePlan::Outside(b),
            _ => FileBasePlan::None,
        };
        seen_files.insert(id);
        let size = plan.file_sizes.get(idx).copied().unwrap_or(0);
        let permits = u32::try_from(size.div_ceil(1024).max(1))
            .unwrap_or(FILE_INFLIGHT_KIB)
            .min(FILE_INFLIGHT_KIB);
        wanted.push((id, permits, base_plan));
    }
    let mem_budget = Arc::new(tokio::sync::Semaphore::new(FILE_INFLIGHT_KIB as usize));
    let files_ok = scion_store::timed("files", async {
        // Acquire memory permits strictly in plan order BEFORE entering `.buffered(...)`, so a
        // later item waiting in FuturesOrdered's output queue can never hold permits needed by
        // an earlier item.
        let gated = futures::stream::unfold((wanted.into_iter(), mem_budget), |(mut iter, sem)| async move {
            let (id, permits, base_plan) = iter.next()?;
            let permit = sem.clone().acquire_many_owned(permits).await;
            Some(((id, base_plan, permit), (iter, sem)))
        });
        let io_stream = gated
            .map(|(id, base_plan, permit)| async move {
                let permit = permit.map_err(|_| Error::Internal("file memory budget closed".into()))?;
                match base_plan {
                    FileBasePlan::None => {
                        let content = blobs.get(&id).await?.ok_or_else(|| {
                            Error::Unservable(format!("the content of file {id} is missing (purged?)"))
                        })?;
                        Ok::<_, Error>((id, content, FileBaseFetched::None, permit))
                    }
                    FileBasePlan::InPack { id: b, need_sha } => {
                        let (content, sha) = if need_sha {
                            let (c, s) = tokio::try_join!(blobs.get(&id), cached_blob_sha(meta, repo, b))?;
                            (c, s)
                        } else {
                            (blobs.get(&id).await?, None)
                        };
                        let content = content.ok_or_else(|| {
                            Error::Unservable(format!("the content of file {id} is missing (purged?)"))
                        })?;
                        Ok((id, content, FileBaseFetched::InPack(b, sha), permit))
                    }
                    FileBasePlan::Outside(b) => {
                        let (content, base_bytes) = tokio::try_join!(blobs.get(&id), blobs.get(&b))?;
                        let content = content.ok_or_else(|| {
                            Error::Unservable(format!("the content of file {id} is missing (purged?)"))
                        })?;
                        let fetched = match base_bytes.filter(|_| content.len() <= crate::delta::MAX_DELTA_INPUT) {
                            Some(bytes) => {
                                let sha = match cached_blob_sha(meta, repo, b).await? {
                                    Some(sha) => sha,
                                    None => scion_query::git_hash("blob", &bytes),
                                };
                                FileBaseFetched::Outside(b, bytes, sha)
                            }
                            None => FileBaseFetched::None,
                        };
                        Ok((id, content, fetched, permit))
                    }
                }
            })
            .buffered(FILE_READ_AHEAD);

        let prepared_files = io_stream
            .map(move |item| {
                let (id, content, base_fetched, permit) = match item {
                    Ok(v) => v,
                    Err(e) => return futures::future::Either::Left(futures::future::ready(Err(e))),
                };
                let base = match base_fetched {
                    FileBaseFetched::Outside(b, bytes, sha) => Some((b, bytes, Some(sha))),
                    FileBaseFetched::InPack(b, sha_opt) => file_bases.take(&b).map(|bytes| (b, bytes, sha_opt)),
                    FileBaseFetched::None => None,
                };
                file_bases.insert(id, content.clone());
                let need_ref_sha = !opts.ofs;
                let content_len = content.len();
                let base_len = base.as_ref().map_or(0, |(_, bytes, _)| bytes.len());
                let build = move || {
                    let _permit = permit;
                    let base_meta = base.as_ref().map(|(b, bytes, sha_opt)| {
                        let sha = if need_ref_sha || sha_opt.is_some() {
                            Some(sha_opt.unwrap_or_else(|| scion_query::git_hash("blob", bytes)))
                        } else {
                            None
                        };
                        (*b, sha)
                    });
                    let prepared = Prepared::build(Kind::Blob, &content, base.as_ref().map(|(_, bytes, _)| &bytes[..]));
                    (id, prepared, base_meta)
                };
                if content_len <= INLINE_PREPARE_BYTES && base_len <= INLINE_PREPARE_BYTES {
                    futures::future::Either::Left(futures::future::ready(Ok(build())))
                } else {
                    futures::future::Either::Right(async move {
                        tokio::task::spawn_blocking(build)
                            .await
                            .map_err(|e| Error::Internal(format!("file pack worker failed: {e}")))
                    })
                }
            })
            .buffered(workers);

        let mut prepared_files = std::pin::pin!(prepared_files);
        let mut sent = 0usize;
        while let Some((id, prepared, base_meta)) = prepared_files.try_next().await? {
            let entry = d.write_prepared(&mut w, id, &prepared, base_meta);
            if !out.data(entry).await {
                return Ok(false);
            }
            sent += 1;
            if sent.is_multiple_of(10_000) && !out.progress(&format!("Writing files: {sent}\r")).await {
                return Ok(false);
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
}
