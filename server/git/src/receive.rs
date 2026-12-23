//! `git-receive-pack` (design §5): ref commands, the pack, git commits turned into Scion commits,
//! and ref updates through the same services as `scn`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use scion_auth::Principal;
use scion_object::git::{GitCommit, parse_commit, rebuilds};
use scion_object::{Changeset, EntryMode, FileChange, ObjectId, Tree, validate_name};
use scion_query::{
    GIT_BLOB_ID_KIND, GIT_BLOB_KIND, GIT_COMMIT_KIND, GIT_OBJECT_VERSION, GIT_SHA1_EXTENSION, GIT_TREE_ID_KIND,
    GIT_TREE_KIND, GITSHA_KIND, GITSHA_VERSION, git_hash, git_tree_body,
};
use scion_store::{BlobStore, BlobWrite, ChangesetRecord, DerivedWrite, IndexedObject, MetaStore};

use crate::objects::{
    GIT_COMMIT_EXTENSION, GIT_GITLINKS_EXTENSION, GIT_GITLINKS_KIND, GitTreeEntryMode, GitlinkNode, Objects,
    decode_gitlinks, encode_gitlinks, git_tree_body_raw,
};
use crate::pkt;
use crate::unpack::{ObjType, Unpacked};
use crate::upload::{Advertised, TAG_PREFIX};
use crate::{Error, Result};

/// What a push asks of a ref, after the gateway has checked the old value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefUpdate {
    /// A fast-forward: lands `new` on the branch, as `scn land` does.
    Land {
        name: String,
        new: ObjectId,
    },
    Create {
        name: String,
        new: ObjectId,
        /// For an annotated tag: its git tag object, as pushed.
        annotation: Option<Vec<u8>>,
    },
    /// A forced update to a commit that does not descend from the ref.
    Move {
        name: String,
        new: ObjectId,
        version: u64,
    },
    Delete {
        name: String,
        version: u64,
    },
}

/// A commit that [`PushBackend::create_many`] made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created {
    pub record: ChangesetRecord,
    /// The Scion trees that the commit made, which the store did not have before the batch.
    pub trees: Vec<(ObjectId, Bytes)>,
    /// Decoded forms of `trees` when already available, avoiding redundant decoding.
    pub decoded_trees: Vec<(ObjectId, Arc<Tree>)>,
}

/// Writes what a push brings, with the pusher's permissions. The server implements it with the
/// services `scn` uses, so the same authorization, pre-land checks and events apply.
#[async_trait::async_trait]
pub trait PushBackend: Send + Sync {
    /// Stores file contents in the repository.
    async fn store(
        &self,
        p: &Principal,
        repo: &str,
        objects: Vec<(ObjectId, Bytes)>,
    ) -> std::result::Result<(), String>;
    /// Creates a commit the gateway has built (it may carry `git.sha1` and `git.commit`).
    async fn create(&self, p: &Principal, repo: &str, cs: &Changeset) -> std::result::Result<ChangesetRecord, String>;
    /// Stores `files` and creates the commits `css` (parents first) in one batch. A parent can be
    /// an earlier commit of the batch. `known_trees` holds Scion trees carried from earlier
    /// windows of the push so tree building need not re-read them from object storage. The paths
    /// of each commit are checked as for `create`, and the rate limiter admits the batch one time.
    /// The result has one entry for each commit.
    async fn create_many(
        &self,
        p: &Principal,
        repo: &str,
        files: Vec<(ObjectId, Bytes)>,
        css: &[Changeset],
        known_trees: Arc<HashMap<ObjectId, Bytes>>,
    ) -> std::result::Result<Vec<Created>, String>;
    /// Writes verified blobs to the global BlobStore with delta-base hints without indexing them
    /// into `repo` yet. Returns `Ok(true)` if supported, or `Ok(false)` to fall back to sending
    /// file bytes through `create_many`.
    async fn store_blobs_unindexed(
        &self,
        _p: &Principal,
        _repo: &str,
        _blobs: Vec<BlobWrite>,
    ) -> std::result::Result<bool, String> {
        Ok(false)
    }
    /// Bulk-push variant of [`PushBackend::create_many`] accepting pre-stored blob sizes, decoded
    /// live trees, and earlier-window commit records.
    #[allow(clippy::too_many_arguments)]
    async fn create_many_bulk(
        &self,
        p: &Principal,
        repo: &str,
        files: Vec<(ObjectId, Bytes)>,
        _pre_stored: Vec<IndexedObject>,
        css: &[Changeset],
        known_trees: Arc<HashMap<ObjectId, Bytes>>,
        _known_decoded: Arc<HashMap<ObjectId, Arc<Tree>>>,
        _known_records: Arc<HashMap<ObjectId, ChangesetRecord>>,
    ) -> std::result::Result<Vec<Created>, String> {
        self.create_many(p, repo, files, css, known_trees).await
    }
    /// Updates one ref; the error is the reason git prints after `ng`.
    /// The request credential is retained only for a leader to reauthenticate a forwarded land.
    async fn update(
        &self,
        p: &Principal,
        credential: Option<&str>,
        repo: &str,
        u: RefUpdate,
    ) -> std::result::Result<(), String>;
}

pub const ZERO: [u8; 20] = [0; 20];

/// The receive-pack advertisement after the service line.
pub fn advertise(adv: &Advertised, agent: &str) -> BytesMut {
    let caps = format!(
        "report-status report-status-v2 delete-refs side-band-64k quiet ofs-delta no-thin object-format=sha1 agent={agent}"
    );
    let mut out = BytesMut::new();
    if adv.refs.is_empty() {
        pkt::put(
            &mut out,
            format!("{} capabilities^{{}}\0{caps}\n", "0".repeat(40)).as_bytes(),
        );
    }
    for (i, (name, sha)) in adv.refs.iter().enumerate() {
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

/// One command of a push: `old new ref`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub old: [u8; 20],
    pub new: [u8; 20],
    pub git_ref: String,
}

/// A parsed push: the commands and the client's capabilities. The pack follows them.
#[derive(Debug, Default)]
pub struct PushRequest {
    pub commands: Vec<Command>,
    pub side_band: bool,
    pub quiet: bool,
}

/// The next pkt-line of a stream, without its newline: `None` for a flush or the end.
fn read_line<R: std::io::Read>(r: &mut R) -> Result<Option<Vec<u8>>> {
    let mut head = [0u8; 4];
    match r.read_exact(&mut head) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(Error::Protocol(format!("reading the push: {e}"))),
    }
    let len = std::str::from_utf8(&head)
        .ok()
        .and_then(|h| usize::from_str_radix(h, 16).ok())
        .ok_or_else(|| {
            Error::Protocol(format!(
                "malformed pkt-line: bad length {:?}",
                String::from_utf8_lossy(&head)
            ))
        })?;
    match len {
        0 => Ok(None),
        1..=3 => Err(Error::Protocol("unexpected packet in commands".into())),
        _ => {
            let mut line = vec![0u8; len - 4];
            r.read_exact(&mut line)
                .map_err(|_| Error::Protocol("malformed pkt-line: truncated packet".into()))?;
            if line.last() == Some(&b'\n') {
                line.pop();
            }
            Ok(Some(line))
        }
    }
}

fn oid(s: &str) -> Result<[u8; 20]> {
    let mut out = [0u8; 20];
    hex::decode_to_slice(s, &mut out).map_err(|_| Error::Protocol(format!("bad object id {s:?}")))?;
    Ok(out)
}

/// Reads the commands, leaving `r` at the start of the pack.
pub fn parse_request<R: std::io::Read>(r: &mut R) -> Result<PushRequest> {
    let mut req = PushRequest::default();
    let mut first = true;
    while let Some(l) = read_line(r)? {
        let line = String::from_utf8_lossy(&l);
        if line.starts_with("shallow ") {
            return Err(Error::Unsupported(
                "pushing from a shallow clone is not supported".into(),
            ));
        }
        let (cmd, caps) = line.split_once('\0').unwrap_or((&line, ""));
        if first {
            for c in caps.split_whitespace() {
                match c {
                    "side-band-64k" | "side-band" => req.side_band = true,
                    "quiet" => req.quiet = true,
                    _ => {}
                }
            }
            first = false;
        }
        let mut it = cmd.split(' ');
        let (Some(old), Some(new), Some(git_ref), None) = (it.next(), it.next(), it.next(), it.next()) else {
            return Err(Error::Protocol(format!("bad command {cmd:?}")));
        };
        req.commands.push(Command {
            old: oid(old)?,
            new: oid(new)?,
            git_ref: git_ref.to_string(),
        });
    }
    Ok(req)
}

/// The Scion name of a pushed ref; other git refs cannot be pushed.
pub fn scion_ref_name(git_ref: &str) -> std::result::Result<String, String> {
    if let Some(b) = git_ref.strip_prefix("refs/heads/") {
        if b.starts_with(TAG_PREFIX) {
            return Err("branch names cannot start with tags/".into());
        }
        return Ok(b.to_string());
    }
    if let Some(t) = git_ref.strip_prefix("refs/tags/") {
        return Ok(format!("{TAG_PREFIX}{t}"));
    }
    Err("only refs/heads/* and refs/tags/* can be pushed".into())
}

/// The report git reads: `unpack ok` and `ok REF` or `ng REF reason` per command.
pub fn report(
    unpack: std::result::Result<(), String>,
    results: &[(String, std::result::Result<(), String>)],
) -> BytesMut {
    let mut out = BytesMut::new();
    match unpack {
        Ok(()) => pkt::put_line(&mut out, "unpack ok"),
        Err(e) => pkt::put_line(&mut out, &format!("unpack {}", one_line(&e))),
    }
    for (r, res) in results {
        match res {
            Ok(()) => pkt::put_line(&mut out, &format!("ok {r}")),
            Err(e) => pkt::put_line(&mut out, &format!("ng {r} {}", one_line(e))),
        }
    }
    out.extend_from_slice(pkt::FLUSH);
    out
}

fn one_line(s: &str) -> String {
    s.replace('\n', " ")
}

/// The mode of a directory in a git tree.
const GIT_TREE_MODE: u32 = 0o40000;

/// The mode of a submodule (gitlink) entry in a git tree.
const GIT_GITLINK_MODE: u32 = 0o160000;

fn submodule_error(path: &str) -> Error {
    Error::Unsupported(format!(
        "path {path} is a submodule; Scion repositories cannot hold submodules"
    ))
}

/// A pushed git tree's entry.
struct GitEntry {
    name: String,
    mode: u32,
    sha: [u8; 20],
}

fn parse_tree(body: &[u8]) -> Result<Vec<GitEntry>> {
    let bad = || Error::Protocol("malformed tree object".into());
    let mut out = Vec::new();
    let mut rest = body;
    while !rest.is_empty() {
        let sp = rest.iter().position(|&b| b == b' ').ok_or_else(bad)?;
        let mode = std::str::from_utf8(&rest[..sp])
            .ok()
            .and_then(|m| u32::from_str_radix(m, 8).ok())
            .ok_or_else(bad)?;
        let nul = rest[sp..].iter().position(|&b| b == 0).ok_or_else(bad)? + sp;
        let name = std::str::from_utf8(&rest[sp + 1..nul])
            .map_err(|_| Error::Unsupported("a path that is not UTF-8 cannot be pushed".into()))?
            .to_string();
        let sha: [u8; 20] = rest
            .get(nul + 1..nul + 21)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(bad)?;
        out.push(GitEntry { name, mode, sha });
        rest = &rest[nul + 21..];
    }
    Ok(out)
}

fn entry_mode(mode: u32, path: &str) -> Result<EntryMode> {
    match mode {
        0o100644 => Ok(EntryMode::File),
        0o100755 => Ok(EntryMode::Executable),
        0o120000 => Ok(EntryMode::Symlink),
        GIT_GITLINK_MODE => Err(submodule_error(path)),
        m => Err(Error::Unsupported(format!(
            "path {path} has mode {m:o}, which Scion cannot store"
        ))),
    }
}

/// A window of converted commits closes at this many commits.
const WINDOW_COMMITS: usize = 2_000;

/// A window also closes when the new files it gathered reach this many bytes.
const WINDOW_BYTES: usize = 64 << 20;

/// A window also closes when accumulated path changes reach this many rows, bounding Postgres
/// `path_changes` array sizes for huge merge/import commits.
const WINDOW_PATH_CHANGES: usize = 50_000;

/// Minimum pack blob count to pre-store blobs in Git delta-tree order before window conversion.
/// Small pushes keep blobs, trees and commits together in a single `create_many` pack.
const BULK_BLOB_THRESHOLD: usize = 64;

/// Raw uncompressed byte target per bulk blob pre-store batch (soft target: tries to finish the
/// current delta tree before flushing, hard cap at 2x).
const BLOB_BATCH_BYTES: usize = 192 << 20;

/// Upper bound on encoded Scion trees retained across push windows. Trees beyond this cap fall
/// back to the blob store.
const MAX_LIVE_TREE_BYTES: usize = 128 << 20;

/// Git metadata of a commit queued in a push window.
struct PushedCommit {
    sha: [u8; 20],
    tree: [u8; 20],
    first_parent: Option<[u8; 20]>,
    gitlinks: BTreeMap<String, [u8; 20]>,
}

/// The commits that one `create_many` call writes.
#[derive(Default)]
struct Window {
    /// Pack files that no earlier window stored (used when bulk blob pre-store did not run).
    files: Vec<(ObjectId, Bytes)>,
    /// Pack files already written to global BlobStore that still need indexing in `repo`.
    indexed_files: Vec<IndexedObject>,
    bytes: usize,
    path_changes: usize,
    /// The changesets, parents first.
    css: Vec<Changeset>,
    /// For each changeset: its git commit SHA, pushed git tree SHA, and first parent git SHA.
    pushed: Vec<PushedCommit>,
    /// The Scion id of each changeset (it has no record yet) → its first parent.
    ids: HashMap<ObjectId, Option<ObjectId>>,
    /// (file, git SHA) of the files in `files` / `indexed_files`.
    blob_shas: Vec<(ObjectId, [u8; 20])>,
}

/// Live Scion trees carried across windows of one `convert` call so `create_many` does not
/// re-read trees that earlier windows built.
///
/// After each window, only trees reachable from commits that still have unconverted first-parent
/// children are retained, keeping memory proportional to active working trees rather than history.
struct LiveTrees {
    /// Tree id → encoded Scion tree bytes, shared read-only with `create_many`.
    bytes: Arc<HashMap<ObjectId, Bytes>>,
    /// Tree id → decoded Scion tree, shared read-only with `create_many` to skip re-decoding.
    decoded: Arc<HashMap<ObjectId, Arc<Tree>>>,
    /// Tree id → child directory ids for reachability sweeps.
    children: HashMap<ObjectId, Vec<ObjectId>>,
    /// Encoded bytes currently retained in `bytes`.
    total_bytes: usize,
    /// Hard cap on `total_bytes`.
    max_bytes: usize,
    /// Remaining unconverted commits in this `convert` call that name each git commit as first parent.
    fp_uses: HashMap<[u8; 20], usize>,
    /// Converted git commit SHA → Scion root tree id while `fp_uses > 0`.
    active_roots: HashMap<[u8; 20], ObjectId>,
}

impl LiveTrees {
    fn new(max_bytes: usize) -> Self {
        Self {
            bytes: Arc::new(HashMap::new()),
            decoded: Arc::new(HashMap::new()),
            children: HashMap::new(),
            total_bytes: 0,
            max_bytes,
            fp_uses: HashMap::new(),
            active_roots: HashMap::new(),
        }
    }

    fn reset(&mut self, fp_uses: HashMap<[u8; 20], usize>, max_bytes: usize) {
        self.clear();
        self.fp_uses = fp_uses;
        self.max_bytes = max_bytes;
    }

    fn clear(&mut self) {
        Arc::make_mut(&mut self.bytes).clear();
        Arc::make_mut(&mut self.decoded).clear();
        self.children.clear();
        self.total_bytes = 0;
        self.fp_uses.clear();
        self.active_roots.clear();
    }

    fn get(&self, id: &ObjectId) -> Option<Bytes> {
        self.bytes.get(id).cloned()
    }

    fn insert(&mut self, id: ObjectId, raw: Bytes, tree: &Tree) {
        let map = Arc::make_mut(&mut self.bytes);
        if map.contains_key(&id) || self.total_bytes.saturating_add(raw.len()) > self.max_bytes {
            return;
        }
        self.total_bytes += raw.len();
        map.insert(id, raw);
        Arc::make_mut(&mut self.decoded).insert(id, Arc::new(tree.clone()));
        let kids = tree
            .entries()
            .iter()
            .filter(|e| e.mode == EntryMode::Tree)
            .map(|e| e.id)
            .collect();
        self.children.insert(id, kids);
    }

    fn snapshot(&self) -> Arc<HashMap<ObjectId, Bytes>> {
        Arc::clone(&self.bytes)
    }

    fn snapshot_decoded(&self) -> Arc<HashMap<ObjectId, Arc<Tree>>> {
        Arc::clone(&self.decoded)
    }

    /// Updates active first-parent roots for a completed window and sweeps trees no longer
    /// reachable from any active root.
    fn absorb(&mut self, pushed: &[PushedCommit], created: &[Created], new: &HashMap<ObjectId, Arc<Tree>>) {
        for (p, c) in pushed.iter().zip(created) {
            if let Some(fp) = &p.first_parent
                && let Some(left) = self.fp_uses.get_mut(fp)
            {
                *left -= 1;
                if *left == 0 {
                    self.fp_uses.remove(fp);
                    self.active_roots.remove(fp);
                }
            }
            if self.fp_uses.contains_key(&p.sha) {
                self.active_roots.insert(p.sha, c.record.root_tree);
            }
        }
        let map = Arc::make_mut(&mut self.bytes);
        let dec = Arc::make_mut(&mut self.decoded);
        if self.active_roots.is_empty() {
            map.clear();
            dec.clear();
            self.children.clear();
            self.total_bytes = 0;
            return;
        }
        let mut keep = HashSet::new();
        let mut stack: Vec<ObjectId> = self.active_roots.values().copied().collect();
        while let Some(id) = stack.pop() {
            if !keep.insert(id) {
                continue;
            }
            if let Some(tree) = new.get(&id) {
                for e in tree.entries() {
                    if e.mode == EntryMode::Tree {
                        stack.push(e.id);
                    }
                }
            } else if let Some(kids) = self.children.get(&id) {
                stack.extend(kids.iter().copied());
            }
        }
        map.retain(|id, _| keep.contains(id));
        dec.retain(|id, _| keep.contains(id));
        self.children.retain(|id, _| keep.contains(id));
        self.total_bytes = map.values().map(Bytes::len).sum();
        for (id, raw) in created.iter().flat_map(|c| &c.trees) {
            if !keep.contains(id) || map.contains_key(id) {
                continue;
            }
            if self.total_bytes.saturating_add(raw.len()) > self.max_bytes {
                continue;
            }
            self.total_bytes += raw.len();
            map.insert(*id, raw.clone());
            if let Some(tree) = new.get(id) {
                dec.insert(*id, Arc::clone(tree));
                let kids = tree
                    .entries()
                    .iter()
                    .filter(|e| e.mode == EntryMode::Tree)
                    .map(|e| e.id)
                    .collect();
                self.children.insert(*id, kids);
            }
        }
    }
}

/// Turns the pushed commits into Scion commits, parents first.
pub struct Converter<'a> {
    pub meta: &'a dyn MetaStore,
    pub blobs: &'a dyn BlobStore,
    pub repo: &'a str,
    pub pack: &'a Unpacked,
    objects: Objects<'a>,
    /// git commit SHA → Scion commit, for known commits and the ones made so far.
    commits: HashMap<[u8; 20], ObjectId>,
    /// The commits that are not written yet.
    win: Window,
    /// A window closes at this many commits.
    pub(crate) max_commits: usize,
    /// A window closes when its new files reach this many bytes.
    pub(crate) max_bytes: usize,
    /// Hard cap on live Scion tree bytes carried across windows.
    pub(crate) max_live_tree_bytes: usize,
    /// Minimum pack blob count to trigger bulk delta-ordered blob pre-storage.
    pub(crate) pre_store_min_blobs: usize,
    /// Live Scion trees retained across windows of the active `convert` call.
    live: LiveTrees,
    /// Commit records written in earlier windows of this `convert` call, avoiding metadata reads.
    records: Arc<HashMap<ObjectId, ChangesetRecord>>,
    /// Whether pack blobs were already pre-stored into the global BlobStore for this push.
    pre_stored_done: bool,
    /// git blob SHA → (Scion blob id, byte size) for blobs pre-stored in the global BlobStore.
    pre_stored_blobs: HashMap<[u8; 20], (ObjectId, u64)>,
    stored: HashSet<ObjectId>,
    /// File id → git SHA, for the files this push knows.
    blob_shas: HashMap<ObjectId, [u8; 20]>,
    /// Directory id → git SHA, for the directories this push knows.
    tree_shas: HashMap<ObjectId, [u8; 20]>,
    /// git tree SHA → Scion directory id, populated from base trees and resolved parent entries.
    git_tree_ids: HashMap<[u8; 20], ObjectId>,
    /// git blob SHA → Scion file id, populated from resolved parent entries.
    git_blob_ids: HashMap<[u8; 20], ObjectId>,
    /// Commits whose trees were indexed by git SHA, when a lookup missed.
    indexed: HashSet<ObjectId>,
    /// git commit SHA → its git tree SHA, for the commits converted or read as a base.
    trees: HashMap<[u8; 20], [u8; 20]>,
    /// git commit SHA → opaque gitlink entries in that commit's tree.
    commit_gitlinks: HashMap<[u8; 20], BTreeMap<String, [u8; 20]>>,
    /// Overlaid git tree SHA → raw git tree body for pre-existing parent commits with gitlinks.
    overlaid_base_trees: HashMap<[u8; 20], Vec<u8>>,
}

impl<'a> Converter<'a> {
    pub fn new(meta: &'a dyn MetaStore, blobs: &'a dyn BlobStore, repo: &'a str, pack: &'a Unpacked) -> Self {
        Self {
            meta,
            blobs,
            repo,
            pack,
            objects: Objects::new(meta, blobs, repo),
            commits: HashMap::new(),
            win: Window::default(),
            max_commits: WINDOW_COMMITS,
            max_bytes: WINDOW_BYTES,
            max_live_tree_bytes: MAX_LIVE_TREE_BYTES,
            pre_store_min_blobs: BULK_BLOB_THRESHOLD,
            live: LiveTrees::new(MAX_LIVE_TREE_BYTES),
            records: Arc::new(HashMap::new()),
            pre_stored_done: false,
            pre_stored_blobs: HashMap::new(),
            stored: HashSet::new(),
            blob_shas: HashMap::new(),
            tree_shas: HashMap::new(),
            git_tree_ids: HashMap::new(),
            git_blob_ids: HashMap::new(),
            indexed: HashSet::new(),
            trees: HashMap::new(),
            commit_gitlinks: HashMap::new(),
            overlaid_base_trees: HashMap::new(),
        }
    }

    /// The Scion commit of a git SHA the repository has.
    pub async fn known(&mut self, sha: &[u8; 20]) -> Result<Option<ObjectId>> {
        if let Some(id) = self.commits.get(sha) {
            return Ok(Some(*id));
        }
        let id = self
            .meta
            .get_derived(self.repo, GITSHA_KIND, GITSHA_VERSION, sha)
            .await?
            .and_then(|v| ObjectId::from_bytes(&v).ok());
        if let Some(id) = id {
            self.commits.insert(*sha, id);
        }
        Ok(id)
    }

    /// The pack's commits that `tip` needs, parents first. A parent outside the pack must be known.
    /// One batched read finds which of them the repository has.
    async fn order(&mut self, tip: [u8; 20]) -> Result<Vec<[u8; 20]>> {
        self.resolve(tip).await?;
        let mut out = Vec::new();
        let mut done: HashSet<[u8; 20]> = HashSet::new();
        // (commit, its parents pushed already)
        let mut stack: Vec<([u8; 20], bool)> = vec![(tip, false)];
        while let Some((sha, expanded)) = stack.pop() {
            if done.contains(&sha) {
                continue;
            }
            if expanded {
                done.insert(sha);
                out.push(sha);
                continue;
            }
            if self.commits.contains_key(&sha) {
                done.insert(sha);
                continue;
            }
            let c = self.git_commit(&sha)?;
            stack.push((sha, true));
            for p in c.parents.iter().rev() {
                if !done.contains(p) {
                    stack.push((*p, false));
                }
            }
        }
        Ok(out)
    }

    /// Adds to `commits` each SHA the repository has among `tip`, the pack commits that `tip`
    /// reaches and their parents, with one `get_derived_many`.
    async fn resolve(&mut self, tip: [u8; 20]) -> Result<()> {
        let mut keys = Vec::new();
        let mut seen = HashSet::from([tip]);
        let mut todo = vec![tip];
        while let Some(sha) = todo.pop() {
            if self.commits.contains_key(&sha) {
                continue;
            }
            keys.push(sha.to_vec());
            // A malformed or missing commit is reported by `git_commit` if `order` needs it
            if let Some((ObjType::Commit, raw)) = self.pack.get(&sha)? {
                for p in parse_commit(&raw).map(|c| c.parents).unwrap_or_default() {
                    if seen.insert(p) {
                        todo.push(p);
                    }
                }
            }
        }
        if keys.is_empty() {
            return Ok(());
        }
        let values = self
            .meta
            .get_derived_many(self.repo, GITSHA_KIND, GITSHA_VERSION, &keys)
            .await?;
        for (key, value) in keys.iter().zip(values) {
            if let Some(id) = value.and_then(|v| ObjectId::from_bytes(&v).ok()) {
                self.commits.insert(key[..].try_into().expect("20 bytes"), id);
            }
        }
        Ok(())
    }

    fn git_commit(&self, sha: &[u8; 20]) -> Result<GitCommit> {
        match self.pack.get(sha)? {
            Some((ObjType::Commit, raw)) => {
                parse_commit(&raw).ok_or_else(|| Error::Protocol(format!("malformed commit {}", hex::encode(sha))))
            }
            Some((ObjType::Tag, _)) => Err(Error::Unsupported(format!(
                "{} is a tag, not a commit: tags of tags are not supported",
                hex::encode(sha)
            ))),
            Some(_) => Err(Error::Protocol(format!("{} is not a commit", hex::encode(sha)))),
            None => Err(Error::Protocol(format!(
                "commit {} is neither in the pack nor in the repository",
                hex::encode(sha)
            ))),
        }
    }

    /// When `sha` is a tag object in the pack: the commit it names and the object itself. Tags
    /// of anything but a commit are refused.
    pub fn pushed_tag(&self, sha: &[u8; 20]) -> Result<Option<([u8; 20], Vec<u8>)>> {
        let Some((ObjType::Tag, raw)) = self.pack.get(sha)? else {
            return Ok(None);
        };
        let tag = scion_object::git::parse_tag(&raw)
            .ok_or_else(|| Error::Protocol(format!("malformed tag {}", hex::encode(sha))))?;
        if tag.kind != "commit" {
            return Err(Error::Unsupported(format!(
                "tag {} names a {}: only tags of commits are supported",
                tag.name, tag.kind
            )));
        }
        Ok(Some((tag.object, raw.to_vec())))
    }

    /// Makes the Scion commits for `tip` and returns its Scion commit. The commits are written
    /// in windows, one `create_many` call for each. Refuses branch tips whose tree contains a
    /// submodule (gitlink), while accepting historical gitlinks that `tip` no longer has.
    pub async fn convert(&mut self, p: &Principal, backend: &dyn PushBackend, tip: [u8; 20]) -> Result<ObjectId> {
        self.convert_for_ref(p, backend, tip, false).await
    }

    /// Like [`Converter::convert`], optionally allowing gitlinks on `tip` itself (for tags
    /// pointing at historical commits).
    pub async fn convert_for_ref(
        &mut self,
        p: &Principal,
        backend: &dyn PushBackend,
        tip: [u8; 20],
        allow_tip_gitlinks: bool,
    ) -> Result<ObjectId> {
        let (id, _) = self
            .convert_for_ref_with_base(p, backend, tip, allow_tip_gitlinks, None)
            .await?;
        Ok(id)
    }

    /// Like [`Converter::convert_for_ref`], also returning whether `base` is provably an ancestor
    /// of the converted tip using only the commit records produced during this push (avoiding
    /// metadata queries on fast-forward pushes).
    pub async fn convert_for_ref_with_base(
        &mut self,
        p: &Principal,
        backend: &dyn PushBackend,
        tip: [u8; 20],
        allow_tip_gitlinks: bool,
        base: Option<ObjectId>,
    ) -> Result<(ObjectId, bool)> {
        let res = self.convert_inner(p, backend, tip, allow_tip_gitlinks).await;
        let is_ff = match (&res, base) {
            (Ok(new), Some(target)) => self.reaches_in_memory(*new, target),
            _ => false,
        };
        self.live.clear();
        Arc::make_mut(&mut self.records).clear();
        res.map(|id| (id, is_ff))
    }

    fn reaches_in_memory(&self, descendant: ObjectId, ancestor: ObjectId) -> bool {
        if descendant == ancestor {
            return true;
        }
        let mut stack = vec![descendant];
        let mut seen = HashSet::from([descendant]);
        while let Some(cur) = stack.pop() {
            let Some(rec) = self.records.get(&cur) else {
                continue;
            };
            for &parent in &rec.parents {
                if parent == ancestor {
                    return true;
                }
                if seen.insert(parent) {
                    stack.push(parent);
                }
            }
        }
        false
    }

    async fn convert_inner(
        &mut self,
        p: &Principal,
        backend: &dyn PushBackend,
        tip: [u8; 20],
        allow_tip_gitlinks: bool,
    ) -> Result<ObjectId> {
        // `order` also resolves `tip`: it gives no commits when the repository has it
        let ordered = scion_store::timed("order", self.order(tip)).await?;
        // Validate tip and pack trees BEFORE writing any blobs to storage so rejected pushes do
        // not leave unreferenced objects behind.
        scion_store::timed("validate", self.validate_push(tip, &ordered, allow_tip_gitlinks)).await?;
        if !ordered.is_empty() {
            self.pre_store_pack_blobs(p, backend).await?;
        }
        let mut fp_uses: HashMap<[u8; 20], usize> = HashMap::new();
        for sha in &ordered {
            if let Some(fp) = self.git_commit(sha)?.parents.first() {
                *fp_uses.entry(*fp).or_default() += 1;
            }
        }
        self.live.reset(fp_uses, self.max_live_tree_bytes);
        let mut prev_maps: Option<Vec<DerivedWrite<'static>>> = None;
        for sha in ordered {
            self.add_commit(sha, !allow_tip_gitlinks && sha == tip).await?;
            if self.win.css.len() >= self.max_commits
                || self.win.bytes >= self.max_bytes
                || self.win.path_changes >= WINDOW_PATH_CHANGES
            {
                prev_maps = self.close_window(p, backend, prev_maps.take()).await?;
            }
        }
        prev_maps = self.close_window(p, backend, prev_maps.take()).await?;
        if let Some(last_maps) = prev_maps.take() {
            scion_store::timed("write_maps", self.meta.put_derived_batches(self.repo, &last_maps)).await?;
        }
        self.known(&tip)
            .await?
            .ok_or_else(|| Error::Internal("tip not converted".into()))
    }

    /// Validates `tip` (rejecting gitlinks when `!allow_tip_gitlinks`) and all pack trees
    /// reachable from `ordered` (rejecting invalid modes, non-UTF-8 paths, and invalid Scion
    /// entry names) before any blob is written to storage.
    async fn validate_push(&mut self, tip: [u8; 20], ordered: &[[u8; 20]], allow_tip_gitlinks: bool) -> Result<()> {
        if !allow_tip_gitlinks {
            if let Some(&id) = self.commits.get(&tip) {
                let gl = self.parent_gitlinks(tip, id).await?;
                if let Some(path) = gl.keys().next() {
                    return Err(submodule_error(path));
                }
            } else {
                let c = self.git_commit(&tip)?;
                let mut seen: HashSet<[u8; 20]> = HashSet::new();
                let mut stack = vec![(c.tree, String::new())];
                while let Some((tree_sha, prefix)) = stack.pop() {
                    if !seen.insert(tree_sha) {
                        continue;
                    }
                    let Some((kind, body)) = self.pack.get(&tree_sha)? else {
                        continue;
                    };
                    if kind != ObjType::Tree {
                        return Err(Error::Protocol(format!("{} is not a tree", hex::encode(tree_sha))));
                    }
                    for e in parse_tree(&body)? {
                        let path = format!("{prefix}{}", e.name);
                        validate_name(&e.name).map_err(|err| Error::Unsupported(format!("path {path:?}: {err}")))?;
                        if e.mode == GIT_GITLINK_MODE {
                            return Err(submodule_error(&path));
                        }
                        if e.mode == GIT_TREE_MODE {
                            stack.push((e.sha, format!("{path}/")));
                        } else {
                            entry_mode(e.mode, &path)?;
                        }
                    }
                }
            }
        }
        let mut checked_trees: HashSet<[u8; 20]> = HashSet::new();
        for sha in ordered {
            let c = self.git_commit(sha)?;
            let mut stack = vec![(c.tree, String::new())];
            while let Some((tree_sha, prefix)) = stack.pop() {
                if !checked_trees.insert(tree_sha) {
                    continue;
                }
                let Some((kind, body)) = self.pack.get(&tree_sha)? else {
                    continue;
                };
                if kind != ObjType::Tree {
                    return Err(Error::Protocol(format!("{} is not a tree", hex::encode(tree_sha))));
                }
                for e in parse_tree(&body)? {
                    let path = format!("{prefix}{}", e.name);
                    validate_name(&e.name).map_err(|err| Error::Unsupported(format!("path {path:?}: {err}")))?;
                    if e.mode == GIT_TREE_MODE {
                        stack.push((e.sha, format!("{path}/")));
                    } else if e.mode != GIT_GITLINK_MODE {
                        entry_mode(e.mode, &path)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns the opaque gitlinks of parent commit `ps` (Scion commit `id`), reading derived
    /// metadata when `ps` was already in the repository before this push (0 blob reads when absent).
    async fn parent_gitlinks(&mut self, ps: [u8; 20], id: ObjectId) -> Result<BTreeMap<String, [u8; 20]>> {
        if let Some(gl) = self.commit_gitlinks.get(&ps) {
            return Ok(gl.clone());
        }
        let gl = match self
            .meta
            .get_derived(self.repo, GIT_GITLINKS_KIND, GIT_OBJECT_VERSION, &id.to_bytes())
            .await?
        {
            Some(raw) => decode_gitlinks(&raw)?,
            None => BTreeMap::new(),
        };
        if !gl.is_empty() {
            let root = self.record(id).await?.root_tree;
            let node = GitlinkNode::from_map(&gl);
            let (root_sha, built) = self.objects.overlaid_trees(root, &node).await?;
            self.trees.insert(ps, root_sha);
            for (tree_sha, body) in built {
                self.overlaid_base_trees.insert(tree_sha, body);
            }
        }
        self.commit_gitlinks.insert(ps, gl.clone());
        Ok(gl)
    }

    /// Pre-stores pack blobs into the global content-addressed BlobStore in Git delta-tree order
    /// (bases before dependents) so multi-version blobs are delta-compressed into large packs
    /// without waiting for background repack. Blobs are not indexed into `self.repo` here: each
    /// window indexes only the blobs referenced by its authorized commits.
    async fn pre_store_pack_blobs(&mut self, p: &Principal, backend: &dyn PushBackend) -> Result<()> {
        if self.pre_stored_done || self.pack.blob_count() < self.pre_store_min_blobs {
            return Ok(());
        }
        self.pre_stored_done = true;

        let all_blobs = self.pack.blob_shas();
        let blob_set: HashSet<[u8; 20]> = all_blobs.iter().copied().collect();
        let mut children: HashMap<[u8; 20], Vec<[u8; 20]>> = HashMap::new();
        let mut roots: Vec<[u8; 20]> = Vec::new();
        for &sha in &all_blobs {
            match self.pack.blob_base(&sha) {
                Some(base) if base != sha && blob_set.contains(&base) => {
                    children.entry(base).or_default().push(sha);
                }
                _ => roots.push(sha),
            }
        }

        // Group each delta root with its entire subtree in base-first DFS order.
        let mut visited: HashSet<[u8; 20]> = HashSet::with_capacity(all_blobs.len());
        let mut chains: Vec<Vec<BlobChainItem>> = Vec::with_capacity(roots.len());
        for root in roots.into_iter().chain(all_blobs) {
            if !visited.insert(root) {
                continue;
            }
            let mut chain = Vec::new();
            let mut stack: Vec<BlobChainItem> = vec![(root, None)];
            while let Some((sha, base)) = stack.pop() {
                chain.push((sha, base));
                if let Some(kids) = children.get(&sha) {
                    for &k in kids.iter().rev() {
                        if visited.insert(k) {
                            stack.push((k, Some(sha)));
                        }
                    }
                }
            }
            chains.push(chain);
        }

        let mut pending_batch: Vec<BlobChainItem> = Vec::new();
        let mut batch_est_bytes: usize = 0;
        let flush_batch =
            async |batch: Vec<BlobChainItem>, pre_stored: &mut HashMap<[u8; 20], (ObjectId, u64)>| -> Result<bool> {
                if batch.is_empty() {
                    return Ok(true);
                }
                let pack = self.pack;
                let hashed = run_blocking_ref(|| hash_pack_blobs(pack, &batch))?;
                let mut git_to_scion: HashMap<[u8; 20], ObjectId> = HashMap::with_capacity(hashed.len());
                let mut writes: Vec<BlobWrite> = Vec::with_capacity(hashed.len());
                let mut sizes: Vec<([u8; 20], ObjectId, u64)> = Vec::with_capacity(hashed.len());
                for (sha, id, data, base_git) in hashed {
                    let len = data.len() as u64;
                    let base = base_git.and_then(|b| git_to_scion.get(&b).copied());
                    git_to_scion.insert(sha, id);
                    sizes.push((sha, id, len));
                    writes.push(BlobWrite { id, data, base });
                }
                let supported = scion_store::timed("store_blobs", backend.store_blobs_unindexed(p, self.repo, writes))
                    .await
                    .map_err(Error::Unservable)?;
                if !supported {
                    return Ok(false);
                }
                for (sha, id, len) in sizes {
                    pre_stored.insert(sha, (id, len));
                }
                Ok(true)
            };

        // Stream complete delta trees in bounded raw-byte batches to keep memory bounded while
        // keeping every base adjacent to its delta dependents inside the same pack.
        for chain in chains {
            for item in chain {
                let est = self.pack.object_len(&item.0).unwrap_or(0);
                pending_batch.push(item);
                batch_est_bytes = batch_est_bytes.saturating_add(est);
                if batch_est_bytes >= BLOB_BATCH_BYTES * 2 {
                    let batch = std::mem::take(&mut pending_batch);
                    batch_est_bytes = 0;
                    if !flush_batch(batch, &mut self.pre_stored_blobs).await? {
                        return Ok(());
                    }
                }
            }
            if batch_est_bytes >= BLOB_BATCH_BYTES {
                let batch = std::mem::take(&mut pending_batch);
                batch_est_bytes = 0;
                if !flush_batch(batch, &mut self.pre_stored_blobs).await? {
                    return Ok(());
                }
            }
        }
        flush_batch(pending_batch, &mut self.pre_stored_blobs).await?;
        Ok(())
    }

    /// Builds the changeset of a pushed commit and adds it to the window. Its later children
    /// find it through `commits` and `trees`, so they need no store read.
    async fn add_commit(&mut self, sha: [u8; 20], reject_gitlinks: bool) -> Result<()> {
        let raw = match self.pack.get(&sha)? {
            Some((ObjType::Commit, raw)) => raw,
            Some(_) => return Err(Error::Protocol(format!("{} is not a commit", hex::encode(sha)))),
            None => return Err(Error::Internal("ordered commit missing".into())),
        };
        let c = parse_commit(&raw).ok_or_else(|| Error::Protocol(format!("malformed commit {}", hex::encode(sha))))?;
        let mut parents = Vec::with_capacity(c.parents.len());
        for ps in &c.parents {
            let id = self
                .known(ps)
                .await?
                .ok_or_else(|| Error::Internal(format!("parent {} not converted", hex::encode(ps))))?;
            parents.push(id);
        }
        let (root, mut gitlinks) = match (c.parents.first(), parents.first()) {
            (Some(ps), Some(id)) => {
                let gl = self.parent_gitlinks(*ps, *id).await?;
                let base = self.base_tree(*ps, *id).await?;
                (Some(base), gl)
            }
            _ => (None, BTreeMap::new()),
        };
        let mut delta = Vec::new();
        self.diff(c.tree, root, parents.first().copied(), &mut delta, &mut gitlinks)
            .await?;
        if reject_gitlinks && let Some(path) = gitlinks.keys().next() {
            return Err(submodule_error(path));
        }
        let mut ext = BTreeMap::from([(GIT_SHA1_EXTENSION.to_string(), sha.to_vec())]);
        if !rebuilds(&raw, &c) {
            ext.insert(GIT_COMMIT_EXTENSION.to_string(), raw.to_vec());
        }
        if !gitlinks.is_empty() {
            ext.insert(GIT_GITLINKS_EXTENSION.to_string(), encode_gitlinks(&gitlinks));
        }
        let change_id: [u8; 16] = sha[..16].try_into().expect("16 of 20 bytes");
        let delta_len = delta.len();
        let cs = Changeset::new(parents, c.author, c.committer, c.message, change_id, delta, ext)
            .map_err(|e| Error::Unsupported(format!("commit {}: {e}", hex::encode(sha))))?;
        let id = cs.id();
        self.commits.insert(sha, id);
        self.trees.insert(sha, c.tree);
        self.commit_gitlinks.insert(sha, gitlinks.clone());
        self.win.ids.insert(id, cs.parents.first().copied());
        self.win.pushed.push(PushedCommit {
            sha,
            tree: c.tree,
            first_parent: c.parents.first().copied(),
            gitlinks,
        });
        self.win.path_changes += delta_len;
        self.win.css.push(cs);
        Ok(())
    }

    /// Writes the window with one `create_many` (overlapping the previous window's `write_maps`),
    /// checks the trees it made, and returns this window's git SHA maps to be written next.
    async fn close_window(
        &mut self,
        p: &Principal,
        backend: &dyn PushBackend,
        prev_maps: Option<Vec<DerivedWrite<'static>>>,
    ) -> Result<Option<Vec<DerivedWrite<'static>>>> {
        let win = std::mem::take(&mut self.win);
        if win.css.is_empty() {
            return Ok(prev_maps);
        }
        let meta = self.meta;
        let repo = self.repo;
        let (created_res, prev_res) = tokio::join!(
            scion_store::timed(
                "create_many",
                backend.create_many_bulk(
                    p,
                    repo,
                    win.files,
                    win.indexed_files,
                    &win.css,
                    self.live.snapshot(),
                    self.live.snapshot_decoded(),
                    Arc::clone(&self.records),
                ),
            ),
            async {
                if let Some(maps) = prev_maps {
                    scion_store::timed("write_maps", meta.put_derived_batches(repo, &maps)).await?;
                }
                Ok::<(), Error>(())
            }
        );
        prev_res?;
        let created = created_res.map_err(Error::Unservable)?;
        if created.len() != win.css.len() || created.iter().zip(&win.css).any(|(c, cs)| c.record.id != cs.id()) {
            return Err(Error::Internal("create_many made other commits than asked".into()));
        }
        let (new, tree_order) = decode_trees(&created)?;
        let roots: Vec<ObjectId> = created.iter().map(|c| c.record.root_tree).collect();
        scion_store::timed("tree_shas", self.tree_shas_of(&new, &tree_order, &roots)).await?;
        // The SHA git sees must be the SHA of what Scion stores (with opaque gitlinks overlaid)
        for (pushed, c) in win.pushed.iter().zip(&created) {
            let actual = if pushed.gitlinks.is_empty() {
                self.tree_shas.get(&c.record.root_tree).copied()
            } else {
                let node = GitlinkNode::from_map(&pushed.gitlinks);
                Some(self.overlaid_root_sha(Some(c.record.root_tree), &node, &new).await?)
            };
            if actual != Some(pushed.tree) {
                return Err(Error::Unsupported(format!(
                    "commit {}: its tree cannot be stored exactly (an unusual entry order or mode)",
                    hex::encode(pushed.sha)
                )));
            }
        }
        let commit_shas: Vec<(ObjectId, [u8; 20])> = win
            .pushed
            .iter()
            .zip(&created)
            .map(|(pushed, c)| (c.record.id, pushed.sha))
            .collect();
        let commit_gitlinks: Vec<(ObjectId, Vec<u8>)> = win
            .pushed
            .iter()
            .zip(&created)
            .filter(|(pushed, _)| !pushed.gitlinks.is_empty())
            .map(|(pushed, c)| (c.record.id, encode_gitlinks(&pushed.gitlinks)))
            .collect();
        let next_maps = self.build_map_batches(&commit_shas, &win.blob_shas, new.keys(), commit_gitlinks);
        self.live.absorb(&win.pushed, &created, &new);
        let recs = Arc::make_mut(&mut self.records);
        for c in created {
            recs.insert(c.record.id, c.record);
        }
        Ok((!next_maps.is_empty()).then_some(next_maps))
    }

    /// Computes the git tree SHA of `scion_tree_id` overlaid with `node`'s opaque gitlinks, using
    /// `new` window trees, live trees, and cached/stored SHAs.
    fn overlaid_root_sha<'b>(
        &'b mut self,
        scion_tree_id: Option<ObjectId>,
        node: &'b GitlinkNode,
        new: &'b HashMap<ObjectId, Arc<Tree>>,
    ) -> Pin<Box<dyn Future<Output = Result<[u8; 20]>> + Send + 'b>> {
        Box::pin(async move {
            let scion_tree: Option<Arc<Tree>> = match scion_tree_id {
                Some(id) => Some(match new.get(&id) {
                    Some(t) => Arc::clone(t),
                    None => Arc::new(self.load(id).await?),
                }),
                None => None,
            };

            let mut child_overlaid: HashMap<String, [u8; 20]> = HashMap::with_capacity(node.dirs.len());
            for (dir_name, child_node) in &node.dirs {
                let child_scion = scion_tree
                    .as_ref()
                    .and_then(|t| t.get(dir_name).filter(|e| e.mode == EntryMode::Tree).map(|e| e.id));
                let child_sha = self.overlaid_root_sha(child_scion, child_node, new).await?;
                child_overlaid.insert(dir_name.clone(), child_sha);
            }

            let mut entries: Vec<(String, GitTreeEntryMode, [u8; 20])> = Vec::new();
            if let Some(tree) = &scion_tree {
                for e in tree.entries() {
                    if e.mode == EntryMode::Tree && child_overlaid.contains_key(&e.name) {
                        continue;
                    }
                    let sha = if e.mode == EntryMode::Tree {
                        if let Some(&sha) = self.tree_shas.get(&e.id) {
                            sha
                        } else {
                            let sha = self.objects.tree_sha(e.id).await?;
                            self.tree_shas.insert(e.id, sha);
                            sha
                        }
                    } else if let Some(&sha) = self.blob_shas.get(&e.id) {
                        sha
                    } else {
                        let cached = self.objects.cached_many(GIT_BLOB_KIND, &[e.id]).await?;
                        let sha = match cached.into_iter().next() {
                            Some((_, sha)) => sha,
                            None => {
                                let content = self
                                    .blobs
                                    .get(&e.id)
                                    .await?
                                    .ok_or_else(|| Error::Internal(format!("file {} is missing", e.id)))?;
                                git_hash("blob", &content)
                            }
                        };
                        self.blob_shas.insert(e.id, sha);
                        sha
                    };
                    entries.push((e.name.clone(), GitTreeEntryMode::from(e.mode), sha));
                }
            }
            for (dir_name, child_sha) in child_overlaid {
                entries.push((dir_name, GitTreeEntryMode::Tree, child_sha));
            }
            for (link_name, link_sha) in &node.links {
                entries.push((link_name.clone(), GitTreeEntryMode::Gitlink, *link_sha));
            }

            Ok(git_hash("tree", &git_tree_body_raw(&entries)))
        })
    }

    /// Builds the git SHA map batches (both ways) of the new commits, files and trees, plus
    /// derived `git-gitlinks` entries for historical commits carrying opaque gitlinks.
    fn build_map_batches<'t>(
        &self,
        commit_shas: &[(ObjectId, [u8; 20])],
        blob_shas: &[(ObjectId, [u8; 20])],
        trees: impl Iterator<Item = &'t ObjectId>,
        commit_gitlinks: Vec<(ObjectId, Vec<u8>)>,
    ) -> Vec<DerivedWrite<'static>> {
        let tree_shas: Vec<(ObjectId, [u8; 20])> = trees.map(|id| (*id, self.tree_shas[id])).collect();
        let mut batches: Vec<DerivedWrite<'static>> = Vec::with_capacity(6);
        for (kind, pairs, reverse) in [
            (GIT_COMMIT_KIND, commit_shas, false),
            (GIT_BLOB_KIND, blob_shas, false),
            (GIT_BLOB_ID_KIND, blob_shas, true),
            (GIT_TREE_KIND, &tree_shas[..], false),
            (GIT_TREE_ID_KIND, &tree_shas[..], true),
        ] {
            if pairs.is_empty() {
                continue;
            }
            let mapped: Vec<(Vec<u8>, Vec<u8>)> = pairs
                .iter()
                .map(|(id, sha)| (id.to_bytes().to_vec(), sha.to_vec()))
                .map(|(id, sha)| if reverse { (sha, id) } else { (id, sha) })
                .collect();
            batches.push((kind, GIT_OBJECT_VERSION, mapped));
        }
        if !commit_gitlinks.is_empty() {
            let mapped: Vec<(Vec<u8>, Vec<u8>)> = commit_gitlinks
                .into_iter()
                .map(|(id, bytes)| (id.to_bytes().to_vec(), bytes))
                .collect();
            batches.push((GIT_GITLINKS_KIND, GIT_OBJECT_VERSION, mapped));
        }
        batches
    }

    /// Fills `tree_shas` with the git SHA of each new directory and each root. The SHAs of
    /// what they hold come from memory; the entries that the repository had before the push
    /// are read in one batch for each kind.
    async fn tree_shas_of(
        &mut self,
        new: &HashMap<ObjectId, Arc<Tree>>,
        tree_order: &[ObjectId],
        roots: &[ObjectId],
    ) -> Result<()> {
        let (dirs, files) = self.unknown_entries(new, roots);
        for (id, sha) in self.objects.cached_many(GIT_TREE_KIND, &dirs).await? {
            self.tree_shas.insert(id, sha);
        }
        for (id, sha) in self.objects.cached_many(GIT_BLOB_KIND, &files).await? {
            self.blob_shas.insert(id, sha);
        }
        self.derive_missing(&dirs, &files).await?;
        hash_trees(new, tree_order, &mut self.tree_shas, &self.blob_shas)
    }

    /// Derives the git SHA of what the maps do not have: data from before they existed.
    async fn derive_missing(&mut self, dirs: &[ObjectId], files: &[ObjectId]) -> Result<()> {
        for id in dirs {
            if !self.tree_shas.contains_key(id) {
                let sha = self.objects.tree_sha(*id).await?;
                self.tree_shas.insert(*id, sha);
            }
        }
        for id in files {
            if !self.blob_shas.contains_key(id) {
                let content = self
                    .blobs
                    .get(id)
                    .await?
                    .ok_or_else(|| Error::Internal(format!("file {id} is missing")))?;
                self.blob_shas.insert(*id, git_hash("blob", &content));
            }
        }
        Ok(())
    }

    /// The directories and files that the new trees and the roots name, whose git SHA is not known.
    fn unknown_entries(
        &self,
        new: &HashMap<ObjectId, Arc<Tree>>,
        roots: &[ObjectId],
    ) -> (Vec<ObjectId>, Vec<ObjectId>) {
        let mut dirs: Vec<ObjectId> = roots.to_vec();
        let mut files = Vec::new();
        for e in new.values().flat_map(|t| t.entries()) {
            if e.mode == EntryMode::Tree {
                dirs.push(e.id);
            } else {
                files.push(e.id);
            }
        }
        let mut seen = HashSet::new();
        dirs.retain(|id| !new.contains_key(id) && !self.tree_shas.contains_key(id) && seen.insert(*id));
        files.retain(|id| !self.blob_shas.contains_key(id) && seen.insert(*id));
        (dirs, files)
    }

    /// The git tree SHA of a parent commit: from the commits converted in this push, or read
    /// from the store once for a parent the repository had before the push.
    async fn base_tree(&mut self, sha: [u8; 20], id: ObjectId) -> Result<[u8; 20]> {
        if let Some(t) = self.trees.get(&sha) {
            return Ok(*t);
        }
        let root = self.record(id).await?.root_tree;
        let t = self.objects.tree_sha(root).await?;
        self.trees.insert(sha, t);
        self.tree_shas.insert(root, t);
        self.git_tree_ids.insert(t, root);
        Ok(t)
    }

    async fn record(&self, id: ObjectId) -> Result<ChangesetRecord> {
        self.meta
            .get_changeset(self.repo, &id)
            .await?
            .ok_or_else(|| Error::Internal(format!("commit {id} has no record")))
    }

    async fn load(&mut self, id: ObjectId) -> Result<Tree> {
        if let Some(bytes) = self.live.get(&id) {
            return Tree::decode(&bytes).map_err(|e| Error::Internal(format!("tree {id}: {e}")));
        }
        let bytes = self
            .blobs
            .get(&id)
            .await?
            .ok_or_else(|| Error::Internal(format!("tree {id} is missing")))?;
        let tree = Tree::decode(&bytes).map_err(|e| Error::Internal(format!("tree {id}: {e}")))?;
        self.live.insert(id, bytes, &tree);
        Ok(tree)
    }

    /// A git tree's entries: from the pack, from a pre-existing parent's overlaid gitlink trees,
    /// or rebuilt from a Scion directory with that SHA.
    async fn git_tree(&mut self, sha: [u8; 20], base_commit: Option<ObjectId>) -> Result<Vec<GitEntry>> {
        if let Some((t, body)) = self.pack.get(&sha)? {
            if t != ObjType::Tree {
                return Err(Error::Protocol(format!("{} is not a tree", hex::encode(sha))));
            }
            return parse_tree(&body);
        }
        if let Some(body) = self.overlaid_base_trees.get(&sha) {
            return parse_tree(body);
        }
        let id = match self.git_tree_ids.get(&sha).copied() {
            Some(id) => id,
            None => {
                let id = self.lookup(GIT_TREE_ID_KIND, sha, base_commit).await?;
                self.git_tree_ids.insert(sha, id);
                id
            }
        };
        self.tree_shas.insert(id, sha);
        let tree = self.load(id).await?;
        let shas = self.objects.entry_git_shas(id, &tree).await?;
        let mut entries = Vec::with_capacity(tree.entries().len());
        for (e, entry_sha) in tree.entries().iter().zip(shas) {
            let mode = match e.mode {
                EntryMode::File => {
                    self.blob_shas.insert(e.id, entry_sha);
                    self.git_blob_ids.insert(entry_sha, e.id);
                    0o100644
                }
                EntryMode::Executable => {
                    self.blob_shas.insert(e.id, entry_sha);
                    self.git_blob_ids.insert(entry_sha, e.id);
                    0o100755
                }
                EntryMode::Symlink => {
                    self.blob_shas.insert(e.id, entry_sha);
                    self.git_blob_ids.insert(entry_sha, e.id);
                    0o120000
                }
                EntryMode::Tree => {
                    self.tree_shas.insert(e.id, entry_sha);
                    self.git_tree_ids.insert(entry_sha, e.id);
                    GIT_TREE_MODE
                }
            };
            entries.push(GitEntry {
                name: e.name.clone(),
                mode,
                sha: entry_sha,
            });
        }
        Ok(entries)
    }

    /// A file by git SHA: from the pack (pre-stored or to be stored), or one the repository has.
    async fn file(&mut self, sha: [u8; 20], base_commit: Option<ObjectId>) -> Result<(ObjectId, u64)> {
        if let Some(&(id, len)) = self.pre_stored_blobs.get(&sha) {
            self.blob_shas.insert(id, sha);
            if self.stored.insert(id) {
                self.win.blob_shas.push((id, sha));
                self.win.indexed_files.push(IndexedObject { id, size: len });
            }
            return Ok((id, len));
        }
        if let Some((t, content)) = self.pack.get(&sha)? {
            if t != ObjType::Blob {
                return Err(Error::Protocol(format!("{} is not a blob", hex::encode(sha))));
            }
            let id = ObjectId::of_blob(&content);
            let len = content.len() as u64;
            self.blob_shas.insert(id, sha);
            if self.stored.insert(id) {
                self.win.blob_shas.push((id, sha));
                self.win.bytes += content.len();
                self.win.files.push((id, content));
            }
            return Ok((id, len));
        }
        let id = match self.git_blob_ids.get(&sha).copied() {
            Some(id) => id,
            None => {
                let id = self.lookup(GIT_BLOB_ID_KIND, sha, base_commit).await?;
                self.git_blob_ids.insert(sha, id);
                id
            }
        };
        self.blob_shas.insert(id, sha);
        let size = self
            .meta
            .object_sizes(self.repo, &[id])
            .await?
            .get(&id)
            .copied()
            .ok_or_else(|| Error::Internal(format!("file {id} has no size")))?;
        Ok((id, size))
    }

    /// An object the push did not send because the repository has it. Its git SHA maps back
    /// through derived data; when that was derived before the reverse mapping existed, the base
    /// commit's tree is indexed once and the lookup retried.
    /// The nearest first-parent ancestor of `c` (or `c`) that has a record: a commit of the
    /// window has none yet. A window commit's tree is its parent's tree with the pushed changes,
    /// so an object the pack did not send is in that ancestor's tree too.
    fn stored_base(&self, mut c: Option<ObjectId>) -> Option<ObjectId> {
        while let Some(parent) = c.and_then(|id| self.win.ids.get(&id)) {
            c = *parent;
        }
        c
    }

    async fn lookup(&mut self, kind: &str, sha: [u8; 20], base_commit: Option<ObjectId>) -> Result<ObjectId> {
        for attempt in 0..2 {
            let found = self
                .meta
                .get_derived(self.repo, kind, GIT_OBJECT_VERSION, &sha)
                .await?
                .and_then(|v| ObjectId::from_bytes(&v).ok());
            if let Some(id) = found {
                return Ok(id);
            }
            match self.stored_base(base_commit) {
                Some(c) if attempt == 0 && self.indexed.insert(c) => {
                    let root = self.record(c).await?.root_tree;
                    self.objects.index_reverse(root).await?;
                }
                _ => break,
            }
        }
        Err(Error::Protocol(format!(
            "object {} is neither in the pack nor in the repository",
            hex::encode(sha)
        )))
    }

    /// The changes from the git tree `base` (the first parent's) to the git tree `git`. Both
    /// come from the pack when the parent was pushed too, so equal SHAs prune the walk and no
    /// store read is needed; a tree not in the pack is rebuilt from the store.
    ///
    /// `gitlinks` starts as the first parent's opaque gitlinks and is updated in place to reflect
    /// `git`. Unchanged subtrees keep their inherited gitlinks automatically.
    async fn diff(
        &mut self,
        git: [u8; 20],
        base: Option<[u8; 20]>,
        base_commit: Option<ObjectId>,
        out: &mut Vec<FileChange>,
        gitlinks: &mut BTreeMap<String, [u8; 20]>,
    ) -> Result<()> {
        // An explicit stack of (git tree, base git tree, path prefix)
        let mut stack = vec![(git, base, String::new())];
        while let Some((git, base, prefix)) = stack.pop() {
            if base == Some(git) {
                continue;
            }
            let base_entries = match base {
                Some(b) => self.git_tree(b, base_commit).await?,
                None => Vec::new(),
            };
            let old: HashMap<&str, &GitEntry> = base_entries.iter().map(|e| (e.name.as_str(), e)).collect();
            let entries = self.git_tree(git, base_commit).await?;
            let mut names = HashSet::new();
            for e in &entries {
                let path = format!("{prefix}{}", e.name);
                validate_name(&e.name).map_err(|err| Error::Unsupported(format!("path {path:?}: {err}")))?;
                names.insert(e.name.as_str());
                let was = old.get(e.name.as_str()).copied();
                let was_dir = was.is_some_and(|w| w.mode == GIT_TREE_MODE);
                let was_gitlink = was.is_some_and(|w| w.mode == GIT_GITLINK_MODE);
                if e.mode == GIT_TREE_MODE {
                    if was_gitlink {
                        gitlinks.remove(&path);
                    } else if was.is_some() && !was_dir {
                        out.push(FileChange::delete(&path));
                    }
                    stack.push((e.sha, was.filter(|_| was_dir).map(|w| w.sha), format!("{path}/")));
                    continue;
                }
                if e.mode == GIT_GITLINK_MODE {
                    if let Some(w) = was {
                        if was_dir {
                            self.delete_all(w.sha, &format!("{path}/"), base_commit, out, gitlinks)
                                .await?;
                        } else if !was_gitlink {
                            out.push(FileChange::delete(&path));
                        }
                    }
                    gitlinks.insert(path, e.sha);
                    continue;
                }
                let mode = entry_mode(e.mode, &path)?;
                if let Some(w) = was {
                    if !was_dir && !was_gitlink && w.mode == e.mode && w.sha == e.sha {
                        continue;
                    }
                    if was_dir {
                        self.delete_all(w.sha, &format!("{path}/"), base_commit, out, gitlinks)
                            .await?;
                    } else if was_gitlink {
                        gitlinks.remove(&path);
                    }
                }
                let (id, size) = self.file(e.sha, base_commit).await?;
                out.push(FileChange::put(&path, mode, id, size));
            }
            for e in &base_entries {
                if names.contains(e.name.as_str()) {
                    continue;
                }
                let path = format!("{prefix}{}", e.name);
                if e.mode == GIT_TREE_MODE {
                    self.delete_all(e.sha, &format!("{path}/"), base_commit, out, gitlinks)
                        .await?;
                } else if e.mode == GIT_GITLINK_MODE {
                    gitlinks.remove(&path);
                } else {
                    out.push(FileChange::delete(&path));
                }
            }
        }
        Ok(())
    }

    /// Deletes every file under a git tree (Scion's directories exist only through their files)
    /// and clears any opaque gitlinks under `prefix`.
    async fn delete_all(
        &mut self,
        dir: [u8; 20],
        prefix: &str,
        base_commit: Option<ObjectId>,
        out: &mut Vec<FileChange>,
        gitlinks: &mut BTreeMap<String, [u8; 20]>,
    ) -> Result<()> {
        gitlinks.retain(|k, _| !k.starts_with(prefix));
        let mut stack = vec![(dir, prefix.to_string())];
        while let Some((sha, prefix)) = stack.pop() {
            for e in self.git_tree(sha, base_commit).await? {
                let path = format!("{prefix}{}", e.name);
                if e.mode == GIT_TREE_MODE {
                    stack.push((e.sha, format!("{path}/")));
                } else if e.mode != GIT_GITLINK_MODE {
                    out.push(FileChange::delete(&path));
                }
            }
        }
        Ok(())
    }
}

fn run_blocking_ref<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(f),
        _ => f(),
    }
}

type BlobChainItem = ([u8; 20], Option<[u8; 20]>);
type HashedPackBlob = ([u8; 20], ObjectId, Bytes, Option<[u8; 20]>);
type DecodedWindowTrees = (HashMap<ObjectId, Arc<Tree>>, Vec<ObjectId>);

fn hash_pack_blobs(pack: &Unpacked, batch: &[BlobChainItem]) -> Result<Vec<HashedPackBlob>> {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let n = batch.len();
    let workers = std::thread::available_parallelism()
        .map(|v| v.get())
        .unwrap_or(4)
        .clamp(2, 16)
        .min(n.max(1));
    let read_one = |(sha, base): ([u8; 20], Option<[u8; 20]>)| -> Result<HashedPackBlob> {
        let Some((ObjType::Blob, data)) = pack.get(&sha)? else {
            return Err(Error::Internal(format!("pack blob {} missing", hex::encode(sha))));
        };
        let id = ObjectId::of_blob(&data);
        Ok((sha, id, data, base))
    };
    if n < 16 || workers <= 1 {
        return batch.iter().copied().map(read_one).collect();
    }
    let next = AtomicUsize::new(0);
    let first_err: Mutex<Option<Error>> = Mutex::new(None);
    let mut parts: Vec<Vec<(usize, HashedPackBlob)>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let next = &next;
                let first_err = &first_err;
                s.spawn(move || {
                    let mut local = Vec::new();
                    loop {
                        if first_err.lock().ok().is_some_and(|e| e.is_some()) {
                            break;
                        }
                        let start = next.fetch_add(16, Ordering::Relaxed);
                        if start >= n {
                            break;
                        }
                        let end = (start + 16).min(n);
                        for (i, item) in batch[start..end].iter().copied().enumerate() {
                            match read_one(item) {
                                Ok(v) => local.push((start + i, v)),
                                Err(e) => {
                                    if let Ok(mut g) = first_err.lock() {
                                        *g = Some(e);
                                    }
                                    return local;
                                }
                            }
                        }
                    }
                    local
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| match h.join() {
                Ok(v) => v,
                Err(p) => std::panic::resume_unwind(p),
            })
            .collect()
    });
    if let Some(e) = first_err.into_inner().ok().flatten() {
        return Err(e);
    }
    let mut slots: Vec<Option<HashedPackBlob>> = (0..n).map(|_| None).collect();
    for part in parts.drain(..) {
        for (i, item) in part {
            slots[i] = Some(item);
        }
    }
    slots
        .into_iter()
        .map(|s| s.ok_or_else(|| Error::Internal("missing hashed blob slot".into())))
        .collect()
}

/// Collects the decoded directories that a window made, reusing already-decoded [`Arc<Tree>`]s
/// when supplied by the backend and preserving emission order (children first).
fn decode_trees(created: &[Created]) -> Result<DecodedWindowTrees> {
    let mut out = HashMap::new();
    let mut order = Vec::new();
    for c in created {
        for (id, tree) in &c.decoded_trees {
            if out.insert(*id, Arc::clone(tree)).is_none() {
                order.push(*id);
            }
        }
        for (id, bytes) in &c.trees {
            if out.contains_key(id) {
                continue;
            }
            let tree = Tree::decode(bytes).map_err(|e| Error::Internal(format!("tree {id}: {e}")))?;
            out.insert(*id, Arc::new(tree));
            order.push(*id);
        }
    }
    Ok((out, order))
}

/// The git tree entries of a directory, when the git SHA of each entry is known.
fn git_entries(
    tree: &Tree,
    dirs: &HashMap<ObjectId, [u8; 20]>,
    files: &HashMap<ObjectId, [u8; 20]>,
) -> Option<Vec<(String, EntryMode, [u8; 20])>> {
    tree.entries()
        .iter()
        .map(|e| {
            let known = if e.mode == EntryMode::Tree { dirs } else { files };
            Some((e.name.clone(), e.mode, *known.get(&e.id)?))
        })
        .collect()
}

/// Adds the git SHA of each new directory to `dirs`, children first.
fn hash_trees(
    new: &HashMap<ObjectId, Arc<Tree>>,
    order: &[ObjectId],
    dirs: &mut HashMap<ObjectId, [u8; 20]>,
    files: &HashMap<ObjectId, [u8; 20]>,
) -> Result<()> {
    let mut todo: Vec<&ObjectId> = Vec::new();
    for id in order {
        if dirs.contains_key(id) {
            continue;
        }
        match git_entries(&new[id], dirs, files) {
            Some(entries) => {
                dirs.insert(*id, git_hash("tree", &git_tree_body(&entries)));
            }
            None => todo.push(id),
        }
    }
    while !todo.is_empty() {
        let before = todo.len();
        todo.retain(|id| match git_entries(&new[*id], dirs, files) {
            Some(entries) => {
                dirs.insert(**id, git_hash("tree", &git_tree_body(&entries)));
                false
            }
            None => true,
        });
        if todo.len() == before {
            return Err(Error::Internal("a new directory holds an entry with no git SHA".into()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use scion_store::{
        IdempotencyRecord, IndexedObject, LandedChange, Lease, MemStore, PathChange, PathHistoryEntry, RefExpect,
        RefState,
    };

    #[test]
    fn parses_push_requests() {
        let mut body = BytesMut::new();
        pkt::put(
            &mut body,
            format!(
                "{} {} refs/heads/main\0report-status side-band-64k quiet agent=git/2\n",
                "00".repeat(20),
                "ab".repeat(20)
            )
            .as_bytes(),
        );
        pkt::put_line(
            &mut body,
            &format!("{} {} refs/tags/v1", "cd".repeat(20), "00".repeat(20)),
        );
        body.extend_from_slice(pkt::FLUSH);
        body.extend_from_slice(b"PACK...");
        let mut rest = &body[..];
        let r = parse_request(&mut rest).expect("parse");
        assert_eq!(r.commands.len(), 2);
        assert_eq!(r.commands[0].new, [0xab; 20]);
        assert_eq!(r.commands[1].git_ref, "refs/tags/v1");
        assert!(r.side_band && r.quiet);
        assert_eq!(rest, b"PACK...");
        for bad in ["x y", &format!("{} zz refs/heads/x", "00".repeat(20))] {
            let mut b = BytesMut::new();
            pkt::put_line(&mut b, bad);
            assert!(parse_request(&mut &b[..]).is_err(), "{bad}");
        }
        let mut b = BytesMut::new();
        pkt::put_line(&mut b, &format!("shallow {}", "00".repeat(20)));
        assert!(matches!(parse_request(&mut &b[..]), Err(Error::Unsupported(_))));
        assert!(parse_request(&mut &b"0001"[..]).is_err());
        assert!(parse_request(&mut &b"zzzz"[..]).is_err());
        assert!(parse_request(&mut &b"0010abc"[..]).is_err());
    }

    #[test]
    fn maps_ref_names_and_reports() {
        assert_eq!(scion_ref_name("refs/heads/main"), Ok("main".into()));
        assert_eq!(scion_ref_name("refs/tags/v1"), Ok("tags/v1".into()));
        assert!(scion_ref_name("refs/heads/tags/x").is_err());
        assert!(scion_ref_name("refs/notes/x").is_err());
        let r = report(
            Ok(()),
            &[
                ("refs/heads/a".into(), Ok(())),
                ("refs/heads/b".into(), Err("non-fast-forward\nx".into())),
            ],
        );
        let s = String::from_utf8_lossy(&r).into_owned();
        assert!(s.contains("unpack ok\n") && s.contains("ok refs/heads/a\n"), "{s}");
        assert!(s.contains("ng refs/heads/b non-fast-forward x\n"), "{s}");
        let r = report(Err("bad pack".into()), &[]);
        assert!(String::from_utf8_lossy(&r).contains("unpack bad pack"));
    }

    #[test]
    fn parses_trees_and_modes() {
        let mut body = Vec::new();
        for (mode, name, b) in [("100644", "a.txt", 1u8), ("40000", "dir", 2), ("160000", "sub", 3)] {
            body.extend_from_slice(format!("{mode} {name}\0").as_bytes());
            body.extend_from_slice(&[b; 20]);
        }
        let entries = parse_tree(&body).expect("tree");
        assert_eq!(entries.len(), 3);
        assert_eq!((entries[1].name.as_str(), entries[1].mode), ("dir", 0o40000));
        assert_eq!(entry_mode(0o100755, "x"), Ok(EntryMode::Executable));
        assert_eq!(entry_mode(0o120000, "x"), Ok(EntryMode::Symlink));
        assert!(matches!(entry_mode(0o160000, "sub"), Err(Error::Unsupported(m)) if m.contains("submodule")));
        assert!(matches!(entry_mode(0o100664, "old"), Err(Error::Unsupported(m)) if m.contains("100664")));
        for bad in [&b"100644 a"[..], b"x a\0", b"100644 a\0short"] {
            assert!(parse_tree(bad).is_err(), "{bad:?}");
        }
        assert!(matches!(
            parse_tree(b"100644 \xff\0aaaaaaaaaaaaaaaaaaaa"),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn advertises_refs_for_push() {
        let adv = Advertised {
            refs: vec![("refs/heads/main".into(), [1; 20])],
            head: None,
            peeled: Default::default(),
        };
        let s = String::from_utf8_lossy(&advertise(&adv, "scion/1")).into_owned();
        assert!(
            s.contains("refs/heads/main\0report-status") && s.contains("no-thin"),
            "{s}"
        );
        let empty = Advertised {
            refs: vec![],
            head: None,
            peeled: Default::default(),
        };
        let s = String::from_utf8_lossy(&advertise(&empty, "scion/1")).into_owned();
        assert!(s.contains("capabilities^{}"), "{s}");
    }

    /// Reads the store through `inner` and counts the reads `diff` must not make.
    struct Counting {
        inner: Arc<MemStore>,
        derived: AtomicUsize,
        derived_many: AtomicUsize,
        gets: AtomicUsize,
        /// Commit record reads: `get_changeset` and `changesets_below`.
        records: AtomicUsize,
        /// Every MetaStore call: what a Postgres store serves one round trip for.
        total: AtomicUsize,
    }

    impl Counting {
        fn new(inner: Arc<MemStore>) -> Self {
            Self {
                inner,
                derived: AtomicUsize::new(0),
                derived_many: AtomicUsize::new(0),
                gets: AtomicUsize::new(0),
                records: AtomicUsize::new(0),
                total: AtomicUsize::new(0),
            }
        }

        fn calls(&self) -> usize {
            self.total.load(Ordering::SeqCst)
        }

        fn tick(&self) {
            self.total.fetch_add(1, Ordering::SeqCst);
        }

        fn reads(&self) -> [usize; 3] {
            [&self.derived, &self.derived_many, &self.gets].map(|c| c.load(Ordering::SeqCst))
        }
    }

    #[async_trait::async_trait]
    impl BlobStore for Counting {
        async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            BlobStore::get(self.inner.as_ref(), id).await
        }
        async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    #[async_trait::async_trait]
    impl MetaStore for Counting {
        async fn create_repo(&self, repo: &str) -> scion_store::Result<()> {
            self.tick();
            self.inner.create_repo(repo).await
        }
        async fn repo_exists(&self, repo: &str) -> scion_store::Result<bool> {
            self.tick();
            self.inner.repo_exists(repo).await
        }
        async fn list_repos(&self) -> scion_store::Result<Vec<String>> {
            self.tick();
            self.inner.list_repos().await
        }
        async fn get_ref(&self, repo: &str, name: &str) -> scion_store::Result<Option<RefState>> {
            self.tick();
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
        ) -> scion_store::Result<RefState> {
            self.tick();
            self.inner
                .land_commit_as(repo, name, expect, target, landed, requests, actor)
                .await
        }
        async fn landed_changes(
            &self,
            repo: &str,
            name: &str,
            change_ids: &[[u8; 16]],
        ) -> scion_store::Result<Vec<LandedChange>> {
            self.tick();
            self.inner.landed_changes(repo, name, change_ids).await
        }
        async fn get_idempotency(&self, repo: &str, id: &str) -> scion_store::Result<Option<IdempotencyRecord>> {
            self.tick();
            self.inner.get_idempotency(repo, id).await
        }
        async fn expire_idempotency(&self, before_ms: i64) -> scion_store::Result<u64> {
            self.tick();
            self.inner.expire_idempotency(before_ms).await
        }
        async fn acquire_lease(&self, scope: &str, holder: &str, ttl: i64, now: i64) -> scion_store::Result<Lease> {
            self.tick();
            self.inner.acquire_lease(scope, holder, ttl, now).await
        }
        async fn release_lease(&self, scope: &str, holder: &str) -> scion_store::Result<()> {
            self.tick();
            self.inner.release_lease(scope, holder).await
        }
        async fn index_objects(&self, repo: &str, objects: &[IndexedObject]) -> scion_store::Result<()> {
            self.tick();
            self.inner.index_objects(repo, objects).await
        }
        async fn missing_objects(&self, repo: &str, ids: &[ObjectId]) -> scion_store::Result<Vec<ObjectId>> {
            self.tick();
            self.inner.missing_objects(repo, ids).await
        }
        async fn object_sizes(&self, repo: &str, ids: &[ObjectId]) -> scion_store::Result<HashMap<ObjectId, u64>> {
            self.tick();
            self.inner.object_sizes(repo, ids).await
        }
        async fn put_changesets(&self, repo: &str, recs: &[ChangesetRecord]) -> scion_store::Result<()> {
            self.tick();
            self.inner.put_changesets(repo, recs).await
        }
        async fn put_changeset(&self, repo: &str, rec: &ChangesetRecord) -> scion_store::Result<()> {
            self.tick();
            self.inner.put_changeset(repo, rec).await
        }
        async fn get_changeset(&self, repo: &str, id: &ObjectId) -> scion_store::Result<Option<ChangesetRecord>> {
            self.tick();
            self.records.fetch_add(1, Ordering::SeqCst);
            self.inner.get_changeset(repo, id).await
        }
        async fn list_refs(&self, repo: &str) -> scion_store::Result<Vec<(String, RefState)>> {
            self.tick();
            self.inner.list_refs(repo).await
        }
        async fn changeset_ids_in_range(
            &self,
            repo: &str,
            lower: &ObjectId,
            upper: &ObjectId,
        ) -> scion_store::Result<Vec<ObjectId>> {
            self.inner.changeset_ids_in_range(repo, lower, upper).await
        }

        async fn changesets_below(
            &self,
            repo: &str,
            max_generation: u64,
            limit: usize,
        ) -> scion_store::Result<Vec<ChangesetRecord>> {
            self.tick();
            self.records.fetch_add(1, Ordering::SeqCst);
            self.inner.changesets_below(repo, max_generation, limit).await
        }
        async fn repair_lineage(
            &self,
            repo: &str,
            id: &ObjectId,
            p: &[ObjectId],
            d: u64,
            j: Option<ObjectId>,
        ) -> scion_store::Result<()> {
            self.tick();
            self.inner.repair_lineage(repo, id, p, d, j).await
        }
        async fn index_paths(
            &self,
            repo: &str,
            cs: ObjectId,
            generation: u64,
            changes: &[PathChange],
        ) -> scion_store::Result<()> {
            self.tick();
            self.inner.index_paths(repo, cs, generation, changes).await
        }
        async fn index_paths_many(
            &self,
            repo: &str,
            entries: &[(ObjectId, u64, Vec<PathChange>)],
        ) -> scion_store::Result<()> {
            self.tick();
            self.inner.index_paths_many(repo, entries).await
        }
        async fn path_history(
            &self,
            repo: &str,
            path: &str,
            max_generation: u64,
            limit: usize,
        ) -> scion_store::Result<Vec<PathHistoryEntry>> {
            self.tick();
            self.inner.path_history(repo, path, max_generation, limit).await
        }
        async fn get_derived(
            &self,
            repo: &str,
            kind: &str,
            v: u32,
            key: &[u8],
        ) -> scion_store::Result<Option<Vec<u8>>> {
            self.tick();
            self.derived.fetch_add(1, Ordering::SeqCst);
            self.inner.get_derived(repo, kind, v, key).await
        }
        async fn get_derived_many(
            &self,
            repo: &str,
            kind: &str,
            v: u32,
            keys: &[Vec<u8>],
        ) -> scion_store::Result<Vec<Option<Vec<u8>>>> {
            self.tick();
            self.derived_many.fetch_add(1, Ordering::SeqCst);
            self.inner.get_derived_many(repo, kind, v, keys).await
        }
        async fn put_derived(
            &self,
            repo: &str,
            kind: &str,
            v: u32,
            key: &[u8],
            value: &[u8],
        ) -> scion_store::Result<()> {
            self.tick();
            self.inner.put_derived(repo, kind, v, key, value).await
        }
        async fn put_derived_many(
            &self,
            repo: &str,
            kind: &str,
            v: u32,
            pairs: &[(Vec<u8>, Vec<u8>)],
        ) -> scion_store::Result<()> {
            self.tick();
            self.inner.put_derived_many(repo, kind, v, pairs).await
        }
        async fn put_derived_batches(&self, repo: &str, batches: &[DerivedWrite<'_>]) -> scion_store::Result<()> {
            self.tick();
            self.inner.put_derived_batches(repo, batches).await
        }
    }

    /// Writes through the store directly.
    struct Stub(scion_land::ChangesetWriter);

    #[async_trait::async_trait]
    impl PushBackend for Stub {
        async fn store(
            &self,
            _: &Principal,
            repo: &str,
            objects: Vec<(ObjectId, Bytes)>,
        ) -> std::result::Result<(), String> {
            self.0.store(repo, &objects).await.map_err(|e| e.to_string())
        }
        async fn create(
            &self,
            _: &Principal,
            repo: &str,
            cs: &Changeset,
        ) -> std::result::Result<ChangesetRecord, String> {
            self.0.create(repo, cs).await.map_err(|e| e.to_string())
        }
        async fn create_many(
            &self,
            _: &Principal,
            repo: &str,
            files: Vec<(ObjectId, Bytes)>,
            css: &[Changeset],
            known_trees: Arc<HashMap<ObjectId, Bytes>>,
        ) -> std::result::Result<Vec<Created>, String> {
            let built = self
                .0
                .create_many_with_trees(repo, &files, css, known_trees)
                .await
                .map_err(|e| e.to_string())?;
            Ok(built
                .into_iter()
                .map(|b| Created {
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
        async fn store_blobs_unindexed(
            &self,
            _: &Principal,
            _: &str,
            blobs: Vec<BlobWrite>,
        ) -> std::result::Result<bool, String> {
            self.0.store_blobs_unindexed(&blobs).await.map_err(|e| e.to_string())?;
            Ok(true)
        }
        async fn create_many_bulk(
            &self,
            _: &Principal,
            repo: &str,
            files: Vec<(ObjectId, Bytes)>,
            pre_stored: Vec<IndexedObject>,
            css: &[Changeset],
            known_trees: Arc<HashMap<ObjectId, Bytes>>,
            known_decoded: Arc<HashMap<ObjectId, Arc<Tree>>>,
            known_records: Arc<HashMap<ObjectId, ChangesetRecord>>,
        ) -> std::result::Result<Vec<Created>, String> {
            let built = self
                .0
                .create_many_bulk(
                    repo,
                    &files,
                    css,
                    scion_land::BulkContext {
                        pre_stored: &pre_stored,
                        known_trees,
                        known_decoded,
                        known_records,
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(built
                .into_iter()
                .map(|b| Created {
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
            _: RefUpdate,
        ) -> std::result::Result<(), String> {
            Ok(())
        }
    }

    fn tree_of(entries: &[(&str, &str, [u8; 20])]) -> Vec<u8> {
        let mut t = Vec::new();
        for (mode, name, sha) in entries {
            t.extend_from_slice(format!("{mode} {name}\0").as_bytes());
            t.extend_from_slice(sha);
        }
        t
    }

    /// The order of a pack of 50 new commits finds which commits the repository has with one
    /// batched read.
    #[tokio::test]
    async fn orders_new_commits_with_one_batched_read() {
        use crate::pack::{Kind, PackWriter};
        use crate::unpack::{object_sha, unpack};
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let counting = Counting::new(mem.clone());
        let tree = object_sha(ObjType::Tree, b"");
        let mut bodies = Vec::new();
        let mut commits = Vec::new();
        for i in 0..50 {
            let parent_line = commits
                .last()
                .map(|p: &[u8; 20]| format!("parent {}\n", hex::encode(p)))
                .unwrap_or_default();
            let body = format!(
                "tree {}\n{parent_line}author A <a@x> 1 +0000\ncommitter A <a@x> 1 +0000\n\nc{i}\n",
                hex::encode(tree)
            );
            commits.push(object_sha(ObjType::Commit, body.as_bytes()));
            bodies.push(body);
        }
        let (mut w, head) = PackWriter::new(bodies.len() as u32);
        let mut bytes = head.to_vec();
        for body in &bodies {
            bytes.extend_from_slice(&w.object(Kind::Commit, body.as_bytes()));
        }
        bytes.extend_from_slice(&w.finish());
        let pack = unpack(&bytes[..], 1 << 20).expect("unpack");
        let mut conv = Converter::new(&counting, &counting, "r", &pack);
        assert_eq!(conv.order(commits[49]).await.expect("order"), commits);
        assert_eq!(counting.reads(), [0, 1, 0]);
    }

    /// 50 commits that each change one file at depth 4, beside a directory that never changes:
    /// the diff of each against its pushed parent reads nothing from the store, and a clone
    /// gives back every pushed object.
    #[tokio::test]
    async fn diffs_pushed_parents_without_store_reads() {
        use crate::pack::{Kind, PackWriter};
        use crate::unpack::{object_sha, unpack};
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let counting = Counting::new(mem.clone());
        let mut objects: Vec<(Kind, Vec<u8>)> = Vec::new();
        let mut add = |kind: Kind, body: Vec<u8>, t: ObjType| {
            let sha = object_sha(t, &body);
            objects.push((kind, body));
            sha
        };
        let keep_blob = add(Kind::Blob, b"keep\n".to_vec(), ObjType::Blob);
        let keep = add(Kind::Tree, tree_of(&[("100644", "k.txt", keep_blob)]), ObjType::Tree);
        let (mut trees, mut commits) = (Vec::new(), Vec::new());
        let mut parent: Option<[u8; 20]> = None;
        for i in 0..50 {
            let mut sha = add(Kind::Blob, format!("v{i}\n").into_bytes(), ObjType::Blob);
            let mut name = "f.txt";
            for dir in ["d", "c", "b", "a"] {
                let mode = if name == "f.txt" { "100644" } else { "40000" };
                sha = add(Kind::Tree, tree_of(&[(mode, name, sha)]), ObjType::Tree);
                name = dir;
            }
            let root = add(
                Kind::Tree,
                tree_of(&[("40000", "a", sha), ("40000", "keep", keep)]),
                ObjType::Tree,
            );
            let parent_line = parent
                .map(|p| format!("parent {}\n", hex::encode(p)))
                .unwrap_or_default();
            let body = format!(
                "tree {}\n{parent_line}author A <a@x> {t} +0000\ncommitter A <a@x> {t} +0000\n\nc{i}\n",
                hex::encode(root),
                t = 1_700_000_000 + i
            );
            let c = add(Kind::Commit, body.into_bytes(), ObjType::Commit);
            trees.push(root);
            commits.push(c);
            parent = Some(c);
        }
        let (mut w, head) = PackWriter::new(objects.len() as u32);
        let mut bytes = head.to_vec();
        for (kind, body) in &objects {
            bytes.extend_from_slice(&w.object(*kind, body));
        }
        bytes.extend_from_slice(&w.finish());
        let pack = unpack(&bytes[..], 1 << 20).expect("unpack");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let p = Principal::anonymous();
        let mut conv = Converter::new(&counting, &counting, "r", &pack);
        for i in 1..50 {
            let mut out = Vec::new();
            let mut gitlinks = BTreeMap::new();
            conv.diff(trees[i], Some(trees[i - 1]), None, &mut out, &mut gitlinks)
                .await
                .expect("diff");
            assert!(gitlinks.is_empty());
            assert_eq!(out.len(), 1, "{out:?}");
            assert_eq!(out[0].path, "a/b/c/d/f.txt");
        }
        assert_eq!(counting.reads(), [0, 0, 0]);
        // The whole push, then a clone of the tip
        let mut conv = Converter::new(&counting, &counting, "r", &pack);
        let tip = conv.convert(&p, &backend, commits[49]).await.expect("convert");
        let (cloned, wants) = clone_of(&counting, &counting, commits[49]).await;
        assert_eq!(wants, vec![tip]);
        assert_eq!(cloned.len(), pack.len());
        for (kind, body) in &objects {
            let t = match kind {
                Kind::Commit => ObjType::Commit,
                Kind::Tree => ObjType::Tree,
                _ => ObjType::Blob,
            };
            let got = cloned.get(&object_sha(t, body)).expect("get").expect("cloned object");
            assert_eq!(&got.1[..], &body[..]);
        }
    }

    /// Git objects of a test history, written the way git does.
    #[derive(Default)]
    struct History {
        objects: Vec<(crate::pack::Kind, Vec<u8>)>,
        seen: HashSet<[u8; 20]>,
    }

    impl History {
        fn add(&mut self, kind: crate::pack::Kind, t: ObjType, body: Vec<u8>) -> [u8; 20] {
            let sha = crate::unpack::object_sha(t, &body);
            if self.seen.insert(sha) {
                self.objects.push((kind, body));
            }
            sha
        }

        /// The tree of a snapshot (path → content), and the trees and blobs under it.
        fn tree(&mut self, files: &BTreeMap<String, Vec<u8>>) -> [u8; 20] {
            use crate::pack::Kind;
            let mut dirs: BTreeMap<String, BTreeMap<String, Vec<u8>>> = BTreeMap::new();
            let mut entries: Vec<(String, &str, [u8; 20])> = Vec::new();
            for (path, body) in files {
                match path.split_once('/') {
                    Some((d, rest)) => {
                        dirs.entry(d.into()).or_default().insert(rest.into(), body.clone());
                    }
                    None => {
                        let sha = self.add(Kind::Blob, ObjType::Blob, body.clone());
                        entries.push((path.clone(), "100644", sha));
                    }
                }
            }
            for (d, sub) in dirs {
                let sha = self.tree(&sub);
                entries.push((d, "40000", sha));
            }
            entries.sort_by_key(|(n, mode, _)| if *mode == "40000" { format!("{n}/") } else { n.clone() });
            let list: Vec<(&str, &str, [u8; 20])> = entries.iter().map(|(n, m, s)| (*m, n.as_str(), *s)).collect();
            self.add(Kind::Tree, ObjType::Tree, tree_of(&list))
        }

        fn commit(&mut self, tree: [u8; 20], parents: &[[u8; 20]], n: i64) -> [u8; 20] {
            let parent_lines: String = parents.iter().map(|p| format!("parent {}\n", hex::encode(p))).collect();
            let body = format!(
                "tree {}\n{parent_lines}author A <a@x> {t} +0000\ncommitter A <a@x> {t} +0000\n\nc{n}\n",
                hex::encode(tree),
                t = 1_700_000_000 + n
            );
            self.add(crate::pack::Kind::Commit, ObjType::Commit, body.into_bytes())
        }

        /// A commit of `files`, after `parents`.
        fn snapshot(&mut self, files: &BTreeMap<String, Vec<u8>>, parents: &[[u8; 20]], n: i64) -> [u8; 20] {
            let tree = self.tree(files);
            self.commit(tree, parents, n)
        }

        /// The objects added from the `start`th on.
        fn pack_from(&self, start: usize) -> Unpacked {
            use crate::pack::PackWriter;
            let (mut w, head) = PackWriter::new((self.objects.len() - start) as u32);
            let mut bytes = head.to_vec();
            for (kind, body) in &self.objects[start..] {
                bytes.extend_from_slice(&w.object(*kind, body));
            }
            bytes.extend_from_slice(&w.finish());
            crate::unpack::unpack(&bytes[..], 1 << 26).expect("unpack")
        }
    }

    /// What a clone of `tip` sends, and the Scion commits it wants.
    async fn clone_of(meta: &dyn MetaStore, blobs: &dyn BlobStore, tip: [u8; 20]) -> (Unpacked, Vec<ObjectId>) {
        clone_with(meta, blobs, tip, Default::default()).await
    }

    /// [`clone_of`] with these pack options.
    async fn clone_with(
        meta: &dyn MetaStore,
        blobs: &dyn BlobStore,
        tip: [u8; 20],
        opts: crate::upload::PackOptions,
    ) -> (Unpacked, Vec<ObjectId>) {
        let wants = crate::upload::resolve_wants(meta, blobs, "r", &[tip])
            .await
            .expect("wants");
        let plan = crate::upload::plan(meta, blobs, "r", &wants, &[], &Default::default(), Default::default())
            .await
            .expect("plan");
        let started = crate::upload::start(meta, blobs, "r", plan, 0).await.expect("start");
        let (tx, mut rx) = tokio::sync::mpsc::channel(1024);
        let out = crate::upload::Out::new(tx, false, false);
        crate::upload::write_pack(started, &out, opts).await.expect("pack");
        drop(out);
        let mut cloned = Vec::new();
        while let Some(b) = rx.recv().await {
            cloned.extend_from_slice(&b);
        }
        (
            crate::unpack::unpack(&cloned[..], 1 << 26).expect("cloned pack"),
            wants.commits,
        )
    }

    /// A chain of `n` commits, each adding three files (one in `src`, one in `src/deep`) beside
    /// a directory that never changes.
    fn chain(n: i64) -> (Unpacked, Vec<[u8; 20]>) {
        let mut h = History::default();
        let mut files = BTreeMap::from([("keep/inner/k.txt".to_string(), b"keep\n".to_vec())]);
        let mut commits: Vec<[u8; 20]> = Vec::new();
        for i in 0..n {
            for path in [
                format!("f{i}.txt"),
                format!("src/f{i}.txt"),
                format!("src/deep/f{i}.txt"),
            ] {
                files.insert(path, format!("content {i}\n").into_bytes());
            }
            let parents: Vec<[u8; 20]> = commits.last().copied().into_iter().collect();
            commits.push(h.snapshot(&files, &parents, i));
        }
        (h.pack_from(0), commits)
    }

    /// Pushes a chain of 200 commits and returns the MetaStore calls it made (the writer's
    /// included) and how many windows it took.
    async fn count_chain_calls(max_commits: usize) -> usize {
        let (pack, commits) = chain(200);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let counting = Arc::new(Counting::new(mem.clone()));
        let backend = Stub(scion_land::ChangesetWriter::new(counting.clone(), mem.clone()));
        let mut conv = Converter::new(counting.as_ref(), mem.as_ref(), "r", &pack);
        conv.max_commits = max_commits;
        let tip = conv
            .convert(&Principal::anonymous(), &backend, commits[199])
            .await
            .expect("convert");
        let calls = counting.calls();
        // The maps are there: the root tree of the tip maps to the pushed tree
        let root = mem
            .get_changeset("r", &tip)
            .await
            .expect("get")
            .expect("record")
            .root_tree;
        let tree = match pack.get(&commits[199]).expect("get") {
            Some((_, raw)) => parse_commit(&raw).expect("commit").tree,
            None => unreachable!("commit is in the pack"),
        };
        let mapped = mem
            .get_derived("r", GIT_TREE_KIND, GIT_OBJECT_VERSION, &root.to_bytes())
            .await
            .expect("derived");
        assert_eq!(mapped, Some(tree.to_vec()));
        calls
    }

    /// A push makes a number of MetaStore calls that depends on the windows, not on the commits.
    #[tokio::test]
    async fn pushes_200_commits_in_few_store_calls() {
        let one_window = count_chain_calls(500).await;
        assert!(one_window <= 60, "one window: {one_window} calls");
        // 64 commits for each window: 4 windows
        let four_windows = count_chain_calls(64).await;
        assert!(four_windows <= 1 + 12 * 4, "four windows: {four_windows} calls");
        eprintln!("store calls: {one_window} (one window), {four_windows} (four windows)");
    }

    /// A history with a merge, a file deleted and added again, and a directory removed, pushed
    /// in windows of 3 commits, clones to the same objects.
    #[tokio::test]
    async fn clones_a_history_pushed_in_windows() {
        let mut h = History::default();
        let file = |s: &str| s.as_bytes().to_vec();
        let mut main = BTreeMap::from([
            ("a.txt".to_string(), file("a\n")),
            ("dir/x.txt".to_string(), file("x\n")),
            ("dir/sub/y.txt".to_string(), file("y\n")),
        ]);
        let c0 = h.snapshot(&main, &[], 0);
        main.insert("b.txt".into(), file("b\n"));
        let c1 = h.snapshot(&main, &[c0], 1);
        let mut side = main.clone();
        side.insert("side/s.txt".into(), file("s\n"));
        let s1 = h.snapshot(&side, &[c1], 2);
        side.insert("dir/x.txt".into(), file("x changed\n"));
        let s2 = h.snapshot(&side, &[s1], 3);
        main.remove("a.txt");
        let c2 = h.snapshot(&main, &[c1], 4);
        main.insert("a.txt".into(), file("a\n"));
        let c3 = h.snapshot(&main, &[c2], 5);
        // The merge takes the side branch's files
        main.extend(side);
        let m = h.snapshot(&main, &[c3, s2], 6);
        main.remove("dir/sub/y.txt");
        main.remove("dir/x.txt");
        let tip = h.snapshot(&main, &[m], 7);
        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.max_commits = 3;
        let id = conv
            .convert(&Principal::anonymous(), &backend, tip)
            .await
            .expect("convert");
        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), tip).await;
        assert_eq!(wants, vec![id]);
        assert_same_objects(&h, &cloned);
        // A second push on top: the trees it does not send are found through the first push's maps
        let sent = h.objects.len();
        main.insert("later.txt".into(), file("later\n"));
        let next = h.snapshot(&main, &[tip], 8);
        let pack = h.pack_from(sent);
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.max_commits = 3;
        let id = conv
            .convert(&Principal::anonymous(), &backend, next)
            .await
            .expect("convert again");
        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), next).await;
        assert_eq!(wants, vec![id]);
        assert_same_objects(&h, &cloned);
    }

    /// A clone reads the git SHAs of the trees' entries in batches: the number of batched reads
    /// does not grow with the number of trees.
    #[tokio::test]
    async fn clones_400_trees_in_few_derived_reads() {
        let mut h = History::default();
        let mut files = BTreeMap::new();
        let mut commits: Vec<[u8; 20]> = Vec::new();
        // Each commit changes four directories: 100 commits make 400 trees
        for i in 0..100 {
            for dir in ["", "a/", "a/b/", "a/b/c/"] {
                files.insert(format!("{dir}f{i}.txt"), format!("content {i}\n").into_bytes());
            }
            let parents: Vec<[u8; 20]> = commits.last().copied().into_iter().collect();
            commits.push(h.snapshot(&files, &parents, i));
        }
        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.convert(&Principal::anonymous(), &backend, commits[99])
            .await
            .expect("convert");
        let counting = Counting::new(mem.clone());
        let (cloned, _) = clone_of(&counting, &counting, commits[99]).await;
        assert_same_objects(&h, &cloned);
        let [single, many, _] = counting.reads();
        eprintln!("clone of 400 trees: {single} get_derived, {many} get_derived_many");
        assert!(many <= 8, "{many} get_derived_many calls");
    }

    /// A clone that takes ofs-deltas names every delta base by offset: it reads no git SHA of a
    /// base. A clone without them still reads the SHAs its ref-deltas name.
    #[tokio::test]
    async fn clones_with_ofs_deltas_without_base_sha_reads() {
        let mut h = History::default();
        let mut text = String::new();
        let mut commits: Vec<[u8; 20]> = Vec::new();
        // One file and its directory change in each commit: every version after the first is a
        // delta against the one before
        for i in 0..20 {
            text.push_str(&format!("line {i} of a file long enough for a delta to pay off\n"));
            let files = BTreeMap::from([("dir/f.txt".to_string(), text.clone().into_bytes())]);
            let parents: Vec<[u8; 20]> = commits.last().copied().into_iter().collect();
            commits.push(h.snapshot(&files, &parents, i));
        }
        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.convert(&Principal::anonymous(), &backend, commits[19])
            .await
            .expect("convert");
        // The first clone derives the commits' git SHAs (scion-u2b.4 writes them at push)
        clone_of(mem.as_ref(), mem.as_ref(), commits[19]).await;
        let ofs = crate::upload::PackOptions { thin: false, ofs: true };
        let counting = Counting::new(mem.clone());
        let (cloned, _) = clone_with(&counting, &counting, commits[19], ofs).await;
        assert_same_objects(&h, &cloned);
        let ofs_reads = counting.reads();
        eprintln!(
            "ofs-delta clone: {} get_derived, {} get_derived_many",
            ofs_reads[0], ofs_reads[1]
        );
        assert_eq!(ofs_reads[0], 0, "get_derived calls with ofs-deltas");
        let counting = Counting::new(mem.clone());
        let (cloned, _) = clone_with(&counting, &counting, commits[19], Default::default()).await;
        assert_same_objects(&h, &cloned);
        let ref_reads = counting.reads();
        assert!(
            ref_reads[0] + ref_reads[1] > ofs_reads[0] + ofs_reads[1],
            "ref-deltas name their bases by SHA (ofs={ofs_reads:?}, ref={ref_reads:?})"
        );
    }

    /// A clone walks the history with records read in windows, not one at a time.
    #[tokio::test]
    async fn clones_100_commits_in_two_record_reads() {
        let (pack, commits) = chain(100);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.convert(&Principal::anonymous(), &backend, commits[99])
            .await
            .expect("convert");
        // The first clone derives the commits' git SHAs (scion-u2b.4 writes them at push)
        let (first, _) = clone_of(mem.as_ref(), mem.as_ref(), commits[99]).await;
        let counting = Counting::new(mem.clone());
        let (cloned, _) = clone_of(&counting, &counting, commits[99]).await;
        assert_eq!(cloned.len(), first.len());
        let reads = counting.records.load(Ordering::SeqCst);
        eprintln!("clone of 100 commits: {reads} commit record reads");
        assert!(reads <= 2, "{reads} commit record reads");
    }

    /// The first clone right after a push does not fall back to per-commit `derive_git_sha`
    /// lookups or writes.
    #[tokio::test]
    async fn first_clone_after_push_needs_no_single_derived_reads() {
        let (pack, commits) = chain(40);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.convert(&Principal::anonymous(), &backend, commits[39])
            .await
            .expect("convert");
        let counting = Counting::new(mem.clone());
        let ofs = crate::upload::PackOptions { thin: false, ofs: true };
        let (cloned, _) = clone_with(&counting, &counting, commits[39], ofs).await;
        assert_eq!(cloned.len(), pack.len());
        let [single, many, _] = counting.reads();
        assert_eq!(
            single, 0,
            "first clone made {single} single get_derived calls (many={many})"
        );
    }

    /// The clone has every object of the history, byte for byte, and no other.
    fn assert_same_objects(h: &History, cloned: &Unpacked) {
        assert_eq!(cloned.len(), h.objects.len());
        for (kind, body) in &h.objects {
            let t = match kind {
                crate::pack::Kind::Commit => ObjType::Commit,
                crate::pack::Kind::Tree => ObjType::Tree,
                _ => ObjType::Blob,
            };
            let sha = crate::unpack::object_sha(t, body);
            let got = cloned.get(&sha).expect("get").expect("cloned object");
            assert_eq!(&got.1[..], &body[..]);
        }
    }

    /// A tree whose entries are not in git's order cannot be stored exactly: the push is refused,
    /// also when the commit is converted in a window.
    #[tokio::test]
    async fn refuses_a_tree_that_is_not_in_git_order() {
        let mut h = History::default();
        let blob = h.add(crate::pack::Kind::Blob, ObjType::Blob, b"x\n".to_vec());
        let tree = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[("100644", "b", blob), ("100644", "a", blob)]),
        );
        let c = h.commit(tree, &[], 0);
        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        let e = conv
            .convert(&Principal::anonymous(), &backend, c)
            .await
            .expect_err("refused");
        assert!(
            matches!(&e, Error::Unsupported(m) if m.contains("cannot be stored exactly")),
            "{e}"
        );
    }

    /// A bulk push spanning many windows with branches, merges, empty commits, reverts and
    /// long-untouched directories builds every tree from its in-memory frontier without reading
    /// back previously written trees from the blob store.
    #[tokio::test]
    async fn bulk_push_across_windows_makes_zero_blob_gets() {
        let mut h = History::default();
        let mut main = BTreeMap::from([
            ("keep/inner/k.txt".to_string(), b"keep\n".to_vec()),
            ("old/deep/nested/file.txt".to_string(), b"initial\n".to_vec()),
            ("a/b/c/f.txt".to_string(), b"v0\n".to_vec()),
            ("d/e/g.txt".to_string(), b"g0\n".to_vec()),
        ]);
        let mut tip = h.snapshot(&main, &[], 0);
        let mut side_base = tip;
        for i in 1..=25 {
            main.insert("a/b/c/f.txt".into(), format!("v{i}\n").into_bytes());
            if i % 3 == 0 {
                main.insert("d/e/g.txt".into(), format!("g{i}\n").into_bytes());
            }
            // Every 7th commit is an empty (no-op tree) commit
            if i % 7 == 0 {
                tip = h.snapshot(&main, &[tip], i);
                continue;
            }
            // Revert a/b/c/f.txt to an earlier content once
            if i == 15 {
                main.insert("a/b/c/f.txt".into(), b"v0\n".to_vec());
            }
            tip = h.snapshot(&main, &[tip], i);
            if i == 5 {
                side_base = tip;
            }
        }
        // A side branch starting from commit 5 (several windows earlier), merged into main
        let mut side = BTreeMap::from([
            ("keep/inner/k.txt".to_string(), b"keep\n".to_vec()),
            ("old/deep/nested/file.txt".to_string(), b"initial\n".to_vec()),
            ("a/b/c/f.txt".to_string(), b"v5\n".to_vec()),
            ("d/e/g.txt".to_string(), b"g3\n".to_vec()),
        ]);
        let mut side_tip = side_base;
        for j in 0..10 {
            side.insert("side/work/s.txt".into(), format!("side {j}\n").into_bytes());
            side_tip = h.snapshot(&side, &[side_tip], 30 + j);
        }
        main.insert("side/work/s.txt".into(), b"side 9\n".to_vec());
        tip = h.snapshot(&main, &[tip, side_tip], 50);
        // More commits, then finally touch the directory untouched since commit 0
        for k in 1..=20 {
            main.insert("a/b/c/f.txt".into(), format!("post-{k}\n").into_bytes());
            if k == 18 {
                main.insert("old/deep/nested/file.txt".into(), b"touched late\n".to_vec());
            }
            tip = h.snapshot(&main, &[tip], 50 + k);
        }

        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let counting = Arc::new(Counting::new(mem.clone()));
        let counted_blobs: Arc<dyn BlobStore> = Arc::new(scion_store::CountedBlobs(counting.clone()));
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), counted_blobs.clone()));
        let stats = Arc::new(scion_store::PushStats::default());
        let id = scion_store::push_scope(stats.clone(), async {
            let mut conv = Converter::new(mem.as_ref(), counted_blobs.as_ref(), "r", &pack);
            conv.max_commits = 8;
            conv.convert(&Principal::anonymous(), &backend, tip).await
        })
        .await
        .expect("convert");

        let [blob_gets, _, _] = stats.counts();
        assert_eq!(
            blob_gets, 0,
            "bulk push to empty repo should make 0 blob_get calls across windows, got {blob_gets}"
        );
        assert_eq!(counting.reads()[2], 0, "underlying BlobStore::get count");
        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), tip).await;
        assert_eq!(wants, vec![id]);
        assert_same_objects(&h, &cloned);
    }

    /// An incremental bulk push across many windows reads each pre-existing touched directory at
    /// most once from the blob store, never re-reading trees created in earlier windows.
    #[tokio::test]
    async fn incremental_bulk_push_reads_each_preexisting_touched_tree_once() {
        let mut h = History::default();
        let mut files = BTreeMap::from([
            ("keep/inner/k.txt".to_string(), b"keep\n".to_vec()),
            ("a/b/f.txt".to_string(), b"init\n".to_vec()),
            ("c/d/g.txt".to_string(), b"init\n".to_vec()),
        ]);
        let mut tip = h.snapshot(&files, &[], 0);
        for i in 1..=5 {
            files.insert("a/b/f.txt".into(), format!("base {i}\n").into_bytes());
            tip = h.snapshot(&files, &[tip], i);
        }
        let first_pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let setup_backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &first_pack);
        conv.convert(&Principal::anonymous(), &setup_backend, tip)
            .await
            .expect("initial push");

        // Second push: 40 commits across 5 windows, touching a/b in every window and c/d in window 4.
        let start = h.objects.len();
        for i in 1..=40 {
            files.insert("a/b/f.txt".into(), format!("inc {i}\n").into_bytes());
            if i == 28 {
                files.insert("c/d/g.txt".into(), b"inc g\n".to_vec());
            }
            tip = h.snapshot(&files, &[tip], 100 + i);
        }
        let second_pack = h.pack_from(start);
        let counting = Arc::new(Counting::new(mem.clone()));
        let counted_blobs: Arc<dyn BlobStore> = Arc::new(scion_store::CountedBlobs(counting.clone()));
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), counted_blobs.clone()));
        let stats = Arc::new(scion_store::PushStats::default());
        let id = scion_store::push_scope(stats.clone(), async {
            let mut conv = Converter::new(mem.as_ref(), counted_blobs.as_ref(), "r", &second_pack);
            conv.max_commits = 8;
            conv.convert(&Principal::anonymous(), &backend, tip).await
        })
        .await
        .expect("incremental convert");

        // Pre-existing trees touched: root, a, a/b, c, c/d (5 trees total).
        let [blob_gets, _, _] = stats.counts();
        assert!(
            blob_gets <= 5,
            "incremental push across 5 windows should read at most the 5 pre-existing touched trees, got {blob_gets}"
        );
        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), tip).await;
        assert_eq!(wants, vec![id]);
        assert_same_objects(&h, &cloned);
    }

    /// When the live-tree byte cap is zero, `convert` falls back to the blob store and still
    /// produces the exact same repository state, leaving no retained trees afterwards.
    #[tokio::test]
    async fn live_trees_cap_falls_back_to_blob_store() {
        let (pack, commits) = chain(30);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let counting = Arc::new(Counting::new(mem.clone()));
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), counting.clone()));
        let mut conv = Converter::new(mem.as_ref(), counting.as_ref(), "r", &pack);
        conv.max_commits = 6;
        conv.max_live_tree_bytes = 0;
        let tip = conv
            .convert(&Principal::anonymous(), &backend, commits[29])
            .await
            .expect("convert");
        assert!(conv.live.bytes.is_empty(), "live trees cleared after convert");
        assert!(
            counting.reads()[2] > 0,
            "zero byte cap must exercise the blob store fallback"
        );
        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), commits[29]).await;
        assert_eq!(wants, vec![tip]);
        assert_eq!(cloned.len(), pack.len());
    }

    /// Bulk push with pre-stored blobs and multi-window history reuses commit records across
    /// windows (0 `get_changeset` reads), batches derived maps (1 `put_derived_batches` call per
    /// window), makes 0 `blob_get` calls, and clones back every object byte-for-byte.
    #[tokio::test]
    async fn bulk_push_pre_stores_blobs_reuses_records_and_batches_maps() {
        let mut h = History::default();
        let mut files = BTreeMap::from([
            ("dir/a.txt".to_string(), b"initial content line 0\n".repeat(100)),
            ("other/b.txt".to_string(), b"stable file\n".to_vec()),
        ]);
        let mut tip = h.snapshot(&files, &[], 0);
        for i in 1..=30 {
            let mut body = b"initial content line 0\n".repeat(100);
            body.extend_from_slice(format!("revision {i}\n").as_bytes());
            files.insert("dir/a.txt".into(), body);
            if i % 4 == 0 {
                files.insert("other/b.txt".into(), format!("b rev {i}\n").into_bytes());
            }
            tip = h.snapshot(&files, &[tip], i);
        }
        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let counting = Arc::new(Counting::new(mem.clone()));
        let counted_blobs: Arc<dyn BlobStore> = Arc::new(scion_store::CountedBlobs(counting.clone()));
        let backend = Stub(scion_land::ChangesetWriter::new(
            counting.clone(),
            counted_blobs.clone(),
        ));
        let stats = Arc::new(scion_store::PushStats::default());
        let id = scion_store::push_scope(stats.clone(), async {
            let mut conv = Converter::new(counting.as_ref(), counted_blobs.as_ref(), "r", &pack);
            conv.max_commits = 6;
            conv.pre_store_min_blobs = 2;
            conv.convert(&Principal::anonymous(), &backend, tip).await
        })
        .await
        .expect("convert");

        let [blob_gets, _, _] = stats.counts();
        assert_eq!(blob_gets, 0, "expected 0 blob_get calls, got {blob_gets}");
        assert_eq!(
            counting.records.load(Ordering::SeqCst),
            0,
            "earlier-window commit records should be reused without get_changeset calls"
        );
        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), tip).await;
        assert_eq!(wants, vec![id]);
        assert_same_objects(&h, &cloned);
    }

    /// Multi-window push with historical gitlinks (and zero live-tree cache so tree verification
    /// falls back to the blob store) clones back every commit, tree, and blob identically through
    /// the non-spooled `upload::plan` path.
    #[tokio::test]
    async fn multi_window_historical_gitlinks_roundtrip_without_spool() {
        let mut h = History::default();
        let a_v1 = h.add(crate::pack::Kind::Blob, ObjType::Blob, b"v1\n".to_vec());
        let a_v2 = h.add(crate::pack::Kind::Blob, ObjType::Blob, b"v2\n".to_vec());
        let sub_a = [0x11; 20];
        let sub_b = [0x22; 20];

        // c0: plain file
        let t0 = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[("100644", "a.txt", a_v1)]),
        );
        let c0 = h.commit(t0, &[], 0);
        // c1: adds root gitlink + nested gitlink-only directory
        let vendor1 = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[("160000", "nested", sub_a)]),
        );
        let t1 = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[
                ("100644", "a.txt", a_v1),
                ("160000", "sub", sub_a),
                ("40000", "vendor", vendor1),
            ]),
        );
        let c1 = h.commit(t1, &[c0], 1);
        // c2: edits a.txt across window boundary while keeping gitlinks
        let t2 = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[
                ("100644", "a.txt", a_v2),
                ("160000", "sub", sub_a),
                ("40000", "vendor", vendor1),
            ]),
        );
        let c2 = h.commit(t2, &[c1], 2);
        // c3: bumps root gitlink only (same Scion tree as c2)
        let t3 = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[
                ("100644", "a.txt", a_v2),
                ("160000", "sub", sub_b),
                ("40000", "vendor", vendor1),
            ]),
        );
        let c3 = h.commit(t3, &[c2], 3);
        // c4: removes all gitlinks (clean tip)
        let t4 = h.add(
            crate::pack::Kind::Tree,
            ObjType::Tree,
            tree_of(&[("100644", "a.txt", a_v2)]),
        );
        let c4 = h.commit(t4, &[c3], 4);

        let pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &pack);
        conv.max_commits = 2;
        conv.max_live_tree_bytes = 0;
        let tip = conv
            .convert(&Principal::anonymous(), &backend, c4)
            .await
            .expect("convert");

        let (cloned, wants) = clone_of(mem.as_ref(), mem.as_ref(), c4).await;
        assert_eq!(wants, vec![tip]);
        assert_same_objects(&h, &cloned);
    }

    /// An incremental push editing a deeply nested file caches reverse git_tree_ids while walking
    /// down the pre-existing parent tree, avoiding per-directory `get_derived(GIT_TREE_ID_KIND)`
    /// round trips, and detects fast-forward ancestry in memory via `convert_for_ref_with_base`.
    #[tokio::test]
    async fn incremental_push_caches_tree_ids_and_detects_ff_in_memory() {
        let mut h = History::default();
        let mut files = BTreeMap::from([
            ("a/b/c/d/f0.txt".to_string(), b"v0\n".to_vec()),
            ("a/b/c/d/f1.txt".to_string(), b"stable\n".to_vec()),
            ("top.txt".to_string(), b"root\n".to_vec()),
        ]);
        let base_git = h.snapshot(&files, &[], 0);
        let init_pack = h.pack_from(0);
        let mem = Arc::new(MemStore::new());
        mem.create_repo("r").await.expect("repo");
        let backend = Stub(scion_land::ChangesetWriter::new(mem.clone(), mem.clone()));
        let base_id = {
            let mut conv = Converter::new(mem.as_ref(), mem.as_ref(), "r", &init_pack);
            conv.convert(&Principal::anonymous(), &backend, base_git)
                .await
                .expect("init")
        };

        let before_inc = h.objects.len();
        let mut tip = base_git;
        for i in 1..=5 {
            files.insert("a/b/c/d/f0.txt".into(), format!("v{i}\n").into_bytes());
            tip = h.snapshot(&files, &[tip], i);
        }
        let inc_pack = h.pack_from(before_inc);

        let counting = Arc::new(Counting::new(mem.clone()));
        let counted_backend = Stub(scion_land::ChangesetWriter::new(counting.clone(), mem.clone()));
        let mut conv = Converter::new(counting.as_ref(), mem.as_ref(), "r", &inc_pack);
        let (new_id, ff) = conv
            .convert_for_ref_with_base(&Principal::anonymous(), &counted_backend, tip, false, Some(base_id))
            .await
            .expect("inc convert");
        assert!(ff, "fast-forward ancestry should be proven in memory");
        // Single-key get_derived calls on the incremental push should be only:
        // 1 (git-gitlinks for pre-existing parent) + 1 (git-tree for pre-existing parent root).
        // Zero per-directory git-tree-id lookups across the 5-level path (root/a/b/c/d)!
        let single_derived = counting.reads()[0];
        assert_eq!(
            single_derived, 2,
            "expected only 2 single get_derived reads (gitlinks + base root), got {single_derived}"
        );

        // Divergent commit (not descending from new_id) must report ff == false.
        let before_div = h.objects.len();
        files.insert("a/b/c/d/f0.txt".into(), b"divergent\n".to_vec());
        let div_git = h.snapshot(&files, &[base_git], 99);
        let div_pack = h.pack_from(before_div);
        let mut conv2 = Converter::new(mem.as_ref(), mem.as_ref(), "r", &div_pack);
        let (_, div_ff) = conv2
            .convert_for_ref_with_base(&Principal::anonymous(), &backend, div_git, false, Some(new_id))
            .await
            .expect("div convert");
        assert!(!div_ff, "divergent branch must not be reported as fast-forward");
    }
}
