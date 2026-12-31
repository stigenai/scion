//! 历史查询：log、祖先判断、merge-base（服务端设计文档 §8 Query）。
//!
//! 只依赖 [`MetaStore`] 里的提交记录（父提交与代数）；log 需要提交说明时再从 [`BlobStore`] 读取提交对象。
//! 遍历按代数从高到低进行：祖先的代数一定比后代小，因此可以用代数剪枝，并保证分页时不会重复。

mod archive;
mod blame;
mod follow;
mod gitsha;
mod grep;
mod lastcommit;
mod reindex;
mod treestats;

pub use archive::{ArchiveFormat, ArchiveOptions, Emit, redacted_placeholder, write_archive};
pub use blame::{BLAME_KIND, BLAME_VERSION, BlameResult, blame};
pub use follow::MIN_SIMILARITY;
pub use gitsha::{
    GIT_BLOB_ID_KIND, GIT_BLOB_KIND, GIT_COMMIT_EXTENSION, GIT_COMMIT_KIND, GIT_OBJECT_VERSION, GIT_SHA1_EXTENSION,
    GIT_TREE_ID_KIND, GIT_TREE_KIND, GITSHA_KIND, GITSHA_VERSION, SCION_ID_HEADER, cached_git_shas, derive_git_sha,
    git_commit_body, git_commit_body_plain, git_hash, git_sha_of, git_tree_body, index_git_sha, lookup_git_sha,
    parse_git_sha, tree_git_sha,
};
pub use grep::{GrepMatch, GrepOptions, GrepResult, GrepStart, MAX_LINE, grep};
pub use lastcommit::{LAST_COMMIT_KIND, LAST_COMMIT_VERSION, last_commits};
pub use reindex::{ReindexStats, all_records, describe, reindex};
pub use treestats::{TREE_STATS_KIND, TREE_STATS_VERSION, TreeStats, tree_stats};

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

use scion_object::{Changeset, ObjectId};
use scion_store::{BlobStore, ChangesetRecord, MetaStore};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum QueryError {
    /// 提交记录不存在（id 不属于该仓库）。
    #[error("changeset {0} not found")]
    NotFound(ObjectId),
    /// 提交对象缺失或无法解码。
    #[error("changeset {0} is missing or corrupt: {1}")]
    Corrupt(ObjectId, String),
    #[error(transparent)]
    Store(#[from] scion_store::Error),
    #[error("path {0:?} not found")]
    PathNotFound(String),
    #[error("{0:?} is a directory")]
    NotAFile(String),
    /// 目录树缺失或损坏，或读取目录树时存储出错。
    #[error(transparent)]
    Tree(#[from] scion_tree::TreeError),
    /// 对象不存在（例如文件内容已被清除）。
    #[error("object {0} is missing")]
    MissingObject(ObjectId),
    /// 生成归档失败（例如条目不能用该格式表示）。
    #[error("archive: {0}")]
    Archive(String),
}

pub type Result<T> = std::result::Result<T, QueryError>;

/// 一次查询内的提交记录缓存。
pub(crate) struct Graph<'a> {
    meta: &'a dyn MetaStore,
    repo: &'a str,
    records: HashMap<ObjectId, ChangesetRecord>,
}

impl<'a> Graph<'a> {
    pub(crate) fn new(meta: &'a dyn MetaStore, repo: &'a str) -> Self {
        Self {
            meta,
            repo,
            records: HashMap::new(),
        }
    }

    pub(crate) async fn get(&mut self, id: ObjectId) -> Result<&ChangesetRecord> {
        if !self.records.contains_key(&id) {
            let rec = self
                .meta
                .get_changeset(self.repo, &id)
                .await?
                .ok_or(QueryError::NotFound(id))?;
            self.records.insert(id, rec);
        }
        Ok(&self.records[&id])
    }

    pub(crate) async fn get_opt(&mut self, id: ObjectId) -> Result<Option<&ChangesetRecord>> {
        if !self.records.contains_key(&id) {
            if let Some(rec) = self.meta.cached_changeset(self.repo, &id) {
                self.records.insert(id, rec);
            } else if let Some(rec) = self.meta.get_changeset(self.repo, &id).await? {
                self.records.insert(id, rec);
            } else {
                return Ok(None);
            }
        }
        Ok(self.records.get(&id))
    }

    pub(crate) async fn prefetch_ids(&mut self, ids: &[ObjectId]) -> Result<()> {
        let mut missing = Vec::new();
        for &id in ids {
            if self.records.contains_key(&id) {
                continue;
            }
            if let Some(rec) = self.meta.cached_changeset(self.repo, &id) {
                self.records.insert(id, rec);
            } else {
                missing.push(id);
            }
        }
        if !missing.is_empty() {
            for rec in self.meta.get_changesets(self.repo, &missing).await? {
                self.records.entry(rec.id).or_insert(rec);
            }
        }
        Ok(())
    }

    /// 已知 `id` 的代数不大于 `below` 时使用：缓存未命中则批量预取 `below` 以下的一个窗口，
    /// 沿历史往回走时把逐条查询变成每 [`PREFETCH_WINDOW`] 条一次。
    pub(crate) async fn get_below(&mut self, id: ObjectId, below: u64) -> Result<&ChangesetRecord> {
        if !self.records.contains_key(&id) {
            // 进程级缓存命中就不必发出窗口查询
            if let Some(rec) = self.meta.cached_changeset(self.repo, &id) {
                self.records.insert(id, rec);
                return Ok(&self.records[&id]);
            }
            for rec in self.meta.changesets_below(self.repo, below, PREFETCH_WINDOW).await? {
                self.records.entry(rec.id).or_insert(rec);
            }
        }
        self.get(id).await
    }
}

/// 第一父提交链上深度为 `depth` 的祖先（从 `x` 往回，O(log n) 步）。
/// 遇到深度未知的记录（跳表建立之前写入的数据）或 `depth` 不在链上时返回 None。
pub(crate) async fn fp_ancestor_at(g: &mut Graph<'_>, x: ObjectId, depth: u64) -> Result<Option<ObjectId>> {
    let mut cur = g.get(x).await?.clone();
    if cur.fp_depth == 0 || depth == 0 || depth > cur.fp_depth {
        return Ok(None);
    }
    while cur.fp_depth > depth {
        let jump = g.get(cur.jump()).await?.clone();
        if jump.fp_depth == 0 {
            return Ok(None);
        }
        cur = if jump.fp_depth >= depth {
            jump
        } else {
            match cur.first_parent() {
                Some(p) => g.get(p).await?.clone(),
                None => return Ok(None),
            }
        };
    }
    Ok(Some(cur.id))
}

/// `x` 是否在 `c` 的第一父提交链上（含相等）。None 表示无法判断（深度未知）。
pub(crate) async fn on_first_parent_chain(g: &mut Graph<'_>, c: ObjectId, x: ObjectId) -> Result<Option<bool>> {
    let depth = g.get(x).await?.fp_depth;
    if depth == 0 || g.get(c).await?.fp_depth == 0 {
        return Ok(None);
    }
    Ok(Some(fp_ancestor_at(g, c, depth).await? == Some(x)))
}

/// Highest commit on `x`'s first-parent chain with `generation <= target_gen`.
/// Returns `None` if no ancestor on the chain has `generation <= target_gen` or if any visited
/// commit lacks skip-list depth (`fp_depth == 0`).
async fn fp_ancestor_at_or_below_gen(
    g: &mut Graph<'_>,
    x: ObjectId,
    target_gen: u64,
) -> Result<Option<ChangesetRecord>> {
    let mut hi = g.get(x).await?.clone();
    if hi.generation <= target_gen {
        return Ok(Some(hi));
    }
    if hi.fp_depth <= 1 {
        return Ok(None);
    }
    let mut lo_rec = loop {
        let jump = g.get(hi.jump()).await?.clone();
        if jump.fp_depth == 0 {
            return Ok(None);
        }
        if jump.generation > target_gen {
            if jump.fp_depth <= 1 {
                return Ok(None);
            }
            hi = jump;
        } else {
            break jump;
        }
    };
    let mut lo_depth = lo_rec.fp_depth;
    let mut hi_depth = hi.fp_depth;
    while lo_depth + 1 < hi_depth {
        let mid_depth = lo_depth + (hi_depth - lo_depth) / 2;
        let Some(mid_id) = fp_ancestor_at(g, hi.id, mid_depth).await? else {
            return Ok(None);
        };
        let mid = g.get(mid_id).await?.clone();
        if mid.generation <= target_gen {
            lo_depth = mid_depth;
            lo_rec = mid;
        } else {
            hi_depth = mid_depth;
        }
    }
    Ok(Some(lo_rec))
}

/// 批量预取的窗口大小。
pub const PREFETCH_WINDOW: usize = 1024;

/// 按路径过滤的 log 一次从索引读取的候选提交数。
pub const PATH_CANDIDATES: usize = 4096;

/// `ancestor` 是否是 `descendant` 的祖先（含相等）。
pub async fn is_ancestor(meta: &dyn MetaStore, repo: &str, ancestor: ObjectId, descendant: ObjectId) -> Result<bool> {
    let mut g = Graph::new(meta, repo);
    is_ancestor_in(&mut g, ancestor, descendant).await
}

async fn is_ancestor_in(g: &mut Graph<'_>, ancestor: ObjectId, descendant: ObjectId) -> Result<bool> {
    // 快速路径：在第一父提交链上（最常见的情况，O(log n)）
    if on_first_parent_chain(g, descendant, ancestor).await? == Some(true) {
        return Ok(true);
    }
    let target_gen = g.get(ancestor).await?.generation;
    let mut queue = vec![(descendant, u64::MAX)];
    let mut seen = HashSet::new();
    while let Some((c, below)) = queue.pop() {
        if c == ancestor {
            return Ok(true);
        }
        if !seen.insert(c) {
            continue;
        }
        let rec = g.get_below(c, below).await?.clone();
        // 代数不大于目标的提交不可能以目标为祖先（相等时只能是它自己，上面已判断）
        if rec.generation <= target_gen {
            continue;
        }
        let below = rec.generation.saturating_sub(1);
        queue.extend(rec.parents.iter().map(|p| (*p, below)));
    }
    Ok(false)
}

/// 一次 ref 变化引入的提交：从 `new` 可达、从 `old` 不可达的提交，按代数从新到旧，最多 `limit` 个。
/// 返回 (提交, 是否被截断)。`old` 为空（新建的 ref）时返回 `new` 的历史。
pub async fn new_commits(
    meta: &dyn MetaStore,
    repo: &str,
    old: Option<ObjectId>,
    new: ObjectId,
    limit: usize,
) -> Result<(Vec<ChangesetRecord>, bool)> {
    let mut g = Graph::new(meta, repo);
    let old_gen = match old {
        Some(o) => Some((o, g.get(o).await?.generation)),
        None => None,
    };
    let mut queue: BinaryHeap<(u64, ObjectId)> = BinaryHeap::new();
    let mut queued = HashSet::from([new]);
    queue.push((g.get(new).await?.generation, new));
    let mut out = Vec::new();
    while let Some((generation, id)) = queue.pop() {
        if let Some((o, og)) = old_gen {
            // 代数不大于 old 的提交才可能是 old 的祖先
            if id == o || (generation <= og && is_ancestor_in(&mut g, id, o).await?) {
                continue;
            }
        }
        if out.len() == limit {
            return Ok((out, true));
        }
        let rec = g.get(id).await?.clone();
        for p in &rec.parents {
            if queued.insert(*p) {
                queue.push((g.get(*p).await?.generation, *p));
            }
        }
        out.push(rec);
    }
    Ok((out, false))
}

const PARENT1: u8 = 1;
const PARENT2: u8 = 2;
const STALE: u8 = 4;
const RESULT: u8 = 8;

/// `a` 与 `b` 的最佳公共祖先（互不为祖先），按代数从高到低排序。没有公共祖先时为空。
pub async fn merge_bases(meta: &dyn MetaStore, repo: &str, a: ObjectId, b: ObjectId) -> Result<Vec<ObjectId>> {
    let mut g = Graph::new(meta, repo);
    if a == b {
        g.get(a).await?;
        return Ok(vec![a]);
    }
    let mut flags: HashMap<ObjectId, u8> = HashMap::new();
    let mut queue: BinaryHeap<(u64, ObjectId)> = BinaryHeap::new();
    for (id, f) in [(a, PARENT1), (b, PARENT2)] {
        let generation_of = g.get(id).await?.generation;
        *flags.entry(id).or_default() |= f;
        queue.push((generation_of, id));
    }
    let mut candidates = Vec::new();
    // 队列里还有未被标记为 STALE 的提交时继续
    while queue.iter().any(|(_, id)| flags[id] & STALE == 0) {
        let Some((_, c)) = queue.pop() else { break };
        let mut f = flags[&c] & (PARENT1 | PARENT2 | STALE);
        if f & (PARENT1 | PARENT2) == (PARENT1 | PARENT2) {
            if flags[&c] & RESULT == 0 {
                *flags.entry(c).or_default() |= RESULT;
                candidates.push(c);
            }
            f |= STALE;
        }
        let rec = g.get(c).await?.clone();
        let below = rec.generation.saturating_sub(1);
        for p in rec.parents {
            let pf = flags.entry(p).or_default();
            if *pf & f == f {
                continue;
            }
            *pf |= f;
            let generation_of = g.get_below(p, below).await?.generation;
            queue.push((generation_of, p));
        }
    }
    // 去掉是其它候选祖先的候选
    let mut bases = Vec::new();
    for (i, c) in candidates.iter().enumerate() {
        let mut redundant = false;
        for (j, other) in candidates.iter().enumerate() {
            if i != j && is_ancestor_in(&mut g, *c, *other).await? {
                redundant = true;
                break;
            }
        }
        if !redundant {
            bases.push(*c);
        }
    }
    let mut keyed = Vec::with_capacity(bases.len());
    for id in bases {
        keyed.push((Reverse(g.get(id).await?.generation), id));
    }
    keyed.sort();
    Ok(keyed.into_iter().map(|(_, id)| id).collect())
}

/// log 中的一条：提交记录与提交对象。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub record: ChangesetRecord,
    pub changeset: Changeset,
}

/// 一页 log。`next` 为下一页的起点（尚未展开的前沿提交）；为 None 表示没有更多。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogPage {
    pub entries: Vec<LogEntry>,
    pub next: Option<Vec<ObjectId>>,
    /// When following renames: the path the file had before the last entry, which renamed it.
    /// The page stops there; the next one continues with this path.
    pub renamed_from: Option<String>,
}

/// 提交是否改动了 `path`（相对第一个父提交）：改动的路径等于它、在它下面，或是它的上级。
fn touches(cs: &Changeset, path: &str) -> bool {
    let under = |q: &str, dir: &str| q.len() > dir.len() && q.starts_with(dir) && q.as_bytes()[dir.len()] == b'/';
    cs.delta
        .iter()
        .any(|c| c.path == path || under(&c.path, path) || under(path, &c.path))
}

/// The first of merge `rec`'s parents after the first that has `path` as `rec` has it.
pub(crate) async fn side_with_same(
    g: &mut Graph<'_>,
    blobs: &dyn BlobStore,
    rec: &ChangesetRecord,
    path: &str,
) -> Result<Option<ObjectId>> {
    let mut ours: Option<Option<ObjectId>> = None;
    let trees = blame::Trees(blobs);
    for p in rec.parents.iter().skip(1) {
        let root = g.get(*p).await?.root_tree;
        if root == rec.root_tree {
            return Ok(Some(*p));
        }
        let target = match ours {
            Some(v) => v,
            None => {
                let v = scion_tree::lookup(&trees, rec.root_tree, path).await?.map(|e| e.id);
                ours = Some(v);
                v
            }
        };
        if scion_tree::lookup(&trees, root, path).await?.map(|e| e.id) == target {
            return Ok(Some(*p));
        }
    }
    Ok(None)
}

/// 读取并解码提交对象。
pub async fn load_changeset(blobs: &dyn BlobStore, id: ObjectId) -> Result<Changeset> {
    let bytes = blobs
        .get(&id)
        .await?
        .ok_or_else(|| QueryError::Corrupt(id, "object not found".into()))?;
    Changeset::decode(&bytes).map_err(|e| QueryError::Corrupt(id, e.to_string()))
}

/// Read changesets in request order with one batch call for nonempty input.
/// Return `QueryError::Corrupt` for the first missing or invalid changeset.
pub async fn load_changesets(blobs: &dyn BlobStore, ids: &[ObjectId]) -> Result<Vec<Changeset>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut raw = blobs.get_many(ids).await?.into_iter();
    ids.iter()
        .map(|&id| {
            let bytes = raw
                .next()
                .flatten()
                .ok_or_else(|| QueryError::Corrupt(id, "object not found".into()))?;
            Changeset::decode(&bytes).map_err(|e| QueryError::Corrupt(id, e.to_string()))
        })
        .collect()
}

/// 从 `start`（一个或多个提交）开始按代数从新到旧列出历史，覆盖所有父提交。
///
/// - `path` 非空时只返回改动了该路径的提交（相对第一个父提交，与 delta 的语义一致）；
/// - 每页最多 `limit` 条，最多检查 `max_scan` 个提交；扫描到上限时提前返回，`next` 仍可继续。
pub async fn log(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    start: &[ObjectId],
    path: Option<&str>,
    limit: usize,
    max_scan: usize,
) -> Result<LogPage> {
    log_with(meta, blobs, repo, start, path, false, limit, max_scan, PATH_CANDIDATES).await
}

/// What a log keeps besides the path: commits whose message, and whose author (`Name <email>`),
/// match these regular expressions, as `git log --grep` and `--author`.
#[derive(Debug, Clone, Default)]
pub struct LogFilter {
    pub grep: Option<regex::Regex>,
    pub author: Option<regex::Regex>,
}

impl LogFilter {
    fn keeps(&self, e: &LogEntry) -> bool {
        let a = &e.changeset.author;
        self.grep.as_ref().is_none_or(|g| g.is_match(&e.changeset.message))
            && self
                .author
                .as_ref()
                .is_none_or(|r| r.is_match(&format!("{} <{}>", a.name, a.email)))
    }
}

/// [`log`] keeping only the commits `filter` keeps (and following a file's renames with
/// `follow`). Pages may have fewer entries than `limit`, or none, and still go on.
#[allow(clippy::too_many_arguments)]
pub async fn log_matching(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    start: &[ObjectId],
    path: Option<&str>,
    follow: bool,
    filter: &LogFilter,
    limit: usize,
    max_scan: usize,
) -> Result<LogPage> {
    let mut page = log_with(meta, blobs, repo, start, path, follow, limit, max_scan, PATH_CANDIDATES).await?;
    page.entries.retain(|e| filter.keeps(e));
    Ok(page)
}

/// [`log`] of a file that also follows it across renames, like `git log --follow`: a page ends
/// at the commit that renamed the file there, with [`LogPage::renamed_from`] set to the old path
/// for the next page. One path is followed at a time, across all branches, as in git.
pub async fn log_follow(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    start: &[ObjectId],
    path: &str,
    limit: usize,
    max_scan: usize,
) -> Result<LogPage> {
    log_with(
        meta,
        blobs,
        repo,
        start,
        Some(path),
        true,
        limit,
        max_scan,
        PATH_CANDIDATES,
    )
    .await
}

/// Sliding candidate window over [`MetaStore::path_commits`] for indexed path-filtered `log`.
struct PathIndex<'a> {
    meta: &'a dyn MetaStore,
    repo: &'a str,
    path: &'a str,
    batch_limit: usize,
    max_batch: usize,
    /// Distinct candidates ordered by `(generation DESC, cs_id DESC)`.
    ordered: Vec<(u64, ObjectId)>,
    set: HashSet<ObjectId>,
    truncated: bool,
    floor: u64,
}

enum JumpResult {
    /// Jumped directly to this candidate commit on `cur`'s first-parent chain.
    Hit(u64, ObjectId),
    /// No commit on `cur`'s entire first-parent chain touches the path.
    Exhausted,
    /// No candidate above `floor` matched; jumped to the highest commit at or below `floor`.
    BelowFloor(ChangesetRecord),
    /// Hit scan budget while inspecting off-chain candidates; continue from this lower commit.
    Budget(ChangesetRecord),
    /// Encountered legacy record with `fp_depth == 0`; fall back to a 1-step first-parent move.
    Fallback,
}

impl<'a> PathIndex<'a> {
    async fn open(
        meta: &'a dyn MetaStore,
        repo: &'a str,
        path: &'a str,
        top: u64,
        limit: usize,
        candidate_limit: usize,
    ) -> Result<Option<Self>> {
        let max_batch = candidate_limit.max(1);
        let batch_limit = max_batch.min((limit.max(1).saturating_mul(4)).clamp(64, PATH_CANDIDATES));
        let mut idx = Self {
            meta,
            repo,
            path,
            batch_limit,
            max_batch,
            ordered: Vec::new(),
            set: HashSet::new(),
            truncated: false,
            floor: 0,
        };
        if !idx.load(top).await? {
            return Ok(None);
        }
        Ok(Some(idx))
    }

    async fn load(&mut self, max_gen: u64) -> Result<bool> {
        let mut fetch = self.batch_limit;
        loop {
            let hist = self.meta.path_commits(self.repo, self.path, max_gen, fetch).await?;
            if !hist.indexed {
                return Ok(false);
            }
            let truncated = hist.commits.len() >= fetch;
            let floor = hist.commits.last().map_or(0, |&(_, g)| g);
            let first = hist.commits.first().map_or(0, |&(_, g)| g);
            // If an entire full batch sits at the exact same generation, widen the fetch so
            // generation-based pagination strictly advances past `first`.
            if truncated && first == floor && fetch < 1_000_000 {
                fetch = fetch.saturating_mul(2).min(1_000_000);
                continue;
            }
            self.ordered = hist.commits.into_iter().map(|(cs, g)| (g, cs)).collect();
            self.set = self.ordered.iter().map(|&(_, cs)| cs).collect();
            self.truncated = truncated;
            self.floor = floor;
            // Grow batch size on subsequent refills up to max_batch to amortize deep scans.
            self.batch_limit = self.batch_limit.saturating_mul(2).min(self.max_batch);
            return Ok(true);
        }
    }

    fn safe_floor(&self) -> u64 {
        if self.truncated { self.floor } else { 0 }
    }

    fn exhausted_at(&self, generation: u64) -> bool {
        !self.truncated && (self.ordered.is_empty() || generation < self.floor)
    }

    async fn ensure_covers(&mut self, generation: u64) -> Result<()> {
        if self.truncated && generation <= self.floor {
            let _ = self.load(generation).await?;
        }
        Ok(())
    }

    /// Given non-candidate commit `cur`, jump down `cur`'s first-parent chain to the next commit
    /// that touched `self.path` (or determine that none exists in the current window).
    async fn jump_fp_chain(
        &self,
        g: &mut Graph<'_>,
        cur: &ChangesetRecord,
        scanned: &mut usize,
        max_scan: usize,
    ) -> Result<JumpResult> {
        if cur.fp_depth == 0 {
            return Ok(JumpResult::Fallback);
        }
        if cur.fp_depth == 1 {
            return Ok(JumpResult::Exhausted);
        }
        let safe = self.safe_floor();
        let start = self.ordered.partition_point(|&(g, _)| g >= cur.generation);
        let end = self.ordered.partition_point(|&(g, _)| g > safe);

        const PREFETCH_CHUNK: usize = 64;
        let mut i = start;
        while i < end {
            let chunk_end = (i + PREFETCH_CHUNK).min(end);
            let ids: Vec<ObjectId> = self.ordered[i..chunk_end].iter().map(|&(_, id)| id).collect();
            g.prefetch_ids(&ids).await?;
            for &(cand_gen, cand_id) in &self.ordered[i..chunk_end] {
                let Some(cand_depth) = g.get_opt(cand_id).await?.map(|r| r.fp_depth) else {
                    // Orphan index row (written before changeset record): skip.
                    continue;
                };
                if cand_depth == 0 {
                    return Ok(JumpResult::Fallback);
                }
                if cand_depth >= cur.fp_depth {
                    continue;
                }
                match fp_ancestor_at(g, cur.id, cand_depth).await? {
                    Some(found) if found == cand_id => return Ok(JumpResult::Hit(cand_gen, cand_id)),
                    Some(_) => {
                        *scanned += 1;
                        if *scanned >= max_scan {
                            return match fp_ancestor_at_or_below_gen(g, cur.id, cand_gen).await? {
                                Some(rec) if rec.id != cur.id => Ok(JumpResult::Budget(rec)),
                                _ => Ok(JumpResult::Fallback),
                            };
                        }
                    }
                    None => return Ok(JumpResult::Fallback),
                }
            }
            i = chunk_end;
        }
        if !self.truncated {
            return Ok(JumpResult::Exhausted);
        }
        match fp_ancestor_at_or_below_gen(g, cur.id, self.floor).await? {
            Some(rec) if rec.id != cur.id => Ok(JumpResult::BelowFloor(rec)),
            Some(_) => Ok(JumpResult::Fallback),
            None => Ok(JumpResult::Exhausted),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn log_with(
    meta: &dyn MetaStore,
    blobs: &dyn BlobStore,
    repo: &str,
    start: &[ObjectId],
    path: Option<&str>,
    follow: bool,
    limit: usize,
    max_scan: usize,
    candidate_limit: usize,
) -> Result<LogPage> {
    let mut g = Graph::new(meta, repo);
    let mut queue: BinaryHeap<(u64, ObjectId)> = BinaryHeap::new();
    let mut queued = HashSet::new();
    for id in start {
        if queued.insert(*id) {
            queue.push((g.get(*id).await?.generation, *id));
        }
    }
    let path = path.filter(|p| !p.is_empty());
    let top = queue.peek().map_or(0, |(generation, _)| *generation);
    let mut path_index = match path {
        Some(p) if !queue.is_empty() => PathIndex::open(meta, repo, p, top, limit, candidate_limit).await?,
        _ => None,
    };

    let limit = limit.max(1);
    let max_scan = max_scan.max(1);
    let mut entries: Vec<LogEntry> = Vec::new();
    let mut deferred_records: Vec<ChangesetRecord> = Vec::new();
    let mut renamed_from = None;
    let mut scanned = 0;

    let enqueue_parent =
        |queue: &mut BinaryHeap<(u64, ObjectId)>, queued: &mut HashSet<ObjectId>, generation: u64, id: ObjectId| {
            if queued.insert(id) {
                queue.push((generation, id));
            }
        };

    while (entries.len() + deferred_records.len()) < limit && scanned < max_scan {
        let Some(&(top_gen, _)) = queue.peek() else { break };
        if let Some(idx) = &mut path_index {
            idx.ensure_covers(top_gen).await?;
            if idx.exhausted_at(top_gen) {
                queue.clear();
                break;
            }
        }
        let Some((_, id)) = queue.pop() else { break };
        scanned += 1;
        let record = g.get(id).await?.clone();
        let below = record.generation.saturating_sub(1);

        // Path-filtered indexed fast path: TREESAME merge pruning + first-parent skip-list jump.
        if let (Some(p), Some(idx)) = (path, &path_index) {
            if !idx.set.contains(&id) {
                match idx.jump_fp_chain(&mut g, &record, &mut scanned, max_scan).await? {
                    JumpResult::Hit(generation, cand) => enqueue_parent(&mut queue, &mut queued, generation, cand),
                    JumpResult::Exhausted => {}
                    JumpResult::BelowFloor(target) => {
                        enqueue_parent(&mut queue, &mut queued, target.generation, target.id);
                    }
                    JumpResult::Budget(target) => {
                        enqueue_parent(&mut queue, &mut queued, target.generation, target.id);
                        break;
                    }
                    JumpResult::Fallback => {
                        if let Some(fp) = record.first_parent() {
                            let pgen = g.get_below(fp, below).await?.generation;
                            enqueue_parent(&mut queue, &mut queued, pgen, fp);
                        }
                    }
                }
                continue;
            }

            // `id` touched `p` relative to its first parent.
            if record.parents.len() > 1 {
                if let Some(side) = side_with_same(&mut g, blobs, &record, p).await? {
                    // Merge took `p` unchanged from `side`: skip merge and follow only `side`.
                    let pgen = g.get(side).await?.generation;
                    enqueue_parent(&mut queue, &mut queued, pgen, side);
                    continue;
                }
                g.prefetch_ids(&record.parents).await?;
                for &parent in &record.parents {
                    let pgen = g.get(parent).await?.generation;
                    enqueue_parent(&mut queue, &mut queued, pgen, parent);
                }
                if !follow {
                    deferred_records.push(record);
                }
                continue;
            }

            if let Some(fp) = record.first_parent() {
                let pgen = g.get(fp).await?.generation;
                enqueue_parent(&mut queue, &mut queued, pgen, fp);
            }
            if follow {
                let changeset = load_changeset(blobs, id).await?;
                renamed_from = follow::renamed_from(&mut g, blobs, id, &changeset, p, true).await?;
                entries.push(LogEntry { record, changeset });
                if renamed_from.is_some() {
                    break;
                }
            } else {
                deferred_records.push(record);
            }
            continue;
        }

        // Unfiltered log or legacy unindexed path-filtered fallback.
        if let Some(p) = path {
            let changeset = load_changeset(blobs, id).await?;
            if !touches(&changeset, p) {
                if let Some(fp) = record.first_parent() {
                    let pgen = g.get_below(fp, below).await?.generation;
                    enqueue_parent(&mut queue, &mut queued, pgen, fp);
                }
                continue;
            }
            if record.parents.len() > 1 {
                if let Some(side) = side_with_same(&mut g, blobs, &record, p).await? {
                    let pgen = g.get_below(side, below).await?.generation;
                    enqueue_parent(&mut queue, &mut queued, pgen, side);
                    continue;
                }
                for &parent in &record.parents {
                    let pgen = g.get_below(parent, below).await?.generation;
                    enqueue_parent(&mut queue, &mut queued, pgen, parent);
                }
                if !follow {
                    entries.push(LogEntry { record, changeset });
                }
                continue;
            }
            if let Some(fp) = record.first_parent() {
                let pgen = g.get_below(fp, below).await?.generation;
                enqueue_parent(&mut queue, &mut queued, pgen, fp);
            }
            if follow {
                renamed_from = follow::renamed_from(&mut g, blobs, id, &changeset, p, true).await?;
            }
            entries.push(LogEntry { record, changeset });
            if renamed_from.is_some() {
                break;
            }
        } else {
            for &parent in &record.parents {
                let pgen = g.get_below(parent, below).await?.generation;
                enqueue_parent(&mut queue, &mut queued, pgen, parent);
            }
            deferred_records.push(record);
        }
    }

    if renamed_from.is_none()
        && let (Some(idx), Some(&(top_gen, _))) = (&path_index, queue.peek())
        && idx.exhausted_at(top_gen)
    {
        queue.clear();
    }

    if !deferred_records.is_empty() {
        let ids: Vec<ObjectId> = deferred_records.iter().map(|r| r.id).collect();
        let changesets = load_changesets(blobs, &ids).await?;
        entries.extend(
            deferred_records
                .into_iter()
                .zip(changesets)
                .map(|(record, changeset)| LogEntry { record, changeset }),
        );
    }

    let next = if queue.is_empty() {
        None
    } else {
        let mut frontier: Vec<_> = queue.into_sorted_vec().into_iter().rev().map(|(_, id)| id).collect();
        frontier.dedup();
        Some(frontier)
    };
    Ok(LogPage {
        entries,
        next,
        renamed_from,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use bytes::Bytes;
    use scion_object::{EntryMode, FileChange, Signature};
    use scion_store::MemStore;
    use std::collections::BTreeMap;

    pub(crate) const REPO: &str = "r";

    /// 构造提交图的小工具：直接写入提交对象和记录（不建树，root_tree 用占位）。
    pub(crate) struct Builder {
        pub(crate) store: MemStore,
        n: u32,
        /// 是否写 PathHistory 索引（false 模拟索引建立之前的旧数据）。
        indexed: bool,
    }

    impl Builder {
        pub(crate) async fn new() -> Self {
            Self::with_index(true).await
        }

        pub(crate) async fn with_index(indexed: bool) -> Self {
            let store = MemStore::new();
            store.create_repo(REPO).await.expect("repo");
            Self { store, n: 0, indexed }
        }

        pub(crate) async fn commit(&mut self, parents: &[ObjectId], paths: &[&str]) -> ObjectId {
            self.n += 1;
            let sig = Signature {
                name: "a".into(),
                email: "a@x".into(),
                time_ms: 0,
                tz_offset_minutes: 0,
            };
            let delta = paths
                .iter()
                .map(|p| FileChange::put(*p, EntryMode::File, ObjectId::of_blob(b"x"), 1))
                .collect();
            let cs = Changeset::new(
                parents.to_vec(),
                sig.clone(),
                sig,
                format!("c{}", self.n),
                {
                    let mut id = [0u8; 16];
                    id[..4].copy_from_slice(&self.n.to_le_bytes());
                    id
                },
                delta,
                BTreeMap::new(),
            )
            .expect("valid");
            let bytes = Bytes::from(cs.encode());
            let id = cs.id();
            self.store.put(id, bytes).await.expect("put");
            let mut generation = 0;
            for p in parents {
                generation = generation.max(
                    self.store
                        .get_changeset(REPO, p)
                        .await
                        .expect("ok")
                        .expect("parent")
                        .generation,
                );
            }
            let (fp_depth, fp_jump) = scion_store::fp_skip(&self.store, REPO, parents.first().copied())
                .await
                .expect("skip");
            let rec = ChangesetRecord {
                id,
                root_tree: ObjectId::hash(scion_object::ObjectKind::Tree, b""),
                parents: parents.to_vec(),
                generation: generation + 1,
                fp_depth,
                fp_jump,
            };
            if self.indexed {
                let changes: Vec<_> = paths
                    .iter()
                    .map(|p| scion_store::PathChange {
                        path: (*p).to_owned(),
                        deleted: false,
                    })
                    .collect();
                self.store
                    .index_paths(REPO, id, generation + 1, &changes)
                    .await
                    .expect("index");
            }
            self.store.put_changeset(REPO, &rec).await.expect("record");
            id
        }
    }

    fn ids(page: &LogPage) -> Vec<ObjectId> {
        page.entries.iter().map(|e| e.record.id).collect()
    }

    /// a ─ b ─ c ─────── m ─ n
    ///      \           /
    ///       d ─ e ────'
    async fn diamond() -> (Builder, [ObjectId; 7]) {
        diamond_with(true).await
    }

    async fn diamond_with(indexed: bool) -> (Builder, [ObjectId; 7]) {
        let mut b = Builder::with_index(indexed).await;
        let a = b.commit(&[], &["root.txt"]).await;
        let bb = b.commit(&[a], &["src/b.rs"]).await;
        let c = b.commit(&[bb], &["src/c.rs"]).await;
        let d = b.commit(&[bb], &["docs/d.md"]).await;
        let e = b.commit(&[d], &["docs/e.md"]).await;
        let m = b.commit(&[c, e], &[]).await;
        let n = b.commit(&[m], &["src/n.rs"]).await;
        (b, [a, bb, c, d, e, m, n])
    }

    #[tokio::test]
    async fn new_commits_between_two_tips() {
        let (b, [a, bb, c, d, e, m, n]) = diamond().await;
        let s = &b.store;
        let ids = |v: (Vec<ChangesetRecord>, bool)| (v.0.into_iter().map(|r| r.id).collect::<Vec<_>>(), v.1);
        assert_eq!(
            ids(new_commits(s, REPO, Some(c), n, 10).await.expect("ok")),
            (vec![n, m, e, d], false)
        );
        assert_eq!(
            ids(new_commits(s, REPO, Some(m), n, 10).await.expect("ok")),
            (vec![n], false)
        );
        assert_eq!(
            ids(new_commits(s, REPO, Some(n), n, 10).await.expect("ok")),
            (vec![], false)
        );
        // 回退（新提交是旧提交的祖先）：没有新提交
        assert_eq!(
            ids(new_commits(s, REPO, Some(n), bb, 10).await.expect("ok")),
            (vec![], false)
        );
        // 分叉：只返回新分支上独有的提交
        let (got, _) = ids(new_commits(s, REPO, Some(c), e, 10).await.expect("ok"));
        assert_eq!(got, [e, d]);
        // 新建的 ref：全部历史；超过上限时截断
        let (all, truncated) = ids(new_commits(s, REPO, None, n, 100).await.expect("ok"));
        assert_eq!((all.len(), truncated), (7, false));
        assert_eq!(all.last(), Some(&a));
        assert_eq!(
            ids(new_commits(s, REPO, None, n, 2).await.expect("ok")),
            (vec![n, m], true)
        );
        let ghost = ObjectId::hash(scion_object::ObjectKind::Changeset, b"ghost");
        assert!(new_commits(s, REPO, Some(ghost), n, 10).await.is_err());
    }

    #[tokio::test]
    async fn is_ancestor_cases() {
        let (b, [a, bb, c, d, e, m, n]) = diamond().await;
        let s = &b.store;
        assert!(is_ancestor(s, REPO, a, n).await.expect("ok"));
        assert!(is_ancestor(s, REPO, e, m).await.expect("ok"), "via second parent");
        assert!(is_ancestor(s, REPO, n, n).await.expect("ok"), "reflexive");
        assert!(!is_ancestor(s, REPO, c, e).await.expect("ok"), "siblings");
        assert!(!is_ancestor(s, REPO, n, a).await.expect("ok"), "reversed");
        assert!(is_ancestor(s, REPO, bb, d).await.expect("ok"));
        let ghost = ObjectId::hash(scion_object::ObjectKind::Changeset, b"ghost");
        assert_eq!(is_ancestor(s, REPO, ghost, n).await, Err(QueryError::NotFound(ghost)));
    }

    #[tokio::test]
    async fn first_parent_chain_queries() {
        let (b, [a, bb, c, d, e, m, n]) = diamond().await;
        let mut g = Graph::new(&b.store, REPO);
        assert_eq!(fp_ancestor_at(&mut g, n, 1).await.expect("ok"), Some(a));
        assert_eq!(fp_ancestor_at(&mut g, n, 4).await.expect("ok"), Some(m));
        assert_eq!(fp_ancestor_at(&mut g, n, 5).await.expect("ok"), Some(n));
        assert_eq!(fp_ancestor_at(&mut g, n, 6).await.expect("ok"), None, "deeper than n");
        assert_eq!(fp_ancestor_at(&mut g, n, 0).await.expect("ok"), None);
        assert_eq!(on_first_parent_chain(&mut g, n, c).await.expect("ok"), Some(true));
        assert_eq!(on_first_parent_chain(&mut g, n, bb).await.expect("ok"), Some(true));
        assert_eq!(
            on_first_parent_chain(&mut g, n, e).await.expect("ok"),
            Some(false),
            "second parent side"
        );
        assert_eq!(on_first_parent_chain(&mut g, e, d).await.expect("ok"), Some(true));
        // 深度未知的旧数据：无法判断
        let legacy = ObjectId::hash(scion_object::ObjectKind::Changeset, b"legacy");
        let rec = ChangesetRecord {
            id: legacy,
            root_tree: legacy,
            parents: vec![],
            generation: 1,
            fp_depth: 0,
            fp_jump: None,
        };
        b.store.put_changeset(REPO, &rec).await.expect("put");
        assert_eq!(on_first_parent_chain(&mut g, n, legacy).await.expect("ok"), None);
        assert_eq!(fp_ancestor_at(&mut g, legacy, 1).await.expect("ok"), None);
    }

    /// 长链上的跳表：任意深度的祖先都能找到，结果与逐个往回走一致。
    #[tokio::test]
    async fn fp_ancestor_at_matches_linear_walk_on_long_chain() {
        let mut b = Builder::new().await;
        let mut chain = vec![b.commit(&[], &["f"]).await];
        for _ in 0..200 {
            let tip = *chain.last().expect("tip");
            chain.push(b.commit(&[tip], &["f"]).await);
        }
        let tip = *chain.last().expect("tip");
        let mut g = Graph::new(&b.store, REPO);
        for (i, id) in chain.iter().enumerate() {
            assert_eq!(
                fp_ancestor_at(&mut g, tip, i as u64 + 1).await.expect("ok"),
                Some(*id),
                "depth {}",
                i + 1
            );
        }
        assert!(is_ancestor(&b.store, REPO, chain[0], tip).await.expect("ok"));
    }

    #[tokio::test]
    async fn merge_bases_cases() {
        let (b, [a, bb, c, _d, e, m, n]) = diamond().await;
        let s = &b.store;
        assert_eq!(merge_bases(s, REPO, c, e).await.expect("ok"), vec![bb]);
        assert_eq!(
            merge_bases(s, REPO, n, e).await.expect("ok"),
            vec![e],
            "one is ancestor of the other"
        );
        assert_eq!(merge_bases(s, REPO, m, m).await.expect("ok"), vec![m]);
        assert_eq!(merge_bases(s, REPO, a, n).await.expect("ok"), vec![a]);
        let ghost = ObjectId::hash(scion_object::ObjectKind::Changeset, b"ghost");
        assert_eq!(merge_bases(s, REPO, ghost, n).await, Err(QueryError::NotFound(ghost)));
        assert_eq!(
            merge_bases(s, REPO, ghost, ghost).await,
            Err(QueryError::NotFound(ghost))
        );
    }

    #[tokio::test]
    async fn merge_bases_criss_cross_has_two_bases() {
        // x ─ p1 ─ q1          两个分支互相合并后再分叉：最佳公共祖先有两个
        //  \    ╳
        //   p2 ─ q2
        let mut b = Builder::new().await;
        let x = b.commit(&[], &["x"]).await;
        let p1 = b.commit(&[x], &["p1"]).await;
        let p2 = b.commit(&[x], &["p2"]).await;
        let q1 = b.commit(&[p1, p2], &["q1"]).await;
        let q2 = b.commit(&[p2, p1], &["q2"]).await;
        let mut bases = merge_bases(&b.store, REPO, q1, q2).await.expect("ok");
        bases.sort();
        let mut want = vec![p1, p2];
        want.sort();
        assert_eq!(bases, want);
        // 没有公共祖先
        let lonely = b.commit(&[], &["other"]).await;
        assert!(merge_bases(&b.store, REPO, lonely, q1).await.expect("ok").is_empty());
    }

    #[tokio::test]
    async fn log_orders_by_generation_and_covers_merges() {
        let (b, [a, bb, c, d, e, m, n]) = diamond().await;
        let page = log(&b.store, &b.store, REPO, &[n], None, 100, 1000).await.expect("log");
        let got = ids(&page);
        assert_eq!(got.len(), 7);
        assert_eq!(&got[..2], &[n, m]);
        assert_eq!(got[6], a);
        assert!(got.contains(&c) && got.contains(&d) && got.contains(&e) && got.contains(&bb));
        assert_eq!(page.next, None);
        assert_eq!(page.entries[0].changeset.message, "c7");
    }

    #[tokio::test]
    async fn log_paginates_without_duplicates() {
        let (b, all) = diamond().await;
        let mut start = vec![all[6]];
        let mut seen = Vec::new();
        loop {
            let page = log(&b.store, &b.store, REPO, &start, None, 2, 1000).await.expect("log");
            assert!(page.entries.len() <= 2);
            seen.extend(ids(&page));
            match page.next {
                Some(n) => start = n,
                None => break,
            }
        }
        let unique: HashSet<_> = seen.iter().collect();
        assert_eq!(seen.len(), 7);
        assert_eq!(unique.len(), 7, "no duplicates across pages");
    }

    #[tokio::test]
    async fn log_filters_by_path() {
        // 有索引与无索引（逐个解码）结果一致
        for indexed in [true, false] {
            let (b, [a, bb, c, _d, _e, _m, n]) = diamond_with(indexed).await;
            let page = log(&b.store, &b.store, REPO, &[n], Some("src"), 100, 1000)
                .await
                .expect("log");
            assert_eq!(ids(&page), vec![n, c, bb], "indexed={indexed}");
            let page = log(&b.store, &b.store, REPO, &[n], Some("root.txt"), 100, 1000)
                .await
                .expect("log");
            assert_eq!(ids(&page), vec![a], "indexed={indexed}");

            // Real-tree diamond where merge m carries docs/ from side branch e:
            // TREESAME merge simplification skips m and follows e -> d.
            let mut r = blame::tests::Repo::with_index(indexed).await;
            let ra = r.commit(&[], &[("root.txt", Some("r"))]).await;
            let rbb = r.commit(&[ra], &[("src/b.rs", Some("b"))]).await;
            let rc = r.commit(&[rbb], &[("src/c.rs", Some("c"))]).await;
            let rd = r.commit(&[rbb], &[("docs/d.md", Some("d"))]).await;
            let re = r.commit(&[rd], &[("docs/e.md", Some("e"))]).await;
            let rm = r
                .commit(&[rc, re], &[("docs/d.md", Some("d")), ("docs/e.md", Some("e"))])
                .await;
            let rn = r.commit(&[rm], &[("src/n.rs", Some("n"))]).await;
            let page = log(&r.store, &r.store, REPO, &[rn], Some("docs"), 1, 1000)
                .await
                .expect("log");
            assert_eq!(ids(&page), vec![re], "page size respected, indexed={indexed}");
            let next = page.next.expect("more docs commits");
            let page2 = log(&r.store, &r.store, REPO, &next, Some("docs"), 10, 1000)
                .await
                .expect("log page 2");
            assert_eq!(ids(&page2), vec![rd], "indexed={indexed}");
            assert_eq!(page2.next, None);
        }
        let (b, [_a, _bb, c, _d, _e, _m, n]) = diamond().await;
        let page = log(&b.store, &b.store, REPO, &[n], Some("src/c.rs/deeper"), 100, 1000)
            .await
            .expect("log");
        assert_eq!(ids(&page), vec![c], "a file that is a parent of the path counts");
        let page = log(&b.store, &b.store, REPO, &[n], Some(""), 1, 1000)
            .await
            .expect("empty path = no filter");
        assert_eq!(ids(&page), vec![n]);
    }

    /// 候选被截断时，下一页会重新读取索引，不遗漏也不重复。
    #[tokio::test]
    async fn log_index_candidates_truncated_across_pages() {
        let (b, [_a, bb, c, _d, _e, _m, n]) = diamond().await;
        let mut start = vec![n];
        let mut seen = Vec::new();
        for _ in 0..20 {
            let page = log_with(&b.store, &b.store, REPO, &start, Some("src"), false, 100, 1000, 1)
                .await
                .expect("log");
            seen.extend(ids(&page));
            match page.next {
                Some(next) => start = next,
                None => break,
            }
        }
        assert_eq!(seen, vec![n, c, bb]);
    }

    #[tokio::test]
    async fn log_scan_budget_returns_partial_page() {
        // Unindexed linear scan stops after max_scan commits and resumes via page_token.
        let (b, [_a, _bb, _c, _d, _e, _m, n]) = diamond_with(false).await;
        let page = log(&b.store, &b.store, REPO, &[n], Some("root.txt"), 100, 3)
            .await
            .expect("log");
        assert!(page.entries.is_empty(), "root.txt changed only in the oldest commit");
        let next = page.next.expect("can continue");
        let page = log(&b.store, &b.store, REPO, &next, Some("root.txt"), 100, 1000)
            .await
            .expect("log");
        assert_eq!(page.entries.len(), 1);

        // Indexed log also honors max_scan when probing off-branch candidates and still makes progress.
        let mut b = Builder::new().await;
        let base = b.commit(&[], &["target/file.rs"]).await;
        let mut main = base;
        for _ in 0..15 {
            main = b.commit(&[main], &["other/file.rs"]).await;
        }
        let mut side = base;
        for _ in 0..10 {
            side = b.commit(&[side], &["target/file.rs"]).await;
        }
        let _ = side;
        let mut start = vec![main];
        let mut got = Vec::new();
        let mut pages = 0;
        loop {
            let page = log(&b.store, &b.store, REPO, &start, Some("target"), 10, 3)
                .await
                .expect("log");
            pages += 1;
            got.extend(ids(&page));
            match page.next {
                Some(next) => start = next,
                None => break,
            }
            assert!(pages < 20, "must make strict forward progress");
        }
        assert_eq!(got, vec![base]);
        assert!(pages >= 2, "budgeted off-branch probes split across pages");
    }

    /// Counting BlobStore wrapper to verify indexed path logs never fall back to scanning blobs.
    struct CountingBlobs {
        inner: std::sync::Arc<MemStore>,
        reads: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl BlobStore for CountingBlobs {
        async fn put(&self, id: ObjectId, data: Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &ObjectId) -> scion_store::Result<Option<Bytes>> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.get(id).await
        }
        async fn get_many(&self, ids: &[ObjectId]) -> scion_store::Result<Vec<Option<Bytes>>> {
            self.reads.fetch_add(ids.len(), std::sync::atomic::Ordering::Relaxed);
            self.inner.get_many(ids).await
        }
        async fn exists(&self, id: &ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    /// Stitched monorepo shape: repo A has 180 commits on first-parent, repo B (5 commits) is
    /// merged as a side parent, followed by 30 more commits on repo A.
    /// `log -- repo_b` must prune all 210 unrelated commits of repo A and terminate early.
    #[tokio::test]
    async fn log_dir_prunes_treesame_merges_and_skips_unrelated_history() {
        let mut r = blame::tests::Repo::new().await;
        let mut a = r.commit(&[], &[("repo_a/f.txt", Some("0"))]).await;
        for i in 1..180 {
            a = r.commit(&[a], &[("repo_a/f.txt", Some(&format!("{i}")))]).await;
        }
        let mut b_commits = Vec::new();
        let mut b = r.commit(&[], &[("repo_b/sub/x.go", Some("b0"))]).await;
        b_commits.push(b);
        for i in 1..5 {
            b = r.commit(&[b], &[("repo_b/sub/x.go", Some(&format!("b{i}")))]).await;
            b_commits.push(b);
        }
        // Stitch merge: parents = [a, b], delta relative to a brings in repo_b/sub/x.go
        let mut tip = r.commit(&[a, b], &[("repo_b/sub/x.go", Some("b4"))]).await;
        for i in 180..210 {
            tip = r.commit(&[tip], &[("repo_a/f.txt", Some(&format!("{i}")))]).await;
        }

        let store = std::sync::Arc::new(r.store);
        let blobs = CountingBlobs {
            inner: std::sync::Arc::clone(&store),
            reads: std::sync::atomic::AtomicUsize::new(0),
        };
        let page = log(store.as_ref(), &blobs, REPO, &[tip], Some("repo_b/sub"), 20, 10_000)
            .await
            .expect("log");
        let want: Vec<ObjectId> = b_commits.into_iter().rev().collect();
        assert_eq!(ids(&page), want);
        assert_eq!(page.next, None, "early termination after all 5 commits");
        // Only the 5 matched changesets + a handful of tree lookups for the stitch merge
        let reads = blobs.reads.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            reads < 25,
            "expected < 25 blob reads (5 changesets + stitch merge trees), got {reads}"
        );
    }

    /// Low-commit directory and nonexistent path on an indexed repo must terminate immediately
    /// without falling back to decoding unrelated changeset blobs.
    #[tokio::test]
    async fn log_low_commit_dir_and_missing_path_terminate_early_without_blob_scan() {
        let mut b = Builder::new().await;
        let mut tip = b.commit(&[], &["app/main.rs"]).await;
        let mut rare = Vec::new();
        for i in 1..200 {
            if i == 50 || i == 150 {
                tip = b.commit(&[tip], &["rare/sub/file.rs"]).await;
                rare.push(tip);
            } else {
                tip = b.commit(&[tip], &["app/main.rs"]).await;
            }
        }
        let store = std::sync::Arc::new(b.store);
        let blobs = CountingBlobs {
            inner: std::sync::Arc::clone(&store),
            reads: std::sync::atomic::AtomicUsize::new(0),
        };
        let page = log(store.as_ref(), &blobs, REPO, &[tip], Some("rare/sub"), 20, 10_000)
            .await
            .expect("rare dir");
        rare.reverse();
        assert_eq!(ids(&page), rare);
        assert_eq!(page.next, None);
        assert_eq!(
            blobs.reads.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "only the 2 matching changeset blobs are read"
        );

        let blobs = CountingBlobs {
            inner: std::sync::Arc::clone(&store),
            reads: std::sync::atomic::AtomicUsize::new(0),
        };
        let miss = log(store.as_ref(), &blobs, REPO, &[tip], Some("does/not/exist"), 20, 10_000)
            .await
            .expect("missing");
        assert!(miss.entries.is_empty());
        assert_eq!(miss.next, None);
        assert_eq!(
            blobs.reads.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "nonexistent path on an indexed repo reads zero blobs"
        );
    }

    /// Unmerged branches with many higher-generation commits touching `dir/` must not hide or
    /// duplicate commits on `main`, even across small pages and small candidate batches.
    #[tokio::test]
    async fn log_dir_skips_unmerged_branch_candidates_and_paginates_cleanly() {
        let mut b = Builder::new().await;
        let mut main = b.commit(&[], &["dir/f.rs"]).await;
        let mut expected = vec![main];
        for i in 1..=80 {
            if i % 4 == 0 {
                main = b.commit(&[main], &["dir/f.rs"]).await;
                expected.push(main);
            } else {
                main = b.commit(&[main], &["other/x.rs"]).await;
            }
        }
        // Unmerged side branch with 120 commits touching dir/ at higher generations
        let mut side = main;
        for _ in 0..120 {
            side = b.commit(&[side], &["dir/side.rs"]).await;
        }
        let _ = side;
        expected.reverse();

        let mut start = vec![main];
        let mut got = Vec::new();
        for _ in 0..20 {
            let page = log_with(&b.store, &b.store, REPO, &start, Some("dir"), false, 7, 1000, 8)
                .await
                .expect("log");
            assert!(page.entries.len() <= 7);
            got.extend(ids(&page));
            match page.next {
                Some(next) => start = next,
                None => break,
            }
        }
        assert_eq!(got, expected);
    }

    /// A merge that combines changes to a directory from both sides is kept and both parents
    /// are traversed.
    #[tokio::test]
    async fn log_dir_keeps_nontrivial_merge_and_both_sides() {
        let mut r = blame::tests::Repo::new().await;
        let base = r
            .commit(&[], &[("dir/a.txt", Some("0")), ("dir/b.txt", Some("0"))])
            .await;
        let left = r.commit(&[base], &[("dir/a.txt", Some("1"))]).await;
        let right = r.commit(&[base], &[("dir/b.txt", Some("1"))]).await;
        let merge = r.commit(&[left, right], &[("dir/b.txt", Some("1"))]).await;
        let page = log(&r.store, &r.store, REPO, &[merge], Some("dir"), 10, 1000)
            .await
            .expect("log");
        let got = ids(&page);
        assert_eq!(got.len(), 4);
        assert_eq!(got[0], merge);
        assert!(got[1..3].contains(&left) && got[1..3].contains(&right));
        assert_eq!(got[3], base);
        assert_eq!(page.next, None);
    }

    #[tokio::test]
    async fn fp_ancestor_at_or_below_gen_matches_linear_walk() {
        let mut b = Builder::new().await;
        let mut chain = vec![b.commit(&[], &["f"]).await];
        for i in 0..100 {
            let tip = *chain.last().expect("tip");
            if i % 10 == 5 {
                // Side branch with higher generation creates a generation jump on first-parent chain
                let mut side = tip;
                for _ in 0..5 {
                    side = b.commit(&[side], &["side"]).await;
                }
                chain.push(b.commit(&[tip, side], &["f"]).await);
            } else {
                chain.push(b.commit(&[tip], &["f"]).await);
            }
        }
        let tip = *chain.last().expect("tip");
        let mut g = Graph::new(&b.store, REPO);
        let mut gens = Vec::new();
        for &id in &chain {
            gens.push((g.get(id).await.expect("rec").generation, id));
        }
        let max_g = gens.last().expect("last").0;
        for target in 0..=(max_g + 2) {
            let want = gens
                .iter()
                .rev()
                .find(|&&(gen_val, _)| gen_val <= target)
                .map(|&(_, id)| id);
            let got = fp_ancestor_at_or_below_gen(&mut g, tip, target)
                .await
                .expect("ok")
                .map(|r| r.id);
            assert_eq!(got, want, "target_gen={target}");
        }
    }

    #[tokio::test]
    async fn log_errors() {
        let mut b = Builder::new().await;
        let ghost = ObjectId::hash(scion_object::ObjectKind::Changeset, b"ghost");
        assert_eq!(
            log(&b.store, &b.store, REPO, &[ghost], None, 10, 10).await,
            Err(QueryError::NotFound(ghost))
        );
        // 记录存在但提交对象缺失
        let rec = ChangesetRecord {
            id: ghost,
            root_tree: ghost,
            parents: vec![],
            generation: 1,
            fp_depth: 0,
            fp_jump: None,
        };
        b.store.put_changeset(REPO, &rec).await.expect("record");
        assert!(matches!(
            log(&b.store, &b.store, REPO, &[ghost], None, 10, 10).await,
            Err(QueryError::Corrupt(..))
        ));
        // 提交对象无法解码
        let junk = Bytes::from_static(b"not a changeset");
        let bad = ObjectId::hash(scion_object::ObjectKind::Changeset, &junk);
        b.store.put(bad, junk).await.expect("put");
        b.store
            .put_changeset(REPO, &ChangesetRecord { id: bad, ..rec })
            .await
            .expect("record");
        assert!(matches!(
            log(&b.store, &b.store, REPO, &[bad], None, 10, 10).await,
            Err(QueryError::Corrupt(..))
        ));
        // 仓库不存在
        let _ = b.commit(&[], &["a"]).await;
        assert!(matches!(
            log(&b.store, &b.store, "nope", &[bad], None, 10, 10).await,
            Err(QueryError::Store(_))
        ));
    }

    #[test]
    fn touches_rules() {
        let sig = Signature {
            name: "a".into(),
            email: "a@x".into(),
            time_ms: 0,
            tz_offset_minutes: 0,
        };
        let cs = Changeset::new(
            vec![],
            sig.clone(),
            sig,
            "m",
            [0; 16],
            vec![FileChange::delete("src/lib.rs")],
            BTreeMap::new(),
        )
        .expect("valid");
        assert!(touches(&cs, "src/lib.rs"));
        assert!(touches(&cs, "src"));
        assert!(!touches(&cs, "sr"), "prefix must end at a path boundary");
        assert!(!touches(&cs, "src/lib"));
        assert!(touches(&cs, "src/lib.rs/x"));
    }

    #[test]
    fn error_display() {
        assert!(QueryError::PathNotFound("p".into()).to_string().contains("not found"));
        assert!(QueryError::NotAFile("d".into()).to_string().contains("directory"));
        let id = ObjectId::hash(scion_object::ObjectKind::Changeset, b"x");
        assert!(QueryError::NotFound(id).to_string().contains("not found"));
        assert!(QueryError::Corrupt(id, "bad".into()).to_string().contains("corrupt"));
    }
}
