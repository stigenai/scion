//! 创建提交（服务端设计文档 §6.1）。
//!
//! 分成三步：校验（只对客户端提交）、构建（建树、编码、算出记录，不写存储）、写入（批量）。
//! 合入批处理先在内存中构建整批 rebase 结果，最后一次写入，见 [`crate::Coordinator`]。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use scion_object::{Changeset, FileOp, ObjectId, ObjectKind, Tree};
use scion_store::{
    BlobStore, BlobWrite, ChangesetRecord, CommitBatch, IndexedObject, MetaStore, PathChange, fp_skip_step,
};
use scion_tree::{BuildResult, BuiltTree, apply_delta_detailed};

use crate::pending::Pending;
use crate::{LandError, Result};

/// Pre-loaded state carried across windows of a bulk push.
#[derive(Default, Clone)]
pub struct BulkContext<'a> {
    /// Blobs already written to the global [`BlobStore`] by this push that still need to be
    /// indexed in the repository's `objects_index` once this window's commits are authorized.
    pub pre_stored: &'a [IndexedObject],
    /// Encoded Scion trees from earlier windows (read-only).
    pub known_trees: Arc<HashMap<ObjectId, Bytes>>,
    /// Decoded Scion trees built in earlier windows (already verified).
    pub known_decoded: Arc<HashMap<ObjectId, Arc<Tree>>>,
    /// Commit records from earlier windows so parent and `fp_jump` lookups avoid metadata reads.
    pub known_records: Arc<HashMap<ObjectId, ChangesetRecord>>,
}

/// 构建好、尚未写入的提交。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Built {
    pub record: ChangesetRecord,
    pub changeset: Changeset,
    /// 需要写入的对象：新目录树、提交对象，以及（rebase 时）合并产生的文件内容。
    pub objects: Vec<(ObjectId, Bytes)>,
    /// Decoded forms of the new directory trees in `objects`, avoiding redundant re-decoding.
    pub decoded_trees: Vec<(ObjectId, Arc<Tree>)>,
    /// Previous directory version for each new tree in `objects`, for newest-first pack deltas.
    tree_bases: Vec<(ObjectId, Option<ObjectId>)>,
    /// PathHistory 索引条目。
    pub paths: Vec<PathChange>,
}

/// 校验并创建提交：父提交必须已存在，引用的文件必须已上传，delta 必须能应用到第一个父提交上。
pub struct ChangesetWriter {
    meta: Arc<dyn MetaStore>,
    blobs: Arc<dyn BlobStore>,
}

impl ChangesetWriter {
    pub fn new(meta: Arc<dyn MetaStore>, blobs: Arc<dyn BlobStore>) -> Self {
        Self { meta, blobs }
    }

    pub fn meta(&self) -> &Arc<dyn MetaStore> {
        &self.meta
    }

    pub fn blobs(&self) -> &Arc<dyn BlobStore> {
        &self.blobs
    }

    /// 创建客户端提交的 changeset。
    pub async fn create(&self, repo: &str, cs: &Changeset) -> Result<ChangesetRecord> {
        let mut built = self.create_many(repo, &[], std::slice::from_ref(cs)).await?;
        Ok(built.remove(0).record)
    }

    /// Creates the changesets `css` (parents first) and writes them in one batch with the
    /// `files` they bring. A parent can be an earlier changeset of the batch. The store calls
    /// do not depend on the batch size, except one record read for each parent that is not in
    /// the batch. The result has one [`Built`] for each changeset, with the trees it made.
    pub async fn create_many(&self, repo: &str, files: &[(ObjectId, Bytes)], css: &[Changeset]) -> Result<Vec<Built>> {
        self.create_many_with_trees(repo, files, css, Arc::new(HashMap::new()))
            .await
    }

    /// Like [`ChangesetWriter::create_many`], with pre-loaded trees (e.g. from earlier windows
    /// of the same push) checked before reading from the blob store.
    pub async fn create_many_with_trees(
        &self,
        repo: &str,
        files: &[(ObjectId, Bytes)],
        css: &[Changeset],
        known_trees: Arc<HashMap<ObjectId, Bytes>>,
    ) -> Result<Vec<Built>> {
        self.create_many_bulk(
            repo,
            files,
            css,
            BulkContext {
                known_trees,
                ..Default::default()
            },
        )
        .await
    }

    /// Writes verified blobs to the global content-addressed [`BlobStore`] with delta-base hints,
    /// without indexing them into any repository yet. Callers index only authorized objects through
    /// [`ChangesetWriter::create_many_bulk`].
    pub async fn store_blobs_unindexed(&self, blobs: &[BlobWrite]) -> Result<()> {
        Ok(self.blobs.put_many_with_bases(blobs).await?)
    }

    /// Bulk-push variant of [`ChangesetWriter::create_many`]: reuses pre-stored blob sizes,
    /// decoded trees, and commit records from earlier windows, and delta-encodes new directory
    /// trees newest-first within the batch.
    pub async fn create_many_bulk(
        &self,
        repo: &str,
        files: &[(ObjectId, Bytes)],
        css: &[Changeset],
        ctx: BulkContext<'_>,
    ) -> Result<Vec<Built>> {
        if !self.meta.repo_exists(repo).await? {
            return Err(LandError::RepoNotFound(repo.to_owned()));
        }
        self.check_blobs(repo, files, ctx.pre_stored, css).await?;
        let meta = self.meta.as_ref();
        let mut pending = Pending::with_known_state(
            self.blobs.clone(),
            ctx.known_trees,
            ctx.known_decoded,
            ctx.known_records,
        );
        let mut built = Vec::with_capacity(css.len());
        for cs in css {
            let mut base = None;
            let mut missing_parents = Vec::new();
            for (i, p) in cs.parents.iter().enumerate() {
                match pending.find_record(meta, repo, *p).await? {
                    Some(rec) if i == 0 => base = Some(rec.root_tree),
                    Some(_) => {}
                    None => missing_parents.push(*p),
                }
            }
            if !missing_parents.is_empty() {
                return Err(LandError::ObjectsNotUploaded(missing_parents));
            }
            let (root, new_trees) = apply_delta_detailed(&pending, base, &cs.delta).await?;
            // Later changesets of the batch build on these trees before they are written.
            for t in &new_trees {
                pending.add_tree(t.id, t.bytes.clone(), Arc::clone(&t.tree));
            }
            let b = self
                .build_detailed(repo, &pending, cs, root, new_trees, Vec::new())
                .await?;
            pending.add_record(b.record.clone());
            built.push(b);
        }
        self.write_bulk(repo, files, ctx.pre_stored, &built).await?;
        Ok(built)
    }

    /// 引用的文件必须已上传，声明的大小必须与实际一致（目录树里的 size 来自客户端声明）。
    /// A file in `files` or `pre_stored` is not indexed yet, so its size comes from memory.
    async fn check_blobs(
        &self,
        repo: &str,
        files: &[(ObjectId, Bytes)],
        pre_stored: &[IndexedObject],
        css: &[Changeset],
    ) -> Result<()> {
        let puts: Vec<(&str, ObjectId, u64)> = css
            .iter()
            .flat_map(|cs| &cs.delta)
            .filter_map(|c| match &c.op {
                FileOp::Put { id, size, .. } => Some((c.path.as_str(), *id, *size)),
                FileOp::Delete => None,
            })
            .collect();
        let mut sizes: HashMap<ObjectId, u64> = files
            .iter()
            .map(|(id, b)| (*id, b.len() as u64))
            .chain(pre_stored.iter().map(|o| (o.id, o.size)))
            .collect();
        let mut seen = HashSet::new();
        let stored: Vec<ObjectId> = puts
            .iter()
            .map(|(_, id, _)| *id)
            .filter(|id| !sizes.contains_key(id) && seen.insert(*id))
            .collect();
        if !stored.is_empty() {
            let found = self.meta.object_sizes(repo, &stored).await?;
            let missing: Vec<ObjectId> = stored.iter().filter(|id| !found.contains_key(id)).copied().collect();
            if !missing.is_empty() {
                return Err(LandError::ObjectsNotUploaded(missing));
            }
            sizes.extend(found);
        }
        for (path, id, declared) in &puts {
            let actual = sizes[id];
            if actual != *declared {
                return Err(LandError::InvalidChangeset {
                    path: (*path).to_owned(),
                    message: format!("{path:?} declares {declared} bytes but {id} is {actual} bytes"),
                });
            }
        }
        Ok(())
    }

    /// 构建提交但不写入：编码、算代数与跳表、整理索引条目。父提交可以是批内尚未写入的提交。
    /// `tree` 是 delta 应用到第一个父提交上的结果，`extra` 是额外需要写入的对象（合并产生的内容）。
    pub(crate) async fn build(
        &self,
        repo: &str,
        pending: &Pending,
        cs: &Changeset,
        tree: BuildResult,
        extra: Vec<(ObjectId, Bytes)>,
    ) -> Result<Built> {
        let new_trees = tree
            .new_trees
            .into_iter()
            .map(|(id, bytes)| BuiltTree {
                id,
                tree: Arc::new(Tree::decode(&bytes).unwrap_or_default()),
                bytes,
                base: None,
            })
            .collect();
        self.build_detailed(repo, pending, cs, tree.root, new_trees, extra)
            .await
    }

    async fn build_detailed(
        &self,
        repo: &str,
        pending: &Pending,
        cs: &Changeset,
        root: ObjectId,
        new_trees: Vec<BuiltTree>,
        extra: Vec<(ObjectId, Bytes)>,
    ) -> Result<Built> {
        let meta = self.meta.as_ref();
        let mut generation = 0u64;
        let mut first = None;
        for (i, p) in cs.parents.iter().enumerate() {
            let rec = pending.record(meta, repo, *p).await?;
            generation = generation.max(rec.generation);
            if i == 0 {
                first = Some(rec);
            }
        }
        let (fp_depth, fp_jump) = match first {
            None => (1, None),
            Some(p) if p.fp_depth == 0 => (0, None),
            Some(p) => {
                let j = pending.record(meta, repo, p.jump()).await?;
                let jj = pending.record(meta, repo, j.jump()).await?;
                fp_skip_step(&p, &j, &jj)
            }
        };
        let cs_bytes = Bytes::from(cs.encode());
        let cs_id = ObjectId::hash(ObjectKind::Changeset, &cs_bytes);
        let mut objects = extra;
        let mut decoded_trees = Vec::with_capacity(new_trees.len());
        let mut tree_bases = Vec::with_capacity(new_trees.len());
        for t in new_trees {
            objects.push((t.id, t.bytes));
            decoded_trees.push((t.id, t.tree));
            tree_bases.push((t.id, t.base));
        }
        objects.push((cs_id, cs_bytes));
        Ok(Built {
            record: ChangesetRecord {
                id: cs_id,
                root_tree: root,
                parents: cs.parents.clone(),
                generation: generation.saturating_add(1),
                fp_depth,
                fp_jump,
            },
            changeset: cs.clone(),
            objects,
            decoded_trees,
            tree_bases,
            paths: cs
                .delta
                .iter()
                .map(|c| PathChange {
                    path: c.path.clone(),
                    deleted: matches!(c.op, FileOp::Delete),
                })
                .collect(),
        })
    }

    /// 批量写入构建好的提交（按顺序，父提交在前）。写入顺序保证不变式：对象字节 → 对象索引 →
    /// 路径索引 → 提交记录 → git sha 映射；记录存在即表示它引用的一切都已就绪。
    pub async fn persist(&self, repo: &str, built: &[Built]) -> Result<()> {
        if built.is_empty() {
            return Ok(());
        }
        self.write_bulk(repo, &[], &[], built).await
    }

    /// [`ChangesetWriter::persist`] with extra `files`, `pre_stored` object sizes, and newest-first
    /// tree delta hints for the blob store.
    async fn write_bulk(
        &self,
        repo: &str,
        files: &[(ObjectId, Bytes)],
        pre_stored: &[IndexedObject],
        built: &[Built],
    ) -> Result<()> {
        // Pair each older tree version with the newer tree that replaced it inside this window so
        // newest trees stay whole and older ones delta against them.
        let mut newer_of: HashMap<ObjectId, ObjectId> = HashMap::new();
        for b in built.iter().rev() {
            for (id, base) in b.tree_bases.iter().rev() {
                if let Some(old) = *base
                    && old != *id
                {
                    newer_of.entry(old).or_insert(*id);
                }
            }
        }
        let total_objs: usize = files.len() + built.iter().map(|b| b.objects.len()).sum::<usize>();
        let mut writes: Vec<BlobWrite> = Vec::with_capacity(total_objs);
        let mut emitted: HashSet<ObjectId> = HashSet::with_capacity(total_objs);
        // Emit new trees newest-first so bases precede deltas in the same pack.
        for b in built.iter().rev() {
            for (id, data) in b.objects.iter().rev() {
                if id.kind() == ObjectKind::Tree && emitted.insert(*id) {
                    let base = newer_of.get(id).copied().filter(|base_id| emitted.contains(base_id));
                    writes.push(BlobWrite {
                        id: *id,
                        data: data.clone(),
                        base,
                    });
                }
            }
        }
        // Emit files and non-tree objects (changesets, rebase blobs).
        for (id, data) in files.iter().chain(built.iter().flat_map(|b| b.objects.iter())) {
            if id.kind() != ObjectKind::Tree && emitted.insert(*id) {
                writes.push(BlobWrite {
                    id: *id,
                    data: data.clone(),
                    base: None,
                });
            }
        }
        // Object bytes first, then all the metadata in one batch (one transaction on Postgres).
        self.blobs.put_many_with_bases(&writes).await?;
        let mut index: Vec<IndexedObject> = Vec::with_capacity(pre_stored.len() + writes.len());
        index.extend_from_slice(pre_stored);
        index.extend(writes.iter().map(|w| IndexedObject {
            id: w.id,
            size: w.data.len() as u64,
        }));
        let paths: Vec<(ObjectId, u64, Vec<PathChange>)> = built
            .iter()
            .map(|b| (b.record.id, b.record.generation, b.paths.clone()))
            .collect();
        let records: Vec<ChangesetRecord> = built.iter().map(|b| b.record.clone()).collect();
        // The git sha map is part of the batch and comes last: a push treats a mapped commit as stored,
        // so the record must exist first. A batch that fails writes none of it.
        let shas: Vec<(Vec<u8>, Vec<u8>)> = built
            .iter()
            .filter_map(|b| {
                Some((
                    scion_query::git_sha_of(&b.changeset)?.to_vec(),
                    b.record.id.to_bytes().to_vec(),
                ))
            })
            .collect();
        let derived = [(scion_query::GITSHA_KIND, scion_query::GITSHA_VERSION, shas)];
        let batch = CommitBatch {
            objects: &index,
            paths: &paths,
            records: &records,
            derived: &derived,
        };
        Ok(self.meta.put_commit_batch(repo, &batch).await?)
    }

    /// 写入对象字节并登记到仓库索引。顺序：先字节、后索引（索引里有的对象一定可读）。
    /// The objects are written as one unit, so a store with packs keeps them in one pack.
    pub async fn store(&self, repo: &str, objects: &[(ObjectId, Bytes)]) -> Result<()> {
        self.blobs.put_many(objects).await?;
        Ok(self.meta.index_objects(repo, &indexed(objects)).await?)
    }
}

fn indexed(objects: &[(ObjectId, Bytes)]) -> Vec<IndexedObject> {
    objects
        .iter()
        .map(|(id, b)| IndexedObject {
            id: *id,
            size: b.len() as u64,
        })
        .collect()
}
