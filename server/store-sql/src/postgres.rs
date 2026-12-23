//! Standard / Distributed 档：PostgreSQL，YugabyteDB（YSQL）走同一实现。

use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use scion_object::ObjectId;
use scion_store::{
    ChangesetRecord, CommitBatch, DerivedWrite, Error, IdempotencyRecord, IndexedObject, LandedChange, Lease,
    MetaStore, OrgMember, OrgRecord, PackLocation, PackedObject, PathChange, PathCommitHistory, PathHistoryEntry,
    Redaction, RedactionFilter, RefEvent, RefExpect, RefLogEntry, RefState, RepoFilter, RepoInfo, RepoPatch, Result,
    TagAnnotation, TokenRecord, ancestor_dirs, prefix_upper_bound, validate_repo_name,
};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

use crate::common::{
    CHANGESET_COLUMNS, FORK_TABLES, LOCATION_SELECT_ANY, LocationRow, REDACTION_COLUMNS, REF_EVENT_COLUMNS,
    REPO_COLUMNS, REPO_TABLES, RedactionRow, RefEventRow, RepoRow, backend, id_from_db, ids_to_db, is_unique_violation,
    list_limit, location_from_db, now_ms, pack_range_to_db, purge_limit, record_from_row, redaction_from_row,
    ref_event_from_row, repo_from_row, size_to_db, subtract_present, version_from_db, version_to_db,
};

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations/postgres");

/// Largest pack location table [`MetaStore::compact_after_repack`] rewrites in place: the rewrite
/// locks the table, for about a second at this size.
const COMPACT_IN_PLACE_MAX: i64 = 256 << 20;

pub struct PgMetaStore {
    pool: PgPool,
}

impl PgMetaStore {
    /// Rewrites `table` in place (VACUUM FULL), unless its lock is not granted within 200 ms:
    /// waiting for it would hold up every read behind it. Whether it was rewritten.
    async fn vacuum_full(&self, conn: &mut sqlx::PgConnection, table: &str) -> Result<bool> {
        sqlx::query("SET lock_timeout = '200ms'")
            .execute(&mut *conn)
            .await
            .map_err(|e| backend("set lock timeout", e))?;
        let full = sqlx::query(sqlx::AssertSqlSafe(format!("VACUUM (FULL, ANALYZE) {table}")))
            .execute(&mut *conn)
            .await;
        sqlx::query("RESET lock_timeout")
            .execute(&mut *conn)
            .await
            .map_err(|e| backend("reset lock timeout", e))?;
        match full {
            Ok(_) => Ok(true),
            Err(e) => {
                tracing::warn!(error = %e, table, "not rewritten; its free space is reused instead");
                Ok(false)
            }
        }
    }

    /// [`MetaStore::compact_after_repack`], rewriting the pack locations up to `in_place_max` bytes.
    async fn compact(&self, in_place_max: i64) -> Result<()> {
        let mut conn = self.pool.acquire().await.map_err(|e| backend("acquire", e))?;
        // A repack rewrites nearly every pack location, which leaves half the table as free space
        // that plain VACUUM can only reuse. VACUUM FULL returns it but locks the table while it
        // copies the rows (about a second per million), so only small tables are rewritten, and
        // only when the lock comes quickly: waiting for it would hold up every read behind it.
        let size: i64 = sqlx::query_scalar("SELECT pg_relation_size('pack_locations')")
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| backend("pack locations size", e))?;
        let rewritten = if size <= in_place_max {
            self.vacuum_full(&mut conn, "pack_locations").await?
        } else {
            tracing::warn!(
                bytes = size,
                "pack locations too large to rewrite in place; their free space is reused instead"
            );
            false
        };
        if !rewritten {
            sqlx::query("VACUUM (ANALYZE) pack_locations")
                .execute(&mut *conn)
                .await
                .map_err(|e| backend("vacuum pack locations", e))?;
        }
        // One row per pack, and a repack removes nearly all of them: always small to rewrite
        if !self.vacuum_full(&mut conn, "packs").await? {
            sqlx::query("VACUUM (ANALYZE) packs")
                .execute(&mut *conn)
                .await
                .map_err(|e| backend("vacuum packs", e))?;
        }
        // Indexes over random ids fill their pages about half; rebuilding them packs them full
        // without blocking reads or writes. An interrupted rebuild leaves an invalid copy behind.
        let leftovers: Vec<String> = sqlx::query_scalar(
            "SELECT c.relname::text FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE NOT i.indisvalid AND c.relnamespace = current_schema()::regnamespace \
             AND c.relname LIKE '%\\_ccnew%'",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| backend("find invalid indexes", e))?;
        for name in leftovers {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP INDEX CONCURRENTLY IF EXISTS \"{name}\""
            )))
            .execute(&mut *conn)
            .await
            .map_err(|e| backend("drop invalid index", e))?;
        }
        let tables: &[&str] = if rewritten {
            &["objects_index", "path_changes", "dir_changes"]
        } else {
            &["objects_index", "path_changes", "dir_changes", "pack_locations"]
        };
        for table in tables {
            sqlx::query(sqlx::AssertSqlSafe(format!("REINDEX TABLE CONCURRENTLY {table}")))
                .execute(&mut *conn)
                .await
                .map_err(|e| backend("reindex", e))?;
        }
        Ok(())
    }
}

impl PgMetaStore {
    /// 连接并执行迁移。URL 形如 `postgres://scion:***@db:5432/scion`。
    pub async fn connect(url: &str) -> Result<Self> {
        let opts = PgConnectOptions::from_str(url).map_err(|e| backend("parse postgres url", e))?;
        Self::connect_with(opts).await
    }

    pub async fn connect_with(opts: PgConnectOptions) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(32)
            .acquire_timeout(Duration::from_secs(5))
            // The default pings before each acquire: one extra round trip per statement.
            // A dead connection then fails one statement; callers retry (push is idempotent).
            .test_before_acquire(false)
            .connect_with(opts)
            .await
            .map_err(|e| backend("connect postgres", e))?;
        MIGRATOR
            .run(&pool)
            .await
            .map_err(|e| backend("migrate postgres", e.into()))?;
        Ok(Self { pool })
    }

    async fn repo_id(&self, repo: &str) -> Result<i64> {
        sqlx::query_scalar::<_, i64>("SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL")
            .bind(repo)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| backend("lookup repo", e))?
            .ok_or_else(|| Error::RepoNotFound(repo.to_owned()))
    }

    /// The objects of `ids` that the live repo indexes, as (id, size). A missing repo is an error.
    async fn repo_objects(&self, repo: &str, ids: &[ObjectId], what: &'static str) -> Result<Vec<(Vec<u8>, i64)>> {
        let ids: Vec<Vec<u8>> = ids.iter().map(|id| id.to_bytes().to_vec()).collect();
        let rows: Vec<(Option<Vec<u8>>, Option<i64>)> = sqlx::query_as(
            "SELECT o.id, o.size FROM repos r LEFT JOIN objects_index o ON o.repo_id = r.repo_id \
             AND o.id = ANY($2) WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend(what, e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        Ok(rows.into_iter().filter_map(|(id, size)| Some((id?, size?))).collect())
    }

    async fn current_version(&self, repo_id: i64, name: &str) -> Result<Option<u64>> {
        sqlx::query_scalar::<_, i64>("SELECT version FROM refs WHERE repo_id = $1 AND name = $2")
            .bind(repo_id)
            .bind(name)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| backend("read ref version", e))?
            .map(version_from_db)
            .transpose()
    }

    /// 名字已被占用时的错误：正常的仓库或已删除、尚未清除的仓库。
    async fn name_taken(&self, repo: &str) -> Error {
        match sqlx::query_scalar::<_, Option<i64>>("SELECT deleted_at_ms FROM repos WHERE name = $1")
            .bind(repo)
            .fetch_optional(&self.pool)
            .await
        {
            Ok(Some(Some(_))) => Error::RepoDeleted(repo.to_owned()),
            Ok(_) => Error::RepoAlreadyExists(repo.to_owned()),
            Err(e) => backend("lookup repo", e),
        }
    }
}

#[async_trait]
impl MetaStore for PgMetaStore {
    async fn create_repo(&self, repo: &str) -> Result<()> {
        self.create_repo_with(&RepoInfo::new(repo, now_ms())).await
    }

    async fn repo_exists(&self, repo: &str) -> Result<bool> {
        match self.repo_id(repo).await {
            Ok(_) => Ok(true),
            Err(Error::RepoNotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn list_repos(&self) -> Result<Vec<String>> {
        // COLLATE "C"：按字节序，与其它后端一致，不受数据库 locale 影响
        sqlx::query_scalar::<_, String>(
            r#"SELECT name FROM repos WHERE deleted_at_ms IS NULL ORDER BY name COLLATE "C""#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list repos", e))
    }

    async fn get_ref(&self, repo: &str, name: &str) -> Result<Option<RefState>> {
        let row: Option<(i64, Option<Vec<u8>>, Option<i64>)> = sqlx::query_as(
            "SELECT r.repo_id, rf.target, rf.version FROM repos r \
             LEFT JOIN refs rf ON rf.repo_id = r.repo_id AND rf.name = $2 \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get ref", e))?;
        match row {
            None => Err(Error::RepoNotFound(repo.to_owned())),
            Some((_, Some(target), Some(version))) => Ok(Some(RefState {
                target: id_from_db(&target)?,
                version: version_from_db(version)?,
            })),
            Some(_) => Ok(None),
        }
    }

    async fn put_tag_annotation(&self, repo: &str, name: &str, a: &TagAnnotation) -> Result<()> {
        let sql = repo_insert(
            "tag_annotations (repo_id, name, target, tagger_name, tagger_email, time_ms, tz_offset_min, message, git_object)",
            "$2, $3, $4, $5, $6, $7, $8, $9 FROM r",
            "ON CONFLICT (repo_id, name) DO UPDATE SET target = excluded.target, \
             tagger_name = excluded.tagger_name, tagger_email = excluded.tagger_email, \
             time_ms = excluded.time_ms, tz_offset_min = excluded.tz_offset_min, \
             message = excluded.message, git_object = excluded.git_object",
        );
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(repo)
            .bind(name)
            .bind(a.target.to_bytes().to_vec())
            .bind(&a.tagger.name)
            .bind(&a.tagger.email)
            .bind(a.tagger.time_ms)
            .bind(a.tagger.tz_offset_minutes)
            .bind(&a.message)
            .bind(a.git_object.as_deref())
            .fetch_one(&self.pool)
            .await
            .map_err(|e| backend("put tag annotation", e))?;
        repo_found(n, repo)
    }

    async fn tag_annotations(&self, repo: &str) -> Result<HashMap<String, TagAnnotation>> {
        type Row = (
            Option<String>,
            Option<Vec<u8>>,
            Option<String>,
            Option<String>,
            Option<i64>,
            Option<i32>,
            Option<String>,
            Option<Vec<u8>>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT t.name, t.target, t.tagger_name, t.tagger_email, t.time_ms, t.tz_offset_min, t.message, \
             t.git_object FROM repos r LEFT JOIN tag_annotations t ON t.repo_id = r.repo_id \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("read tag annotations", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        rows.into_iter()
            .filter_map(|(name, target, tagger_name, email, time_ms, tz, message, git_object)| {
                Some((
                    name?,
                    target?,
                    tagger_name?,
                    email?,
                    time_ms?,
                    tz?,
                    message?,
                    git_object,
                ))
            })
            .map(|(name, target, tagger_name, email, time_ms, tz, message, git_object)| {
                let a = TagAnnotation {
                    target: id_from_db(&target)?,
                    tagger: scion_object::Signature {
                        name: tagger_name,
                        email,
                        time_ms,
                        tz_offset_minutes: tz,
                    },
                    message,
                    git_object,
                };
                Ok((name, a))
            })
            .collect()
    }

    async fn ref_log(&self, repo: &str, name: &str, before: Option<u64>, limit: usize) -> Result<Vec<RefLogEntry>> {
        type Row = (Option<i64>, Option<Vec<u8>>, Option<i64>, Option<String>);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT l.version, l.target, l.updated_at_ms, l.actor FROM repos r \
             LEFT JOIN LATERAL ( \
               SELECT version, target, updated_at_ms, actor FROM ref_log \
               WHERE repo_id = r.repo_id AND name = $2 AND version < $3 \
               ORDER BY version DESC LIMIT $4 \
             ) l ON TRUE \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(name)
        .bind(before.map_or(Ok(i64::MAX), version_to_db)?)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("read ref log", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        rows.into_iter()
            .filter_map(|(version, target, updated_at_ms, actor)| Some((version?, target?, updated_at_ms?, actor?)))
            .map(|(version, target, updated_at_ms, actor)| {
                Ok(RefLogEntry {
                    version: version_from_db(version)?,
                    target: id_from_db(&target)?,
                    updated_at_ms,
                    actor,
                })
            })
            .collect()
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
        let target_bytes = target.to_bytes().to_vec();
        let now = now_ms();
        // Sort by PK for sequential B-tree inserts; keep first occurrence on duplicates.
        let mut landed_rows: Vec<(usize, &LandedChange)> = landed.iter().enumerate().collect();
        landed_rows.sort_by(|(ia, a), (ib, b)| a.change_id.cmp(&b.change_id).then(ia.cmp(ib)));
        landed_rows.dedup_by(|a, b| a.1.change_id == b.1.change_id);
        let (mut l_cids, mut l_css, mut l_landed, mut l_vers) = (
            Vec::with_capacity(landed_rows.len()),
            Vec::with_capacity(landed_rows.len()),
            Vec::with_capacity(landed_rows.len()),
            Vec::with_capacity(landed_rows.len()),
        );
        for (_, l) in landed_rows {
            l_cids.push(l.change_id.to_vec());
            l_css.push(l.changeset.to_bytes().to_vec());
            l_landed.push(l.landed.to_bytes().to_vec());
            l_vers.push(version_to_db(l.ref_version)?);
        }

        let mut req_rows: Vec<(usize, &IdempotencyRecord)> = requests.iter().enumerate().collect();
        req_rows.sort_by(|(ia, a), (ib, b)| a.request_id.as_bytes().cmp(b.request_id.as_bytes()).then(ia.cmp(ib)));
        req_rows.dedup_by(|a, b| a.1.request_id == b.1.request_id);
        let (mut r_ids, mut r_fps, mut r_resps, mut r_ts) = (
            Vec::with_capacity(req_rows.len()),
            Vec::with_capacity(req_rows.len()),
            Vec::with_capacity(req_rows.len()),
            Vec::with_capacity(req_rows.len()),
        );
        for (_, r) in req_rows {
            r_ids.push(r.request_id.as_str());
            r_fps.push(r.fingerprint.as_slice());
            r_resps.push(r.response.as_slice());
            r_ts.push(r.created_at_ms);
        }

        // Single atomic data-modifying CTE: resolves repo_id, conditionally writes refs (with
        // FOR UPDATE on the existing row for Version to preserve READ COMMITTED linearization and
        // read old_target under EPQ), appends ref_log, ref_events, landed and idempotency in one
        // round trip and one WAL flush.
        let ((repo_id, updated), new_version) = match expect {
            RefExpect::Absent => {
                let res: (Option<i64>, i64) = sqlx::query_as(
                    "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
                     w AS ( \
                       INSERT INTO refs (repo_id, name, target, version) \
                       SELECT r.repo_id, $2, $3, 1 FROM r \
                       ON CONFLICT (repo_id, name) DO NOTHING \
                       RETURNING repo_id \
                     ), \
                     rl AS ( \
                       INSERT INTO ref_log (repo_id, name, version, target, updated_at_ms, actor) \
                       SELECT w.repo_id, $2, 1, $3, $4, $5 FROM w \
                     ), \
                     seq AS ( \
                       UPDATE ref_event_seq SET seq = seq + 1 \
                       WHERE id = 1 AND EXISTS (SELECT 1 FROM w) \
                       RETURNING seq \
                     ), \
                     ev AS ( \
                       INSERT INTO ref_events (seq, repo, ref, old_target, new_target, version, created_at_ms) \
                       SELECT seq.seq, $1, $2, NULL, $3, 1, $4 FROM seq \
                     ), \
                     ld AS ( \
                       INSERT INTO landed (repo_id, ref, change_id, changeset, landed, ref_version, landed_at_ms) \
                       SELECT w.repo_id, $2, u.cid, u.cs, u.ld, u.ver, $4 \
                       FROM w, UNNEST($6::bytea[], $7::bytea[], $8::bytea[], $9::int8[]) AS u (cid, cs, ld, ver) \
                       ON CONFLICT (repo_id, ref, change_id) DO NOTHING \
                     ), \
                     idemp AS ( \
                       INSERT INTO idempotency (repo_id, request_id, fingerprint, response, created_at_ms) \
                       SELECT w.repo_id, u.rid, u.fp, u.resp, u.ts \
                       FROM w, UNNEST($10::text[], $11::bytea[], $12::bytea[], $13::int8[]) AS u (rid, fp, resp, ts) \
                       ON CONFLICT (repo_id, request_id) DO NOTHING \
                     ) \
                     SELECT (SELECT repo_id FROM r), (SELECT count(*) FROM w)",
                )
                .bind(repo)
                .bind(name)
                .bind(&target_bytes)
                .bind(now)
                .bind(actor)
                .bind(l_cids)
                .bind(l_css)
                .bind(l_landed)
                .bind(l_vers)
                .bind(r_ids)
                .bind(r_fps)
                .bind(r_resps)
                .bind(r_ts)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| backend("create ref", e))?;
                (res, 1u64)
            }
            RefExpect::Version(v) => {
                let next = v
                    .checked_add(1)
                    .ok_or_else(|| Error::Backend("ref version overflow".into()))?;
                let v_db = version_to_db(v)?;
                let next_db = version_to_db(next)?;
                let res: (Option<i64>, i64) = sqlx::query_as(
                    "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
                     old_ref AS ( \
                       SELECT rf.repo_id, rf.target \
                       FROM refs rf JOIN r ON rf.repo_id = r.repo_id \
                       WHERE rf.name = $2 AND rf.version = $4 \
                       FOR UPDATE OF rf \
                     ), \
                     w AS ( \
                       UPDATE refs SET target = $3, version = version + 1 \
                       FROM old_ref \
                       WHERE refs.repo_id = old_ref.repo_id AND refs.name = $2 AND refs.version = $4 \
                       RETURNING refs.repo_id, old_ref.target AS old_target \
                     ), \
                     rl AS ( \
                       INSERT INTO ref_log (repo_id, name, version, target, updated_at_ms, actor) \
                       SELECT w.repo_id, $2, $5, $3, $6, $7 FROM w \
                     ), \
                     seq AS ( \
                       UPDATE ref_event_seq SET seq = seq + 1 \
                       WHERE id = 1 AND EXISTS (SELECT 1 FROM w) \
                       RETURNING seq \
                     ), \
                     ev AS ( \
                       INSERT INTO ref_events (seq, repo, ref, old_target, new_target, version, created_at_ms) \
                       SELECT seq.seq, $1, $2, w.old_target, $3, $5, $6 FROM seq, w \
                     ), \
                     ld AS ( \
                       INSERT INTO landed (repo_id, ref, change_id, changeset, landed, ref_version, landed_at_ms) \
                       SELECT w.repo_id, $2, u.cid, u.cs, u.ld, u.ver, $6 \
                       FROM w, UNNEST($8::bytea[], $9::bytea[], $10::bytea[], $11::int8[]) AS u (cid, cs, ld, ver) \
                       ON CONFLICT (repo_id, ref, change_id) DO NOTHING \
                     ), \
                     idemp AS ( \
                       INSERT INTO idempotency (repo_id, request_id, fingerprint, response, created_at_ms) \
                       SELECT w.repo_id, u.rid, u.fp, u.resp, u.ts \
                       FROM w, UNNEST($12::text[], $13::bytea[], $14::bytea[], $15::int8[]) AS u (rid, fp, resp, ts) \
                       ON CONFLICT (repo_id, request_id) DO NOTHING \
                     ) \
                     SELECT (SELECT repo_id FROM r), (SELECT count(*) FROM w)",
                )
                .bind(repo)
                .bind(name)
                .bind(&target_bytes)
                .bind(v_db)
                .bind(next_db)
                .bind(now)
                .bind(actor)
                .bind(l_cids)
                .bind(l_css)
                .bind(l_landed)
                .bind(l_vers)
                .bind(r_ids)
                .bind(r_fps)
                .bind(r_resps)
                .bind(r_ts)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| backend("update ref", e))?;
                (res, next)
            }
        };
        let Some(repo_id) = repo_id else {
            return Err(Error::RepoNotFound(repo.to_owned()));
        };
        if updated != 1 {
            let current = self.current_version(repo_id, name).await?;
            return Err(Error::RefVersionMismatch {
                name: name.to_owned(),
                current,
            });
        }
        Ok(RefState {
            target,
            version: new_version,
        })
    }

    async fn landed_changes(&self, repo: &str, name: &str, change_ids: &[[u8; 16]]) -> Result<Vec<LandedChange>> {
        let ids: Vec<Vec<u8>> = change_ids.iter().map(|c| c.to_vec()).collect();
        type Row = (Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>, Option<i64>);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT l.change_id, l.changeset, l.landed, l.ref_version FROM repos r \
             LEFT JOIN landed l ON l.repo_id = r.repo_id AND l.ref = $2 AND l.change_id = ANY($3) \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(name)
        .bind(ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("landed changes", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        let mut out = Vec::new();
        for (change_id, changeset, landed, version) in rows {
            let (Some(change_id), Some(changeset), Some(landed), Some(version)) =
                (change_id, changeset, landed, version)
            else {
                continue;
            };
            out.push(LandedChange {
                change_id: change_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| Error::Backend(format!("corrupt change id ({} bytes)", change_id.len())))?,
                changeset: id_from_db(&changeset)?,
                landed: id_from_db(&landed)?,
                ref_version: version_from_db(version)?,
            });
        }
        Ok(out)
    }

    async fn get_idempotency(&self, repo: &str, request_id: &str) -> Result<Option<IdempotencyRecord>> {
        type Row = (i64, Option<Vec<u8>>, Option<Vec<u8>>, Option<i64>);
        let row: Option<Row> = sqlx::query_as(
            "SELECT r.repo_id, i.fingerprint, i.response, i.created_at_ms FROM repos r \
             LEFT JOIN idempotency i ON i.repo_id = r.repo_id AND i.request_id = $2 \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(request_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get request result", e))?;
        match row {
            None => Err(Error::RepoNotFound(repo.to_owned())),
            Some((_, Some(fingerprint), Some(response), Some(created_at_ms))) => Ok(Some(IdempotencyRecord {
                request_id: request_id.to_owned(),
                fingerprint,
                response,
                created_at_ms,
            })),
            Some(_) => Ok(None),
        }
    }

    async fn acquire_lease(&self, scope: &str, holder: &str, ttl_ms: i64, now_ms: i64) -> Result<Lease> {
        // Conditional upsert returning the updated lease in one round trip; falls back to a fresh
        // SELECT only when another holder currently owns the unexpired lease.
        let row: Option<(String, i64, i64)> = sqlx::query_as(
            "INSERT INTO leases (scope, holder, token, expires_at_ms) VALUES ($1, $2, 1, $3) \
             ON CONFLICT (scope) DO UPDATE SET \
               token = CASE WHEN leases.holder = excluded.holder THEN leases.token ELSE leases.token + 1 END, \
               holder = excluded.holder, expires_at_ms = excluded.expires_at_ms \
             WHERE leases.holder = excluded.holder OR leases.expires_at_ms <= $4 \
             RETURNING holder, token, expires_at_ms",
        )
        .bind(scope)
        .bind(holder)
        .bind(now_ms.saturating_add(ttl_ms))
        .bind(now_ms)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("acquire lease", e))?;
        let (holder, token, expires_at_ms) = match row {
            Some(r) => r,
            None => sqlx::query_as("SELECT holder, token, expires_at_ms FROM leases WHERE scope = $1")
                .bind(scope)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| backend("read lease", e))?,
        };
        Ok(Lease {
            holder,
            token: version_from_db(token)?,
            expires_at_ms,
        })
    }

    async fn put_token(&self, t: &TokenRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO tokens (id, hash, kind, subject, groups_text, description, created_at_ms, expires_at_ms) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&t.id)
        .bind(&t.hash[..])
        .bind(&t.kind)
        .bind(&t.subject)
        .bind(crate::common::join_groups(&t.groups))
        .bind(&t.description)
        .bind(t.created_at_ms)
        .bind(t.expires_at_ms)
        .execute(&self.pool)
        .await
        .map_err(|e| backend("put token", e))?;
        Ok(())
    }

    async fn get_token(&self, hash: &[u8; 32]) -> Result<Option<TokenRecord>> {
        let row: Option<crate::common::TokenRow> = sqlx::query_as(
            "SELECT id, hash, kind, subject, groups_text, description, created_at_ms, expires_at_ms \
             FROM tokens WHERE hash = $1",
        )
        .bind(&hash[..])
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get token", e))?;
        row.map(crate::common::token_from_row).transpose()
    }

    async fn get_token_by_id(&self, id: &str) -> Result<Option<TokenRecord>> {
        let row: Option<crate::common::TokenRow> = sqlx::query_as(
            "SELECT id, hash, kind, subject, groups_text, description, created_at_ms, expires_at_ms \
             FROM tokens WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get token by id", e))?;
        row.map(crate::common::token_from_row).transpose()
    }

    async fn list_tokens(&self, subject: Option<&str>) -> Result<Vec<TokenRecord>> {
        let rows: Vec<crate::common::TokenRow> = sqlx::query_as(
            "SELECT id, hash, kind, subject, groups_text, description, created_at_ms, expires_at_ms \
             FROM tokens WHERE $1::TEXT IS NULL OR subject = $2 ORDER BY created_at_ms, id",
        )
        .bind(subject)
        .bind(subject)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list tokens", e))?;
        rows.into_iter().map(crate::common::token_from_row).collect()
    }

    async fn delete_token(&self, id: &str) -> Result<bool> {
        let r = sqlx::query("DELETE FROM tokens WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("delete token", e))?;
        Ok(r.rows_affected() > 0)
    }

    async fn create_org(&self, org: &OrgRecord) -> Result<()> {
        let r = sqlx::query(
            "INSERT INTO orgs (name, visibility, created_at_ms, created_by) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (name) DO NOTHING",
        )
        .bind(&org.name)
        .bind(&org.visibility)
        .bind(org.created_at_ms)
        .bind(&org.created_by)
        .execute(&self.pool)
        .await
        .map_err(|e| backend("create org", e))?;
        if r.rows_affected() == 0 {
            return Err(scion_store::Error::OrgAlreadyExists(org.name.clone()));
        }
        Ok(())
    }

    async fn get_org(&self, name: &str) -> Result<Option<OrgRecord>> {
        let row: Option<crate::common::OrgRow> =
            sqlx::query_as("SELECT name, visibility, created_at_ms, created_by FROM orgs WHERE name = $1")
                .bind(name)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| backend("get org", e))?;
        Ok(row.map(crate::common::org_from_row))
    }

    async fn list_orgs(&self) -> Result<Vec<OrgRecord>> {
        let rows: Vec<crate::common::OrgRow> =
            sqlx::query_as("SELECT name, visibility, created_at_ms, created_by FROM orgs ORDER BY name")
                .fetch_all(&self.pool)
                .await
                .map_err(|e| backend("list orgs", e))?;
        Ok(rows.into_iter().map(crate::common::org_from_row).collect())
    }

    async fn set_org_visibility(&self, name: &str, visibility: &str) -> Result<bool> {
        let r = sqlx::query("UPDATE orgs SET visibility = $1 WHERE name = $2")
            .bind(visibility)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("set org visibility", e))?;
        Ok(r.rows_affected() > 0)
    }

    async fn delete_org(&self, name: &str) -> Result<bool> {
        // Members go with the organization (ON DELETE CASCADE)
        let r = sqlx::query("DELETE FROM orgs WHERE name = $1")
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("delete org", e))?;
        Ok(r.rows_affected() > 0)
    }

    async fn put_org_member(&self, m: &OrgMember) -> Result<()> {
        // A role change keeps when and by whom the member was added
        let r = sqlx::query(
            "INSERT INTO org_members (org, subject, role, added_at_ms, added_by) \
             SELECT $1, $2, $3, $4, $5 WHERE EXISTS (SELECT 1 FROM orgs WHERE name = $1) \
             ON CONFLICT (org, subject) DO UPDATE SET role = excluded.role",
        )
        .bind(&m.org)
        .bind(&m.subject)
        .bind(&m.role)
        .bind(m.added_at_ms)
        .bind(&m.added_by)
        .execute(&self.pool)
        .await
        .map_err(|e| backend("put org member", e))?;
        if r.rows_affected() == 0 {
            return Err(scion_store::Error::OrgNotFound(m.org.clone()));
        }
        Ok(())
    }

    async fn delete_org_member(&self, org: &str, subject: &str) -> Result<bool> {
        let r = sqlx::query("DELETE FROM org_members WHERE org = $1 AND subject = $2")
            .bind(org)
            .bind(subject)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("delete org member", e))?;
        Ok(r.rows_affected() > 0)
    }

    async fn list_org_members(&self, org: &str) -> Result<Vec<OrgMember>> {
        let rows: Vec<crate::common::OrgMemberRow> = sqlx::query_as(
            "SELECT org, subject, role, added_at_ms, added_by FROM org_members WHERE org = $1 ORDER BY subject",
        )
        .bind(org)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list org members", e))?;
        Ok(rows.into_iter().map(crate::common::member_from_row).collect())
    }

    async fn list_memberships(&self, subject: &str) -> Result<Vec<OrgMember>> {
        let rows: Vec<crate::common::OrgMemberRow> = sqlx::query_as(
            "SELECT org, subject, role, added_at_ms, added_by FROM org_members WHERE subject = $1 ORDER BY org",
        )
        .bind(subject)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list memberships", e))?;
        Ok(rows.into_iter().map(crate::common::member_from_row).collect())
    }

    async fn get_setting(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let row: Option<(Vec<u8>,)> = sqlx::query_as("SELECT value FROM settings WHERE key = $1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| backend("get setting", e))?;
        Ok(row.map(|(v,)| v))
    }

    async fn put_setting(&self, key: &str, value: &[u8]) -> Result<()> {
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool)
        .await
        .map_err(|e| backend("put setting", e))?;
        Ok(())
    }

    async fn put_redactions(&self, entries: &[Redaction]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut repo_ids = std::collections::HashMap::new();
        for e in entries {
            if !repo_ids.contains_key(&e.repo) {
                repo_ids.insert(e.repo.clone(), self.repo_id(&e.repo).await?);
            }
        }
        let n = i64::try_from(entries.len()).map_err(|_| Error::Backend("too many redactions".into()))?;
        let mut tx = self.pool.begin().await.map_err(|e| backend("begin", e))?;
        // 计数器的行锁让写入按 seq 顺序提交
        let last: i64 = sqlx::query_scalar("UPDATE redaction_seq SET seq = seq + $1 WHERE id = 1 RETURNING seq")
            .bind(n)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| backend("allocate redaction seq", e))?;
        for (i, e) in entries.iter().enumerate() {
            let seq = last - n + 1 + i as i64;
            sqlx::query(
                "INSERT INTO redactions (repo_id, object_id, redaction_id, reason, created_by, created_at_ms, \
                 active, purge_after_ms, purged_at_ms, seq) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                 ON CONFLICT (repo_id, object_id) DO UPDATE SET redaction_id = excluded.redaction_id, \
                 reason = excluded.reason, created_by = excluded.created_by, created_at_ms = excluded.created_at_ms, \
                 active = excluded.active, purge_after_ms = excluded.purge_after_ms, \
                 purged_at_ms = excluded.purged_at_ms, seq = excluded.seq",
            )
            .bind(repo_ids[&e.repo])
            .bind(e.id.to_bytes().to_vec())
            .bind(&e.redaction_id)
            .bind(&e.reason)
            .bind(&e.created_by)
            .bind(e.created_at_ms)
            .bind(e.active)
            .bind(e.purge_after_ms)
            .bind(e.purged_at_ms)
            .bind(seq)
            .execute(&mut *tx)
            .await
            .map_err(|e| backend("put redaction", e))?;
        }
        tx.commit().await.map_err(|e| backend("commit", e))
    }

    async fn get_redactions(&self, repo: &str, ids: &[ObjectId]) -> Result<Vec<Redaction>> {
        let mut unique = ids.to_vec();
        unique.sort_unstable_by_key(|id| id.to_bytes());
        unique.dedup();
        let keys: Vec<Vec<u8>> = unique.iter().map(|id| id.to_bytes().to_vec()).collect();
        type Row = (
            String,
            Option<Vec<u8>>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<i64>,
            Option<bool>,
            Option<i64>,
            Option<i64>,
            Option<i64>,
        );
        let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {REDACTION_COLUMNS} FROM repos r \
             LEFT JOIN redactions x ON x.repo_id = r.repo_id AND x.object_id = ANY($2) \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL"
        )))
        .bind(repo)
        .bind(keys)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("get redactions", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        let mut out = Vec::new();
        for (repo, id, redaction_id, reason, created_by, created_at_ms, active, purge_after_ms, purged_at_ms, seq) in
            rows
        {
            let (
                Some(id),
                Some(redaction_id),
                Some(reason),
                Some(created_by),
                Some(created_at_ms),
                Some(active),
                Some(seq),
            ) = (id, redaction_id, reason, created_by, created_at_ms, active, seq)
            else {
                continue;
            };
            out.push(redaction_from_row((
                repo,
                id,
                redaction_id,
                reason,
                created_by,
                created_at_ms,
                active,
                purge_after_ms,
                purged_at_ms,
                seq,
            ))?);
        }
        Ok(out)
    }

    async fn list_redactions(&self, filter: &RedactionFilter) -> Result<Vec<Redaction>> {
        let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new(format!(
            "SELECT {} FROM redactions x JOIN repos r ON r.repo_id = x.repo_id WHERE x.seq > ",
            REDACTION_COLUMNS
        ));
        qb.push_bind(version_to_db(filter.after_seq)?);
        if let Some(repo) = &filter.repo {
            qb.push(" AND r.name = ").push_bind(repo.clone());
        }
        if let Some(rid) = &filter.redaction_id {
            qb.push(" AND x.redaction_id = ").push_bind(rid.clone());
        }
        if let Some(t) = filter.purge_due_at {
            qb.push(" AND x.active = ")
                .push_bind(true)
                .push(" AND x.purged_at_ms IS NULL AND x.purge_after_ms <= ")
                .push_bind(t);
        }
        qb.push(" ORDER BY x.seq");
        if filter.limit > 0 {
            qb.push(" LIMIT ")
                .push_bind(i64::try_from(filter.limit).unwrap_or(i64::MAX));
        }
        let rows: Vec<RedactionRow> = qb
            .build_query_as()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| backend("list redactions", e))?;
        rows.into_iter().map(redaction_from_row).collect()
    }

    async fn object_repos(&self, id: &ObjectId) -> Result<Vec<String>> {
        // 逐个仓库按主键探测：objects_index 没有按 id 的索引（写入热路径上不值得多维护一个）
        sqlx::query_scalar(
            "SELECT r.name FROM repos r WHERE r.deleted_at_ms IS NULL AND EXISTS \
             (SELECT 1 FROM objects_index o WHERE o.repo_id = r.repo_id AND o.id = $1) ORDER BY r.name",
        )
        .bind(id.to_bytes().to_vec())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("object repos", e))
    }

    async fn list_leases(&self) -> Result<Vec<(String, Lease)>> {
        let rows: Vec<(String, String, i64, i64)> =
            sqlx::query_as("SELECT scope, holder, token, expires_at_ms FROM leases ORDER BY scope")
                .fetch_all(&self.pool)
                .await
                .map_err(|e| backend("list leases", e))?;
        rows.into_iter()
            .map(|(scope, holder, token, expires_at_ms)| {
                Ok((
                    scope,
                    Lease {
                        holder,
                        token: version_from_db(token)?,
                        expires_at_ms,
                    },
                ))
            })
            .collect()
    }

    async fn create_repo_with(&self, info: &RepoInfo) -> Result<()> {
        validate_repo_name(&info.name)?;
        let res = sqlx::query(
            "INSERT INTO repos (name, created_at_ms, default_branch, description, forked_from) VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(&info.name)
        .bind(info.created_at_ms)
        .bind(&info.default_branch)
        .bind(&info.description)
        .bind(&info.forked_from)
        .execute(&self.pool)
        .await;
        match res {
            Ok(_) => Ok(()),
            Err(e) if is_unique_violation(&e) => Err(self.name_taken(&info.name).await),
            Err(e) => Err(backend("create repo", e)),
        }
    }

    async fn get_repo(&self, repo: &str) -> Result<Option<RepoInfo>> {
        let row: Option<RepoRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {REPO_COLUMNS} FROM repos WHERE name = $1"
        )))
        .bind(repo)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get repo", e))?;
        Ok(row.map(repo_from_row))
    }

    async fn list_repo_infos(&self, filter: &RepoFilter) -> Result<Vec<RepoInfo>> {
        let state = if filter.deleted { "IS NOT NULL" } else { "IS NULL" };
        let after = filter.after.clone().unwrap_or_default();
        let rows: Vec<RepoRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {REPO_COLUMNS} FROM repos WHERE deleted_at_ms {state} \
             AND name COLLATE \"C\" >= $1 AND name COLLATE \"C\" < $2 AND name COLLATE \"C\" > $3 \
             ORDER BY name COLLATE \"C\" LIMIT $4"
        )))
        .bind(&filter.prefix)
        .bind(prefix_upper_bound(&filter.prefix))
        .bind(after)
        .bind(list_limit(filter.limit))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list repos", e))?;
        Ok(rows.into_iter().map(repo_from_row).collect())
    }

    async fn update_repo(&self, repo: &str, patch: &RepoPatch) -> Result<RepoInfo> {
        let row: Option<RepoRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "UPDATE repos SET default_branch = COALESCE($1, default_branch), description = COALESCE($2, description) \
             WHERE name = $3 AND deleted_at_ms IS NULL RETURNING {REPO_COLUMNS}"
        )))
        .bind(&patch.default_branch)
        .bind(&patch.description)
        .bind(repo)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("update repo", e))?;
        row.map(repo_from_row)
            .ok_or_else(|| Error::RepoNotFound(repo.to_owned()))
    }

    async fn delete_repo(&self, repo: &str, now_ms: i64) -> Result<()> {
        let done = sqlx::query("UPDATE repos SET deleted_at_ms = $1 WHERE name = $2 AND deleted_at_ms IS NULL")
            .bind(now_ms)
            .bind(repo)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("delete repo", e))?;
        if done.rows_affected() == 0 {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        Ok(())
    }

    async fn restore_repo(&self, repo: &str) -> Result<()> {
        let done = sqlx::query(
            "UPDATE repos SET deleted_at_ms = NULL WHERE name = $1 AND deleted_at_ms IS NOT NULL AND NOT purging",
        )
        .bind(repo)
        .execute(&self.pool)
        .await
        .map_err(|e| backend("restore repo", e))?;
        if done.rows_affected() == 0 {
            let purging: Option<bool> =
                sqlx::query_scalar("SELECT purging FROM repos WHERE name = $1 AND deleted_at_ms IS NOT NULL")
                    .bind(repo)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(|e| backend("restore repo", e))?;
            return Err(match purging {
                Some(true) => Error::RepoPurging(repo.to_owned()),
                _ => Error::RepoNotFound(repo.to_owned()),
            });
        }
        Ok(())
    }

    async fn purge_repo(&self, repo: &str, batch: usize) -> Result<bool> {
        // 每一批一个事务。第一句就是写：锁住仓库行、确认仍是已删除，并标记清除已开始（之后恢复会失败）。
        // 恢复与清除因此不会交错：要么恢复先提交、这里找不到已删除的仓库，要么清除先开始、恢复被拒绝。
        let mut tx = self.pool.begin().await.map_err(|e| backend("begin", e))?;
        let id: Option<i64> = sqlx::query_scalar(
            "UPDATE repos SET purging = TRUE WHERE name = $1 AND deleted_at_ms IS NOT NULL RETURNING repo_id",
        )
        .bind(repo)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| backend("lock deleted repo", e))?;
        let Some(id) = id else {
            tx.rollback().await.map_err(|e| backend("rollback", e))?;
            return Err(Error::RepoNotFound(repo.to_owned()));
        };
        // 每次只删一张表中的一批行，单个事务保持短小
        for (table, key) in REPO_TABLES {
            let done = sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE repo_id = $1 AND ({key}) IN \
                 (SELECT {key} FROM {table} WHERE repo_id = $1 LIMIT $2)"
            )))
            .bind(id)
            .bind(purge_limit(batch))
            .execute(&mut *tx)
            .await
            .map_err(|e| backend("purge repo", e))?;
            if done.rows_affected() > 0 {
                tx.commit().await.map_err(|e| backend("commit", e))?;
                return Ok(false);
            }
        }
        sqlx::query("DELETE FROM repos WHERE repo_id = $1 AND deleted_at_ms IS NOT NULL")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(|e| backend("purge repo", e))?;
        tx.commit().await.map_err(|e| backend("commit", e))?;
        Ok(true)
    }

    async fn fork_repo(&self, source: &str, target: &str, now_ms: i64) -> Result<()> {
        validate_repo_name(target)?;
        let mut tx = self.pool.begin().await.map_err(|e| backend("begin", e))?;
        let src: Option<(i64, String, String)> = sqlx::query_as(
            "SELECT repo_id, default_branch, description FROM repos WHERE name = $1 AND deleted_at_ms IS NULL",
        )
        .bind(source)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| backend("lookup repo", e))?;
        let Some((src_id, default_branch, description)) = src else {
            return Err(Error::RepoNotFound(source.to_owned()));
        };
        let existing: Option<Option<i64>> = sqlx::query_scalar("SELECT deleted_at_ms FROM repos WHERE name = $1")
            .bind(target)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| backend("lookup repo", e))?;
        match existing {
            Some(None) => return Err(Error::RepoAlreadyExists(target.to_owned())),
            Some(Some(_)) => return Err(Error::RepoDeleted(target.to_owned())),
            None => {}
        }
        let dst_id: i64 = sqlx::query_scalar(
            "INSERT INTO repos (name, created_at_ms, default_branch, description, forked_from) \
             VALUES ($1, $2, $3, $4, $5) RETURNING repo_id",
        )
        .bind(target)
        .bind(now_ms)
        .bind(&default_branch)
        .bind(&description)
        .bind(source)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| {
            if is_unique_violation(&e) {
                Error::RepoAlreadyExists(target.to_owned())
            } else {
                backend("fork repo", e)
            }
        })?;
        for (table, cols) in FORK_TABLES {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {table} (repo_id, {cols}) SELECT $1, {cols} FROM {table} WHERE repo_id = $2"
            )))
            .bind(dst_id)
            .bind(src_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| backend("fork repo", e))?;
        }
        // 每个复制过来的 ref 一条创建事件
        let refs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM refs WHERE repo_id = $1")
            .bind(dst_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| backend("fork events", e))?;
        if refs > 0 {
            let last: i64 = sqlx::query_scalar("UPDATE ref_event_seq SET seq = seq + $1 WHERE id = 1 RETURNING seq")
                .bind(refs)
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| backend("allocate ref event seq", e))?;
            sqlx::query(
                "INSERT INTO ref_events (seq, repo, ref, old_target, new_target, version, created_at_ms) \
                 SELECT $1 + ROW_NUMBER() OVER (ORDER BY name), $2, name, NULL, target, version, $3 \
                 FROM refs WHERE repo_id = $4",
            )
            .bind(last - refs)
            .bind(target)
            .bind(now_ms)
            .bind(dst_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| backend("fork events", e))?;
        }
        // 有效的 redaction 一并复制，按对象顺序分配新的 seq（缓存层按 seq 增量同步）
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM redactions WHERE repo_id = $1 AND active")
            .bind(src_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| backend("fork redactions", e))?;
        if n > 0 {
            let last: i64 = sqlx::query_scalar("UPDATE redaction_seq SET seq = seq + $1 WHERE id = 1 RETURNING seq")
                .bind(n)
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| backend("allocate redaction seq", e))?;
            sqlx::query(
                "INSERT INTO redactions (repo_id, object_id, redaction_id, reason, created_by, created_at_ms, \
                 active, purge_after_ms, purged_at_ms, seq) \
                 SELECT $1, object_id, redaction_id, reason, created_by, created_at_ms, active, purge_after_ms, \
                 purged_at_ms, $2 + ROW_NUMBER() OVER (ORDER BY object_id) \
                 FROM redactions WHERE repo_id = $3 AND active",
            )
            .bind(dst_id)
            .bind(last - n)
            .bind(src_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| backend("fork redactions", e))?;
        }
        tx.commit().await.map_err(|e| backend("commit", e))
    }

    async fn list_ref_events(&self, after_seq: u64, limit: usize, repo: Option<&str>) -> Result<Vec<RefEvent>> {
        let filter = if repo.is_some() { "AND repo = $3" } else { "" };
        let rows: Vec<RefEventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {REF_EVENT_COLUMNS} FROM ref_events WHERE seq > $1 {filter} ORDER BY seq LIMIT $2"
        )))
        .bind(version_to_db(after_seq)?)
        .bind(list_limit(limit))
        .bind(repo)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list ref events", e))?;
        rows.into_iter().map(ref_event_from_row).collect()
    }

    async fn ref_event_bounds(&self) -> Result<(Option<u64>, u64)> {
        let (lo, hi): (Option<i64>, i64) =
            sqlx::query_as("SELECT (SELECT MIN(seq) FROM ref_events), seq FROM ref_event_seq WHERE id = 1")
                .fetch_one(&self.pool)
                .await
                .map_err(|e| backend("ref event bounds", e))?;
        Ok((lo.map(version_from_db).transpose()?, version_from_db(hi)?))
    }

    async fn prune_ref_events(&self, before_ms: i64) -> Result<u64> {
        let done = sqlx::query("DELETE FROM ref_events WHERE created_at_ms < $1")
            .bind(before_ms)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("prune ref events", e))?;
        Ok(done.rows_affected())
    }

    async fn delete_ref(&self, repo: &str, name: &str, expect: Option<u64>) -> Result<()> {
        let expect_db = expect.map(version_to_db).transpose()?;
        let (repo_id, deleted): (Option<i64>, i64) = sqlx::query_as(
            "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
             d AS ( \
               DELETE FROM refs USING r \
               WHERE refs.repo_id = r.repo_id AND refs.name = $2 AND ($3::int8 IS NULL OR refs.version = $3) \
               RETURNING refs.repo_id, refs.target, refs.version \
             ), \
             seq AS ( \
               UPDATE ref_event_seq SET seq = seq + 1 \
               WHERE id = 1 AND EXISTS (SELECT 1 FROM d) \
               RETURNING seq \
             ), \
             ev AS ( \
               INSERT INTO ref_events (seq, repo, ref, old_target, new_target, version, created_at_ms) \
               SELECT seq.seq, $1, $2, d.target, NULL, d.version, $4 FROM seq, d \
             ), \
             dt AS ( \
               DELETE FROM tag_annotations USING d \
               WHERE tag_annotations.repo_id = d.repo_id AND tag_annotations.name = $2 \
             ), \
             dl AS ( \
               DELETE FROM ref_log USING d \
               WHERE ref_log.repo_id = d.repo_id AND ref_log.name = $2 \
             ) \
             SELECT (SELECT repo_id FROM r), (SELECT count(*) FROM d)",
        )
        .bind(repo)
        .bind(name)
        .bind(expect_db)
        .bind(now_ms())
        .fetch_one(&self.pool)
        .await
        .map_err(|e| backend("delete ref", e))?;
        let Some(repo_id) = repo_id else {
            return Err(Error::RepoNotFound(repo.to_owned()));
        };
        if deleted != 1 {
            return Err(Error::RefVersionMismatch {
                name: name.to_owned(),
                current: self.current_version(repo_id, name).await?,
            });
        }
        Ok(())
    }

    async fn release_lease(&self, scope: &str, holder: &str) -> Result<()> {
        sqlx::query("UPDATE leases SET expires_at_ms = 0 WHERE scope = $1 AND holder = $2")
            .bind(scope)
            .bind(holder)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("release lease", e))?;
        Ok(())
    }

    async fn expire_idempotency(&self, before_ms: i64) -> Result<u64> {
        let r = sqlx::query("DELETE FROM idempotency WHERE created_at_ms < $1")
            .bind(before_ms)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("expire request results", e))?;
        Ok(r.rows_affected())
    }

    async fn put_pack_locations(&self, pack: &[u8; 32], objects: &[PackedObject]) -> Result<()> {
        if objects.is_empty() {
            return Ok(());
        }
        // Sort by PK `id` for sequential B-tree inserts; keep last entry on duplicate id.
        let mut sorted: Vec<(usize, &PackedObject)> = objects.iter().enumerate().collect();
        sorted.sort_by(|(ia, a), (ib, b)| a.id.to_bytes().cmp(&b.id.to_bytes()).then(ib.cmp(ia)));
        sorted.dedup_by(|a, b| a.1.id == b.1.id);
        let n = sorted.len();
        let (mut ids, mut offsets, mut lens, mut bases) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        for (_, o) in sorted {
            ids.push(o.id.to_bytes().to_vec());
            offsets.push(pack_range_to_db(o.offset)?);
            lens.push(pack_range_to_db(o.len)?);
            bases.push(o.base.map(|b| b.to_bytes().to_vec()));
        }
        // One statement: the pack row and its locations commit together
        sqlx::query(
            "WITH p AS (INSERT INTO packs (name) VALUES ($1) ON CONFLICT (name) DO UPDATE SET name = excluded.name \
             RETURNING pack_id) \
             INSERT INTO pack_locations (id, pack_id, pack_offset, len, base) \
             SELECT u.id, p.pack_id, u.o, u.l, u.b FROM p, UNNEST($2::bytea[], $3::int4[], $4::int4[], $5::bytea[]) \
             AS u (id, o, l, b) \
             ON CONFLICT (id) DO UPDATE SET pack_id = excluded.pack_id, pack_offset = excluded.pack_offset, \
             len = excluded.len, base = excluded.base",
        )
        .bind(pack.to_vec())
        .bind(ids)
        .bind(offsets)
        .bind(lens)
        .bind(bases)
        .execute(&self.pool)
        .await
        .map_err(|e| backend("record pack locations", e))?;
        Ok(())
    }
    async fn pack_locations(&self, ids: &[ObjectId]) -> Result<HashMap<ObjectId, PackLocation>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        // One fixed SQL text for any number of ids: the statement cache prepares it once
        let keys: Vec<Vec<u8>> = ids.iter().map(|id| id.to_bytes().to_vec()).collect();
        let rows: Vec<LocationRow> = sqlx::query_as(LOCATION_SELECT_ANY)
            .bind(keys)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| backend("pack locations", e))?;
        rows.into_iter().map(location_from_db).collect()
    }

    async fn delta_dependents(&self, base: &ObjectId) -> Result<Vec<ObjectId>> {
        // No index on base: only a redaction purge asks, and rarely
        let rows: Vec<Vec<u8>> = sqlx::query_scalar("SELECT id FROM pack_locations WHERE base = $1 ORDER BY id")
            .bind(base.to_bytes().to_vec())
            .fetch_all(&self.pool)
            .await
            .map_err(|e| backend("delta dependents", e))?;
        rows.iter().map(|r| id_from_db(r)).collect()
    }

    async fn delete_packs(&self, packs: &[[u8; 32]]) -> Result<()> {
        if packs.is_empty() {
            return Ok(());
        }
        let names: Vec<Vec<u8>> = packs.iter().map(|n| n.to_vec()).collect();
        sqlx::query("DELETE FROM packs WHERE name = ANY($1)")
            .bind(names)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("forget packs", e))?;
        Ok(())
    }

    async fn compact_after_repack(&self) -> Result<()> {
        self.compact(COMPACT_IN_PLACE_MAX).await
    }

    async fn delete_pack_locations(&self, ids: &[ObjectId]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let keys: Vec<Vec<u8>> = ids.iter().map(|id| id.to_bytes().to_vec()).collect();
        sqlx::query("DELETE FROM pack_locations WHERE id = ANY($1)")
            .bind(keys)
            .execute(&self.pool)
            .await
            .map_err(|e| backend("forget pack locations", e))?;
        Ok(())
    }

    async fn index_objects(&self, repo: &str, objects: &[IndexedObject]) -> Result<()> {
        insert_objects(&self.pool, repo, objects).await
    }
    async fn missing_objects(&self, repo: &str, ids: &[ObjectId]) -> Result<Vec<ObjectId>> {
        let present: std::collections::HashSet<Vec<u8>> = self
            .repo_objects(repo, ids, "find missing")
            .await?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        Ok(subtract_present(ids, &present))
    }
    async fn object_sizes(&self, repo: &str, ids: &[ObjectId]) -> Result<std::collections::HashMap<ObjectId, u64>> {
        self.repo_objects(repo, ids, "object sizes")
            .await?
            .into_iter()
            .map(|(id, size)| Ok((id_from_db(&id)?, version_from_db(size)?)))
            .collect()
    }
    async fn put_changeset(&self, repo: &str, rec: &ChangesetRecord) -> Result<()> {
        self.put_changesets(repo, std::slice::from_ref(rec)).await
    }
    async fn put_changesets(&self, repo: &str, recs: &[ChangesetRecord]) -> Result<()> {
        insert_changesets(&self.pool, repo, recs).await
    }
    async fn get_changeset(&self, repo: &str, id: &ObjectId) -> Result<Option<ChangesetRecord>> {
        // From `repos`: no row means no such repo, NULL columns mean no such changeset
        type Row = (
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<i64>,
            Option<i64>,
            Option<Vec<u8>>,
        );
        let row: Option<Row> = sqlx::query_as(
            "SELECT c.cs_id, c.root_tree, c.parents, c.generation, c.fp_depth, c.fp_jump FROM repos r \
             LEFT JOIN changesets c ON c.repo_id = r.repo_id AND c.cs_id = $2 \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(id.to_bytes().to_vec())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get changeset", e))?;
        match row {
            None => Err(Error::RepoNotFound(repo.to_owned())),
            Some((Some(cs), Some(root), Some(parents), Some(generation), Some(depth), jump)) => {
                record_from_row((cs, root, parents, generation, depth, jump)).map(Some)
            }
            Some(_) => Ok(None),
        }
    }
    async fn get_changesets(&self, repo: &str, ids: &[ObjectId]) -> Result<Vec<ChangesetRecord>> {
        type Row = (
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<i64>,
            Option<i64>,
            Option<Vec<u8>>,
        );
        let id_bytes: Vec<Vec<u8>> = ids.iter().map(|id| id.to_bytes().to_vec()).collect();
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT c.cs_id, c.root_tree, c.parents, c.generation, c.fp_depth, c.fp_jump FROM repos r \
             LEFT JOIN changesets c ON c.repo_id = r.repo_id AND c.cs_id = ANY($2::bytea[]) \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(id_bytes)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("get changesets", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        rows.into_iter()
            .filter_map(|(cs, root, parents, generation, depth, jump)| {
                Some((cs?, root?, parents?, generation?, depth?, jump))
            })
            .map(record_from_row)
            .collect()
    }
    async fn changeset_ids_in_range(&self, repo: &str, lower: &ObjectId, upper: &ObjectId) -> Result<Vec<ObjectId>> {
        let repo_id = self.repo_id(repo).await?;
        sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT cs_id FROM changesets WHERE repo_id = $1 AND cs_id >= $2 AND cs_id <= $3 LIMIT 2",
        )
        .bind(repo_id)
        .bind(lower.to_bytes().to_vec())
        .bind(upper.to_bytes().to_vec())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("find changeset IDs", e))?
        .iter()
        .map(|id| id_from_db(id))
        .collect()
    }

    async fn changesets_below(&self, repo: &str, max_generation: u64, limit: usize) -> Result<Vec<ChangesetRecord>> {
        type Row = (
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<i64>,
            Option<i64>,
            Option<Vec<u8>>,
        );
        let sql = format!(
            "SELECT c.cs_id, c.root_tree, c.parents, c.generation, c.fp_depth, c.fp_jump FROM repos r \
             LEFT JOIN LATERAL ( \
               SELECT {CHANGESET_COLUMNS} FROM changesets \
               WHERE repo_id = r.repo_id AND generation <= $2 \
               ORDER BY generation DESC LIMIT $3 \
             ) c ON TRUE \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL"
        );
        let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(repo)
            .bind(version_to_db(max_generation.min(i64::MAX as u64))?)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
            .await
            .map_err(|e| backend("changesets below", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        rows.into_iter()
            .filter_map(|(cs, root, parents, generation, depth, jump)| {
                Some((cs?, root?, parents?, generation?, depth?, jump))
            })
            .map(record_from_row)
            .collect()
    }

    async fn repair_lineage(
        &self,
        repo: &str,
        id: &ObjectId,
        parents: &[ObjectId],
        fp_depth: u64,
        fp_jump: Option<ObjectId>,
    ) -> Result<()> {
        let n: i64 = sqlx::query_scalar(
            "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
             u AS ( \
               UPDATE changesets SET parents = $2, first_parent = $3, fp_depth = $4, fp_jump = $5 \
               FROM r WHERE changesets.repo_id = r.repo_id AND changesets.cs_id = $6 \
             ) \
             SELECT count(*) FROM r",
        )
        .bind(repo)
        .bind(ids_to_db(parents))
        .bind(parents.first().map(|p| p.to_bytes().to_vec()))
        .bind(version_to_db(fp_depth)?)
        .bind(fp_jump.map(|j| j.to_bytes().to_vec()))
        .bind(id.to_bytes().to_vec())
        .fetch_one(&self.pool)
        .await
        .map_err(|e| backend("repair lineage", e))?;
        repo_found(n, repo)
    }

    async fn index_paths(&self, repo: &str, cs: ObjectId, generation: u64, changes: &[PathChange]) -> Result<()> {
        self.index_paths_many(repo, &[(cs, generation, changes.to_vec())]).await
    }
    async fn index_paths_many(&self, repo: &str, entries: &[(ObjectId, u64, Vec<PathChange>)]) -> Result<()> {
        insert_paths(&self.pool, repo, entries).await
    }
    async fn path_history(
        &self,
        repo: &str,
        path: &str,
        max_generation: u64,
        limit: usize,
    ) -> Result<Vec<PathHistoryEntry>> {
        // 目录下的路径：区间 [path + "/", path + "0")，'0' 是 '/' 的下一个字符
        type Row = (Option<Vec<u8>>, Option<i64>, Option<String>, Option<bool>);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT h.cs_id, h.generation, h.path, h.deleted FROM repos r \
             LEFT JOIN LATERAL ( \
               SELECT cs_id, generation, path, deleted FROM path_changes \
               WHERE repo_id = r.repo_id AND (path = $2 OR (path >= $3 AND path < $4)) AND generation <= $5 \
               ORDER BY generation DESC, path LIMIT $6 \
             ) h ON TRUE \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(path)
        .bind(format!("{path}/"))
        .bind(format!("{path}0"))
        .bind(version_to_db(max_generation.min(i64::MAX as u64))?)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("path history", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        rows.into_iter()
            .filter_map(|(cs, generation, path, deleted)| Some((cs?, generation?, path?, deleted?)))
            .map(|(cs, generation, path, deleted)| {
                Ok(PathHistoryEntry {
                    cs: id_from_db(&cs)?,
                    generation: version_from_db(generation)?,
                    path,
                    deleted,
                })
            })
            .collect()
    }

    async fn path_commits(
        &self,
        repo: &str,
        path: &str,
        max_generation: u64,
        limit: usize,
    ) -> Result<PathCommitHistory> {
        type Row = (bool, Option<Vec<u8>>, Option<i64>);
        let mut file_paths: Vec<&str> = Vec::new();
        file_paths.push(path);
        file_paths.extend(ancestor_dirs(path));
        let rows: Vec<Row> = sqlx::query_as(
            "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
             hits AS ( \
               (SELECT dh.cs_id, dh.generation \
                FROM r \
                CROSS JOIN LATERAL ( \
                  SELECT d.cs_id, d.generation \
                  FROM dir_changes d \
                  WHERE d.repo_id = r.repo_id AND d.path = $2 AND d.generation <= $4 \
                  ORDER BY d.generation DESC, d.cs_id DESC \
                  LIMIT $5 \
                ) dh) \
               UNION \
               (SELECT h.cs_id, h.generation \
                FROM r \
                CROSS JOIN UNNEST($3::text[]) AS target(p) \
                CROSS JOIN LATERAL ( \
                  SELECT pc.cs_id, pc.generation \
                  FROM path_changes pc \
                  WHERE pc.repo_id = r.repo_id AND pc.path = target.p AND pc.generation <= $4 \
                  ORDER BY pc.generation DESC, pc.cs_id DESC \
                  LIMIT $5 \
                ) h) \
             ), \
             top_hits AS ( \
               SELECT cs_id, generation FROM hits \
               ORDER BY generation DESC, cs_id DESC \
               LIMIT $5 \
             ) \
             SELECT \
               CASE WHEN EXISTS(SELECT 1 FROM top_hits) THEN TRUE \
                    ELSE EXISTS(SELECT 1 FROM path_changes pc WHERE pc.repo_id = r.repo_id) \
               END AS has_index, \
               t.cs_id, \
               t.generation \
             FROM r \
             LEFT JOIN top_hits t ON TRUE \
             ORDER BY t.generation DESC NULLS LAST, t.cs_id DESC NULLS LAST",
        )
        .bind(repo)
        .bind(path)
        .bind(file_paths)
        .bind(version_to_db(max_generation.min(i64::MAX as u64))?)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("path commits", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        let indexed = rows[0].0;
        let commits = rows
            .into_iter()
            .filter_map(|(_, cs, g)| Some((cs?, g?)))
            .map(|(cs, g)| Ok((id_from_db(&cs)?, version_from_db(g)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok(PathCommitHistory { commits, indexed })
    }

    // The derived calls run once or more for each pushed commit, so each resolves the repo in the
    // same statement (one round trip, not two). A read starts from `repos` (no row: no such repo)
    // and a write returns whether the repo exists.
    async fn get_derived(&self, repo: &str, kind: &str, version: u32, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let row: Option<(i64, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT r.repo_id, d.value FROM repos r LEFT JOIN derived d ON d.repo_id = r.repo_id \
             AND d.kind = $2 AND d.version = $3 AND d.key = $4 WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(kind)
        .bind(i64::from(version))
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| backend("get derived", e))?;
        row.map(|(_, value)| value)
            .ok_or_else(|| Error::RepoNotFound(repo.to_owned()))
    }

    async fn get_derived_many(
        &self,
        repo: &str,
        kind: &str,
        version: u32,
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<Vec<u8>>>> {
        // Nothing to read: no round trip (the default implementation does not check the repo either)
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<(Option<Vec<u8>>, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT d.key, d.value FROM repos r LEFT JOIN derived d ON d.repo_id = r.repo_id \
             AND d.kind = $2 AND d.version = $3 AND d.key = ANY($4) WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .bind(kind)
        .bind(i64::from(version))
        .bind(keys)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("get derived", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        let found: HashMap<Vec<u8>, Vec<u8>> = rows.into_iter().filter_map(|(k, v)| Some((k?, v?))).collect();
        Ok(keys.iter().map(|k| found.get(k).cloned()).collect())
    }
    async fn put_derived(&self, repo: &str, kind: &str, version: u32, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_derived_many(repo, kind, version, &[(key.to_vec(), value.to_vec())])
            .await
    }
    async fn put_derived_many(
        &self,
        repo: &str,
        kind: &str,
        version: u32,
        entries: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<()> {
        insert_derived(&self.pool, repo, kind, version, entries).await
    }

    async fn put_derived_batches(&self, repo: &str, batches: &[DerivedWrite<'_>]) -> Result<()> {
        if batches.iter().all(|(_, _, entries)| entries.is_empty()) {
            return Ok(());
        }
        insert_derived_batches(&self.pool, repo, batches).await
    }

    /// One statement (implicit transaction, one round trip, one WAL flush) for all metadata
    /// writes of a window: all or nothing.
    async fn put_commit_batch(&self, repo: &str, batch: &CommitBatch<'_>) -> Result<()> {
        let (obj_ids, obj_sizes) = sorted_objects(batch.objects)?;
        let (paths, path_css, path_gens, path_deleted) = sorted_paths(batch.paths)?;
        let (dir_paths, dir_gens, dir_css) = sorted_dirs(batch.paths)?;
        let (cs_ids, cs_roots, cs_firsts, cs_gens, cs_parents, cs_depths, cs_jumps) = sorted_changesets(batch.records)?;
        let (der_kinds, der_vers, der_keys, der_vals) = sorted_derived_batches(batch.derived);
        let n: i64 = sqlx::query_scalar(
            "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
             i_obj AS ( \
               INSERT INTO objects_index (repo_id, id, size) \
               SELECT r.repo_id, u.id, u.size FROM r, UNNEST($2::bytea[], $3::int8[]) AS u (id, size) \
               ON CONFLICT (repo_id, id) DO NOTHING \
             ), \
             i_path AS ( \
               INSERT INTO path_changes (repo_id, path, cs_id, generation, deleted) \
               SELECT r.repo_id, u.p, u.cs, u.g, u.d \
               FROM r, UNNEST($4::text[], $5::bytea[], $6::int8[], $7::bool[]) AS u (p, cs, g, d) \
               ON CONFLICT (repo_id, path, generation, cs_id) DO NOTHING \
             ), \
             i_dir AS ( \
               INSERT INTO dir_changes (repo_id, path, generation, cs_id) \
               SELECT r.repo_id, u.p, u.g, u.cs \
               FROM r, UNNEST($8::text[], $9::int8[], $10::bytea[]) AS u (p, g, cs) \
               ON CONFLICT (repo_id, path, generation, cs_id) DO NOTHING \
             ), \
             i_cs AS ( \
               INSERT INTO changesets (repo_id, cs_id, root_tree, first_parent, generation, parents, fp_depth, fp_jump) \
               SELECT r.repo_id, u.cs, u.rt, u.fp, u.g, u.ps, u.fd, u.fj \
               FROM r, UNNEST($11::bytea[], $12::bytea[], $13::bytea[], $14::int8[], $15::bytea[], $16::int8[], \
                    $17::bytea[]) AS u (cs, rt, fp, g, ps, fd, fj) \
               ON CONFLICT (repo_id, cs_id) DO NOTHING \
             ), \
             i_der AS ( \
               INSERT INTO derived (repo_id, kind, version, key, value) \
               SELECT r.repo_id, u.knd, u.ver, u.k, u.v \
               FROM r, UNNEST($18::text[], $19::int4[], $20::bytea[], $21::bytea[]) AS u (knd, ver, k, v) \
               ON CONFLICT (repo_id, kind, version, key) DO NOTHING \
             ) \
             SELECT count(*) FROM r",
        )
        .bind(repo)
        .bind(obj_ids)
        .bind(obj_sizes)
        .bind(paths)
        .bind(path_css)
        .bind(path_gens)
        .bind(path_deleted)
        .bind(dir_paths)
        .bind(dir_gens)
        .bind(dir_css)
        .bind(cs_ids)
        .bind(cs_roots)
        .bind(cs_firsts)
        .bind(cs_gens)
        .bind(cs_parents)
        .bind(cs_depths)
        .bind(cs_jumps)
        .bind(der_kinds)
        .bind(der_vers)
        .bind(der_keys)
        .bind(der_vals)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| backend("put commit batch", e))?;
        repo_found(n, repo)
    }
    async fn list_refs(&self, repo: &str) -> Result<Vec<(String, RefState)>> {
        type Row = (Option<String>, Option<Vec<u8>>, Option<i64>);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT rf.name, rf.target, rf.version FROM repos r \
             LEFT JOIN refs rf ON rf.repo_id = r.repo_id \
             WHERE r.name = $1 AND r.deleted_at_ms IS NULL",
        )
        .bind(repo)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| backend("list refs", e))?;
        if rows.is_empty() {
            return Err(Error::RepoNotFound(repo.to_owned()));
        }
        let mut refs = rows
            .into_iter()
            .filter_map(|(name, target, version)| Some((name?, target?, version?)))
            .map(|(name, target, version)| {
                Ok((
                    name,
                    RefState {
                        target: id_from_db(&target)?,
                        version: version_from_db(version)?,
                    },
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        // 按字节序排序，不受数据库 collation 影响
        refs.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        Ok(refs)
    }
}

// The statements below take an executor, so a single call and a transaction share them.
fn sorted_objects(objects: &[IndexedObject]) -> Result<(Vec<Vec<u8>>, Vec<i64>)> {
    let mut sorted: Vec<IndexedObject> = objects.to_vec();
    sorted.sort_unstable_by_key(|o| o.id.to_bytes());
    sorted.dedup_by_key(|o| o.id);
    let ids: Vec<Vec<u8>> = sorted.iter().map(|o| o.id.to_bytes().to_vec()).collect();
    let sizes = sorted.iter().map(|o| size_to_db(o.size)).collect::<Result<Vec<_>>>()?;
    Ok((ids, sizes))
}

async fn insert_objects(ex: impl sqlx::PgExecutor<'_>, repo: &str, objects: &[IndexedObject]) -> Result<()> {
    let (ids, sizes) = sorted_objects(objects)?;
    let sql = repo_insert(
        "objects_index (repo_id, id, size)",
        "u.id, u.size FROM r, UNNEST($2::bytea[], $3::int8[]) AS u (id, size)",
        "ON CONFLICT (repo_id, id) DO NOTHING",
    );
    let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(repo)
        .bind(ids)
        .bind(sizes)
        .fetch_one(ex)
        .await
        .map_err(|e| backend("index objects", e))?;
    repo_found(n, repo)
}

type ChangesetColumns = (
    Vec<Vec<u8>>,
    Vec<Vec<u8>>,
    Vec<Option<Vec<u8>>>,
    Vec<i64>,
    Vec<Vec<u8>>,
    Vec<i64>,
    Vec<Option<Vec<u8>>>,
);

fn sorted_changesets(recs: &[ChangesetRecord]) -> Result<ChangesetColumns> {
    let mut sorted: Vec<&ChangesetRecord> = recs.iter().collect();
    sorted.sort_by_key(|r| r.id.to_bytes());
    let n = sorted.len();
    let (mut ids, mut roots, mut firsts, mut gens, mut parents, mut depths, mut jumps) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    for r in sorted {
        ids.push(r.id.to_bytes().to_vec());
        roots.push(r.root_tree.to_bytes().to_vec());
        firsts.push(r.first_parent().map(|p| p.to_bytes().to_vec()));
        gens.push(version_to_db(r.generation)?);
        parents.push(ids_to_db(&r.parents));
        depths.push(version_to_db(r.fp_depth)?);
        jumps.push(r.fp_jump.map(|j| j.to_bytes().to_vec()));
    }
    Ok((ids, roots, firsts, gens, parents, depths, jumps))
}

async fn insert_changesets(ex: impl sqlx::PgExecutor<'_>, repo: &str, recs: &[ChangesetRecord]) -> Result<()> {
    let (ids, roots, firsts, gens, parents, depths, jumps) = sorted_changesets(recs)?;
    let sql = repo_insert(
        "changesets (repo_id, cs_id, root_tree, first_parent, generation, parents, fp_depth, fp_jump)",
        "u.* FROM r, UNNEST($2::bytea[], $3::bytea[], $4::bytea[], $5::int8[], $6::bytea[], $7::int8[], \
             $8::bytea[]) AS u",
        "ON CONFLICT (repo_id, cs_id) DO NOTHING",
    );
    let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(repo)
        .bind(ids)
        .bind(roots)
        .bind(firsts)
        .bind(gens)
        .bind(parents)
        .bind(depths)
        .bind(jumps)
        .fetch_one(ex)
        .await
        .map_err(|e| backend("put changesets", e))?;
    repo_found(n, repo)
}

type PathColumns = (Vec<String>, Vec<Vec<u8>>, Vec<i64>, Vec<bool>);

fn sorted_paths(entries: &[(ObjectId, u64, Vec<PathChange>)]) -> Result<PathColumns> {
    let total: usize = entries.iter().map(|(_, _, c)| c.len()).sum();
    let mut rows: Vec<(&str, i64, ObjectId, bool)> = Vec::with_capacity(total);
    for (cs, generation, changes) in entries {
        let generation = version_to_db(*generation)?;
        for c in changes {
            rows.push((c.path.as_str(), generation, *cs, c.deleted));
        }
    }
    // Primary key is (repo_id, path COLLATE "C", generation, cs_id): sort to match it.
    rows.sort_unstable_by(|a, b| {
        a.0.as_bytes()
            .cmp(b.0.as_bytes())
            .then(a.1.cmp(&b.1))
            .then(a.2.to_bytes().cmp(&b.2.to_bytes()))
    });
    let (mut paths, mut css, mut gens, mut deleted) = (
        Vec::with_capacity(rows.len()),
        Vec::with_capacity(rows.len()),
        Vec::with_capacity(rows.len()),
        Vec::with_capacity(rows.len()),
    );
    for (p, g, cs, del) in rows {
        paths.push(p.to_owned());
        css.push(cs.to_bytes().to_vec());
        gens.push(g);
        deleted.push(del);
    }
    Ok((paths, css, gens, deleted))
}

type DirColumns = (Vec<String>, Vec<i64>, Vec<Vec<u8>>);

fn sorted_dirs(entries: &[(ObjectId, u64, Vec<PathChange>)]) -> Result<DirColumns> {
    let mut rows: Vec<(&str, i64, ObjectId)> = Vec::new();
    for (cs, generation, changes) in entries {
        let generation = version_to_db(*generation)?;
        for c in changes {
            for dir in ancestor_dirs(&c.path) {
                rows.push((dir, generation, *cs));
            }
        }
    }
    // Primary key is (repo_id, path COLLATE "C", generation, cs_id): sort and dedup to match it.
    rows.sort_unstable_by(|a, b| {
        a.0.as_bytes()
            .cmp(b.0.as_bytes())
            .then(a.1.cmp(&b.1))
            .then(a.2.to_bytes().cmp(&b.2.to_bytes()))
    });
    rows.dedup();
    let (mut paths, mut gens, mut css) = (
        Vec::with_capacity(rows.len()),
        Vec::with_capacity(rows.len()),
        Vec::with_capacity(rows.len()),
    );
    for (p, g, cs) in rows {
        paths.push(p.to_owned());
        gens.push(g);
        css.push(cs.to_bytes().to_vec());
    }
    Ok((paths, gens, css))
}

async fn insert_paths(
    ex: impl sqlx::PgExecutor<'_>,
    repo: &str,
    entries: &[(ObjectId, u64, Vec<PathChange>)],
) -> Result<()> {
    let (paths, css, gens, deleted) = sorted_paths(entries)?;
    let (dir_paths, dir_gens, dir_css) = sorted_dirs(entries)?;
    let n: i64 = sqlx::query_scalar(
        "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
         i_path AS ( \
           INSERT INTO path_changes (repo_id, path, cs_id, generation, deleted) \
           SELECT r.repo_id, u.p, u.cs, u.g, u.d \
           FROM r, UNNEST($2::text[], $3::bytea[], $4::int8[], $5::bool[]) AS u (p, cs, g, d) \
           ON CONFLICT (repo_id, path, generation, cs_id) DO NOTHING \
         ), \
         i_dir AS ( \
           INSERT INTO dir_changes (repo_id, path, generation, cs_id) \
           SELECT r.repo_id, u.p, u.g, u.cs \
           FROM r, UNNEST($6::text[], $7::int8[], $8::bytea[]) AS u (p, g, cs) \
           ON CONFLICT (repo_id, path, generation, cs_id) DO NOTHING \
         ) \
         SELECT count(*) FROM r",
    )
    .bind(repo)
    .bind(paths)
    .bind(css)
    .bind(gens)
    .bind(deleted)
    .bind(dir_paths)
    .bind(dir_gens)
    .bind(dir_css)
    .fetch_one(ex)
    .await
    .map_err(|e| backend("index paths", e))?;
    repo_found(n, repo)
}

async fn insert_derived(
    ex: impl sqlx::PgExecutor<'_>,
    repo: &str,
    kind: &str,
    version: u32,
    entries: &[(Vec<u8>, Vec<u8>)],
) -> Result<()> {
    let mut rows: Vec<(usize, &[u8], &[u8])> = entries
        .iter()
        .enumerate()
        .map(|(i, (k, v))| (i, k.as_slice(), v.as_slice()))
        .collect();
    // Sort by PK `key`, preserving first occurrence on duplicates.
    rows.sort_by(|a, b| a.1.cmp(b.1).then(a.0.cmp(&b.0)));
    rows.dedup_by(|a, b| a.1 == b.1);
    let (keys, values): (Vec<&[u8]>, Vec<&[u8]>) = rows.into_iter().map(|(_, k, v)| (k, v)).unzip();
    let sql = repo_insert(
        "derived (repo_id, kind, version, key, value)",
        "$2, $3, u.k, u.v FROM r, UNNEST($4::bytea[], $5::bytea[]) AS u (k, v)",
        "ON CONFLICT (repo_id, kind, version, key) DO NOTHING",
    );
    let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(repo)
        .bind(kind)
        .bind(i64::from(version))
        .bind(keys)
        .bind(values)
        .fetch_one(ex)
        .await
        .map_err(|e| backend("put derived", e))?;
    repo_found(n, repo)
}

type DerivedBatchColumns<'a> = (Vec<&'a str>, Vec<i32>, Vec<&'a [u8]>, Vec<&'a [u8]>);
type DerivedRow<'a> = (usize, &'a str, i32, &'a [u8], &'a [u8]);

fn sorted_derived_batches<'a>(batches: &'a [DerivedWrite<'a>]) -> DerivedBatchColumns<'a> {
    let total: usize = batches.iter().map(|(_, _, e)| e.len()).sum();
    let mut rows: Vec<DerivedRow<'a>> = Vec::with_capacity(total);
    let mut seq = 0usize;
    for (kind, version, entries) in batches {
        let ver = i32::try_from(*version).unwrap_or(i32::MAX);
        for (k, v) in entries {
            rows.push((seq, *kind, ver, k.as_slice(), v.as_slice()));
            seq += 1;
        }
    }
    // Primary key is (repo_id, kind, version, key): sort to match it, keeping first on duplicates.
    rows.sort_by(|a, b| {
        a.1.as_bytes()
            .cmp(b.1.as_bytes())
            .then(a.2.cmp(&b.2))
            .then(a.3.cmp(b.3))
            .then(a.0.cmp(&b.0))
    });
    rows.dedup_by(|a, b| a.1 == b.1 && a.2 == b.2 && a.3 == b.3);
    let n = rows.len();
    let (mut kinds, mut versions, mut keys, mut values) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    for (_, kind, ver, k, v) in rows {
        kinds.push(kind);
        versions.push(ver);
        keys.push(k);
        values.push(v);
    }
    (kinds, versions, keys, values)
}

async fn insert_derived_batches(ex: impl sqlx::PgExecutor<'_>, repo: &str, batches: &[DerivedWrite<'_>]) -> Result<()> {
    let (kinds, versions, keys, values) = sorted_derived_batches(batches);
    let sql = repo_insert(
        "derived (repo_id, kind, version, key, value)",
        "u.knd, u.ver, u.k, u.v FROM r, UNNEST($2::text[], $3::int4[], $4::bytea[], $5::bytea[]) AS u (knd, ver, k, v)",
        "ON CONFLICT (repo_id, kind, version, key) DO NOTHING",
    );
    let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(repo)
        .bind(kinds)
        .bind(versions)
        .bind(keys)
        .bind(values)
        .fetch_one(ex)
        .await
        .map_err(|e| backend("put derived", e))?;
    repo_found(n, repo)
}

/// One statement that inserts rows for the live repo named by `$1` (CTE `r`) and returns the number of
/// matching repos, 0 or 1. Per-commit writes use it: one round trip and no transaction. UNNEST arrays
/// keep one statement shape for any row count, so there is no new prepare and no bind limit.
fn repo_insert(target: &str, select: &str, conflict: &str) -> String {
    format!(
        "WITH r AS (SELECT repo_id FROM repos WHERE name = $1 AND deleted_at_ms IS NULL), \
         i AS (INSERT INTO {target} SELECT r.repo_id, {select} {conflict}) SELECT count(*) FROM r"
    )
}

fn repo_found(n: i64, repo: &str) -> Result<()> {
    if n == 0 {
        return Err(Error::RepoNotFound(repo.to_owned()));
    }
    Ok(())
}

/// PG 测试：需要环境变量 `SCION_TEST_PG_URL`（CI 中由 PostgreSQL 服务容器提供）；
/// 未设置时跳过。每个测试使用独立的 schema，互不干扰。
#[cfg(test)]
mod tests {
    use super::*;
    use scion_store::testsuite;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    async fn fresh() -> Option<PgMetaStore> {
        let url = std::env::var("SCION_TEST_PG_URL").ok()?;
        static N: AtomicU32 = AtomicU32::new(0);
        let schema = format!("t{}_{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed));
        let admin = PgPool::connect(&url).await.expect("connect admin");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .expect("create schema");
        let opts = PgConnectOptions::from_str(&url)
            .expect("url")
            .options([("search_path", schema.as_str())]);
        Some(PgMetaStore::connect_with(opts).await.expect("connect"))
    }

    macro_rules! pg_or_skip {
        () => {
            match fresh().await {
                Some(s) => s,
                None => {
                    eprintln!("SCION_TEST_PG_URL not set; skipping");
                    return;
                }
            }
        };
    }

    /// After a repack rewrote every location, compaction returns the space the old ones took,
    /// rewriting the table in place when it is small and only vacuuming it otherwise.
    #[tokio::test]
    async fn compact_after_repack_returns_replaced_locations() {
        let s = pg_or_skip!();
        let objs = |at: u64| -> Vec<PackedObject> {
            (0..5_000u32)
                .map(|i| PackedObject {
                    id: ObjectId::of_blob(&i.to_le_bytes()),
                    offset: at + u64::from(i),
                    len: 1,
                    base: None,
                })
                .collect()
        };
        let size = async || -> i64 {
            sqlx::query_scalar("SELECT pg_total_relation_size('pack_locations')")
                .fetch_one(&s.pool)
                .await
                .expect("size")
        };
        s.put_pack_locations(&[1; 32], &objs(10)).await.expect("import");
        // An import writes many small packs, which the repack replaces
        let small: Vec<[u8; 32]> = (0..2_000u16)
            .map(|i| {
                let mut name = [9; 32];
                name[..2].copy_from_slice(&i.to_le_bytes());
                name
            })
            .collect();
        for name in &small {
            s.put_pack_locations(name, &objs(30)[..1]).await.expect("small pack");
        }
        s.put_pack_locations(&[2; 32], &objs(20)).await.expect("repack");
        s.delete_packs(&small).await.expect("prune");
        let packs_size = async || -> i64 {
            sqlx::query_scalar("SELECT pg_total_relation_size('packs')")
                .fetch_one(&s.pool)
                .await
                .expect("size")
        };
        let packs_before = packs_size().await;
        let before = size().await;
        // Too large to rewrite: vacuumed and reindexed only
        s.compact(0).await.expect("compact large");
        // An interrupted index rebuild leaves an invalid index, which compaction drops
        for q in ["CREATE TABLE dup (v INT)", "INSERT INTO dup VALUES (1), (1)"] {
            sqlx::query(q).execute(&s.pool).await.expect(q);
        }
        sqlx::query("CREATE UNIQUE INDEX CONCURRENTLY dup_ccnew ON dup (v)")
            .execute(&s.pool)
            .await
            .expect_err("duplicates");
        s.compact_after_repack().await.expect("compact");
        let after = size().await;
        assert!(after * 10 < before * 7, "{after} of {before} bytes");
        let packs_after = packs_size().await;
        assert!(
            packs_after * 2 < packs_before,
            "packs: {packs_after} of {packs_before} bytes"
        );
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_class WHERE relname = 'dup_ccnew'")
            .fetch_one(&s.pool)
            .await
            .expect("count");
        assert_eq!(left, 0);
        let ids: Vec<ObjectId> = objs(0).iter().map(|o| o.id).collect();
        let got = s.pack_locations(&ids).await.expect("lookup");
        assert_eq!(got.len(), ids.len());
        assert!(got.values().all(|l| l.pack == [2; 32] && l.offset >= 20));
    }

    /// 0022 backfills dir_changes from pre-existing path_changes rows.
    #[tokio::test]
    async fn upgrade_backfills_dir_changes() {
        let Ok(url) = std::env::var("SCION_TEST_PG_URL") else {
            eprintln!("SCION_TEST_PG_URL not set; skipping");
            return;
        };
        static N: AtomicU32 = AtomicU32::new(0);
        let schema = format!("dirup{}_{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed));
        let admin = PgPool::connect(&url).await.expect("connect admin");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .expect("create schema");
        let opts = PgConnectOptions::from_str(&url)
            .expect("url")
            .options([("search_path", schema.as_str())]);
        let before = sqlx::migrate::Migrator {
            migrations: MIGRATOR
                .migrations
                .iter()
                .filter(|m| m.version <= 21)
                .cloned()
                .collect::<Vec<_>>()
                .into(),
            ..sqlx::migrate::Migrator::DEFAULT
        };
        let cs1 = ObjectId::hash(scion_object::ObjectKind::Changeset, b"c1");
        let cs2 = ObjectId::hash(scion_object::ObjectKind::Changeset, b"c2");
        {
            let pool = PgPool::connect_with(opts.clone()).await.expect("open");
            before.run(&pool).await.expect("migrate to 0021");
            sqlx::query("INSERT INTO repos (repo_id, name, created_at_ms) VALUES (1, 'r', 0)")
                .execute(&pool)
                .await
                .expect("repo");
            sqlx::query(
                "INSERT INTO path_changes (repo_id, path, cs_id, generation, deleted) \
                 VALUES (1, 'a/b/c.rs', $1, 4, FALSE), (1, 'a/b/d.rs', $1, 4, FALSE), (1, 'a/x.rs', $2, 7, TRUE)",
            )
            .bind(cs1.to_bytes().to_vec())
            .bind(cs2.to_bytes().to_vec())
            .execute(&pool)
            .await
            .expect("insert paths");
            pool.close().await;
        }
        let s = PgMetaStore::connect_with(opts).await.expect("upgrade");
        let da = s.path_commits("r", "a", u64::MAX >> 1, 10).await.expect("dir a");
        assert_eq!((da.indexed, da.commits), (true, vec![(cs2, 7), (cs1, 4)]));
        let dab = s.path_commits("r", "a/b", u64::MAX >> 1, 10).await.expect("dir a/b");
        assert_eq!((dab.indexed, dab.commits), (true, vec![(cs1, 4)]));
    }

    /// 从 M1 升级：parents 为空、只有 first_parent 的旧行被修复，跳表被标记为未知；
    /// 没有旧行的仓库不受影响。
    #[tokio::test]
    async fn upgrade_restores_parents_of_m1_rows() {
        let Ok(url) = std::env::var("SCION_TEST_PG_URL") else {
            eprintln!("SCION_TEST_PG_URL not set; skipping");
            return;
        };
        static N: AtomicU32 = AtomicU32::new(0);
        let schema = format!("up{}_{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed));
        let admin = PgPool::connect(&url).await.expect("connect admin");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .expect("create schema");
        let opts = PgConnectOptions::from_str(&url)
            .expect("url")
            .options([("search_path", schema.as_str())]);
        let before = sqlx::migrate::Migrator {
            migrations: MIGRATOR
                .migrations
                .iter()
                .filter(|m| m.version <= 7)
                .cloned()
                .collect::<Vec<_>>()
                .into(),
            ..sqlx::migrate::Migrator::DEFAULT
        };
        let id = |s: &[u8]| ObjectId::hash(scion_object::ObjectKind::Changeset, s);
        let (a, b, c, d) = (id(b"a"), id(b"b"), id(b"c"), id(b"d"));
        {
            let pool = PgPool::connect_with(opts.clone()).await.expect("open");
            before.run(&pool).await.expect("migrate to 0007");
            sqlx::query("INSERT INTO repos (repo_id, name, created_at_ms) VALUES (1, 'old', 0), (2, 'new', 0)")
                .execute(&pool)
                .await
                .expect("repos");
            // old：M1 写入的行（父提交只在 first_parent），深度已被错误地算成 1
            // new：M2 写入的正确数据
            for (repo, cs, first, parents, depth) in [
                (1, a, None, vec![], 1),
                (1, b, Some(a), vec![], 1),
                (2, c, None, vec![], 1),
                (2, d, Some(c), c.to_bytes().to_vec(), 2),
            ] {
                sqlx::query(
                    "INSERT INTO changesets (repo_id, cs_id, root_tree, first_parent, generation, parents, fp_depth) \
                     VALUES ($1, $2, $6, $3, 1, $4, $5)",
                )
                .bind(repo as i64)
                .bind(cs.to_bytes().to_vec())
                .bind(first.map(|f: ObjectId| f.to_bytes().to_vec()))
                .bind(parents)
                .bind(depth as i64)
                .bind(cs.to_bytes().to_vec())
                .execute(&pool)
                .await
                .expect("row");
            }
            pool.close().await;
        }
        let s = PgMetaStore::connect_with(opts).await.expect("upgrade");
        let get = |repo: &'static str, cs| {
            let s = &s;
            async move {
                let r = s.get_changeset(repo, &cs).await.expect("ok").expect("rec");
                (r.parents, r.fp_depth)
            }
        };
        assert_eq!(get("old", b).await, (vec![a], 0), "parent restored, skip unknown");
        assert_eq!(get("old", a).await, (vec![], 0), "whole repo marked for reindex");
        assert_eq!(get("new", d).await, (vec![c], 2), "untouched");
        assert_eq!(get("new", c).await, (vec![], 1), "untouched");
    }

    #[tokio::test]
    async fn conformance_meta() {
        let s = pg_or_skip!();
        testsuite::meta_store(&s).await;
    }

    #[tokio::test]
    async fn conformance_object_index() {
        let s = pg_or_skip!();
        testsuite::object_index(&s).await;
    }

    #[tokio::test]
    async fn index_objects_large_batch_spans_chunks() {
        let s = pg_or_skip!();
        s.create_repo("r").await.expect("create");
        let objs: Vec<_> = (0..1_234u32)
            .map(|i| IndexedObject {
                id: ObjectId::of_blob(&i.to_le_bytes()),
                size: u64::from(i),
            })
            .collect();
        s.index_objects("r", &objs).await.expect("index");
        let mut ids: Vec<_> = objs.iter().map(|o| o.id).collect();
        let extra = ObjectId::of_blob(b"extra");
        ids.push(extra);
        assert_eq!(s.missing_objects("r", &ids).await, Ok(vec![extra]));
    }

    #[tokio::test]
    async fn index_objects_size_overflow_rejected() {
        let s = pg_or_skip!();
        s.create_repo("r").await.expect("create");
        let o = IndexedObject {
            id: ObjectId::of_blob(b"x"),
            size: u64::MAX,
        };
        assert!(matches!(s.index_objects("r", &[o]).await, Err(Error::Backend(_))));
    }

    #[tokio::test]
    async fn conformance_changesets_and_refs() {
        let s = pg_or_skip!();
        testsuite::changesets_and_refs(&s).await;
    }

    #[tokio::test]
    async fn conformance_pack_locations() {
        let s = pg_or_skip!();
        testsuite::pack_locations(&s).await;
    }

    #[tokio::test]
    async fn conformance_derived() {
        let s = pg_or_skip!();
        testsuite::derived(&s).await;
    }

    #[tokio::test]
    async fn conformance_landing() {
        let s = pg_or_skip!();
        testsuite::landing(&s).await;
    }

    #[tokio::test]
    async fn conformance_leases() {
        let s = pg_or_skip!();
        testsuite::leases(&s).await;
        testsuite::tokens_and_settings(&s).await;
        testsuite::orgs_and_members(&s).await;
        testsuite::redactions(&s).await;
        testsuite::repo_admin(&s).await;
        testsuite::ref_events(&s).await;
        testsuite::ref_log(&s).await;
        testsuite::tag_annotations(&s).await;
    }

    #[tokio::test]
    async fn conformance_batch_writes() {
        let s = pg_or_skip!();
        testsuite::batch_writes(&s).await;
    }

    #[tokio::test]
    async fn conformance_commit_batch() {
        let s = pg_or_skip!();
        testsuite::commit_batch(&s).await;
    }

    #[tokio::test]
    async fn conformance_history_index() {
        let s = pg_or_skip!();
        testsuite::history_index(&s).await;
    }

    #[tokio::test]
    async fn conformance_fp_skip_chain() {
        let s = pg_or_skip!();
        testsuite::fp_skip_chain(&s).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn conformance_concurrent_cas() {
        let s = pg_or_skip!();
        testsuite::concurrent_cas(Arc::new(s)).await;
    }

    #[tokio::test]
    async fn cas_appends_ref_log_and_rejects_overflow() {
        let s = pg_or_skip!();
        s.create_repo("r").await.expect("create");
        let a = ObjectId::hash(scion_object::ObjectKind::Changeset, b"a");
        s.cas_ref("r", "main", RefExpect::Absent, a).await.expect("v1");
        let _ = s
            .cas_ref("r", "main", RefExpect::Version(9), a)
            .await
            .expect_err("stale");
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM ref_log")
            .fetch_one(&s.pool)
            .await
            .expect("q");
        assert_eq!(n, 1);
        assert!(matches!(
            s.cas_ref("r", "main", RefExpect::Version(u64::MAX), a).await,
            Err(Error::Backend(_))
        ));
    }

    #[tokio::test]
    async fn closed_pool_reports_backend_errors() {
        let s = pg_or_skip!();
        s.create_repo("r").await.expect("create");
        s.pool.close().await;
        let id = ObjectId::hash(scion_object::ObjectKind::Changeset, b"a");
        assert!(matches!(s.create_repo("x").await, Err(Error::Backend(_))));
        assert!(matches!(s.repo_exists("r").await, Err(Error::Backend(_))));
        assert!(matches!(s.list_repos().await, Err(Error::Backend(_))));
        assert!(matches!(
            s.cas_ref("r", "m", RefExpect::Absent, id).await,
            Err(Error::Backend(_))
        ));
        let backend = |r: Result<()>| matches!(r, Err(Error::Backend(_)));
        assert!(backend(s.create_repo_with(&RepoInfo::new("y", 1)).await));
        assert!(matches!(s.get_repo("r").await, Err(Error::Backend(_))));
        assert!(matches!(
            s.list_repo_infos(&RepoFilter::default()).await,
            Err(Error::Backend(_))
        ));
        assert!(matches!(
            s.update_repo("r", &RepoPatch::default()).await,
            Err(Error::Backend(_))
        ));
        assert!(backend(s.delete_repo("r", 1).await));
        assert!(backend(s.restore_repo("r").await));
        assert!(matches!(s.purge_repo("r", 1).await, Err(Error::Backend(_))));
        assert!(backend(s.fork_repo("r", "f", 1).await));
        assert!(backend(s.delete_ref("r", "m", None).await));
        assert!(matches!(s.name_taken("r").await, Error::Backend(_)));
    }

    #[tokio::test]
    async fn connect_bad_url_fails() {
        assert!(matches!(
            PgMetaStore::connect("postgres://[bad").await.map(|_| ()),
            Err(Error::Backend(_))
        ));
    }

    #[tokio::test]
    async fn single_statement_land_and_delete_preserve_atomicity_and_dedup() {
        let s = pg_or_skip!();
        s.create_repo("r").await.expect("create");
        let cs = |n: u8| ObjectId::hash(scion_object::ObjectKind::Changeset, &[n]);
        let change = |cid: u8, orig: u8, landed: u8, ver: u64| LandedChange {
            change_id: [cid; 16],
            changeset: cs(orig),
            landed: cs(landed),
            ref_version: ver,
        };
        let req = |id: &str, fp: &[u8], resp: &[u8]| IdempotencyRecord {
            request_id: id.to_owned(),
            fingerprint: fp.to_vec(),
            response: resp.to_vec(),
            created_at_ms: 1_000,
        };

        // Empty put_commit_batch still checks repo existence and succeeds on a live repo.
        let empty = CommitBatch {
            objects: &[],
            paths: &[],
            records: &[],
            derived: &[],
        };
        s.put_commit_batch("r", &empty).await.expect("empty batch");
        assert!(matches!(
            s.put_commit_batch("missing", &empty).await,
            Err(Error::RepoNotFound(_))
        ));

        // Create ref with duplicate change_id and request_id in the same batch: first entry wins.
        let st = s
            .land_commit_as(
                "r",
                "main",
                RefExpect::Absent,
                cs(1),
                &[change(1, 1, 10, 1), change(1, 2, 20, 1), change(2, 3, 30, 1)],
                &[req("req-1", b"fp-a", b"resp-a"), req("req-1", b"fp-b", b"resp-b")],
                "alice",
            )
            .await
            .expect("create");
        assert_eq!(st.version, 1);
        let mut landed = s
            .landed_changes("r", "main", &[[1; 16], [2; 16]])
            .await
            .expect("landed");
        landed.sort_by_key(|c| c.change_id);
        assert_eq!(landed, vec![change(1, 1, 10, 1), change(2, 3, 30, 1)]);
        assert_eq!(
            s.get_idempotency("r", "req-1").await.expect("idemp"),
            Some(req("req-1", b"fp-a", b"resp-a"))
        );

        // Advance ref and check ref_events captures old_target and ref_log captures actor.
        let st2 = s
            .land_commit_as(
                "r",
                "main",
                RefExpect::Version(1),
                cs(2),
                &[change(3, 4, 40, 2)],
                &[],
                "bob",
            )
            .await
            .expect("advance");
        assert_eq!(st2.version, 2);
        let seq_before = s.ref_event_bounds().await.expect("bounds").1;

        // Version mismatch must not increment ref_event_seq or write landed/idempotency/ref_log.
        let err = s
            .land_commit_as(
                "r",
                "main",
                RefExpect::Version(1),
                cs(3),
                &[change(9, 9, 90, 2)],
                &[req("req-fail", b"fp", b"resp")],
                "mallory",
            )
            .await;
        assert!(matches!(err, Err(Error::RefVersionMismatch { current: Some(2), .. })));
        assert_eq!(s.ref_event_bounds().await.expect("bounds").1, seq_before);
        assert!(
            s.landed_changes("r", "main", &[[9; 16]])
                .await
                .expect("none")
                .is_empty()
        );
        assert_eq!(s.get_idempotency("r", "req-fail").await.expect("none"), None);
        let log = s.ref_log("r", "main", None, 10).await.expect("log");
        assert_eq!(log.len(), 2);
        assert_eq!(log[0].actor, "bob");
        assert_eq!(log[1].actor, "alice");
        let events = s.list_ref_events(0, 10, Some("r")).await.expect("events");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].old_target, None);
        assert_eq!(events[1].old_target, Some(cs(1)));
        assert_eq!(events[1].new_target, Some(cs(2)));

        // Delete with wrong version leaves ref_event_seq and ref_log untouched; right version cleans all.
        let del_err = s.delete_ref("r", "main", Some(1)).await;
        assert!(matches!(
            del_err,
            Err(Error::RefVersionMismatch { current: Some(2), .. })
        ));
        assert_eq!(s.ref_event_bounds().await.expect("bounds").1, seq_before);
        s.delete_ref("r", "main", Some(2)).await.expect("delete");
        assert_eq!(s.get_ref("r", "main").await.expect("gone"), None);
        assert!(s.ref_log("r", "main", None, 10).await.expect("cleared").is_empty());
        assert_eq!(s.ref_event_bounds().await.expect("bounds").1, seq_before + 1);
    }
}
