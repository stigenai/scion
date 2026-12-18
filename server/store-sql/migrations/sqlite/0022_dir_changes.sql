-- Ancestor directories touched by each commit, one row per (repo_id, dir, generation, cs_id).
-- Exact equality on (repo_id, path) lets directory history queries read in generation DESC order
-- directly from the primary key instead of scanning and sorting every descendant file row.
CREATE TABLE dir_changes (
    repo_id    INTEGER NOT NULL REFERENCES repos (repo_id),
    path       TEXT    NOT NULL,
    generation INTEGER NOT NULL,
    cs_id      BLOB    NOT NULL,
    PRIMARY KEY (repo_id, path, generation, cs_id)
) WITHOUT ROWID;

-- Backfill existing path_changes rows on upgrade.
WITH RECURSIVE dirs(repo_id, path, rest, generation, cs_id) AS (
    SELECT repo_id,
           substr(path, 1, instr(path, '/') - 1),
           substr(path, instr(path, '/') + 1),
           generation,
           cs_id
    FROM path_changes
    WHERE instr(path, '/') > 0
    UNION ALL
    SELECT repo_id,
           path || '/' || substr(rest, 1, instr(rest, '/') - 1),
           substr(rest, instr(rest, '/') + 1),
           generation,
           cs_id
    FROM dirs
    WHERE instr(rest, '/') > 0
)
INSERT OR IGNORE INTO dir_changes (repo_id, path, generation, cs_id)
SELECT repo_id, path, generation, cs_id FROM dirs;
