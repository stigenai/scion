-- Ancestor directories touched by each commit, one row per (repo_id, dir, generation, cs_id).
-- Exact equality on (repo_id, path) lets directory history queries read in generation DESC order
-- via a backward index-only scan instead of scanning and sorting every descendant file row.
CREATE TABLE dir_changes (
    repo_id    BIGINT NOT NULL REFERENCES repos (repo_id),
    path       TEXT   COLLATE "C" NOT NULL,
    generation BIGINT NOT NULL,
    cs_id      BYTEA  NOT NULL,
    PRIMARY KEY (repo_id, path, generation, cs_id)
);

-- Backfill existing path_changes rows on upgrade.
INSERT INTO dir_changes (repo_id, path, generation, cs_id)
SELECT DISTINCT
    pc.repo_id,
    array_to_string(parts[1:lvl], '/'),
    pc.generation,
    pc.cs_id
FROM path_changes pc,
     LATERAL string_to_array(pc.path, '/') AS parts,
     LATERAL generate_series(1, array_length(parts, 1) - 1) AS lvl
ON CONFLICT (repo_id, path, generation, cs_id) DO NOTHING;
