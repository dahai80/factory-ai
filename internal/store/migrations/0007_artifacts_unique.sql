-- 0007: artifacts supersede (BP-11 drill finding). Pre-M4 re-dispatches
-- INSERTed one artifacts row per run, so (project_id, stage, rel_path)
-- duplicates accumulated and gate evaluation (findOneArtifact) failed closed
-- on the ambiguity, permanently blocking transitions. Write-back now
-- supersedes (UPDATE-then-INSERT in dispatch.insertArtifactRow); this
-- migration dedupes historical rows (keeping the newest per key) and pins
-- the invariant with a unique index.
DELETE FROM artifacts
WHERE rowid NOT IN (
    SELECT MAX(rowid) FROM artifacts GROUP BY project_id, stage, rel_path
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_artifacts_unique_output
    ON artifacts (project_id, stage, rel_path);
