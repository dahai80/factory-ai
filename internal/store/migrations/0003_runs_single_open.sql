-- M2 runs hardening: at most one open (pending/running) run per project+stage.
-- The application duplicate guard in dispatch.Dispatch is check-then-insert;
-- this partial unique index enforces the same rule at the storage layer so a
-- race or an unexpected writer can never leave two in-flight rows for one
-- stage. Terminal rows (ok | capped | error) are unaffected.

CREATE UNIQUE INDEX idx_runs_open_per_stage ON runs(project_id, stage) WHERE status IN ('pending','running');
