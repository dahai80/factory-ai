-- M1 dispatch: one row per dispatched agent run. Status lifecycle is
-- application-validated: running -> ok | capped | error (pending is reserved
-- for a future queue). Role and task_id are derived from pipeline.yaml
-- (stage.Role) and the <project_id>-<stage> mapping; never caller-supplied.

CREATE TABLE runs (
    id           TEXT PRIMARY KEY,
    project_id   TEXT NOT NULL,
    stage        TEXT NOT NULL,
    role         TEXT NOT NULL,
    task_id      TEXT NOT NULL,
    status       TEXT NOT NULL,
    subagent_id  TEXT,
    summary      TEXT,
    artifact_ref TEXT,
    tokens_spent INTEGER NOT NULL DEFAULT 0,
    error        TEXT,
    created_at   TEXT NOT NULL,
    finished_at  TEXT
);

CREATE INDEX idx_runs_project_stage ON runs(project_id, stage);
