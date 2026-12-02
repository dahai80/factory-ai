-- Schema v1: control plane tables from design spec section 9.1 (verbatim columns).
-- Timestamps are RFC-3339 UTC text; ids are set by application code.
-- Stage/status/verdict enums are application-validated (pipeline.yaml is
-- data-driven), so the schema carries no hardcoded CHECK constraints.

CREATE TABLE leads (
    id                   TEXT PRIMARY KEY,
    source               TEXT NOT NULL,
    external_ref         TEXT NOT NULL,
    title                TEXT,
    status               TEXT NOT NULL,
    raw_hash             TEXT,
    policy_snapshot_json TEXT,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL
);

CREATE TABLE projects (
    id          TEXT PRIMARY KEY,
    lead_id     TEXT NOT NULL REFERENCES leads(id),
    code        TEXT NOT NULL,
    repo_url    TEXT,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    archived_at TEXT
);

CREATE TABLE stage_runs (
    id           TEXT PRIMARY KEY,
    project_id   TEXT NOT NULL REFERENCES projects(id),
    stage        TEXT NOT NULL,
    state        TEXT NOT NULL,
    started_at   TEXT,
    finished_at  TEXT,
    budget_cap   REAL,
    spent_tokens INTEGER NOT NULL DEFAULT 0,
    spent_cost   REAL NOT NULL DEFAULT 0
);

CREATE TABLE artifacts (
    id             TEXT PRIMARY KEY,
    project_id     TEXT NOT NULL REFERENCES projects(id),
    stage          TEXT NOT NULL,
    rel_path       TEXT NOT NULL,
    sha256         TEXT,
    size           INTEGER,
    media_type     TEXT,
    classification TEXT,
    created_at     TEXT NOT NULL
);

CREATE TABLE approvals (
    id                    TEXT PRIMARY KEY,
    subject_type          TEXT NOT NULL,
    subject_hash          TEXT NOT NULL,
    action                TEXT NOT NULL,
    status                TEXT NOT NULL,
    approver              TEXT,
    requested_at          TEXT NOT NULL,
    decided_at            TEXT,
    channel_snapshot_json TEXT
);

CREATE TABLE review_results (
    id                    TEXT PRIMARY KEY,
    project_id            TEXT NOT NULL REFERENCES projects(id),
    stage                 TEXT NOT NULL,
    artifact              TEXT NOT NULL,
    verdict               TEXT NOT NULL,
    reviewer_model_family TEXT,
    reviewed_hash         TEXT
);

CREATE TABLE events (
    id           TEXT PRIMARY KEY,
    ts           TEXT NOT NULL,
    type         TEXT NOT NULL,
    entity       TEXT NOT NULL,
    entity_id    TEXT NOT NULL,
    payload_json TEXT,
    prev_hash    TEXT
);

CREATE TABLE costs (
    id         TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id),
    stage      TEXT NOT NULL,
    task_ref   TEXT,
    tokens_in  INTEGER NOT NULL DEFAULT 0,
    tokens_out INTEGER NOT NULL DEFAULT 0,
    est_cost   REAL NOT NULL DEFAULT 0,
    source     TEXT
);

CREATE TABLE adapters_state (
    id            TEXT PRIMARY KEY,
    kind          TEXT NOT NULL,
    name          TEXT NOT NULL,
    status        TEXT NOT NULL,
    cursor        TEXT,
    last_probe_at TEXT,
    last_error    TEXT
);

CREATE TABLE delivery (
    id           TEXT PRIMARY KEY,
    project_id   TEXT NOT NULL REFERENCES projects(id),
    package_hash TEXT NOT NULL,
    channel      TEXT NOT NULL,
    sent_at      TEXT,
    receipt_json TEXT,
    accepted_at  TEXT
);

CREATE UNIQUE INDEX idx_leads_source_external_ref ON leads(source, external_ref);
CREATE INDEX idx_events_entity_entity_id ON events(entity, entity_id);
