-- Business reporting (plan Task 9): pilot import events with content-hash
-- dedupe, merged opportunities, durable import checkpoints, quarantine.
-- Numbering note: 0016/0017 are compliance migrations; this file is 0018.
CREATE TABLE pilot_event (
    tenant_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    opportunity_key TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    occurred_at INTEGER NOT NULL,
    amount_minor INTEGER NOT NULL DEFAULT 0,
    currency TEXT NOT NULL DEFAULT '',
    minutes INTEGER NOT NULL DEFAULT 0,
    labor_quality TEXT NOT NULL DEFAULT '' CHECK (labor_quality IN ('','exact','estimated','lower_bound')),
    content_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    imported_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);
CREATE INDEX idx_pilot_event_occurrence ON pilot_event (tenant_id, occurred_at);
CREATE INDEX idx_pilot_event_source ON pilot_event (tenant_id, source, kind);

CREATE TABLE pilot_opportunity (
    tenant_id TEXT NOT NULL,
    opportunity_key TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    first_seen_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, opportunity_key)
);

CREATE TABLE pilot_import_checkpoint (
    tenant_id TEXT NOT NULL,
    stream TEXT NOT NULL,
    last_offset INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, stream)
);

CREATE TABLE pilot_quarantine (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    line_no INTEGER NOT NULL,
    reason TEXT NOT NULL,
    raw TEXT NOT NULL,
    quarantined_at INTEGER NOT NULL
);
