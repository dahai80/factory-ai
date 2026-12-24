-- Immutable evidence objects + transactional facts (V2.2.1 contract 02).
CREATE TABLE evidence_object (
    tenant_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    length INTEGER NOT NULL CHECK (length >= 0),
    rel_path TEXT NOT NULL,
    published_at INTEGER NOT NULL,
    purged_at INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, sha256)
);
CREATE INDEX idx_evidence_object_purged ON evidence_object(purged_at) WHERE purged_at = 0;

CREATE TABLE evidence_hold (
    tenant_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    hold_ref TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, sha256, hold_ref),
    FOREIGN KEY (tenant_id, sha256) REFERENCES evidence_object(tenant_id, sha256)
);

-- Facts: manual and scheduled entries share dedupe keys; first-seen wins.
CREATE TABLE fact (
    tenant_id TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    fact_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    evidence_ref TEXT NOT NULL DEFAULT '',
    first_seen_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, dedupe_key)
);

CREATE TABLE fact_cursor (
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, source)
);

-- Controlled outbox: machine-channel notifications, deduped per tenant+key.
CREATE TABLE evidence_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    dispatched_at INTEGER NOT NULL DEFAULT 0,
    UNIQUE (tenant_id, dedupe_key)
);
