-- Compliance approval persistence: one approval per (tenant, action, target,
-- payload). Acknowledged review IDs are stored; never a global exemption.
CREATE TABLE IF NOT EXISTS compliance_approval (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    rules_version TEXT NOT NULL,
    acknowledged_review_ids TEXT NOT NULL DEFAULT '[]',
    valid_until INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS one_approval_per_payload
    ON compliance_approval (tenant_id, action, target, payload_hash);
CREATE INDEX IF NOT EXISTS compliance_approval_payload_idx
    ON compliance_approval (tenant_id, payload_hash);
