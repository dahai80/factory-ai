-- Contract 05 acceptance (plan Task 10): server-side scan verdicts are
-- persisted so an approval can only honor a verdict a real scan produced.
CREATE TABLE IF NOT EXISTS compliance_scan (
    tenant_id TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    rules_version TEXT NOT NULL,
    decision TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, action, target, payload_hash)
);
