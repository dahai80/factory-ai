ALTER TABLE operation ADD COLUMN channel TEXT NOT NULL DEFAULT 'machine';
ALTER TABLE operation ADD COLUMN approval_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE operation ADD COLUMN approval_rowid INTEGER NOT NULL DEFAULT 0;
ALTER TABLE operation ADD COLUMN owner TEXT NOT NULL DEFAULT '';
ALTER TABLE operation ADD COLUMN no_redispatch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE operation ADD COLUMN target TEXT NOT NULL DEFAULT '';
ALTER TABLE operation ADD COLUMN payload_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE operation ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE operation ADD COLUMN review_due_at INTEGER;
ALTER TABLE operation ADD COLUMN receipt_due_at INTEGER;
ALTER TABLE operation ADD COLUMN reconcile_due_at INTEGER;

CREATE UNIQUE INDEX one_approval_per_operation ON operation(tenant_id, approval_rowid) WHERE approval_rowid <> 0;

CREATE TABLE operation_reservation (
    reservation_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES operation(id),
    leg_kind TEXT NOT NULL CHECK (leg_kind IN ('currency', 'quota', 'token')),
    asset TEXT NOT NULL,
    reserved_units INTEGER NOT NULL,
    orig_amount_minor INTEGER,
    orig_currency TEXT,
    reserved_usd_minor INTEGER,
    fx_snapshot_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('reserved', 'released', 'settled')) DEFAULT 'reserved',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, reservation_id)
);

CREATE INDEX operation_reservation_by_operation ON operation_reservation(tenant_id, operation_id);

CREATE TABLE preflight_binding (
    tenant_id TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES operation(id),
    channel TEXT NOT NULL CHECK (channel IN ('machine', 'manual')),
    target TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    approval_ref TEXT NOT NULL DEFAULT '',
    approval_rowid INTEGER NOT NULL DEFAULT 0,
    policy_version TEXT NOT NULL,
    rules_version TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    expected_version INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    verdict TEXT NOT NULL CHECK (verdict IN ('pass', 'block', 'review')),
    valid_until INTEGER NOT NULL,
    lease_id TEXT NOT NULL DEFAULT '',
    recorded_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, operation_id, epoch)
);

CREATE TABLE operation_preview (
    tenant_id TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES operation(id),
    kind TEXT NOT NULL CHECK (kind IN ('viewed', 'copied', 'opened')),
    recorded_at INTEGER NOT NULL
);

CREATE TABLE operation_escalation (
    escalation_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    operation_id TEXT NOT NULL REFERENCES operation(id),
    kind TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
