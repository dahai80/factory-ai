CREATE TABLE access_policy (
    tenant_id TEXT NOT NULL,
    platform TEXT NOT NULL,
    account_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    action TEXT NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('draft', 'active', 'retired', 'revoked')),
    mode TEXT NOT NULL CHECK (mode IN ('disabled', 'manual', 'read', 'prepare', 'execute')),
    allowed_origins_json TEXT NOT NULL,
    allowed_fields_json TEXT NOT NULL,
    retention_days INTEGER NOT NULL CHECK (retention_days > 0),
    model_scope_json TEXT NOT NULL,
    quota_json TEXT NOT NULL,
    evidence_ref TEXT NOT NULL,
    reviewed_by TEXT NOT NULL,
    reviewed_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    revoked_at INTEGER,
    PRIMARY KEY (tenant_id, platform, account_id, channel, action, version)
);

CREATE UNIQUE INDEX one_active_policy
    ON access_policy(tenant_id, platform, account_id, channel, action)
    WHERE status = 'active';

CREATE TABLE retention_reference (
    tenant_id TEXT NOT NULL,
    reference_id TEXT NOT NULL,
    parent_reference_id TEXT,
    original_sha256 TEXT NOT NULL,
    field_name TEXT NOT NULL,
    purpose TEXT NOT NULL,
    policy_tenant_id TEXT NOT NULL,
    policy_platform TEXT NOT NULL,
    policy_account_id TEXT NOT NULL,
    policy_channel TEXT NOT NULL,
    policy_action TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    minimum_retention_until INTEGER NOT NULL,
    mandatory_delete_at INTEGER,
    deleted_at INTEGER,
    PRIMARY KEY (tenant_id, reference_id),
    FOREIGN KEY (tenant_id, parent_reference_id)
        REFERENCES retention_reference(tenant_id, reference_id),
    FOREIGN KEY (policy_tenant_id, policy_platform, policy_account_id, policy_channel, policy_action, policy_version)
        REFERENCES access_policy(tenant_id, platform, account_id, channel, action, version)
);

CREATE UNIQUE INDEX retention_reference_hash_identity
    ON retention_reference(tenant_id, original_sha256, reference_id);
CREATE INDEX retention_reference_deadline
    ON retention_reference(tenant_id, minimum_retention_until);
CREATE INDEX retention_reference_original
    ON retention_reference(tenant_id, original_sha256);
CREATE INDEX retention_reference_parent
    ON retention_reference(tenant_id, parent_reference_id);

CREATE TABLE retention_hold (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    reference_id TEXT NOT NULL,
    hold_type TEXT NOT NULL,
    basis_ref TEXT NOT NULL,
    owner TEXT NOT NULL,
    review_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    FOREIGN KEY (tenant_id, reference_id) REFERENCES retention_reference(tenant_id, reference_id)
);

CREATE INDEX retention_hold_reference ON retention_hold(tenant_id, reference_id);

CREATE TABLE pending_purge (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    reference_id TEXT NOT NULL,
    original_sha256 TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    purge_reason TEXT NOT NULL,
    requested_at INTEGER NOT NULL,
    checkpoint_complete INTEGER NOT NULL DEFAULT 0,
    wal_truncated INTEGER NOT NULL DEFAULT 0,
    backup_expiry_evidence_ref TEXT NOT NULL DEFAULT '',
    snapshot_evidence_ref TEXT NOT NULL DEFAULT '',
    restore_replay_ref TEXT NOT NULL DEFAULT '',
    artifact_purge_evidence_ref TEXT NOT NULL DEFAULT '',
    completed_at INTEGER,
    FOREIGN KEY (tenant_id, reference_id) REFERENCES retention_reference(tenant_id, reference_id),
    FOREIGN KEY (tenant_id, original_sha256, reference_id)
        REFERENCES retention_reference(tenant_id, original_sha256, reference_id)
);

CREATE INDEX pending_purge_incomplete ON pending_purge(tenant_id, completed_at);

CREATE TABLE purge_tombstone (
    tenant_id TEXT NOT NULL,
    original_sha256 TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    purge_reason TEXT NOT NULL,
    purged_at INTEGER NOT NULL,
    tombstone_hash TEXT NOT NULL UNIQUE,
    pending_id TEXT NOT NULL UNIQUE REFERENCES pending_purge(id),
    PRIMARY KEY (tenant_id, original_sha256, pending_id)
);
