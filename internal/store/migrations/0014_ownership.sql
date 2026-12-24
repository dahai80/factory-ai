-- Shared resource ownership, leases, epoch floors, declarations, cutover
-- journal (V2.2.1 contract 07). Only an active holder with a valid lease,
-- epoch above the persisted floor, and a matching declaration snapshot may
-- execute on a resource.
CREATE TABLE ownership_resource (
    tenant_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    publisher TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('active','draining','unowned','quarantined')),
    epoch INTEGER NOT NULL DEFAULT 0,
    lease_until INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, resource_type, resource_key)
);

-- Independent persistent epoch floor: an old publisher cannot win by raising
-- its epoch, and a rolled-back declaration cannot re-win. Never decreases.
CREATE TABLE ownership_epoch_floor (
    tenant_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    floor_epoch INTEGER NOT NULL,
    legacy_disqualified INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, resource_type, resource_key)
);

-- Atomic read-only declaration snapshots; authorize compares snapshot vs DB.
CREATE TABLE ownership_declaration (
    tenant_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    snapshot_json TEXT NOT NULL,
    declared_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, resource_type, resource_key, epoch)
);

-- Cutover journal: each required step recorded once before the new issue.
CREATE TABLE ownership_cutover_step (
    tenant_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    step TEXT NOT NULL,
    completed_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, resource_type, resource_key, step)
);
