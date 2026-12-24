CREATE TABLE production_manifest (
    tenant_id TEXT NOT NULL,
    milestone_id TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    build_version INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    owner TEXT NOT NULL,
    executor TEXT NOT NULL,
    sow_hash TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    dependency_declaration_hash TEXT NOT NULL,
    base_image_digest TEXT NOT NULL,
    target_os TEXT NOT NULL,
    target_arch TEXT NOT NULL,
    target_libc TEXT NOT NULL,
    target_runtime_abi TEXT NOT NULL,
    budget_reservation_id TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    prior_build_version INTEGER NOT NULL DEFAULT 0,
    cumulative_cost_minor INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, milestone_id, contract_version, build_version)
);
CREATE INDEX production_manifest_run ON production_manifest(tenant_id, run_id);

CREATE TABLE production_isolation (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    root TEXT NOT NULL,
    manifest_hash TEXT NOT NULL,
    prepared_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, run_id)
);

CREATE TABLE production_dependency_lock (
    tenant_id TEXT NOT NULL,
    milestone_id TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    build_version INTEGER NOT NULL,
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    origin TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    kind TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, milestone_id, contract_version, build_version, name)
);

CREATE TABLE production_dependency_addition (
    tenant_id TEXT NOT NULL,
    milestone_id TEXT NOT NULL,
    name TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    run_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, milestone_id, name, sha256)
);

CREATE TABLE production_dependency_scan (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    milestone_id TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    build_version INTEGER NOT NULL,
    scanner TEXT NOT NULL,
    scanner_version TEXT NOT NULL,
    database_checksum TEXT NOT NULL,
    synced_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    offline_empty_proof INTEGER NOT NULL,
    findings_json TEXT NOT NULL DEFAULT '[]',
    created_at INTEGER NOT NULL
);
CREATE INDEX production_dependency_scan_identity ON production_dependency_scan(tenant_id, milestone_id, contract_version, build_version);
