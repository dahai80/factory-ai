CREATE TABLE production_correlation (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    executor TEXT NOT NULL,
    budget_reservation_id TEXT NOT NULL DEFAULT '',
    policy_binding_hash TEXT NOT NULL DEFAULT '',
    executor_run_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('registered', 'starting', 'started', 'terminal', 'unknown', 'cancel_requested', 'cancelled_tombstone')),
    cancelled_tombstone INTEGER NOT NULL DEFAULT 0,
    cancel_requested_at INTEGER,
    cancel_acknowledged INTEGER NOT NULL DEFAULT 0,
    terminal_state TEXT NOT NULL DEFAULT '',
    final_cost_minor INTEGER NOT NULL DEFAULT 0,
    evidence_ref TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, run_id)
);

CREATE TABLE production_capability (
    tenant_id TEXT NOT NULL,
    executor TEXT NOT NULL,
    executor_version TEXT NOT NULL,
    environment TEXT NOT NULL,
    action TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('unsupported', 'unverified', 'verified')),
    verified_at INTEGER NOT NULL,
    evidence_ref TEXT NOT NULL,
    recorded_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, executor, executor_version, environment, action)
);
