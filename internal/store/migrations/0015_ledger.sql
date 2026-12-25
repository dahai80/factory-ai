-- Commercial ledger (contract 02): budget pools, atomic reservations,
-- append-only entries with idempotency keys, FX snapshots.
CREATE TABLE ledger_pool (
    tenant_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('acquisition','fulfillment')),
    asset TEXT NOT NULL,
    period_id TEXT NOT NULL,
    limit_usd_minor INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, kind, asset, period_id)
);

CREATE TABLE ledger_reservation (
    reservation_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    pool_kind TEXT NOT NULL,
    pool_asset TEXT NOT NULL,
    pool_period TEXT NOT NULL,
    reserved_usd_minor INTEGER NOT NULL,
    settled_usd_minor INTEGER NOT NULL DEFAULT 0,
    released_usd_minor INTEGER NOT NULL DEFAULT 0,
    quota_reserved INTEGER NOT NULL DEFAULT 0,
    quota_consumed INTEGER NOT NULL DEFAULT 0,
    orig_amount_minor INTEGER NOT NULL DEFAULT 0,
    orig_currency TEXT NOT NULL DEFAULT '',
    fx_snapshot_id TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL CHECK (state IN ('reserved','partially_settled','settled','released')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (tenant_id, operation_id)
);

CREATE TABLE ledger_entry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    entry_type TEXT NOT NULL CHECK (entry_type IN ('reservation','settlement','overrun_debit','release_reservation','fx_adjustment','quota_consume','payment_confirmed','post_paid_reversal')),
    pool_kind TEXT NOT NULL DEFAULT '',
    pool_asset TEXT NOT NULL DEFAULT '',
    pool_period TEXT NOT NULL DEFAULT '',
    reservation_id TEXT NOT NULL DEFAULT '',
    amount_minor INTEGER NOT NULL,
    asset TEXT NOT NULL DEFAULT '',
    fx_snapshot_id TEXT NOT NULL DEFAULT '',
    idempotency_key TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE fx_snapshot (
    fx_snapshot_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    base_currency TEXT NOT NULL,
    quote_currency TEXT NOT NULL,
    rate_micros INTEGER NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('fresh','cache','operator')),
    provisional INTEGER NOT NULL DEFAULT 0,
    quoted_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
