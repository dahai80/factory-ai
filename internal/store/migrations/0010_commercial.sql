CREATE TABLE bid_intent (
    id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    opportunity_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    platform TEXT NOT NULL,
    prior_intent_id TEXT CHECK (prior_intent_id <> id),
    state TEXT NOT NULL CHECK (state IN ('approved', 'submitted', 'awarded', 'rejected', 'expired', 'lost', 'withdrawn', 'abandoned')),
    aggregate_version INTEGER NOT NULL DEFAULT 0,
    evidence_ref TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    frozen_at INTEGER,
    freeze_reason TEXT,
    last_event_id TEXT NOT NULL REFERENCES events(id),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, opportunity_id, id),
    FOREIGN KEY (tenant_id, opportunity_id, prior_intent_id) REFERENCES bid_intent(tenant_id, opportunity_id, id)
);
CREATE UNIQUE INDEX one_active_bid ON bid_intent(tenant_id, opportunity_id)
    WHERE state NOT IN ('rejected', 'expired', 'lost', 'withdrawn', 'abandoned');

CREATE TABLE delivery_intent (
    id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    milestone_id TEXT NOT NULL,
    delivery_round INTEGER NOT NULL CHECK (delivery_round > 0),
    state TEXT NOT NULL CHECK (state IN ('draft', 'awaiting_delivery', 'artifact_uploaded', 'pending_acceptance', 'change_review', 'rejected', 'withdrawn', 'client_accepted')),
    aggregate_version INTEGER NOT NULL DEFAULT 0,
    evidence_ref TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    frozen_at INTEGER,
    freeze_reason TEXT,
    last_event_id TEXT NOT NULL REFERENCES events(id),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, milestone_id, delivery_round)
);
CREATE UNIQUE INDEX one_active_delivery ON delivery_intent(tenant_id, milestone_id)
    WHERE state NOT IN ('rejected', 'withdrawn');

CREATE TABLE external_action_intent (
    id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    action_type TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('approved', 'completed', 'abandoned')),
    aggregate_version INTEGER NOT NULL DEFAULT 0,
    evidence_ref TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    frozen_at INTEGER,
    freeze_reason TEXT,
    last_event_id TEXT NOT NULL REFERENCES events(id),
    UNIQUE (tenant_id, id)
);
CREATE UNIQUE INDEX one_external_action ON external_action_intent(tenant_id, target_ref, action_type)
    WHERE state <> 'abandoned';

CREATE TABLE operation (
    id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    bid_id TEXT,
    delivery_id TEXT,
    external_id TEXT,
    action_key TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('reserved', 'preflight_check', 'awaiting_manual_submit', 'manual_handoff_in_progress', 'dispatch_started', 'manual_verify', 'aborted_preflight', 'confirmed_not_sent', 'succeeded')),
    evidence_ref TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    last_event_id TEXT NOT NULL REFERENCES events(id),
    CHECK ((bid_id IS NOT NULL) + (delivery_id IS NOT NULL) + (external_id IS NOT NULL) = 1),
    FOREIGN KEY (tenant_id, bid_id) REFERENCES bid_intent(tenant_id, id),
    FOREIGN KEY (tenant_id, delivery_id) REFERENCES delivery_intent(tenant_id, id),
    FOREIGN KEY (tenant_id, external_id) REFERENCES external_action_intent(tenant_id, id)
);
CREATE UNIQUE INDEX one_live_operation ON operation(tenant_id, bid_id IS NOT NULL, delivery_id IS NOT NULL, coalesce(bid_id, delivery_id, external_id))
    WHERE state NOT IN ('aborted_preflight', 'confirmed_not_sent', 'succeeded');
CREATE UNIQUE INDEX one_effect ON operation(tenant_id, action_key)
    WHERE state NOT IN ('aborted_preflight', 'confirmed_not_sent');

CREATE TABLE production_run (
    run_id TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    milestone_id TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    build_version INTEGER NOT NULL,
    input_hash TEXT NOT NULL,
    evidence_ref TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    last_event_id TEXT NOT NULL REFERENCES events(id),
    UNIQUE (tenant_id, milestone_id, contract_version, build_version)
);

CREATE TABLE commercial_mutation (
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    result_kind TEXT NOT NULL,
    result_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, idempotency_key)
);

CREATE TABLE commercial_event (
    event_id TEXT PRIMARY KEY NOT NULL REFERENCES events(id),
    tenant_id TEXT NOT NULL,
    aggregate_kind TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    aggregate_version INTEGER NOT NULL,
    operation_id TEXT,
    event_type TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    evidence_ref TEXT NOT NULL,
    actor TEXT NOT NULL,
    UNIQUE (tenant_id, aggregate_kind, aggregate_id, aggregate_version)
);
