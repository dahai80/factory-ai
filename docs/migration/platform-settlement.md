# Platform settlement — factory-ai cleanup inventory

Authoritative plan: monorepo `architecture/fusion-factory-platform-settlement-2026-12-25.md`.

factory-ai stays an independent domain application: delivery-pipeline domain state
(stage/run/artifact/review bindings) plus business events. Money, admission,
approvals, ownership, evidence, and channel integration move to platform services;
factory-ai becomes their consumer. Direct console<->factory-ai calls retire at P7.

## Deprecation markers added (this commit)

| Site | Target | Issue |
|---|---|---|
| `internal/ledger/commission.go` `BindCommissionQuote` | fusion-commerce commission API | dahai80/fusion-commerce#19 |
| `internal/approvals` | fusion-harness gates CAS (shrink to adapter) | dahai80/fusion-harness#474 |
| `internal/evidence/store.go` | fusion-evidence journal | dahai80/fusion-evidence#1 |

## Upstream status 2026-12-25

P1 fusion-evidence#1 ACCEPTED (evidence journal live as library+CLI); P4 source ready
fusion-commerce#19 ACCEPTED (commission quote/bind + 7 contract cases); P6 source ready
fusion-channel#10 ACCEPTED (email IMAP + scout source + ingest); P7 flow nodes ready
fusion-flow#8 ACCEPTED. P3 fusion-harness#474 ACCEPTED (CAS gates + stop-evidence
recorder, v0.74.0) and #477 ACCEPTED (contract-03 terminal string + UDS RPC,
2046/2046, v0.75.0). P2 fusion-guard#62 ACCEPTED (40/40 compliance crate incl.
differential fuzz against an independent port of THIS repo's internal/compliance,
fg-ipc/fg-store/pyo3, v0.2.0-rc.19). Upstream acceptance comments posted on all
of the above.

Consumer cutovers still pending in this repo: P3
approvals -> harness gates adapter (now unblocked by #477/#479),
P6 email sidecar -> channel, P7 cowork/gateway decouple.

## P2 — DONE (2026-12-25)

`internal/compliance` rewritten as the fusion-guard UDS client
(dahai80/fusion-guard#62): `Scan`/`Approve`/`Recheck`/`LatestPass` over the
guard daemon's `guard.compliance.*` newline-framed JSON-RPC surface
(peercred auth + per-call tenant authorization, no token). The local
scanner/rules engine (scan.go/patterns.go/artifacts.go/rules_v1.json/
review.go) is DELETED — the guard ships the byte-identical rules_v1 and
persists verdicts guard-side. Wire shapes are field-for-field the
pre-cutover compliance.* RPC contract; guard denials (`-32012`) map chained
to `ErrNoValidPass` (fail closed). Wiring is socket-presence based:
`FUSION_GUARD_SOCK` (default `/tmp/fusion-guard.sock`), nil backend (true
nil interface, not a nil pointer in an interface) when the socket is absent.
The local compliance tables (migration 0019) are dormant; the guard owns
persistence. A shared stub-guard test daemon lives in
`internal/compliance/testguard`.

## P5 — DONE (2026-12-25)

`internal/ownership` rewritten as the thin fusion-identity client
(dahai80/fusion-identity#137): `Declare` (monotonic epoch floor; identity
409 `epoch_below_floor` types to `*EpochBelowFloorError` with the persisted
floor) + `Get` (structured `ownership_missing` as a normal result — the
502/-32000-on-missing red-team defect is fixed). RPC retires to
`ownership.declare` + `ownership.get`; the eleven lease-lifecycle verbs are
unregistered (`-32601`). Wiring is env-based: `FUSION_IDENTITY_URL` (default
`http://127.0.0.1:11470`) + `FUSION_IDENTITY_SERVICE_TOKEN`, nil backend
fail-closed without the token. The local ownership tables (migration 0014)
are dormant (no reads/writes); DROP is gated on the operator data migration
to identity.

## P4 — DONE (2026-12-25, commission slice)

`internal/ledger/commission.go` (the D-18 `BindCommissionQuote` tiered
computation; zero external callers, no prior RPC surface) is DELETED; the
commission authority is fusion-commerce#19's `POST /v1/commission/quote` +
`/v1/commission/bind` (field-for-field the ported contract, upstream
`(tenant, client_ref)` binding row + audit stream, bind idempotent per
`(tenant, client_ref)`). New `internal/commerce` HTTP client (`Quote` /
`Bind`); the tenant rides the `X-Fusion-Tenant` header, never the body; the
upstream `{"error", "detail"}` envelope types to `*commerce.APIError`. New
RPC `commission.quote` / `commission.bind` (params = `tenant_id` + the
`CommissionQuoteInput` fields). Wiring is env-based: `FUSION_COMMERCE_URL`
(default `http://127.0.0.1:11512`) + `FUSION_COMMERCE_TOKEN`, nil backend
fail-closed without the token.

UPSTREAM GAP (issue filed on dahai80/fusion-commerce): the commission
routes are guarded by identity JWT `s.auth` only — the existing
`internalAuth` service-token mode (bearer `FUSION_COMMERCE_INTERNAL_TOKEN`
+ `X-Fusion-Tenant`) is not applied there. Until upstream lands the fix,
live service-to-service calls 401; the client surfaces that as the typed
`APIError` (fail visible, never a fabricated verdict).

SCOPE NOTE: only the commission slice was replaceable. The remaining ledger
verbs (`ledger.ensure_pool` .. `ledger.payment_fact`: pools, reserve, CAS
settle, FX snapshots, payment facts) have NO upstream counterpart in
fusion-commerce — they stay local and are removed from the gated-deletion
list below.

## Pending deletions (gated)

| Item | Trigger |
|---|---|
| `internal/evidence/*` | P1 cutover: fusion-evidence live |
| compliance tables (migration 0019, dormant) | guard-side retention confirmed, operator data migration |
| `internal/approvals/*` | P3 cutover: harness gates (adapter remains) |
| ledger non-commission verbs | upstream pool/settle/FX/payment-facts surface exists |
| ownership tables (migration 0014, dormant) | operator data migration to identity completes |
| embedded email sidecar | P6 cutover: fusion-channel ingest |
