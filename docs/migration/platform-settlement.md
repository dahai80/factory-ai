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

Consumer cutovers still pending in this repo: P2 internal/compliance ->
guard scan API (guard daemon UDS, fg-pyo3 for the Python side), P3
approvals -> harness gates adapter (now unblocked by #477/#479),
P4 ledger -> commerce, P6 email sidecar -> channel, P7 cowork/gateway
decouple.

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

## Pending deletions (gated)

| Item | Trigger |
|---|---|
| `internal/evidence/*` | P1 cutover: fusion-evidence live |
| `internal/compliance/*` | P2 cutover: fusion-guard scan API |
| `internal/approvals/*` | P3 cutover: harness gates (adapter remains) |
| `internal/ledger/*` | P4 cutover: commerce commission/ledger API |
| ownership tables (migration 0014, dormant) | operator data migration to identity completes |
| embedded email sidecar | P6 cutover: fusion-channel ingest |
