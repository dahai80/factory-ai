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
recorder, v0.74.0). P2 (guard) open. approvals->harness-adapter cutover blocked on
fusion-harness#477 (terminal field type divergence + missing daemon RPC surface).

## Pending deletions (gated)

| Item | Trigger |
|---|---|
| `internal/evidence/*` | P1 cutover: fusion-evidence live |
| `internal/compliance/*` | P2 cutover: fusion-guard scan API |
| `internal/approvals/*` | P3 cutover: harness gates (adapter remains) |
| `internal/ledger/*` | P4 cutover: commerce commission/ledger API |
| ownership tables + RPC | P5 cutover: fusion-identity ownership (fixes 502-on-missing defect) |
| embedded email sidecar | P6 cutover: fusion-channel ingest |
