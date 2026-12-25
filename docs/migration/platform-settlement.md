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

## Pending deletions (gated)

| Item | Trigger |
|---|---|
| `internal/evidence/*` | P1 cutover: fusion-evidence live |
| `internal/compliance/*` | P2 cutover: fusion-guard scan API |
| `internal/approvals/*` | P3 cutover: harness gates (adapter remains) |
| `internal/ledger/*` | P4 cutover: commerce commission/ledger API |
| ownership tables + RPC | P5 cutover: fusion-identity ownership (fixes 502-on-missing defect) |
| embedded email sidecar | P6 cutover: fusion-channel ingest |
