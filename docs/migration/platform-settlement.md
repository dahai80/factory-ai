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

Consumer cutovers still pending in this repo: P7 cowork/gateway decouple
(gated on P6, now unblocked — see below; the factory-ai-local surface needs
no change — the remaining P7 work lives in the console/gateway/cowork/flow
repos).

## P6 — DONE (2026-12-25, read surface; poll retained)

fusion-channel shipped the read-side mailbox surface (dahai80/fusion-channel#12,
PR #13, v0.1.10): `EmailImapAdapter.list(limit)` (newest-N headers, readonly
BODY.PEEK[HEADER]) and `fetch(uid)` (full MIME, readonly BODY.PEEK[]), one
stateless readonly session per call. The sidecar's browse/ingest-by-uid legs
(M4a `list_email`/`fetch_email`) now run entirely on that surface — the local
imaplib plumbing (`build_browse_fetch`/`build_read_fetch`) is deleted; wire
shapes are unchanged (uid int, ISO date, 2000-char excerpt; full payload on
fetch). One session per fetch call is the upstream design (no batch surface);
a 20-row browse costs ~21 logins — accepted for an operator-facing page.

The POLL leg is deliberately NOT cut over: `adapter.list` caps at 50 (newest
window), so a backlog larger than 50 would permanently starve the oldest
mail — exactly the M2 bug the UID-cursor UNSEEN search was built to fix, and
the upstream read surface has no equivalent. Poll keeps its UID-cursor fetch
closure injected through the adapter's documented `imap_fetch` extension
point, so SeenStore (uid cursor + seen dedup) stays sidecar-side too.
`smtp_out.py` + `keychain.py` stay as before (unchanged scope).

Also fixed en route (pre-existing failures, unrelated to the cutover): the
sidecar tests hardcoded env-override names that predate the fold rule —
`env_var_for_ref` is prefix + folded FULL ref, so a `factory-ai-*` ref
doubles that segment; tests now derive the name via `env_var_for_ref`.

## P3 — DONE (2026-12-25)

The fusion-harness gates CAS (dahai80/fusion-harness#474, RPC #479) is the
decision-concurrency authority for human approvals; `internal/approvals` is
now the adapter. New `internal/harness` UDS client (`gates.create` /
`gates.query` / `gates.decide`, STRING `gate_error` codes). Request opens
the gate before the local insert (gate id + one-time CAS token in migration
0022 columns); decide must win the CAS before the write transaction, with
the pending re-check inside the transaction as the second winner filter. A
decided gate = race lost (fail closed); an unknown gate (harness restart
drops the in-memory authority) self-heals via gate recreation — the row
still flips exactly once; harness down = decide refuses, row stays pending.
Persistence stays factory-ai-side: rows, hash-bound subjects,
`LatestApprovedPrice`/`With` (retro/report/finance), list verb, hash-chained
events, price_override snapshots. Wiring: `FUSION_HARNESS_SOCKET` (default
`$FUSION_HOME/run/harness.sock`); socket-absent keeps the pre-cutover
local-only path. The `internal/approvals/*` gated-deletion entry is
REPLACED: the package remains as the permanent adapter (storage +
enrichment), only the decision concurrency moved upstream.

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
| ledger non-commission verbs | upstream pool/settle/FX/payment-facts surface exists |
| ownership tables (migration 0014, dormant) | operator data migration to identity completes |
| embedded email sidecar (poll leg + smtp/keychain) | upstream batch-fetch surface + poll consumption path (dahai80/fusion-channel#12 follow-up) |
