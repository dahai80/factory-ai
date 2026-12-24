# Auto Business V2.2.1 — factory-ai Acceptance Run (2026-12-24)

Controlled local/test deployment of the factory-ai commercial control plane
(wire Commercial backends, Tasks 1–10 of
`docs/superpowers/plans/2026-12-24-auto-business-factory-ai.md`). All runs
used a real daemon binary over its UDS socket with temp data/config roots; no
external commercial effect was produced (bids are intent rows only, outbound
stays draft-only, no dispatch, no production ownership activation).

## Environment

- Binary: `go build ./cmd/factory-ai` at baseline `cf6313d` + uncommitted
  V2.2.1 work (through migration `0020_operation_action`).
- Config root: fixture `internal/rpc/testdata/valid` (S0 producer/reviewer,
  4 sources, budget + rates).
- Data root: fresh temp dir per phase; socket `/tmp/fai-accept/factory-ai.sock`.
- Daemon startup verified: 91 RPC methods, commercial backends registered,
  migrations 0001–0020 applied, compliance scanner v1 (25 rules), poller
  disabled (no credentials), sidecar degraded-visible (draft-only outbound).

## Phase 1 — full chain over the wire (ACCEPTANCE-PRE-RESTART OK)

`client/accept.go` against the live daemon; log `acceptance-pre.log`.

| Step | Check | Result |
|------|-------|--------|
| A1/A2 | `policy.publish` (mode manual + evidence ref) → version 1; `policy.authorize` | PASS |
| B1 | `compliance.scan` clean payload → `pass` verdict persisted server-side | PASS |
| B2 | `compliance.approve` for a payload with no persisted scan → denied (`no matching persisted scan verdict`) | PASS |
| B3 | `compliance.approve` of the scanned payload (decision + versions must match the persisted scan) | PASS |
| P1/P2 | `approval.request` → `approval.decide` (pipeline approval consumed by operations) | PASS |
| C1–C3 | `ledger.ensure_pool` 100000; `ledger.reserve` 1100; `available` 98900 | PASS |
| C4/C5 | two concurrent 90000 reservations → exactly one wins; pool never overdraws | PASS |
| D1 | `evidence.publish` with sha256 verification | PASS |
| D2 | `operation.reserve` (manual channel, approval + subject hash, currency leg) | PASS |
| D3 | `operation.preflight` pass on manual channel (operator self-session evidence required) | PASS |
| D4 | `operation.begin_manual_handoff` single winner, guarded by the real compliance pass | PASS |
| D5 | `operation.reconcile` `succeeded` with machine-stop evidence | PASS |
| E1/E2 | `pilot.import` → `business.report` stages.first_seen = 1 | PASS |
| E3 | unknown method → `-32601` | PASS |

## Phase 2 — restart durability (ACCEPTANCE-POST-RESTART OK)

Daemon killed and restarted on the same data root; `client/accept2.go`; log
`acceptance-post.log`.

- `policy.authorize` re-succeeds on the persisted version (F1).
- Ledger balance 8900 survives exactly (F2); tenant t2 still sees the full
  100000 (F3, isolation durable).
- `compliance.recheck` returns `pass` with the persisted acknowledgement set
  (F4) — the approval survived the restart.
- Fail-closed holds on the fresh process: approve without a persisted scan is
  denied (F5).
- Operation row, business report aggregation, ownership issue + cross-tenant
  denial, unknown-method `-32601` all hold after restart (F6–F10).

## Phase 3 — wire fault matrix (ACCEPTANCE-FAULT-MATRIX OK)

`client/accept3.go`; log `acceptance-fault.log`.

| Fault | Wire result | Deeper coverage (unit) |
|-------|-------------|------------------------|
| Cross-account bid replay (same key, other account) | typed conflict, no second bid | `commercial` idempotency tests |
| Freeze double-click race | exactly one input wins; replays return the frozen intent | `TestDeliveryFreezeBlocksLateResultsButNotNewMilestone`, `TestAcceptedDeliveryPermanentlyOccupiesMilestone` |
| Unknown operation lookup | typed error, no hang | operations tests |
| Reconcile without evidence / wrong outcome | denied fail-visible | `TestConfirmedNotSentRequiresMachineStopEvidence` |
| Settle of an unknown reservation | denied; cancellation loss cannot be papered over | `TestReleaseConfirmedNeverExecuted`, `TestSettleUnderSpendReleasesUnused` |
| FX record/resolve round-trip | recorded (operator-confirmed source), resolved within cache window | `TestFXSelectionAndProvisionalCache`, `TestSettleFXGainBooked` |
| Review expiry sweep | idempotent over zero due rows | `TestExpireReviewsEscalatesUnread`, `TestExpireReviewsEscalatesManualVerifyAndBackfillsDeadline` |

Faults exercised at unit level (state-machine depth beyond the wire surface):
accepted delivery permanently occupies its milestone and rejects new
operations (`TestAcceptedDeliveryRejectsNewOperation`), preview double-click
and copied-preview abandon rules
(`TestCopiedPreviewBlocksAbandonButHandoffWinsOnce`), dispatch-lost manual
verify (`TestDispatchLostEntersManualVerify`), dispatch requires verified
capability (`TestBeginDispatchRequiresVerifiedCapability`), unapproved
payload rejection (`TestBeginDispatchAndHandoffRejectUnapprovedPayload`),
append-only payment facts (`TestIdempotencyAndPaymentsAppendOnly`),
cross-type payment key collision fails visible
(`TestPaymentKeyCrossTypeCollisionFailsVisible`).

## Defects the run surfaced and fixed (each TDD RED→GREEN)

1. **Ruleset limits never parsed in production** — `compliance.Limits` had no
   json tags, so the shipped ruleset's 512 MiB / 2000-entry / depth-1 limits
   loaded as zeros in the real daemon: every scanned artifact blocked on
   `archive-size-limit`. Unit tests masked it by overriding limits on the
   scanner. Fixed (`TestRulesetLimitsParsed`).
2. **Action-key namespace mismatch** — `operation.action_key` embeds the
   intent id (`bid:<intent>:bid.submit`) but compliance approvals key on the
   plain policy action (`bid.submit`); the handoff/dispatch compliance guard
   always answered `no valid pass`. Fixed with migration 0020
   (`operation.action` column, legacy fallback derives from the action key)
   (`TestManualHandoffHonorsRealComplianceApproval`).
3. **`compliance.recheck` rejected documented artifacts** — wire-only
   `content_b64` artifacts decoded fine for `scan` but `-32602` for
   `recheck`. Fixed with a shared decode path
   (`TestComplianceRecheckWireArtifacts`).

Plus the carried Task 5 items closed under this task: scan-verdict
persistence with approve-must-match (I-2) and nil-Content artifact rejection
(M-3).

## Known gaps (ledgered, not silently dropped)

- Rules-only upgrade invalidation (recheck updating the approval's
  rules_version) has no dedicated unit test; approve-side version drift is
  covered (`TestApproveDecisionMustMatchPersistedScan`) and LatestPass
  compares versions, but the recheck upgrade path itself is untested.
- Sidecar absent in the acceptance environment: outbound stays draft-only and
  the email leg degrades — by design, but the transmit path over a real
  sidecar is not covered here.

## Logs retained

`/tmp/fai-accept/acceptance-pre.log`, `acceptance-post.log`,
`acceptance-fault.log`, `daemon1.log`, `daemon2.log`; client programs under
`/tmp/fai-accept/client/`. Temp data roots are disposable and were recreated
per phase.
