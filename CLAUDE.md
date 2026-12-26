# CLAUDE.md

This file provides guidance to Claude Code when working with the factory-ai module.

## What this is

factory-ai — the M0 control plane of the fusion business delivery pipeline. A
single Go binary (`factory-ai`) exposing a JSON-RPC 2.0 control surface
over a Unix Domain Socket for downstream clients (e.g. fusion-console).
Data lives under `~/.fusion/factory-ai` (override: `--dir` flag or
`FUSION_FACTORY_AI_DIR`); configuration lives under `<dir>/config` by default
(override: `--config-root` flag or `FUSION_FACTORY_AI_CONFIG_ROOT` via
`scripts/start.sh`).

## Design docs

- Pipeline design spec: `docs/superpowers/specs/2026-11-27-business-delivery-pipeline-design.md`
  (fusion-console repo)
- M0 implementation plan: `docs/plans/2026-11-27-bizplane-m0-control-plane.md`
- M3a spec: `docs/superpowers/specs/2026-11-30-bizplane-m3a-design.md`

Historical plan/spec docs above keep their original `bizplane` filenames; they live in the private source repo (and the fusion-console repo where noted), not in this repo.

## Module

- Module path: `github.com/dahai80/factory-ai`
- Binary: `factory-ai` (built from `cmd/factory-ai`)
- Go: 1.26.3
- Dependencies: `modernc.org/sqlite` (cgo-free) + `gopkg.in/yaml.v3` only

## Module map

| Package | Responsibility |
| --- | --- |
| `cmd/factory-ai` | Binary wiring: flag/env resolution, dependency construction, graceful SIGINT/SIGTERM shutdown |
| `internal/config` | Config-root loader (strict YAML, unknown fields fail closed) + validation |
| `internal/store` | SQLite handle (WAL, foreign keys, 5s busy timeout), embedded forward-only migrations, schema v1 |
| `internal/events` | Hash-chained append-only event log over the `events` table |
| `internal/tree` | On-disk artifact tree; path inputs are containment-checked, never sanitized |
| `internal/lead` | Lead intake: `(source, external_ref)` dedup, policy snapshot, artifact writes, event |
| `internal/sm` | State machine over declared stages (S0..S5 linear in M0); overlays + terminals |
| `internal/gates` | Deterministic gate evaluator `G0/G1/G1b/G2/G3/G4/G5a/G5b` |
| `internal/approvals` | Hash-bound approval request/decide/list (P3 adapter: harness gates CAS is the decide authority); `LatestApprovedPrice(projectID, action)` reads the G1 quote price (M3a) |
| `internal/harness` | fusion-harness gates CAS client (P3): `gates.create/query/decide` UDS JSON-RPC, one-time CAS token, `IsGateError`; `testdaemon/` is the stub harness for tests |
| `internal/compliance` | fusion-guard compliance client (P2): `Scan/Approve/Recheck/LatestPass` over `guard.compliance.*`; `testguard/` is the stub guard for tests |
| `internal/commerce` | fusion-commerce commission client (P4): `Quote/Bind` over `/v1/commission/quote|bind`, tenant via `X-Fusion-Tenant` header |
| `internal/studioclient` | agent-studio run client: newline-framed JSON-RPC over UDS (`--studio-sock`, default `/tmp/fusion-studio.sock`), auth bootstrap (loopback keychain key `factory-ai-m1`), cached JWT with re-login on 401, `teams.register`/`teams.add_task`/`teams.run_member`/`teams.run_usage` with caller-chosen deadlines |
| `internal/dispatch` | Async run execution: `run.dispatch` → `runs` row + goroutine (panic recovery, 30 min deadline) → `teams.run_member` → artifact write-back to `ai-XXXX/docs/` + `costs` row on every terminal run; clients poll `run.list` |
| `internal/outbound` | Outbound drafts: RFC-5322 email rendering to `<data>/drafts/*.eml`, delivery rows (`sent_at` NULL), acceptance recording — draft-only, no SMTP dialing from this package |
| `internal/report` | Weekly commercial report: ticker-driven build (no RPC trigger), markdown artifact to `<config-root>/reports/`, red-line check, operator self-send via the sidecar |
| `internal/retro` | Quote-vs-actual retro (M3a): S2 `retro.note`, fail-closed archive artifact + `retro.recorded`, `retro.get` |
| `internal/readiness` | P1-P5 probes (config incl. email leg, template, team binding, outbound dry-run, platform source) |
| `internal/seed` | First-start config seeding: writes embedded template configs into a FRESH config root (additive only — never reads/overwrites an existing file); PyPI/Homebrew installs ship no config dir, so seeding keeps the fail-closed startup from dead-ending |
| `internal/rpc` | UDS JSON-RPC 2.0 server (newline-delimited, serial per connection) + the loopback TCP HTTP control plane (`http.go`: one request per POST, same method surface and error codes, default `127.0.0.1:11519`, settlement P7); methods split across `service.go` + `source.go`/`rules.go`/`outbound_config.go`/`team.go`; `rpc.hello` binding `{name:"factory-ai", version:"0.1.0"}` is controller-binding; `factorystages.go` adds `/v1/factory/stages/{stage}` — a pure translation layer for the cowork factory_ring live mode (issue #30): scout=lead.list, admit=guard.admit.material proxy, bid/build/deliver/accept=run.dispatch S1..S4, watch=project.get/list; never advances the state machine |
| `scripts/start.sh` | Lifecycle `start/stop/status/restart`; pid + log under `<dir>/logs/` |
| `packaging/` | Release packaging: `pyproject.toml` + `build-wheel.sh` + `launcher.py` (per-platform PyPI wheels wrapping the Go binary; `factory-ai` console script pins `FUSION_FACTORY_AI_SIDECAR_PYTHON`) and `homebrew/factory-ai.rb` (tap formula, tarball sha256-stamped) |
| `scripts/backup.sh` / `restore.sh` / `verify-restore.sh` | DR drill (M3a): online VACUUM INTO snapshot + manifest, manifest-verified restore with live-root guard (exit 2 without `--allow-live`), restore proof (manifest re-check + `config.validate` + full event hash-chain replay, "VERIFY OK <n>") |

## Commands

```bash
go build ./...                                   # compile
go build -o bin/factory-ai ./cmd/factory-ai   # produce the binary
go vet ./...                                     # static checks
go test ./... -count=1                           # tests (541 across 32 packages)
gofmt -l .                                       # format check (tabs; gofmt wins)
./scripts/start.sh start|stop|status|restart     # service lifecycle
```

`cmd/factory-ai/e2e_test.go` boots the real binary against a temp data dir
and exercises the full wire surface. The Python sidecar has its own
stdlib-unittest suite under `sidecar/channel-bridge/` (run with the venv
python, no pytest needed).

Full runbook, config-root requirements, data-root layout, flags/env table,
and the API method table: see `README.md` / `README_CN.md`.

## Install / release

Two distribution channels, both auto-resolving the sidecar interpreter:
`pip install fusion-factory-ai` (per-platform wheels) and
`brew install dahai80/fusion-mlx/factory-ai` (tap formula). Release flow:
tag push (`v*`) drives `.github/workflows/release.yml` (tarballs + wheels;
wheels publish to PyPI via Trusted Publishing) — then bump the version in
`packaging/pyproject.toml`, stamp the tarball sha256s into
`packaging/homebrew/factory-ai.rb`, and update the tap formula.

## M1 delivery loop

M1 activates headless agent execution on top of the M0 state machine; gates
themselves are untouched — M1 fills their inputs. `run.dispatch
{project_id, stage}` creates a `runs` row (`running`) + `run.dispatched`
event, ensures the team/task mapping on agent-studio idempotently
(`teams.register`, task `<project>-<stage>`; registry is in-memory on the
studio daemon — re-registration after a studio restart is expected), runs
`teams.run_member` in a goroutine (30 min deadline, panic recovered into a
`run.failed` row), and returns `{run_id, task_id, status:"running"}` —
clients poll `run.list`. A second dispatch while a run is pending/running
for the same project+stage is `-32000`. On success each declared stage
output is written to `ai-XXXX/docs/<name>.md` (from the member's
`artifact_ref`, fallback `result.summary`), sha256-hashed into an
`artifacts` row + `artifact.recorded`; one `costs` row is recorded on EVERY
terminal run (ok/capped/error) from `teams.run_usage` — capped and error
runs record costs but write NO artifacts (fail closed, gate fails honestly).
`outbound.send` renders a draft `.eml` + delivery row (`sent_at` NULL); the
operator hand-edits the `To:` header between `outbound.send` and
`outbound.transmit`, and a sent draft blocks re-send (O_EXCL) until removed.

## M2 additions

M2 (branch `feat/bizplane-m1`, plan
`docs/superpowers/plans/2026-11-29-bizplane-m2.md`) adds four legs on top of
the M1 loop; see README "Email channel / Platform connector / Budget caps /
Weekly commercial report" for the full picture:

- **Channel-bridge sidecar** (`internal/sidecar` +
  `sidecar/channel-bridge/`): Python stdio JSON-RPC process wrapping
  fusion-channel — IMAP polling into `lead.create` (persisted UID cursor,
  advance only after a full batch) and the real SMTP send for
  `outbound.transmit`. Respawns on next use after a failure.
- **Transmit + adapters**: `outbound.transmit` is hash-bound-approval gated
  (G5a `delivery-approve` must bind the CURRENT on-disk `delivery-package.md`
  hash; recorded `package_hash` must not drift) and records a
  `transmit_receipts` row on success; disabled/credential-less/sidecar-down
  falls back to `{sent:false, draft_mode:true}`. The platform connector
  (`internal/connector`, migrations 0003-0005) is dormant v1: credential-gated,
  feeds readiness P5 + `platform.status`, never activated by config alone.
- **Budget caps**: `budget.yaml` (`per_project_tokens`, `per_stage_tokens`)
  checked inside the dispatch transaction; exceeding a cap is the `-32000`
  business refusal before any runs row exists.
- **Weekly report** (`internal/report`): ticker-driven build (no RPC trigger;
  `report.list`/`report.get` are read-only verbs), red-line fail-closed when
  an email lead's title equals its intake subject, O_EXCL markdown artifact,
  self-send exempt from hash-bound approvals, `sent_at` NULL on any degraded
  leg.

## M3a additions

M3a (branch `feat/bizplane-m1`, spec
`docs/superpowers/specs/2026-11-30-bizplane-m3a-design.md`) adds DR,
concurrency hardening, and the retro pipeline; see README "Disaster recovery
/ Multi-project concurrency / Project-bound approvals and the G1 price /
Quote-vs-actual retro (M3a)" for the full picture:

- **DR drill**: `scripts/backup.sh` (online `VACUUM INTO` snapshot + side
  files + full config-root copy + sha256 manifest; target must sit outside
  both roots), `restore.sh` (manifest-verified placement; refuses exit 2 on
  an existing live data root without `--allow-live`, which also requires the
  daemon stopped), `verify-restore.sh` (manifest re-check + `config.validate`
  + full event hash-chain replay on a staged copy; prints `VERIFY OK <n>`).
  Same-host restore only (keychain refs do not resolve elsewhere); the
  agent-studio side (team registry/task board) is NOT captured — re-register
  after a restore.
- **Concurrency + per-task pause**: dispatch goroutines run projects in
  parallel (single-open-run index per `(project, stage)`); a budget-cap trip
  pauses the task's `stage_runs` overlay (`paused`) while `projects.status`
  stays `active`; `project.resume` clears the overlay only and
  `project.transition` refuses paused stages; `finishRun` retries
  `SQLITE_BUSY`/BUSY_SNAPSHOT (5 attempts, linear backoff).
- **Quote price capture**: `approval.decide` with `price_override` on a
  project-bound `quote-approve` approval (`approval.request` optional
  `project_id`, unknown project `-32602`); `approvals.LatestApprovedPrice`
  (latest approved wins) is the only estimate source.
- **Variance honesty**: variance = quote price vs machine-readable actuals
  (`SUM(est_cost)` from `costs`) ONLY. With studio #826 open, actuals are
  zero, `variance_pct` stays `null`, and the markdown prints the literal
  `token actuals: missing (upstream #826)` — never a fabricated number.
- **rates.yaml**: optional strict-parsed config (currency, threshold, per-role
  reference rates recorded verbatim, never variance inputs); missing file =
  zero config with documented defaults (`CNY`, `20`).
- **S2 note**: leaving stage S2 with a passing gate appends `retro.note` when
  variance is computable and strictly above the threshold; a note failure is
  fail-visible (loud log), never a failed transition.
- **S5 archive hook (fail-closed)**: `sm.Machine.SetArchiveHook` runs
  `retro.ArchiveHook` inside the archive transaction right before commit —
  `<config-root>/ai-XXXX/docs/retro.md` (O_EXCL, containment-checked) +
  `retro.recorded` event; a retro failure rolls back the whole archive.
- **`retro.get {project_id}`**: `{retro}` for archived projects, `-32000`
  otherwise.

## M3b additions

M3b (branch `feat/bizplane-m1`) is a hardening + report-view pass; see
README "M3b hardening (report business view + fail-closed fixes)" for the
full picture:

- **Report business view**: one `报价 <price> <currency> · 闸门 a/r ·
  已交付` line per project (currency from `rates.yaml`, default `CNY`),
  all-time window disclosed on the artifact's `Window:` line.
- **Paused dispatch refusal**: `run.dispatch` fails closed (`-32000`,
  `dispatch: stage <id> is paused (resume before dispatch)`) when the
  project's open stage run is paused — resume-then-dispatch is enforced.
- **Orphan retro cleanup**: when the archive transaction fails after the
  retro hook wrote `retro.md`, the orphan file is removed best-effort
  (original error preserved) so an archive retry is never blocked by O_EXCL.
- **`price_override` validation**: `approval.decide` validates the price at
  the RPC boundary (`^\d{1,12}(\.\d{1,2})?$` after trim, must parse > 0,
  else `-32602`); a whitespace-only value clears the price, a missing field
  leaves the row unchanged, existing rows are not migrated.

## M4a additions

M4a (branch `feat/bizplane-m1`) opens the per-source inbound browse surface
backing the console's S0 source-browse tabs: `source.browse {source, limit}`
lists an email source's live mailbox newest-first through the sidecar's new
read-only `list_email` (limit default 20, clamped to 1..50) with each row
annotated `ingested`/`lead_id` from the lead dedup index (non-email sources
serve their already-ingested queue rows), and `source.ingest {source, uid}`
fetches one message by UID through the read-only `fetch_email` and runs the
exact poller ingest path (shared `sidecar.IngestEmail` helper — same
`lead.created` event + tree writes; dedup on `(source, external_ref)`
returns the existing lead with `created:false`). Both are pure reads on the
mailbox — the poller UID cursor and IMAP `\Seen` flags are never mutated;
the rpc `Service` gains `SetMailbox` wiring and both methods fail closed
(`-32000`) until the sidecar client is set; unknown source/kind mismatch is
`-32602`, and a browse never degrades to an empty list with a note.

## M4b additions

M4b closes the selection loop from operator feedback (migration 0008,
`source_feedback` table): `source.feedback {source, external_ref, decision,
snapshot, ingest}` upserts one accept/reject label per `(source,
external_ref)` with a `source.feedback.recorded` event in the same
transaction (last decision wins; the subject/from/excerpt snapshot rides the
row so induction never re-fetches the mailbox; `ingest:true` + `accept`
chains the regular ingest leg — on ingest failure the feedback row stands
and the error discloses both facts; email sources only, `-32602`
otherwise). `source.rules.propose {source}` is a deterministic induction
over the labeled rows — subject tokens (unicode letter/digit runs ≥2 chars,
lowercased) + full sender address + sender domain; a candidate qualifies
with ≥2 accepts and 0 rejects; top 5 by matched accepts; empty under 3
labeled rows (`inductionMinLabels`), no LLM anywhere. `source.rules.apply
{source, rules}` persists approved rules into `<config-root>/sources/
<source>.yaml` through a yaml.Node tree edit replacing ONLY the `rules` key
(comments/key order/other keys survive; empty rules render `rules: []`,
tmp+rename atomic), field ∈ `subject|from|body`, `matches` trimmed 1..64
chars (`-32602` otherwise), then reloads that single source in memory via
`config.LoadSource` — the poller applies the rules without a daemon
restart (`source.rules.updated` event). Console side (separate repo): a
忽略 button per browsed row and a rules-proposal card above the email list
(fetch on every browse refresh; apply posts the rules back and reloads the
pipeline config).

## M4c additions

M4c (human feedback 2026-12-01) exposes the outbound.yaml channel config to
the console P4 editor: `outbound.config.get` (editor payload, credentials as
keychain REF strings only, missing file = fail-visible `-32000`) and
`outbound.config.update` (validate-then-rewrite: port 1-65535, bare keychain
refs, host+username non-empty when transmit enabled, `-32602` otherwise;
yaml.Node edit touches only the editable keys — comments and the report
block survive; encoded result passes `readiness.LoadOutboundConfig` BEFORE
the tmp+rename; `outbound.config.updated` event). The report block is
deliberately not editable (operator address is approval-exempt).
`svc.SetConfigRoot(configRoot)` is now wired in `cmd/factory-ai/main.go` — it
was test-only, which left both `outbound.config.*` AND `source.rules.apply`
unusable against a live daemon. Console side (separate repo): P4 detail
form over `GET/POST /api/pipeline/outbound/config`.

## Team role editing (live)

`team.get` returns the deployed team (team.yaml workers, per-stage role +
gate assignments, budget/concurrency/timeout limits). `team.update` replaces
the team.yaml worker list (validated: ≥1 worker, no duplicate names, stages
must exist in pipeline.yaml, a stage's assigned role must exist) and
re-registers with the studio daemon; a sync failure is surfaced as
`sync_error` but non-fatal — the next dispatch retries registration.
`team.sync` forces the studio round trip. Console side (separate repo):
per-member role editor.

## M4d additions

M4d (batch finance read, fixes #18/#19) adds `project.finance_summary` — a
param-free read-only verb returning one row per project: `has_approved_quote`
(explicit boolean so active pre-G1 vs post-G1 projects are distinguishable),
`quote_price` from `approvals.LatestApprovedPrice(projectID, "quote-approve")`
(newest priced approved row wins; null when missing, never zero), `currency`
from `rates.yaml` (default `CNY`), and per-project cost sums
(`tokens_in`/`tokens_out`/`est_cost`, dispatch cost only — no payment
semantics). Implementation: `internal/rpc/finance.go`.

## P5 settlement cutover (ownership -> fusion-identity)

P5 (issue #21 leg, upstream dahai80/fusion-identity#137) retires the local
ownership domain and settles it into the identity daemon's
`/v1/ownership/declare` + `/v1/ownership/get`:

- `internal/ownership` is now a thin HTTP client (`Client`): `Declare`
  (monotonic epoch floor; identity 409 `epoch_below_floor` types to
  `*EpochBelowFloorError` carrying the persisted floor) and `Get`
  (structured `ownership_missing` returned as a normal result -- the
  red-team defect fix: an undeclared resource never surfaces as `-32000`).
- RPC: `ownership.declare {tenant_id, resource_type, resource_ref, epoch}`
  and `ownership.get {resource_ref}` are the only ownership verbs; the
  eleven lease-lifecycle verbs (`issue`/`renew`/`revoke`/`quarantine`/
  `reset`/`begin_drain`/`authorize`/`cutover_*`/`rollback`) are unregistered
  (`-32601`).
- Wiring (main.go): `FUSION_IDENTITY_URL` (default
  `http://127.0.0.1:11470`) + `FUSION_IDENTITY_SERVICE_TOKEN`; no token =
  nil backend = the pinned `-32000` fail-closed error on both verbs.
- The local ownership tables (migration 0014) are dormant -- no code reads
  or writes them; dropping them is gated on the operator data migration to
  identity (tracked in `docs/migration/platform-settlement.md`).

## P3 settlement cutover (approvals -> fusion-harness gates CAS)

P3 (issue #21 leg, upstream dahai80/fusion-harness#474/#479) makes the
harness daemon's gates CAS the decision-concurrency authority for human
approvals; `internal/approvals` shrinks to the adapter the deprecation
marker promised:

- `internal/harness` is the new UDS JSON-RPC client: `Create` (opens a
  `human_approval` gate, returns the ONE-TIME cas token), `Query`, `Decide`
  (compare-and-swap; vocabulary approved|rejected — mapped from
  approve|reject), and `IsGateError` (harness STRING code `gate_error`:
  unknown gate / already decided / token mismatch).
- Adapter behavior: `Request` opens the gate BEFORE the local insert
  (gate_id + cas_token stored in migration 0022 columns); `Decide` wins the
  gate CAS BEFORE the write transaction (no network I/O inside the SQLite
  write lock), re-checks pending inside the transaction (second winner
  filter), then flips + snapshots + events unchanged. A decided gate = the
  race was lost (fail closed); an unknown gate (in-memory authority lost to
  a harness restart) self-heals by recreating a fresh gate and deciding on
  it — the row still flips exactly once. Harness unreachable = decide
  refuses, row stays pending.
- KEPT factory-ai-side (harness has none of it): SQLite rows, hash-bound
  subjects, `LatestApprovedPrice`/`LatestApprovedPriceWith` (retro/report/
  finance), the list verb, hash-chained events, price_override snapshots.
- Wiring (main.go): `FUSION_HARNESS_SOCKET` (default
  `$FUSION_HOME/run/harness.sock`, FUSION_HOME default `~/.fusion`);
  socket-absent = the pre-cutover local-only decide path (not an error —
  the harness may simply not be deployed).
- `internal/harness/testdaemon` is the stub harness (real CAS semantics,
  STRING gate_error codes, sockets under /tmp).

## P2 settlement cutover (compliance -> fusion-guard)

P2 (issue #21 leg, upstream dahai80/fusion-guard#62) retires the local
scanner/rules engine and settles compliance into the guard daemon's
`guard.compliance.scan/approve/recheck/latest_pass` UDS surface:

- `internal/compliance` keeps types.go (Slot/Verdict/ScanRequest/Approval/
  RecheckRequest/ArtifactInput, errors, decisions, `Guard` interface) and
  adds a UDS JSON-RPC `Client` (newline-framed, one round trip per conn,
  deadline via ctx). DELETED: review.go (Service), scan.go, patterns.go,
  artifacts.go, rules_v1.json, the local scanner test suite — the guard
  ships the identical rules_v1 and persists verdicts guard-side.
- Client methods: `Scan`/`Recheck` (artifacts base64 `content_b64` on the
  wire), `Approve` (guard validates against the persisted scan), and
  `LatestPass` (implements `Guard` for operations preflight). Guard error
  vocabulary: `-32012` ComplianceDenied maps chained to `ErrNoValidPass`,
  `-32001` unauthorized, `-32602` invalid params; the wire message is
  intentionally generic (detail lives in guard logs only).
- Wire shapes are field-for-field the pre-cutover compliance.* RPC contract
  — the rpc handlers and console clients see no change.
- Wiring (main.go): `FUSION_GUARD_SOCK` (default `/tmp/fusion-guard.sock`);
  the backend wires only when the socket EXISTS at startup (peercred auth,
  no token), otherwise nil — and a nil `*compliance.Client` is converted to
  a true nil `compliance.Guard` interface before `operations.New` so every
  `!= nil` fail-closed check stays honest.
- `internal/compliance/testguard` is the stub guard UDS daemon used by tests
  (deterministic rules-light scanner: `password` blocks, `unlimited
  revisions`/slot mismatch reviews, sha256 payload hash; sockets live under
  `/tmp` — macOS 104-char sun_path cap overflows per-test temp dirs).
- The local `compliance_scan`/`compliance_approval` tables (migration 0019)
  are dormant (no reads/writes); the guard owns persistence now.

## P4 settlement cutover (commission -> fusion-commerce)

P4 (issue #21 leg, upstream dahai80/fusion-commerce#19) retires the local
commission slice and settles it into the commerce daemon's
`POST /v1/commission/quote` + `/v1/commission/bind`:

- `internal/ledger/commission.go` (the D-18 `BindCommissionQuote` tiered
  computation, zero external callers) is DELETED. The upstream
  `(tenant, client_ref)` binding row + audit stream are the ledger record
  now; upstream `bind` is idempotent per `(tenant, client_ref)`.
- `internal/commerce` is the new thin HTTP client (`Client`): `Quote`
  (compute without persisting) and `Bind` (quote + persist, replay returns
  the stored row). The tenant rides the `X-Fusion-Tenant` header, never the
  body; upstream error envelope `{"error", "detail"}` types to
  `*commerce.APIError`.
- RPC: `commission.quote {tenant_id, ...CommissionQuoteInput}` and
  `commission.bind {...}` (same params); `tenant_id`/`client_ref` empty is
  `-32602`.
- Wiring (main.go): `FUSION_COMMERCE_URL` (default
  `http://127.0.0.1:11512`) + `FUSION_COMMERCE_TOKEN`; no token = nil
  backend = the pinned `-32000` fail-closed error.
- Upstream gap (issue filed on dahai80/fusion-commerce): the commission
  routes currently accept identity JWTs only (`s.auth`); `internalAuth`
  service-token mode is not applied there, so live service-to-service calls
  401 until upstream lands the fix.
- The remaining ledger verbs (`ledger.ensure_pool` .. `ledger.payment_fact`)
  STAY LOCAL: pools/reserve/settle/FX/payment-facts have no upstream
  counterpart yet (documented in the settlement doc, not deleted).

## P6 settlement cutover (mailbox read surface -> fusion-channel)

P6 (issue #21 leg, upstream dahai80/fusion-channel#12, PR #13 v0.1.10) moves
the sidecar's browse/ingest-by-uid IMAP plumbing onto the channel adapter's
read-only surface (`EmailImapAdapter.list(limit)` headers + `fetch(uid)`
full MIME, readonly BODY.PEEK, one stateless session per call):

- `sidecar/channel-bridge/imap_source.py`: `build_browse_fetch`/
  `build_read_fetch` (hand-rolled imaplib) DELETED; `list_email`/
  `fetch_email` now run on `build_read_adapter(...)` (thin
  `EmailImapAdapter` construction). Wire shapes unchanged (console sees no
  difference): browse rows keep `uid` int, ISO-8601 date, 2000-char excerpt
  (excerpt + date fallback come from a per-row `adapter.fetch`); a listed
  uid whose fetch misses still lists (empty excerpt/date). main.py wraps
  the now-async entries with `asyncio.run`.
- The POLL leg is deliberately NOT cut over: `adapter.list` caps at 50
  (newest window) and would permanently starve the oldest mail in a backlog
  > 50 — the M2 bug the UID-cursor UNSEEN search fixes. Poll keeps its
  cursor fetch via the adapter's `imap_fetch` extension point, so
  SeenStore stays; `smtp_out.py` + `keychain.py` unchanged.
- Cost note: browse costs one IMAP session per row (~21 logins for a
  20-row page) — upstream has no batch surface; accepted for an
  operator-facing page.
- Fixed en route (pre-existing): sidecar tests hardcoded env-override
  names predating the fold rule — `env_var_for_ref` is prefix + folded
  FULL ref, so `factory-ai-*` refs double that segment; tests now derive
  names via `env_var_for_ref`.

## P7 TCP control plane (issue #27)

The daemon now serves the JSON-RPC surface over TWO transports: the primary
UDS newline protocol (unchanged) and a supplementary **loopback TCP HTTP
control plane** (default `127.0.0.1:11519`, registered in the monorepo
port-registry business segment). Semantics: one JSON-RPC 2.0 request per
HTTP `POST` body (`Content-Type: application/json` reply, always HTTP 200
for JSON-RPC envelopes — the numeric error code is the fail-visible signal),
non-POST is `405` with `Allow: POST`, request bodies are capped at 1 MiB
(`413`), and `rpc.ListenHTTP` refuses any non-loopback bind (the plane
carries the same authority as the UDS — no additional auth beyond host
reachability). `--http-addr off` / `FUSION_FACTORY_AI_HTTP_ADDR=off`
disables the TCP plane for UDS-only deployments. The gateway registration
leg (routing `:11432` consumers to the daemon) and the console direct-dial
retirement consume this surface and are tracked downstream.

## Factory stage surface (issue #30)

The TCP plane serves `POST /v1/factory/stages/{stage}` (cowork factory_ring live source): a pure translation layer re-issuing each request as the mapped JSON-RPC method through `processLine` (scout=lead.list, admit=guard `guard.admit.material` proxy via the compliance client — whose shared-secret §12.1 support landed here after live probing showed every compliance call was unauthorized against a secret-bearing daemon, bid/build/deliver/accept=run.dispatch S1..S4, watch=project.get/list). Non-2xx = ring fail-visible; -32602/-32601→422, -32000→409. The ring points directly at the loopback plane (the cowork node sends no credential); the state machine is never advanced by the adapter.

## Boundaries

- Standalone repo — never import public fusion repos; no third-party
  imports beyond `modernc.org/sqlite` and `gopkg.in/yaml.v3` without
  explicit approval.
- cgo-free: no `mattn/go-sqlite3` (or any cgo dependency) anywhere — keeps
  cross-compilation working.
- Primary transport UDS; one supplementary loopback TCP HTTP control plane
  (settlement P7, issue #27): same JSON-RPC method surface and error codes
  over POST, default `127.0.0.1:11519` (`--http-addr` /
  `FUSION_FACTORY_AI_HTTP_ADDR`, `off` disables), loopback bind enforced in
  `rpc.ListenHTTP`, port registered in
  `~/fusion/architecture/port-registry.yaml` (validated by
  `python ~/fusion/scripts/check-ports.py` from the fusion monorepo).
- Fail-closed everywhere: missing/invalid config aborts startup with a
  non-zero exit; unknown methods/params/fields are JSON-RPC errors; gates,
  probes, and reviews fail visibly instead of guessing.
- Comments, log messages, commits, PRs: English only. Product docs are
  bilingual (`README.md` EN + `README_CN.md` CN, mirror structure).
- `rpc.hello` result `{name:"factory-ai", version:"0.1.0"}` and the pinned
  `not implemented until M1` stub message are controller-binding — do not
  change them without a spec update.
- `project.transition` is the only mutation path into the state machine;
  never write project/stage state with direct SQL outside `internal/sm`.
