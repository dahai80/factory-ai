# bizplane → factory-ai extraction & rename design

Date: 2026-12-02. Status: approved (user decisions recorded below).

## Intent

The delivery-pipeline daemon (bizplane) lived inside the private
`dahai80-business/business` repo. Anyone downloading `dahai80/fusion-console`
saw a Pipeline page pointing at a daemon they could not obtain. Extract the
daemon into its own public repo `dahai80/factory-ai` and rename everything
(service, binary, socket, env, config keys) so the console's documented
default paths resolve out of the box.

## User decisions

- **Repo history**: fresh git history (new repo, single initial commit) —
  the private repo's history is not published.
- **Data migration**: migrate existing runtime data from `~/.fusion/business`
  to `~/.fusion/factory-ai` (not a fresh start).
- **Naming**: complete rename, no legacy-name compatibility layer
  (no fallback reads of `bizplane.*`, no dual env prefixes).

## Rename map (authoritative)

| Old | New |
|---|---|
| repo `dahai80-business/business` (subdir `bizplane/`) | `dahai80/factory-ai` (public) |
| Go module `github.com/dahai80-business/business/bizplane` | `github.com/dahai80/factory-ai` |
| binary/service `bizplane` | `factory-ai` |
| data dir `~/.fusion/business` | `~/.fusion/factory-ai` |
| socket/pid/log/db `bizplane.*` | `factory-ai.*` |
| env `FUSION_BIZPLANE_*` / `FUSION_BUSINESS_*` | `FUSION_FACTORY_AI_*` (IMAP credential override becomes single-prefix `FUSION_FACTORY_AI_EMAIL_IMAP`) |
| keychain item `bizplane-email-imap` | `factory-ai-email-imap` (secret copied to the new item name) |
| console config section `bizplane` | `factory_ai` |
| console default start script `~/fusion/business/bizplane/scripts/start.sh` | `~/fusion/factory-ai/scripts/start.sh` |
| config root `~/fusion/business` (the business checkout) | default `<dir>/config` (config now ships with the repo; override via `--config-root` / `FUSION_FACTORY_AI_CONFIG_ROOT`) |

## Non-goals

- No behavioral changes: wire protocol, RPC methods, DB schema, and the
  console's Pipeline API surface are unchanged.
- No legacy-name compatibility: old env names, old socket paths, and old
  keychain item names are not read as fallbacks.
- Historical plan/spec filenames (`2026-11-2x-bizplane-*.md`) and the
  development branch name `feat/bizplane-m1` stay as-is — they are history,
  not running config.

## Constraints carried over

- Console ⇄ daemon contract unchanged: newline-delimited JSON-RPC 2.0 over
  UDS, error codes are JSON numbers, `DisallowUnknownFields` on params.
- The daemon keeps its own `scripts/start.sh` lifecycle (spec 14.1) — it is
  not managed by fusion-supervisor.
- Secret material stays out of git: the IMAP credential lives in the OS
  keychain, referenced by item name only.
