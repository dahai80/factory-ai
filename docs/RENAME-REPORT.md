# Rename report: bizplane → factory-ai

Date: 2026-12-02. Design: `docs/superpowers/specs/2026-12-02-bizplane-to-factory-ai-design.md`.

## Verification (grep proof, this repo at the initial commit)

| Check | Command | Result |
|---|---|---|
| Old module path in Go code | `grep -rl "dahai80-business" --include="*.go" .` | 0 files |
| Old binary name in Go code | `grep -rn "bizplane" --include="*.go" .` | 0 hits |
| Old env prefixes | `grep -rn "FUSION_BIZPLANE\|FUSION_BUSINESS" --include="*.go" .` | 0 hits |
| bizplane anywhere outside markdown | `grep -ril bizplane --exclude-dir=.git --exclude="*.md" .` | 0 files |
| Module path | `head -1 go.mod` | `github.com/dahai80/factory-ai` |

## Intentional remaining `bizplane` mentions (markdown only)

- `README.md` / `README_CN.md` / this report / the design spec: provenance
  statements ("extracted from the private `dahai80-business/business` repo")
  and the rename map itself — they must name the old identifiers to describe
  the rename.
- Historical plan/spec filenames (`docs/plans/2026-11-27-bizplane-*.md`,
  `docs/superpowers/*bizplane*`) and the development branch name
  `feat/bizplane-m1`: history, not running config. The files themselves live
  in the private source repo, not here.

## Build / test evidence

- `go build ./...` — success
- `go vet ./...` — no issues
- `go test ./... -count=1` — 339 tests passed in 18 packages

## Not renamed (by design)

- `PIPELINE_TEAM = "bizplane-pipeline"` in fusion-console
  (`web/src/pipeline/TeamBindingPanel.tsx`): the agent-studio team is
  registered and bound under that name in live state; renaming it would
  orphan the binding. It is a deployed key, not a service identity.
- Keychain item rename (`bizplane-email-imap` → `factory-ai-email-imap`)
  happens in the data-migration step, not in this repo.
