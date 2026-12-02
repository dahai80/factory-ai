# factory-ai packaging: PyPI + Homebrew + console Setup install card

Date: 2026-12-02. Status: draft for approval.

## Intent

The fusion-console Setup tab can one-click-install agent-studio (workspace /
PyPI / Homebrew). factory-ai has no equivalent: a user who downloads
fusion-console without the monorepo cannot install the Pipeline daemon at
all. Goal: factory-ai installable via PyPI and Homebrew, and a Setup-tab
Pipeline section with the same probe-based install card.

## User decisions

- PyPI route confirmed; sidecar dependency resolved by **publishing
  fusion-channel to PyPI** (already a public Apache-2.0 repo), not vendoring.

## Current building blocks

- fusion-agent-studio precedent: PyPI package + formula in the existing
  `dahai80/fusion-mlx` Homebrew tap; console `internal/server/studio.go`
  probes candidate interpreters (workspace venv → brew venv → python3) and
  `web/src/StudioBootstrap.tsx` renders the install card
  (auto/workspace/pypi/brew buttons + phase/log stream).
- factory-ai runtime = Go binary (cmd/factory-ai) + Python sidecar
  (sidecar/channel-bridge, imports fusion_channel). Workspace installs
  resolve the sidecar interpreter from `<configRoot>/../.venv/bin/python`
  or FUSION_FACTORY_AI_SIDECAR_PYTHON.

## Design

### 1. fusion-channel → PyPI (one-time, then on releases)

`python -m build` + twine upload from the fusion-channel repo (tag-driven
GitHub Actions once the first manual publish proves the metadata). factory-ai
pins a minimum version in its wheel dependencies.

### 2. factory-ai PyPI package

- Package name `factory-ai`. Per-platform wheels (ruff pattern): each wheel
  bundles the platform Go binary under `factory_ai_bin/` plus the
  channel-bridge sidecar as a real python package `factory_ai_sidecar`
  (source-mapped from sidecar/channel-bridge).
- Console-script entry point `factory-ai`: execs the bundled daemon with
  `--dir ~/.fusion/factory-ai` defaults, and sets
  FUSION_FACTORY_AI_SIDECAR_PYTHON to its own interpreter so the sidecar
  resolves inside the install venv — no start.sh needed.
- Dependencies: `fusion-channel>=0.1.7`. No keychain/secret material.

### 3. Homebrew formula (existing dahai80/fusion-mlx tap)

Formula `factory-ai` = python virtualenv install of the PyPI package (the
standard pypi-via-brew shape): `virtualenv_install_with_resources` style,
binary + sidecar land in the formula venv, `factory-ai` on PATH via
brew shims. No separate Go bottle build to maintain.

### 4. Release automation

GitHub Actions in factory-ai: on tag `v*` — go build for darwin/linux
amd64+arm64 → build wheels for the same matrix → publish to PyPI (trusted
publisher) → create GitHub release with raw binaries. Tap formula bumps
manually (or via workflow PR) after each release.

### 5. Console Setup tab — Pipeline section

Mirror the studio card:

- `GET /api/pipeline/install/status`: { installed, daemon_running, enabled,
  source: workspace|pypi|brew|none, dir, socket, phase, logs, error }.
  installed = a factory-ai daemon binary is resolvable (workspace checkout
  bin, brew venv, PATH console-script) — socket-answer remains the
  liveness truth.
- `POST /api/pipeline/install` {method: auto|workspace|pypi|brew}:
  - workspace: build Go binary in the checkout, start via scripts/start.sh
  - pypi: pip install factory-ai into the shared venv, start via the
    console script
  - brew: brew install dahai80/fusion-mlx/factory-ai, start via its console
    script
  - auto: just start the best resolvable install
  Same background job shape as studio (phase idle|installing|starting|
  done|error, streamed logs), ending with a bounded socket-wait.
- Start resolution order (shared by daemon start/stop handlers): explicit
  config start_script → workspace checkout start.sh → brew venv factory-ai
  → `factory-ai` on PATH. Replaces the current single hardcoded default.

### Non-goals

- No Windows packaging (daemon is darwin/linux; console cross-build covers
  windows but factory-ai targets the local-host UDS model).
- No auto-update of the tap formula in v1 (manual bump documented).

## Constraints

- Secrets never enter wheels/formulas/tap (keychain refs only).
- Console server only shells out with fixed arguments; user consent per
  install method (same as studio).
- English-only code/logs/docs in repos; README.md EN + README_CN.md CN.
