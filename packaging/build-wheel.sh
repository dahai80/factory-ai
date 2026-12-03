#!/usr/bin/env bash
# Build one platform wheel for fusion-factory-ai. The wheel bundles the Go
# daemon binary plus the channel-bridge sidecar scripts; hatchling packages
# the staged tree under packaging/py. Usage:
#   ./packaging/build-wheel.sh <goos> <goarch> <wheel-platform-tag>
# e.g. ./packaging/build-wheel.sh darwin arm64 macosx_11_0_arm64
set -euo pipefail

GOOS="${1:?usage: build-wheel.sh <goos> <goarch> <platform-tag>}"
GOARCH="${2:?missing goarch}"
PLAT="${3:?missing wheel platform tag}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STAGE="$REPO_ROOT/packaging/py/factory_ai_sidecar"
DIST="$REPO_ROOT/packaging/dist"

echo "staging sidecar scripts"
rm -rf "$STAGE"
mkdir -p "$STAGE/bin" "$STAGE/sidecar/channel-bridge"
cp "$REPO_ROOT/packaging/launcher.py" "$STAGE/launcher.py"
cp "$REPO_ROOT"/sidecar/channel-bridge/*.py "$STAGE/sidecar/channel-bridge/"
rm -f "$STAGE"/sidecar/channel-bridge/test_*.py
cat > "$STAGE/__init__.py" <<'EOF'
# factory_ai_sidecar: bundled channel-bridge sidecar + daemon launcher for
# the fusion-factory-ai wheel. The Go daemon resolves main.py relative to
# the bundled binary; the launcher resolves the binary relative to this
# package. Neither imports this package at runtime.
EOF

echo "building daemon binary (GOOS=$GOOS GOARCH=$GOARCH)"
BIN="factory-ai"
[ "$GOOS" = "windows" ] && BIN="factory-ai.exe"
# Stamp the wheel version into the binary: `factory-ai --version` is what
# installers (fusion-console setup) compare against their minimum.
VERSION="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$REPO_ROOT/packaging/pyproject.toml" | head -1)"
(cd "$REPO_ROOT" && CGO_ENABLED=0 GOOS="$GOOS" GOARCH="$GOARCH" go build -ldflags "-X main.daemonVersion=${VERSION}" -o "$STAGE/bin/$BIN" ./cmd/factory-ai)
# Fail the build when the binary is not for the requested platform.
BUILT="$(go version -m "$STAGE/bin/$BIN" | awk '$2 ~ /^GOOS=|^GOARCH=/ {print $2}' | sort | tr '\n' ' ')"
case "$BUILT" in
    "GOARCH=$GOARCH GOOS=$GOOS ") ;;
    *) echo "error: built binary is '$BUILT', want GOOS=$GOOS GOARCH=$GOARCH" >&2; exit 1 ;;
esac

cp "$REPO_ROOT/README.md" "$REPO_ROOT/packaging/README.md"

echo "building wheel"
(cd "$REPO_ROOT/packaging" && rm -f dist/*.whl && "${PYTHON_BIN:-python3}" -m hatchling build -t wheel)
WHEEL="$(ls "$DIST"/fusion_factory_ai-*.whl | head -1)"

echo "retagging wheel: $PLAT"
"${PYTHON_BIN:-python3}" -m wheel tags --platform "$PLAT" --python-tag cp310 --abi-tag abi3 --remove "$WHEEL"

echo "done: $(ls "$DIST"/fusion_factory_ai-*.whl)"
