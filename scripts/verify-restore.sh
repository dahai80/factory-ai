#!/usr/bin/env bash
# factory-ai DR restore verification: proves a restored data + config root is
# a working control plane, not just a bag of copied bytes.
#
# Usage: verify-restore.sh <restored-data-root> <restored-config-root> [backup-dir]
#
# Checks:
#   1. manifest re-check (optional): when manifest.sha256 is available —
#      passed explicitly via <backup-dir> or found beside the restored db —
#      every restored file is re-hashed against it.
#   2. config.validate over a THROWAWAY UDS: the restored config root loads
#      and validates (req-policy.md, team/pipeline/sources/budget yaml).
#   3. full event-chain replay over audit.query: the sha256 prev_hash chain
#      is recomputed client-side for every event (python3 helper, same
#      algorithm as internal/events: sha256(prev || ts || type || entity ||
#      entity_id || canonical payload_json), 32-zero-byte genesis).
# The restored daemon boots on a throwaway socket with a nonexistent
# --studio-sock, so it can never talk to the real agent-studio daemon.
# Prints "VERIFY OK <event-count>" on success, exits 1 on any failure.

set -euo pipefail

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "usage: $0 <restored-data-root> <restored-config-root> [backup-dir]" >&2
    exit 1
fi

DATA_ROOT="$1"
CONFIG_ROOT="$2"
BACKUP="${3:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODULE_DIR="$(dirname "$SCRIPT_DIR")"
DB_NAME="factory-ai.db"

fail() {
    echo "verify-restore: error: $1" >&2
    exit 1
}

log() {
    echo "verify-restore: $1"
}

command -v python3 >/dev/null 2>&1 || fail "python3 not found on PATH; it is required for the chain replay"

[ -d "$DATA_ROOT" ] || fail "restored data root does not exist: $DATA_ROOT"
[ -f "$DATA_ROOT/$DB_NAME" ] || fail "restored data root has no $DB_NAME: $DATA_ROOT"
[ -d "$CONFIG_ROOT" ] || fail "restored config root does not exist: $CONFIG_ROOT"

SHA=""
if command -v sha256sum >/dev/null 2>&1; then
    SHA="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
    SHA="shasum -a 256"
else
    fail "neither sha256sum nor shasum found on PATH; required for the manifest re-check"
fi

# Binary resolution: FACTORY_AI_BIN wins, then the module bin dir, then build
# fresh from the working tree.
BIN="${FACTORY_AI_BIN:-}"
if [ -z "$BIN" ]; then
    for candidate in "$MODULE_DIR/bin/factory-ai"; do
        if [ -x "$candidate" ]; then
            BIN="$candidate"
            break
        fi
    done
fi
if [ -z "$BIN" ]; then
    BUILD_DIR="$(mktemp -d)"
    log "no prebuilt binary found, building into $BUILD_DIR"
    (cd "$MODULE_DIR" && go build -o "$BUILD_DIR/factory-ai" ./cmd/factory-ai) || fail "go build failed"
    BIN="$BUILD_DIR/factory-ai"
fi
log "using binary $BIN"

# Manifest re-check over the RESTORED files (manifest paths map: db/ and
# files/ under the data root, config/ under the config root).
MANIFEST=""
if [ -n "$BACKUP" ]; then
    [ -f "$BACKUP/manifest.sha256" ] || fail "backup dir has no manifest.sha256: $BACKUP"
    MANIFEST="$BACKUP/manifest.sha256"
elif [ -f "$DATA_ROOT/manifest.sha256" ]; then
    MANIFEST="$DATA_ROOT/manifest.sha256"
fi
if [ -n "$MANIFEST" ]; then
    bad=0
    while IFS= read -r line; do
        want="${line%%  *}"
        rel="${line#*  }"
        case "$rel" in
            db/*) restored="$DATA_ROOT/${rel#db/}" ;;
            files/*) restored="$DATA_ROOT/${rel#files/}" ;;
            config/*) restored="$CONFIG_ROOT/${rel#config/}" ;;
            *) restored="" ;;
        esac
        if [ -z "$restored" ] || [ ! -f "$restored" ]; then
            echo "verify-restore: manifest entry not restored: $rel" >&2
            bad=$((bad + 1))
            continue
        fi
        got="$("$SHA" "$restored" | awk '{print $1}')"
        if [ "$got" != "$want" ]; then
            echo "verify-restore: manifest mismatch for restored $rel" >&2
            bad=$((bad + 1))
        fi
    done < "$MANIFEST"
    [ "$bad" -eq 0 ] || fail "$bad manifest mismatches in restored roots"
    log "manifest re-check passed"
else
    log "no manifest available, skipping manifest re-check"
fi

# Throwaway runtime: temp socket dir, nonexistent studio socket.
# The daemon boots on a STAGED COPY of the restored data root: opening the db
# in WAL mode and checkpointing on shutdown mutates its bytes, which would
# break any later manifest re-check against the restored root. The chain
# replay proves the same content from the staged copy; the restored root
# stays pristine and verify stays re-runnable.
TMP="$(mktemp -d)"
STAGE_DATA="$TMP/data"
cp -pR "$DATA_ROOT/." "$STAGE_DATA/"
cleanup() {
    if [ -n "${DAEMON_PID:-}" ] && kill -0 "$DAEMON_PID" 2>/dev/null; then
        kill "$DAEMON_PID" 2>/dev/null || true
        i=0
        while kill -0 "$DAEMON_PID" 2>/dev/null && [ "$i" -lt 50 ]; do
            sleep 0.1
            i=$((i + 1))
        done
        kill -9 "$DAEMON_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP"
}
trap cleanup EXIT

SOCK="$TMP/verify.sock"
STUDIO_SOCK="$TMP/no-studio-here.sock"
DAEMON_LOG="$TMP/daemon.log"

"$BIN" --dir "$STAGE_DATA" --config-root "$CONFIG_ROOT" --socket "$SOCK" --studio-sock "$STUDIO_SOCK" > "$DAEMON_LOG" 2>&1 &
DAEMON_PID=$!

for _ in $(seq 1 100); do
    [ -S "$SOCK" ] && break
    if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
        echo "verify-restore: daemon exited during boot, log tail:" >&2
        tail -20 "$DAEMON_LOG" >&2
        fail "restored daemon failed to start"
    fi
    sleep 0.1
done
[ -S "$SOCK" ] || fail "restored daemon did not create its socket in time"
log "restored daemon up on throwaway socket $SOCK"

EVENT_COUNT="$(python3 - "$SOCK" <<'PYEOF' || fail "event chain replay failed"

import hashlib
import json
import socket
import sys

# Diagnostics go to stderr; stdout carries only the final VERIFY line.
def log(msg):
    print("verify-restore: %s" % msg, file=sys.stderr, flush=True)

sock_path = sys.argv[1]
ZERO = bytes(32)
LIMIT = 1000


def go_json(obj):
    # Canonical form matching Go encoding/json.Marshal (the exact hash input
    # used by internal/events): compact, key-sorted, raw UTF-8, HTML escaping
    # of < > &, \u0008/\u000c instead of \b/\f, \u2028/\u2029 escaped.
    s = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    s = s.replace("\\b", "\\u0008").replace("\\f", "\\u000c")
    s = s.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    s = s.replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")
    return s


class RpcError(Exception):
    pass


conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
conn.connect(sock_path)
rfile = conn.makefile("r")
next_id = 0


def call(method, params):
    global next_id
    next_id += 1
    req = {"jsonrpc": "2.0", "id": next_id, "method": method, "params": params}
    conn.sendall((json.dumps(req) + "\n").encode())
    line = rfile.readline()
    if not line:
        raise RpcError("connection closed while calling %s" % method)
    resp = json.loads(line)
    if "error" in resp and resp["error"] is not None:
        raise RpcError("%s failed: %s" % (method, resp["error"]))
    return resp["result"]


valid = call("config.validate", {})
if not valid.get("valid"):
    raise SystemExit("config.validate reported invalid: %s" % valid.get("error", "unknown"))
log("config.validate ok")

prev = ZERO
count = 0
after = 0
while True:
    result = call("audit.query", {"after_seq": after, "limit": LIMIT})
    events = result["events"]
    for ev in events:
        seq = ev["seq"]
        if seq != count + 1:
            raise SystemExit("chain gap: expected seq %d, found %s" % (count + 1, seq))
        if ev["prev_hash"] != prev.hex():
            raise SystemExit(
                "chain mismatch at seq %s: prev_hash %s != recomputed %s"
                % (seq, ev["prev_hash"], prev.hex())
            )
        payload = ev["payload"]
        if payload is None:
            payload = {}
        h = hashlib.sha256()
        h.update(prev)
        h.update(ev["ts"].encode())
        h.update(ev["type"].encode())
        h.update(ev["entity"].encode())
        h.update(ev["entity_id"].encode())
        h.update(go_json(payload).encode())
        prev = h.digest()
        count += 1
    if len(events) < LIMIT:
        break
    after = result["next_after_seq"]

print(count)
PYEOF
)"

log "event chain replayed clean: $EVENT_COUNT events"
echo "VERIFY OK $EVENT_COUNT"
