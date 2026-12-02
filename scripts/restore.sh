#!/usr/bin/env bash
# factory-ai DR restore: verify every file in a backup dir against its
# manifest.sha256, then place db + side files + config root into the target
# roots. Nothing under the backup dir or the live roots is deleted or
# modified beyond the named targets.
#
# Usage: restore.sh <backup-dir> <target-data-root> <target-config-root> [--allow-live]
#
# Live guard: when <target-data-root>/factory-ai.db already exists the restore
# REFUSES (exit 2) unless --allow-live is passed. --allow-live still requires
# the daemon to be stopped first — overwriting a db the daemon holds open
# corrupts it; the flag only unlocks the path check for scripted re-restores.

set -euo pipefail

ALLOW_LIVE=0
ARGS=()
for arg in "$@"; do
    case "$arg" in
        --allow-live) ALLOW_LIVE=1 ;;
        *) ARGS+=("$arg") ;;
    esac
done

if [ "${#ARGS[@]}" -ne 3 ]; then
    echo "usage: $0 <backup-dir> <target-data-root> <target-config-root> [--allow-live]" >&2
    exit 1
fi

BACKUP="${ARGS[0]}"
TARGET_DATA="${ARGS[1]}"
TARGET_CONFIG="${ARGS[2]}"
DB_NAME="factory-ai.db"

fail() {
    echo "restore: error: $1" >&2
    exit 1
}

log() {
    echo "restore: $1"
}

SHA=""
if command -v sha256sum >/dev/null 2>&1; then
    SHA="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
    SHA="shasum -a 256"
else
    fail "neither sha256sum nor shasum found on PATH; required to verify the manifest"
fi

[ -d "$BACKUP" ] || fail "backup dir does not exist: $BACKUP"
[ -f "$BACKUP/db/$DB_NAME" ] || fail "backup dir has no db/$DB_NAME: $BACKUP"
[ -f "$BACKUP/manifest.sha256" ] || fail "backup dir has no manifest.sha256: $BACKUP"

# Live guard: refuse an overwrite of an existing data root without the
# explicit escape hatch.
if [ -f "$TARGET_DATA/$DB_NAME" ] && [ "$ALLOW_LIVE" -ne 1 ]; then
    echo "restore: REFUSED: $TARGET_DATA/$DB_NAME already exists (live data root)." >&2
    echo "restore: a restore into an existing root needs the explicit --allow-live flag," >&2
    echo "restore: and the daemon must be STOPPED before any restore overwrites its db." >&2
    exit 2
fi
if [ "$ALLOW_LIVE" -eq 1 ]; then
    # The flag unlocks the path check, but it never licenses overwriting a db
    # a live daemon holds open — that corrupts it. The daemon's only on-disk
    # liveness trace is its socket at <dir>/factory-ai.sock (no pid file), so
    # refuse when it is present. A --socket override outside the data root is
    # not detectable here; the runbook still says: stop the daemon first.
    if [ -S "$TARGET_DATA/factory-ai.sock" ]; then
        fail "daemon socket still present at $TARGET_DATA/factory-ai.sock; stop the daemon before any restore overwrites its db"
    fi
    log "warning: --allow-live passed: target db may be overwritten; daemon-stopped check passed"
fi

# Verify pass: recompute every sha256 in the backup dir BEFORE anything is
# written to the targets. A single mismatch aborts the whole restore.
log "verifying manifest over $(wc -l < "$BACKUP/manifest.sha256" | tr -d ' ') files"
cd "$BACKUP"
while IFS= read -r line; do
    want="${line%%  *}"
    rel="${line#*  }"
    [ -f "$rel" ] || fail "manifest entry missing from backup: $rel"
    got="$("$SHA" "$rel" | awk '{print $1}')"
    if [ "$got" != "$want" ]; then
        fail "manifest mismatch for $rel: want $want got $got"
    fi
done < manifest.sha256
log "manifest verification passed"

# Place phase: fresh target roots get the verified bytes. With --allow-live
# over an existing root, stale WAL/SHM side files MUST go first or the new
# db would be replayed against foreign WAL frames.
mkdir -p "$TARGET_DATA" "$TARGET_CONFIG"
rm -f "$TARGET_DATA/$DB_NAME-wal" "$TARGET_DATA/$DB_NAME-shm"
cp -p "$BACKUP/db/$DB_NAME" "$TARGET_DATA/$DB_NAME"
if [ -d "$BACKUP/files" ]; then
    for entry in "$BACKUP/files"/*; do
        [ -e "$entry" ] || continue
        cp -pR "$entry" "$TARGET_DATA/"
    done
fi
cp -pR "$BACKUP/config/." "$TARGET_CONFIG/"
cp -p "$BACKUP/manifest.sha256" "$TARGET_DATA/manifest.sha256"

log "restore complete data=$TARGET_DATA config=$TARGET_CONFIG"
log "next: run verify-restore.sh against the restored roots before restarting any daemon"
