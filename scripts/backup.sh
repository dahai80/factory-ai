#!/usr/bin/env bash
# factory-ai DR backup: online-consistent snapshot of the data root (SQLite
# VACUUM INTO — WAL-safe, runs while the daemon keeps serving) plus a full
# copy of the config root (pipeline/team/sources/budget yaml, req-policy.md,
# ai-XXXX artifact trees, reports/), sealed with a sha256 manifest.
#
# Usage: backup.sh <data-root> <config-root> <target-dir>
# Output layout:
#   <target>/db/factory-ai.db      consistent snapshot (no -wal/-shm needed)
#   <target>/files/              data root minus db/wal/shm/socket/pid
#   <target>/config/             full config root copy
#   <target>/manifest.sha256     "<sha256>  <relpath>" for every file above
# Read-only against the live roots: nothing under data/config root is
# modified, the daemon is never touched.

set -euo pipefail

if [ "$#" -ne 3 ]; then
    echo "usage: $0 <data-root> <config-root> <target-dir>" >&2
    exit 1
fi

DATA_ROOT="$1"
CONFIG_ROOT="$2"
TARGET="$3"

DB_NAME="factory-ai.db"

fail() {
    echo "backup: error: $1" >&2
    exit 1
}

log() {
    echo "backup: $1"
}

command -v sqlite3 >/dev/null 2>&1 \
    || fail "sqlite3 CLI not found on PATH; it is required for the online-consistent VACUUM INTO snapshot"

SHA=""
if command -v sha256sum >/dev/null 2>&1; then
    SHA="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
    SHA="shasum -a 256"
else
    fail "neither sha256sum nor shasum found on PATH; required for the manifest"
fi

[ -d "$DATA_ROOT" ] || fail "data root does not exist: $DATA_ROOT"
[ -f "$DATA_ROOT/$DB_NAME" ] || fail "data root has no $DB_NAME: $DATA_ROOT"
[ -d "$CONFIG_ROOT" ] || fail "config root does not exist: $CONFIG_ROOT"

# The target must live outside both roots: a target inside the config root
# makes the config-root copy recurse into the growing backup (a target inside
# the data root would pollute the very state being backed up).
TARGET_REAL="$(mkdir -p "$TARGET" && cd "$TARGET" && pwd -P)"
for root in "$DATA_ROOT" "$CONFIG_ROOT"; do
    root_real="$(cd "$root" && pwd -P)"
    case "$TARGET_REAL/" in
        "$root_real/"*|"$root_real")
            fail "target dir $TARGET_REAL is inside root $root_real; back up to a path outside both roots"
            ;;
    esac
done

if [ -e "$TARGET" ] && [ -n "$(ls -A "$TARGET" 2>/dev/null)" ]; then
    fail "target dir exists and is not empty, refusing to mix backups: $TARGET"
fi

START_TS="$(date +%s)"
mkdir -p "$TARGET/db" "$TARGET/files" "$TARGET/config"

# Consistent snapshot: VACUUM INTO reads the main db plus its WAL and writes
# a fresh standalone db file; safe while the daemon is live. Write to a temp
# name first, integrity-check it, then move into place so a partial snapshot
# can never be mistaken for a good one.
DB_SRC="$DATA_ROOT/$DB_NAME"
DB_TMP="$TARGET/db/.factory-ai.db.vacuum"
SNAP_SQL_QUOTE="${DB_TMP//\'/\'\'}"
sqlite3 "$DB_SRC" "VACUUM INTO '${SNAP_SQL_QUOTE}'" || fail "VACUUM INTO snapshot failed (sqlite3: $?)"
INTEGRITY="$(sqlite3 "$DB_TMP" "PRAGMA integrity_check;")"
[ "$INTEGRITY" = "ok" ] || fail "snapshot integrity_check reported: $INTEGRITY"
mv "$DB_TMP" "$TARGET/db/$DB_NAME"
log "db snapshot ok ($(du -h "$TARGET/db/$DB_NAME" | cut -f1), integrity ok)"

# Data root side files (leads/, drafts/, rejected/, logs/, email-seen.json, ...):
# everything except the live db trio and the socket/pid, which are either
# captured by the snapshot or meaningless outside the running daemon.
shopt -s nullglob
for entry in "$DATA_ROOT"/*; do
    name="$(basename "$entry")"
    case "$name" in
        "$DB_NAME"|"$DB_NAME-wal"|"$DB_NAME-shm"|factory-ai.sock|factory-ai.pid)
            continue
            ;;
    esac
    cp -pR "$entry" "$TARGET/files/"
done
shopt -u nullglob
log "data root side files copied"

# Config root: full copy, including untracked operator files (outbound.yaml,
# sources/, ai-XXXX trees, reports/) — they are part of the recoverable state.
cp -pR "$CONFIG_ROOT/." "$TARGET/config/"
log "config root copied"

# Manifest over everything backed up, relative paths for portability.
cd "$TARGET"
find db files config -type f -print0 | LC_ALL=C sort -z | xargs -0 "$SHA" > manifest.sha256
FILES=$(wc -l < manifest.sha256 | tr -d ' ')
if stat -f %z / >/dev/null 2>&1; then
    BYTES=$(find db files config -type f -print0 | xargs -0 stat -f %z | awk '{s+=$1} END {print s+0}')
else
    BYTES=$(find db files config -type f -print0 | xargs -0 stat -c %s | awk '{s+=$1} END {print s+0}')
fi
END_TS="$(date +%s)"
log "backup complete target=$TARGET files=$FILES bytes=$BYTES duration=$((END_TS - START_TS))s"
