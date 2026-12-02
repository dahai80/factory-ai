#!/usr/bin/env bash
# factory-ai service lifecycle: start | stop | status | restart.
# Own lifecycle per spec section 14.1 — no fusion-supervisor integration.
# pid + log live under <dir>/logs/ where <dir> is FUSION_FACTORY_AI_DIR or
# ~/.fusion/factory-ai.

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODULE_DIR="$(dirname "$SCRIPT_DIR")"

DIR="${FUSION_FACTORY_AI_DIR:-$HOME/.fusion/factory-ai}"
CONFIG_ROOT="${FUSION_FACTORY_AI_CONFIG_ROOT:-}"
LOGS_DIR="$DIR/logs"
PID_FILE="$LOGS_DIR/factory-ai.pid"
LOG_FILE="$LOGS_DIR/factory-ai.log"
SOCK_FILE="$DIR/factory-ai.sock"

resolve_binary() {
    for candidate in "$MODULE_DIR/bin/factory-ai"; do
        if [ -x "$candidate" ]; then
            echo "$candidate"
            return 0
        fi
    done
    echo "factory-ai binary not found, building (go build -o $MODULE_DIR/bin/factory-ai ./cmd/factory-ai)" >&2
    if ! (cd "$MODULE_DIR" && go build -o "$MODULE_DIR/bin/factory-ai" ./cmd/factory-ai); then
        echo "error: go build failed" >&2
        return 1
    fi
    echo "$MODULE_DIR/bin/factory-ai"
}

is_running() {
    [ -f "$PID_FILE" ] || return 1
    pid="$(cat "$PID_FILE" 2>/dev/null)" || return 1
    case "$pid" in
        ''|*[!0-9]*) rm -f "$PID_FILE"; return 1 ;;
    esac
    if kill -0 "$pid" 2>/dev/null; then
        return 0
    fi
    echo "removing stale pid file (pid $pid not running): $PID_FILE"
    rm -f "$PID_FILE"
    return 1
}

do_start() {
    mkdir -p "$LOGS_DIR"
    # Loopback proxy hardening (drill finding BP-8): macOS system proxies
    # (Clash et al. on 127.0.0.1:7897) must never intercept loopback traffic
    # — Python child processes (channel-bridge sidecar) read the system
    # proxy config via urllib and route 127.0.0.1 calls through it, causing
    # intermittent 503/hang against local services. Pin no_proxy explicitly.
    export no_proxy="127.0.0.1,localhost,::1"
    export NO_PROXY="127.0.0.1,localhost,::1"
    # Email-source credential pass-through (channel-bridge sidecar resolves
    # the keychain ref via this env override when the keychain item is
    # absent): honor SMTP_PASS as the operator's authorization-code source.
    if [ -z "${FUSION_FACTORY_AI_EMAIL_IMAP:-}" ] && [ -n "${SMTP_PASS:-}" ]; then
        export FUSION_FACTORY_AI_EMAIL_IMAP="$SMTP_PASS"
    fi
    if is_running; then
        pid="$(cat "$PID_FILE")"
        # A live pid with a missing socket file is a zombie: another daemon
        # instance that shared this socket path was killed and its shutdown
        # unlinked the file. Restart so the daemon rebinds.
        if [ ! -S "$SOCK_FILE" ]; then
            echo "pid $pid alive but socket missing ($SOCK_FILE) — restarting to rebind"
            kill "$pid" 2>/dev/null
            i=0
            while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 50 ]; do
                sleep 0.1
                i=$((i + 1))
            done
            kill -9 "$pid" 2>/dev/null
            rm -f "$PID_FILE"
        else
            echo "factory-ai already running (pid $pid)"
            return 0
        fi
    fi
    bin="$(resolve_binary)" || return 1
    nohup "$bin" --dir "$DIR" ${CONFIG_ROOT:+--config-root "$CONFIG_ROOT"} >> "$LOG_FILE" 2>&1 &
    pid=$!
    echo "$pid" > "$PID_FILE"
    sleep 1
    if ! kill -0 "$pid" 2>/dev/null; then
        echo "error: factory-ai exited immediately, log tail:"
        tail -5 "$LOG_FILE"
        rm -f "$PID_FILE"
        return 1
    fi
    echo "factory-ai started (pid $pid, log $LOG_FILE)"
}

do_stop() {
    if ! is_running; then
        echo "factory-ai not running"
        return 0
    fi
    pid="$(cat "$PID_FILE")"
    echo "stopping factory-ai (pid $pid)"
    kill "$pid" 2>/dev/null
    i=0
    while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 50 ]; do
        sleep 0.1
        i=$((i + 1))
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "process did not exit after SIGTERM, sending SIGKILL"
        kill -9 "$pid" 2>/dev/null
    fi
    rm -f "$PID_FILE"
    echo "factory-ai stopped"
}

do_status() {
    if is_running; then
        pid="$(cat "$PID_FILE")"
        echo "factory-ai running (pid $pid, data $DIR)"
        return 0
    fi
    echo "factory-ai stopped"
    return 1
}

case "${1:-}" in
    start) do_start ;;
    stop) do_stop ;;
    status) do_status ;;
    restart) do_stop; do_start ;;
    *)
        echo "usage: $0 {start|stop|status|restart}"
        exit 1
        ;;
esac
