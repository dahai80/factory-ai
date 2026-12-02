import json
import os
import sys

RESULTS = {
    "health": {"ok": True, "imap": {"ok": True, "detail": "static check ok"}},
    "poll_email": {"leads": []},
    "send_email": {"message_id": "<fake-1@sidecar.local>"},
    "list_email": {"messages": [
        {"uid": 7, "message_id": "<m-1@sidecar.local>", "subject": "Quote request",
         "from_addr": "cust@example.com", "date": "2026-12-01T00:00:00Z",
         "excerpt": "please quote"}]},
    "fetch_email": {"message_id": "<m-1@sidecar.local>", "subject": "Quote request",
                    "from_addr": "cust@example.com", "body": "please quote 50 units",
                    "date": "2026-12-01T00:00:00Z",
                    "attachments": [{"name": "spec.txt", "content_b64": "c3BlYyBib2R5"}]},
}


def spawn_index(log_path):
    # 1-based index of this process among the spawns the test client made
    # (the log gets one "start" line per spawn, written by each process).
    if not log_path or not os.path.exists(log_path):
        return 1
    with open(log_path, "r", encoding="utf-8") as handle:
        return handle.read().count("start\n") + 1


def main():
    log_path = os.environ.get("FAKE_SIDECAR_LOG", "")
    first_process = spawn_index(log_path) == 1
    if log_path:
        with open(log_path, "a", encoding="utf-8") as handle:
            handle.write("start\n")
    die_after = int(os.environ.get("FAKE_SIDECAR_DIE_AFTER", "0"))
    error_mode = os.environ.get("FAKE_SIDECAR_ERROR", "") == "1"
    wrong_id = os.environ.get("FAKE_SIDECAR_WRONG_ID", "") == "1"
    # First-process-only faults: the respawned process answers normally, so
    # retryable methods recover and the test can count spawns.
    close_first = first_process and os.environ.get("FAKE_SIDECAR_CLOSE", "") == "1"
    garbage_first = first_process and os.environ.get("FAKE_SIDECAR_GARBAGE", "") == "1"
    served = 0
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        served += 1
        if die_after and served > die_after:
            sys.exit(1)
        req = json.loads(line)
        if log_path:
            with open(log_path, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(req, separators=(",", ":")) + "\n")
        if close_first:
            sys.exit(1)
        if garbage_first:
            sys.stdout.write("sidecar: not a json line\n")
            sys.stdout.flush()
            continue
        rid = req.get("id")
        if wrong_id:
            rid = (rid or 0) + 1
        if error_mode:
            reply = {"jsonrpc": "2.0", "id": rid,
                     "error": {"code": -32000, "message": "simulated sidecar failure"}}
        else:
            reply = {"jsonrpc": "2.0", "id": rid,
                     "result": RESULTS.get(req.get("method", ""), {})}
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
