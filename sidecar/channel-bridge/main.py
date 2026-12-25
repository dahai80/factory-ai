import asyncio
import json
import logging
import sys

import imap_source
import keychain
import smtp_out

logger = logging.getLogger("channel-bridge")

JSONRPC = "2.0"
METHODS = ("health", "poll_email", "send_email", "list_email", "fetch_email")
ACCOUNT_FIELDS = ("credential", "host", "username")


class RPCError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


def health(params: dict) -> dict:
    # Process liveness plus the optional IMAP credential probe. The probe is
    # a static check (fusion-channel test_connection precedent): a live IMAP
    # login would consume UNSEEN state and race the poll loop. It proves the
    # keychain ref resolves and the account fields are complete.
    result = {"ok": True}
    credential = params.get("credential", "")
    host = params.get("host", "")
    username = params.get("username", "")
    if credential and host and username:
        result["imap"] = imap_probe(credential, host, username)
    return result


def imap_probe(credential: str, host: str, username: str) -> dict:
    try:
        password = keychain.resolve_secret(credential)
    except ValueError as exc:
        return {"ok": False, "detail": f"credential ref invalid: {exc}"}
    except KeyError as exc:
        return {"ok": False, "detail": f"credential not resolvable: {exc}"}
    except Exception as exc:
        return {"ok": False, "detail": f"credential lookup failed: {type(exc).__name__}"}
    if not host or not username or not password:
        return {"ok": False, "detail": "imap account fields incomplete"}
    return {"ok": True, "detail": "credential resolved, account fields complete (static check)"}


def handle(method: str, params: dict):
    logger.info("rpc %s", method)
    if method == "health":
        return health(params)
    if method == "poll_email":
        return {"leads": asyncio.run(imap_source.poll_email(params))}
    if method == "send_email":
        return send_email_reply(params)
    if method == "list_email":
        return list_email_reply(params)
    if method == "fetch_email":
        return fetch_email_reply(params)
    raise RPCError(-32601, f"method {method!r} not found")


def send_email_reply(params: dict) -> dict:
    missing = [field for field in ("to", "subject", "body", "credential") if not params.get(field)]
    if missing:
        raise RPCError(-32602, f"send_email missing fields: {','.join(missing)}")
    message_id = smtp_out.send_email(
        params,
        params.get("to", ""),
        params.get("subject", ""),
        params.get("body", ""),
        params.get("in_reply_to", ""),
    )
    if not message_id:
        raise RPCError(-32000, "send_email produced no Message-ID")
    return {"message_id": message_id}


def missing_account_fields(params: dict) -> list[str]:
    return [field for field in ACCOUNT_FIELDS if not params.get(field)]


def list_email_reply(params: dict) -> dict:
    # Read-only mailbox browse (P6: fusion-channel adapter.list/fetch). The
    # core is a pure read (no SeenStore, no UID cursor, no state writes);
    # only the account fields are validated here, the credential ref
    # resolves sidecar-side in imap_source.
    missing = missing_account_fields(params)
    if missing:
        raise RPCError(-32602, f"list_email missing fields: {','.join(missing)}")
    return asyncio.run(imap_source.list_email(params))


def fetch_email_reply(params: dict) -> dict:
    # Read-only single-message fetch (P6: fusion-channel adapter.fetch).
    # uid must be a positive int; an absent uid is an operational failure
    # (-32000), not a validation one.
    missing = missing_account_fields(params)
    if missing:
        raise RPCError(-32602, f"fetch_email missing fields: {','.join(missing)}")
    uid = params.get("uid")
    if isinstance(uid, bool) or not isinstance(uid, int) or uid <= 0:
        raise RPCError(-32602, f"fetch_email invalid uid: {uid!r}")
    result = asyncio.run(imap_source.fetch_email(params))
    if result is None:
        raise RPCError(-32000, f"fetch_email: uid {uid} not found")
    return result


def write(stdout, payload: dict):
    stdout.write(json.dumps(payload) + "\n")


def serve(stdin=None, stdout=None):
    # Newline-delimited JSON-RPC 2.0: one request per line, one response per
    # line. A malformed line gets a -32700 reply with a null id; a handler
    # failure gets -32000 — the loop never dies on a bad request.
    stdin = stdin if stdin is not None else sys.stdin
    stdout = stdout if stdout is not None else sys.stdout
    for line in stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError as exc:
            write(stdout, {"jsonrpc": JSONRPC, "id": None,
                           "error": {"code": -32700, "message": f"parse error: {exc}"}})
            continue
        rid = req.get("id")
        method = req.get("method", "")
        try:
            result = handle(method, req.get("params") or {})
            write(stdout, {"jsonrpc": JSONRPC, "id": rid, "result": result})
        except RPCError as exc:
            write(stdout, {"jsonrpc": JSONRPC, "id": rid,
                           "error": {"code": exc.code, "message": exc.message}})
        except Exception as exc:
            logger.exception("rpc %s failed", method)
            write(stdout, {"jsonrpc": JSONRPC, "id": rid,
                           "error": {"code": -32000, "message": f"internal error: {type(exc).__name__}"}})
        stdout.flush()


def main():
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    logger.info("channel-bridge sidecar started methods=%s", ",".join(METHODS))
    serve()
    logger.info("channel-bridge sidecar stopped")


if __name__ == "__main__":
    main()
