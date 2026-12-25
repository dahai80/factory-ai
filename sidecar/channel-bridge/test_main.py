import io
import json

import keychain
import main


def rpc(stdin_lines):
    out = io.StringIO()
    main.serve(io.StringIO(stdin_lines), out)
    return [json.loads(line) for line in out.getvalue().splitlines()]


def test_serve_replies_ok_for_health():
    replies = rpc(json.dumps({"jsonrpc": "2.0", "id": 7, "method": "health", "params": {}}) + "\n")
    assert len(replies) == 1
    assert replies[0]["id"] == 7
    assert replies[0]["jsonrpc"] == "2.0"
    assert replies[0]["result"]["ok"] is True


def test_serve_health_reports_imap_leg_when_params_given(monkeypatch):
    # The env override name is FUSION_FACTORY_AI_ + the folded ref; the ref
    # itself already starts with "factory-ai-", so the folded name doubles
    # that segment (env_var_for_ref is the single source of the shape).
    monkeypatch.setenv(keychain.env_var_for_ref("factory-ai-email-imap"), "pw")
    reply = rpc(json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "health",
        "params": {"credential": "factory-ai-email-imap", "host": "imap.example.com", "username": "u"},
    }) + "\n")[0]
    assert reply["result"]["imap"]["ok"] is True


def test_serve_health_flags_unresolvable_credential(monkeypatch):
    monkeypatch.delenv("FUSION_FACTORY_AI_ABSENT_IMAP", raising=False)
    reply = rpc(json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "health",
        "params": {"credential": "absent-imap", "host": "imap.example.com", "username": "u"},
    }) + "\n")[0]
    assert reply["result"]["ok"] is True
    assert reply["result"]["imap"]["ok"] is False


def test_serve_unknown_method_is_32601():
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "nope", "params": {}}) + "\n")[0]
    assert reply["error"]["code"] == -32601


def test_serve_bad_json_is_32700_with_null_id():
    reply = rpc("not json\n")[0]
    assert reply["error"]["code"] == -32700
    assert reply["id"] is None


def test_serve_send_email_missing_params_is_32602():
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "send_email",
                            "params": {"to": "a@b.c"}}) + "\n")[0]
    assert reply["error"]["code"] == -32602


def test_serve_skips_empty_lines():
    replies = rpc("\n\n" + json.dumps({"jsonrpc": "2.0", "id": 4, "method": "health", "params": {}}) + "\n")
    assert len(replies) == 1
    assert replies[0]["id"] == 4


def test_health_never_leaks_secrets_in_result(monkeypatch):
    monkeypatch.setenv(keychain.env_var_for_ref("factory-ai-email-imap"), "super-secret-value")
    reply = rpc(json.dumps({
        "jsonrpc": "2.0", "id": 5, "method": "health",
        "params": {"credential": "factory-ai-email-imap", "host": "h", "username": "u"},
    }) + "\n")[0]
    assert "super-secret-value" not in json.dumps(reply)


BROWSE_ACCOUNT_PARAMS = {"credential": "factory-ai-email-imap", "host": "imap.example.com", "username": "u"}


def test_serve_list_email_missing_params_is_32602():
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 8, "method": "list_email",
                            "params": {"host": "imap.example.com"}}) + "\n")[0]
    assert reply["error"]["code"] == -32602
    assert "username" in reply["error"]["message"]


def test_serve_list_email_returns_messages(monkeypatch):
    captured = {}

    async def fake_list_email(params):
        captured.update(params)
        return {"messages": [{"uid": 5, "subject": "s"}]}

    monkeypatch.setattr(main.imap_source, "list_email", fake_list_email)
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 9, "method": "list_email",
                            "params": dict(BROWSE_ACCOUNT_PARAMS, limit=5)}) + "\n")[0]
    assert reply["result"] == {"messages": [{"uid": 5, "subject": "s"}]}
    assert captured["limit"] == 5


def test_serve_fetch_email_missing_params_is_32602():
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 10, "method": "fetch_email",
                            "params": {"uid": 5}}) + "\n")[0]
    assert reply["error"]["code"] == -32602


def test_serve_fetch_email_bad_uid_is_32602():
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 11, "method": "fetch_email",
                            "params": dict(BROWSE_ACCOUNT_PARAMS, uid="abc")}) + "\n")[0]
    assert reply["error"]["code"] == -32602


def test_serve_fetch_email_uid_not_found_is_32000(monkeypatch):
    async def fake_fetch_email(params):
        return None

    monkeypatch.setattr(main.imap_source, "fetch_email", fake_fetch_email)
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 12, "method": "fetch_email",
                            "params": dict(BROWSE_ACCOUNT_PARAMS, uid=7)}) + "\n")[0]
    assert reply["error"]["code"] == -32000
    assert "uid 7 not found" in reply["error"]["message"]


def test_serve_fetch_email_returns_payload(monkeypatch):
    payload = {"message_id": "<x@example.com>", "subject": "s", "from_addr": "a@b.c",
               "body": "b", "date": "", "attachments": []}
    async def fake_fetch_email(params):
        return payload

    monkeypatch.setattr(main.imap_source, "fetch_email", fake_fetch_email)
    reply = rpc(json.dumps({"jsonrpc": "2.0", "id": 13, "method": "fetch_email",
                            "params": dict(BROWSE_ACCOUNT_PARAMS, uid=3)}) + "\n")[0]
    assert reply["result"] == payload
