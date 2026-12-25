import base64
from email import policy
from email.parser import BytesParser

import pytest

import keychain
import smtp_out


class FakeSMTP:
    # Offline stand-in for smtplib.SMTP: records the login credentials and
    # the raw MIME handed to sendmail so tests can assert the real wire
    # behavior — in particular that the keychain-resolved credentials
    # actually reach smtplib.login.
    last_raw = None
    last_login = None

    def __init__(self, host, port, timeout=None):
        FakeSMTP.last_raw = None
        FakeSMTP.last_login = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self):
        pass

    def login(self, user, password):
        FakeSMTP.last_login = (user, password)

    def sendmail(self, from_addr, to_addrs, raw):
        FakeSMTP.last_raw = raw


@pytest.fixture
def fake_smtp(monkeypatch):
    monkeypatch.setattr(smtp_out.smtplib, "SMTP", FakeSMTP)
    return FakeSMTP


@pytest.fixture
def params(monkeypatch):
    monkeypatch.setenv(keychain.env_var_for_ref("factory-ai-smtp"), "test-password")
    return {
        "host": "smtp.example.com",
        "port": 587,
        "username": "biz@example.com",
        "from": "biz@example.com",
        "credential": "factory-ai-smtp",
    }


def test_send_email_returns_message_id(params, fake_smtp):
    message_id = smtp_out.send_email(params, "cust@example.com", "Quotation Q-1", "Here is the quote.")
    assert message_id.startswith("<") and message_id.endswith(">")


def test_send_email_mime_has_message_id_and_in_reply_to(params, fake_smtp):
    smtp_out.send_email(params, "cust@example.com", "Quotation Q-1", "Body text", in_reply_to="<lead@x>")
    raw = fake_smtp.last_raw
    assert raw is not None
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    assert str(msg["Message-ID"]).startswith("<")
    assert str(msg["In-Reply-To"]) == "<lead@x>"
    assert str(msg["References"]) == "<lead@x>"
    assert "Body text" in msg.get_body(preferencelist=("plain",)).get_content()


def test_send_email_login_uses_resolved_credentials(params, fake_smtp):
    # The keychain-resolved password must reach smtplib.login together with
    # the configured username — not the empty values the injected wrapper
    # used to read from the IPC params (review fix C1.2).
    smtp_out.send_email(params, "cust@example.com", "Quotation Q-1", "Body text")
    assert fake_smtp.last_login == ("biz@example.com", "test-password")


def test_send_email_username_defaults_to_from(params, fake_smtp):
    # When the wire carries no username (older Go clients), the SMTP login
    # and envelope fall back to the from address.
    params_without_username = {k: v for k, v in params.items() if k != "username"}
    smtp_out.send_email(params_without_username, "cust@example.com", "s", "b")
    assert fake_smtp.last_login == ("biz@example.com", "test-password")


def test_send_email_failure_raises(params, fake_smtp, monkeypatch):
    def boom(*args, **kwargs):
        raise OSError("smtp down")

    monkeypatch.setattr(smtp_out.smtplib.SMTP, "starttls", boom)
    with pytest.raises(RuntimeError):
        smtp_out.send_email(params, "cust@example.com", "s", "b")


def test_send_email_requires_credential(params, monkeypatch):
    monkeypatch.delenv(keychain.env_var_for_ref("factory-ai-smtp"), raising=False)
    with pytest.raises(KeyError):
        smtp_out.send_email(params, "cust@example.com", "s", "b")


def test_attachment_content_roundtrip():
    # The lead tree stores base64 attachment content; round-trip it.
    data = b"binary \x00\x01 payload"
    encoded = base64.b64encode(data).decode("ascii")
    assert base64.b64decode(encoded) == data
