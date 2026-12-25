import base64

import pytest

import imap_source

from email.message import EmailMessage
from email.utils import make_msgid
from test_mime_parse import build_raw


def raw_with_date(date_value, subject="dated"):
    msg = EmailMessage()
    msg["From"] = "Alice <alice@example.com>"
    msg["To"] = "leads@example.com"
    msg["Subject"] = subject
    msg["Message-ID"] = make_msgid(domain="example.com")
    msg["Date"] = date_value
    msg.set_content("please quote")
    return msg.as_bytes()


def raw_without_msgid(subject="no id"):
    msg = EmailMessage()
    msg["From"] = "Alice <alice@example.com>"
    msg["To"] = "leads@example.com"
    msg["Subject"] = subject
    msg.set_content("please quote")
    return msg.as_bytes()


class FakeReadAdapter:
    # Offline stand-in for the fusion-channel read surface (P6): list()
    # returns canned header rows, fetch(uid) returns canned full MIME. The
    # real adapter's contract: list newest-first dicts with uid/message_id/
    # subject/from_address/date; fetch -> raw bytes or None.
    headers = []
    raws = {}
    seen_limit = None

    def __init__(self):
        FakeReadAdapter.seen_limit = None

    async def list(self, limit):
        FakeReadAdapter.seen_limit = limit
        return [dict(row) for row in FakeReadAdapter.headers[:limit]]

    async def fetch(self, uid):
        return FakeReadAdapter.raws.get(int(uid))


@pytest.fixture
def fake_adapter(monkeypatch):
    FakeReadAdapter.headers = []
    FakeReadAdapter.raws = {}
    monkeypatch.setattr(imap_source, "build_read_adapter", lambda params, password: FakeReadAdapter())
    monkeypatch.setattr("keychain.resolve_secret", lambda ref: "pw" if ref else "")
    return FakeReadAdapter


def browse_params(**overrides):
    params = {
        "host": "imap.example.com",
        "username": "leads@example.com",
        "folder": "INBOX",
        "credential": "ref",
        "limit": 20,
    }
    params.update(overrides)
    return params


def header_row(uid, message_id="", subject="", from_address="", date=""):
    return {"uid": str(uid), "message_id": message_id, "subject": subject,
            "from_address": from_address, "from_name": None, "date": date}


def test_list_email_row_shape_and_iso_date(fake_adapter):
    fake_adapter.headers = [header_row(5, "<a@x>", "dated", "alice@example.com",
                                       "Tue, 01 Dec 2026 10:00:00 +0800")]
    fake_adapter.raws = {5: raw_with_date("Tue, 01 Dec 2026 10:00:00 +0800")}
    out = imap_source.list_email(browse_params())
    import asyncio
    rows = asyncio.run(out)["messages"]
    row = rows[0]
    assert set(row) == {"uid", "message_id", "subject", "from_addr", "date", "excerpt"}
    assert row["uid"] == 5
    assert row["subject"] == "dated"
    assert row["from_addr"] == "alice@example.com"
    assert row["date"] == "2026-12-01T10:00:00+08:00"
    assert "please quote" in row["excerpt"]
    assert len(row["excerpt"]) <= 2000


def test_list_email_excerpt_from_fetch_and_limit_normalized(fake_adapter):
    fake_adapter.headers = [header_row(u, message_id=f"<m{u}@x>", subject=f"m{u}") for u in (3, 2, 1)]
    fake_adapter.raws = {u: build_raw(subject=f"m{u}", body=f"quote {u}") for u in (1, 2, 3)}
    import asyncio
    rows = asyncio.run(imap_source.list_email(browse_params(limit=999)))["messages"]
    # The sidecar clamps before handing the limit to the adapter.
    assert FakeReadAdapter.seen_limit == 50
    assert [row["uid"] for row in rows] == [3, 2, 1]
    assert rows[0]["excerpt"].strip() == "quote 3"
    assert rows[0]["message_id"].startswith("<")


def test_list_email_no_message_id_row_kept_with_empty_id(fake_adapter):
    fake_adapter.headers = [header_row(1, subject="no id"), header_row(2, message_id="<b@x>", subject="with id")]
    fake_adapter.raws = {1: raw_without_msgid(), 2: build_raw(subject="with id")}
    import asyncio
    rows = asyncio.run(imap_source.list_email(browse_params()))["messages"]
    assert len(rows) == 2
    assert next(r for r in rows if r["subject"] == "no id")["message_id"] == ""


def test_list_email_header_miss_still_lists_row(fake_adapter):
    # Adapter listed the uid but fetch missed (expunged between calls): the
    # row stays with empty excerpt/date rather than vanishing silently.
    fake_adapter.headers = [header_row(9, message_id="<g@x>", subject="gone")]
    import asyncio
    rows = asyncio.run(imap_source.list_email(browse_params()))["messages"]
    assert rows[0]["uid"] == 9
    assert rows[0]["excerpt"] == "" and rows[0]["date"] == ""


def test_list_email_date_falls_back_to_raw_header(fake_adapter):
    fake_adapter.headers = [header_row(5, subject="dated", date="Tue, 01 Dec 2026 10:00:00 +0800")]
    fake_adapter.raws = {5: raw_with_date("Tue, 01 Dec 2026 10:00:00 +0800")}
    import asyncio
    rows = asyncio.run(imap_source.list_email(browse_params()))["messages"]
    assert rows[0]["date"] == "2026-12-01T10:00:00+08:00"


def test_list_email_bad_date_header_gives_empty_string(fake_adapter):
    fake_adapter.headers = [header_row(1, date="not a date")]
    import asyncio
    rows = asyncio.run(imap_source.list_email(browse_params()))["messages"]
    assert rows[0]["date"] == ""


def test_fetch_email_full_payload(fake_adapter):
    body = "y" * 3000
    raw = build_raw(subject="full", body=body, attach={"name": "spec.pdf", "data": b"%PDF-fake"})
    fake_adapter.raws = {7: raw}
    import asyncio
    result = asyncio.run(imap_source.fetch_email(browse_params(uid=7)))
    assert result["subject"] == "full"
    assert result["from_addr"] == "alice@example.com"
    assert result["message_id"].startswith("<")
    # Body is NOT truncated to the excerpt length.
    assert len(result["body"]) >= 3000
    assert body in result["body"]
    assert len(result["attachments"]) == 1
    att = result["attachments"][0]
    assert att["name"] == "spec.pdf"
    assert base64.b64decode(att["content_b64"]) == b"%PDF-fake"


def test_fetch_email_missing_uid_errors(fake_adapter):
    import asyncio
    assert asyncio.run(imap_source.fetch_email(browse_params(uid=99))) is None


def test_normalize_list_limit_edges():
    assert imap_source.normalize_list_limit(None) == 20
    assert imap_source.normalize_list_limit("7") == 7
    assert imap_source.normalize_list_limit(-3) == 20
    assert imap_source.normalize_list_limit(999) == 50
