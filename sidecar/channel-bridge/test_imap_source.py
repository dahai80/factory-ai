import base64
import imaplib

import pytest

import imap_source

from email.message import EmailMessage
from email.utils import make_msgid
from test_mime_parse import build_raw


def make_pairs(count, uid_start=1):
    # uid ascending, one raw per uid — the shape the browse fetch returns.
    return [(uid, build_raw(subject=f"m{uid}", body=f"quote {uid}")) for uid in range(uid_start, uid_start + count)]


def fake_fetch(pairs):
    return lambda: list(pairs)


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


def test_list_email_newest_limit_desc():
    state = imap_source.SeenStore("")
    rows = imap_source.list_email_core(fake_fetch(make_pairs(30)), 20)
    assert len(rows) == 20
    uids = [row["uid"] for row in rows]
    assert uids == sorted(uids, reverse=True)
    assert uids[0] == 30 and uids[-1] == 11
    # Pure read: the dedup store is never touched by a browse.
    assert state.uid("INBOX") == 0
    assert state.seen(rows[0]["message_id"]) is False


def test_list_email_limit_cap():
    rows = imap_source.list_email_core(fake_fetch(make_pairs(60)), 999)
    assert len(rows) == 50


def test_list_email_limit_below_one_clamps_to_default():
    rows = imap_source.list_email_core(fake_fetch(make_pairs(30)), 0)
    assert len(rows) == 20


def test_list_email_no_message_id_row_kept():
    pairs = [(1, raw_without_msgid(subject="no id")), (2, build_raw(subject="with id"))]
    rows = imap_source.list_email_core(fake_fetch(pairs), 20)
    assert len(rows) == 2
    no_id = next(row for row in rows if row["subject"] == "no id")
    assert no_id["message_id"] == ""


def test_list_email_row_shape_and_iso_date():
    pairs = [(5, raw_with_date("Tue, 01 Dec 2026 10:00:00 +0800"))]
    rows = imap_source.list_email_core(fake_fetch(pairs), 20)
    row = rows[0]
    assert set(row) == {"uid", "message_id", "subject", "from_addr", "date", "excerpt"}
    assert row["uid"] == 5
    assert row["subject"] == "dated"
    assert row["from_addr"] == "alice@example.com"
    assert row["date"] == "2026-12-01T10:00:00+08:00"
    assert "please quote" in row["excerpt"]
    assert len(row["excerpt"]) <= 2000


def test_list_email_excerpt_truncated_to_2000():
    raw = build_raw(subject="long", body="x" * 5000)
    rows = imap_source.list_email_core(fake_fetch([(1, raw)]), 20)
    assert len(rows[0]["excerpt"]) == 2000


def test_list_email_bad_date_header_gives_empty_string():
    pairs = [(1, raw_with_date("not a date"))]
    rows = imap_source.list_email_core(fake_fetch(pairs), 20)
    assert rows[0]["date"] == ""


def test_fetch_email_full_payload():
    body = "y" * 3000
    raw = build_raw(subject="full", body=body, attach={"name": "spec.pdf", "data": b"%PDF-fake"})
    result = imap_source.fetch_email_core(fake_fetch([(7, raw)]), 7)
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


def test_fetch_email_missing_uid_errors():
    assert imap_source.fetch_email_core(fake_fetch(make_pairs(3)), 99) is None


def test_normalize_list_limit_edges():
    assert imap_source.normalize_list_limit(None) == 20
    assert imap_source.normalize_list_limit("7") == 7
    assert imap_source.normalize_list_limit(-3) == 20
    assert imap_source.normalize_list_limit(999) == 50


class FakeBrowseIMAPConn:
    # Offline stand-in for the browse fetch: an ALL-search mailbox. Class
    # attributes are reset by the fixture so state cannot leak across tests.
    mailbox = {}
    selects = []

    def __init__(self, host, port):
        pass

    def login(self, user, password):
        assert user and password

    def select(self, folder, readonly=False):
        FakeBrowseIMAPConn.selects.append((folder, readonly))
        assert readonly is True
        return ("OK", [b"1"])

    def uid(self, command, *args):
        if command == "search":
            assert args == (None, "ALL")
            uids = b" ".join(str(u).encode() for u in sorted(FakeBrowseIMAPConn.mailbox))
            return ("OK", [uids])
        if command == "fetch":
            uid = int(args[0])
            raw = FakeBrowseIMAPConn.mailbox[uid]
            return ("OK", [(b"%d (RFC822 {%d}" % (uid, len(raw)), raw)])
        raise AssertionError(f"unexpected uid command {command}")

    def logout(self):
        return ("BYE", [b""])


@pytest.fixture
def fake_browse_imap(monkeypatch):
    FakeBrowseIMAPConn.mailbox = {}
    FakeBrowseIMAPConn.selects = []
    monkeypatch.setattr(imaplib, "IMAP4_SSL", FakeBrowseIMAPConn)
    return FakeBrowseIMAPConn


def make_browse_params(**overrides):
    params = {
        "host": "imap.example.com",
        "username": "leads@example.com",
        "folder": "INBOX",
        "imap_port": 993,
    }
    params.update(overrides)
    return params


def test_browse_fetch_newest_limit_readonly(fake_browse_imap):
    # 30-message mailbox, limit 5: the five NEWEST uids come back, DESC, and
    # the select was readonly (browse must never set \\Seen or write state).
    fake_browse_imap.mailbox = dict(make_pairs(30))
    fetch = imap_source.build_browse_fetch(make_browse_params(), "pw", 5)
    pairs = fetch()
    assert [uid for uid, _ in pairs] == [30, 29, 28, 27, 26]
    assert b"m30" in pairs[0][1]
    assert fake_browse_imap.selects == [("INBOX", True)]


def test_browse_fetch_search_failure_returns_empty(fake_browse_imap, monkeypatch):
    fake_browse_imap.mailbox = dict(make_pairs(3))
    fetch = imap_source.build_browse_fetch(make_browse_params(), "pw", 20)

    original_uid = FakeBrowseIMAPConn.uid

    def failed_search(self, command, *args):
        if command == "search":
            return ("NO", [b""])
        return original_uid(self, command, *args)

    monkeypatch.setattr(FakeBrowseIMAPConn, "uid", failed_search)
    assert fetch() == []


def test_read_fetch_single_uid_readonly(fake_browse_imap):
    fake_browse_imap.mailbox = dict(make_pairs(3))
    fetch = imap_source.build_read_fetch(make_browse_params(), "pw", 2)
    pairs = fetch()
    assert [uid for uid, _ in pairs] == [2]
    assert b"m2" in pairs[0][1]
    assert fake_browse_imap.selects == [("INBOX", True)]


def test_read_fetch_absent_uid_returns_empty(fake_browse_imap, monkeypatch):
    fake_browse_imap.mailbox = dict(make_pairs(3))
    fetch = imap_source.build_read_fetch(make_browse_params(), "pw", 99)

    original_uid = FakeBrowseIMAPConn.uid

    def no_such_uid(self, command, *args):
        if command == "fetch" and int(args[0]) == 99:
            return ("NO", [b""])
        return original_uid(self, command, *args)

    monkeypatch.setattr(FakeBrowseIMAPConn, "uid", no_such_uid)
    assert fetch() == []
