import imaplib

import pytest

import imap_source

from test_mime_parse import build_raw


class FakeIMAPConn:
    # Offline stand-in for imaplib.IMAP4_SSL: a mailbox of uid -> raw bytes
    # that are ALL permanently UNSEEN (readonly selects never set \Seen),
    # which is exactly the starvation condition the UID cursor fixes.
    mailbox = {}
    calls = []

    def __init__(self, host, port):
        FakeIMAPConn.calls.append((host, port))

    def login(self, user, password):
        assert user and password

    def select(self, folder, readonly=False):
        assert readonly is True
        return ("OK", [b"1"])

    def uid(self, command, *args):
        if command == "search":
            assert args == (None, "UNSEEN")
            uids = b" ".join(str(u).encode() for u in sorted(FakeIMAPConn.mailbox))
            return ("OK", [uids])
        if command == "fetch":
            uid = int(args[0])
            raw = FakeIMAPConn.mailbox[uid]
            return ("OK", [(b"%d (RFC822 {%d}" % (uid, len(raw)), raw)])
        raise AssertionError(f"unexpected uid command {command}")

    def logout(self):
        return ("BYE", [b""])


@pytest.fixture
def fake_imap(monkeypatch):
    FakeIMAPConn.mailbox = {}
    FakeIMAPConn.calls = []
    monkeypatch.setattr(imaplib, "IMAP4_SSL", FakeIMAPConn)
    return FakeIMAPConn


def make_params(**overrides):
    params = {
        "host": "imap.example.com",
        "username": "leads@example.com",
        "folder": "INBOX",
        "poll_limit": 2,
        "imap_port": 993,
    }
    params.update(overrides)
    return params


def run_poll_cycle(fetch, batch, state, folder="INBOX"):
    # Mimic poll_email end-to-end on the advance path: adapter.poll() maps
    # fetched raws 1:1 onto requests and swallows fetch exceptions into [].
    # The cursor may only move inside settle_uid_cursor, after poll returns.
    try:
        raws = fetch()
    except Exception:
        raws = []
    requests = list(raws)
    imap_source.settle_uid_cursor(folder, state, batch, requests)
    return requests


def test_uid_fetch_oldest_first_and_cursor_skips_fetched(fake_imap):
    # Burst of 4 messages, poll_limit 2: the first batch fetches the two
    # OLDEST (no starvation), the second batch moves on to the next two even
    # though batch one is still UNSEEN on the server. The cursor advances
    # once per cycle, after the full batch was fetched.
    fake_imap.mailbox = {10: build_raw(subject="m10"), 11: build_raw(subject="m11"),
                         12: build_raw(subject="m12"), 13: build_raw(subject="m13")}
    state = imap_source.SeenStore("")
    batch = imap_source.UidBatch()
    fetch = imap_source.build_fetch(make_params(), "pw", state, batch)
    first = run_poll_cycle(fetch, batch, state)
    assert len(first) == 2
    assert b"m10" in first[0] and b"m11" in first[1]
    assert batch.complete is True and batch.max_uid == 11
    assert state.uid("INBOX") == 11
    second = run_poll_cycle(fetch, batch, state)
    assert len(second) == 2
    assert b"m12" in second[0] and b"m13" in second[1]
    assert state.uid("INBOX") == 13


def test_uid_cursor_persists_across_instances(fake_imap, tmp_path):
    fake_imap.mailbox = {5: build_raw(subject="m5"), 6: build_raw(subject="m6")}
    path = str(tmp_path / "state.json")
    first_state = imap_source.SeenStore(path)
    batch = imap_source.UidBatch()
    run_poll_cycle(imap_source.build_fetch(make_params(), "pw", first_state, batch), batch, first_state)
    # A respawned sidecar rebuilds its state from disk: fetched UIDs are not
    # re-fetched even though they remain UNSEEN server-side.
    reloaded = imap_source.SeenStore(path)
    assert reloaded.uid("INBOX") == 6
    batch = imap_source.UidBatch()
    fetch = imap_source.build_fetch(make_params(), "pw", reloaded, batch)
    assert run_poll_cycle(fetch, batch, reloaded) == []


def test_uid_cursor_per_folder(fake_imap):
    fake_imap.mailbox = {7: build_raw()}
    state = imap_source.SeenStore("")
    batch = imap_source.UidBatch()
    run_poll_cycle(imap_source.build_fetch(make_params(folder="INBOX"), "pw", state, batch), batch, state)
    assert state.uid("INBOX") == 7
    assert state.uid("Archive") == 0


def test_uid_fetch_handles_empty_and_failed_search(fake_imap, monkeypatch):
    state = imap_source.SeenStore("")
    batch = imap_source.UidBatch()
    fetch = imap_source.build_fetch(make_params(), "pw", state, batch)
    assert run_poll_cycle(fetch, batch, state) == []
    fake_imap.mailbox = {1: build_raw()}

    def failed_search(self, command, *args):
        return ("NO", [b""])

    # monkeypatch (not a bare class attribute) so the override cannot leak
    # into other tests under randomized test order.
    monkeypatch.setattr(fake_imap, "uid", failed_search)
    assert run_poll_cycle(fetch, batch, state) == []
    assert state.uid("INBOX") == 0


def test_swallowed_midbatch_error_holds_cursor(fake_imap, monkeypatch):
    # adapter.poll() swallows fetch exceptions into []. When the error hits
    # mid-batch (message 1 fetched, message 2 raises), the cursor must NOT
    # advance — otherwise the fetched-but-undelivered message is lost. The
    # next successful cycle re-fetches it from scratch.
    fake_imap.mailbox = {10: build_raw(subject="m10"), 11: build_raw(subject="m11")}
    state = imap_source.SeenStore("")
    batch = imap_source.UidBatch()
    fetch = imap_source.build_fetch(make_params(), "pw", state, batch)

    # Captured before patching: the closure delegates to it, and the class
    # attribute is about to be replaced.
    original_uid = FakeIMAPConn.uid

    def fetch_11_raises(self, command, *args):
        if command == "fetch" and int(args[0]) == 11:
            raise ConnectionError("imap dropped")
        return original_uid(self, command, *args)

    monkeypatch.setattr(fake_imap, "uid", fetch_11_raises)
    assert run_poll_cycle(fetch, batch, state) == []
    assert state.uid("INBOX") == 0

    # Recovery: with the transport healthy the whole batch is fetched again
    # and only then does the cursor move.
    monkeypatch.setattr(fake_imap, "uid", original_uid)
    raws = run_poll_cycle(fetch, batch, state)
    assert len(raws) == 2 and b"m10" in raws[0] and b"m11" in raws[1]
    assert state.uid("INBOX") == 11


def test_partial_fetch_failure_holds_cursor_even_with_results(fake_imap, monkeypatch):
    # A per-message fetch failure (NO status, no exception) must also hold
    # the cursor: advancing would skip the failed UID forever, because it
    # stays UNSEEN but below the cursor. The batch re-fetches next cycle.
    fake_imap.mailbox = {10: build_raw(subject="m10"), 11: build_raw(subject="m11")}
    state = imap_source.SeenStore("")
    batch = imap_source.UidBatch()
    fetch = imap_source.build_fetch(make_params(), "pw", state, batch)

    original_uid = FakeIMAPConn.uid

    def fetch_11_fails(self, command, *args):
        if command == "fetch" and int(args[0]) == 11:
            return ("NO", [b""])
        return original_uid(self, command, *args)

    monkeypatch.setattr(fake_imap, "uid", fetch_11_fails)
    raws = run_poll_cycle(fetch, batch, state)
    assert len(raws) == 1 and b"m10" in raws[0]
    assert batch.complete is False
    assert state.uid("INBOX") == 0

    # Next cycle, healthy again: both messages re-fetch, cursor advances.
    monkeypatch.setattr(fake_imap, "uid", original_uid)
    raws = run_poll_cycle(fetch, batch, state)
    assert len(raws) == 2
    assert state.uid("INBOX") == 11


def test_advance_uid_is_monotonic(tmp_path):
    state = imap_source.SeenStore("")
    state.advance_uid("INBOX", 9)
    state.advance_uid("INBOX", 4)
    assert state.uid("INBOX") == 9


def test_legacy_flat_seen_state_file_loads_as_seen(tmp_path):
    # Pre-cursor state files are a flat message_id -> timestamp map; they
    # must keep deduping after the upgrade.
    path = tmp_path / "seen.json"
    path.write_text('{"<old@example.com>": 1700000000}', encoding="utf-8")
    state = imap_source.SeenStore(str(path))
    assert state.seen("<old@example.com>") is True
    assert state.uid("INBOX") == 0
    state.advance_uid("INBOX", 9)
    reloaded = imap_source.SeenStore(str(path))
    assert reloaded.seen("<old@example.com>") is True
    assert reloaded.uid("INBOX") == 9
