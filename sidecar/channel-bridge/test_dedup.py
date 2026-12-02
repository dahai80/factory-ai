import imap_source

from test_mime_parse import build_raw


def test_collect_leads_dedups_by_message_id():
    raw = build_raw()
    seen = imap_source.SeenStore("")
    rules = [{"field": "subject", "matches": "quote"}]
    first = imap_source.collect_leads(lambda: [raw], rules, seen)
    second = imap_source.collect_leads(lambda: [raw], rules, seen)
    assert len(first) == 1
    assert second == []


def test_seen_store_persists_across_instances():
    raw = build_raw()
    path = "/tmp/factory-ai-sidecar-test-seen.json"
    import os
    if os.path.exists(path):
        os.remove(path)
    rules = [{"field": "subject", "matches": "quote"}]
    first = imap_source.collect_leads(lambda: [raw], rules, imap_source.SeenStore(path))
    second = imap_source.collect_leads(lambda: [raw], rules, imap_source.SeenStore(path))
    assert len(first) == 1
    assert second == []
    os.remove(path)


def test_message_without_id_is_dropped_not_stored():
    raw = build_raw()
    # Strip the Message-ID header so the message cannot dedup.
    text = raw.decode("utf-8")
    lines = [l for l in text.splitlines() if not l.startswith("Message-ID:")]
    no_id = "\n".join(lines).encode("utf-8")
    seen = imap_source.SeenStore("")
    leads = imap_source.collect_leads(lambda: [no_id], [{"field": "subject", "matches": "quote"}], seen)
    assert leads == []


def test_non_matching_message_is_not_marked_seen():
    # A filtered-out message must stay selectable when the rules change.
    raw = build_raw(subject="Newsletter")
    seen = imap_source.SeenStore("")
    assert imap_source.collect_leads(lambda: [raw], [{"field": "subject", "matches": "quote"}], seen) == []
    leads = imap_source.collect_leads(lambda: [raw], [{"field": "subject", "matches": "newsletter"}], seen)
    assert len(leads) == 1
