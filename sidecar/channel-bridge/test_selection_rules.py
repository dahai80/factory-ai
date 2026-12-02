import imap_source

from test_mime_parse import build_raw


def lead_for(subject="Quote request", sender="alice@example.com", body="Please quote 50 units."):
    return {
        "subject": subject,
        "from_addr": sender,
        "body": body,
        "message_id": "<m1@example.com>",
        "attachments": [],
    }


def test_no_rules_matches_nothing():
    # Fail-closed: an empty rule set selects no leads at all.
    assert imap_source.match_rules(lead_for(), []) is False
    assert imap_source.match_rules(lead_for(), None) is False


def test_subject_rule_matches_case_insensitive():
    rules = [{"field": "subject", "matches": "QUOTE"}]
    assert imap_source.match_rules(lead_for(), rules) is True
    assert imap_source.match_rules(lead_for(subject="Invoice"), rules) is False


def test_from_and_body_rules_match():
    assert imap_source.match_rules(lead_for(), [{"field": "from", "matches": "ALICE"}]) is True
    assert imap_source.match_rules(lead_for(), [{"field": "body", "matches": "50 units"}]) is True


def test_any_rule_matches_is_enough():
    rules = [
        {"field": "subject", "matches": "nomatch"},
        {"field": "body", "matches": "quote"},
    ]
    assert imap_source.match_rules(lead_for(), rules) is True


def test_invalid_rules_are_ignored_not_fatal():
    rules = [
        {"field": "unknown", "matches": "x"},
        {"field": "subject", "matches": ""},
        {"matches": "orphan"},
    ]
    assert imap_source.match_rules(lead_for(), rules) is False


def test_collect_leads_applies_rules():
    kept = build_raw(subject="Quote request")
    dropped = build_raw(subject="Newsletter", sender="Bob <bob@example.com>", body="Weekly news")
    seen = imap_source.SeenStore("")
    leads = imap_source.collect_leads(lambda: [kept, dropped], [{"field": "subject", "matches": "quote"}], seen)
    assert len(leads) == 1
    assert leads[0]["subject"] == "Quote request"
