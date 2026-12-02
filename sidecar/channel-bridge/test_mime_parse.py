from email.message import EmailMessage
from email.utils import make_msgid

import imap_source


def build_raw(subject="Quote request", sender="Alice <alice@example.com>", body="Please quote 50 units.", attach=None):
    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = "leads@example.com"
    msg["Subject"] = subject
    msg["Message-ID"] = make_msgid(domain="example.com")
    msg.set_content(body)
    if attach:
        msg.add_attachment(attach["data"], maintype="application", subtype="octet-stream", filename=attach["name"])
    return msg.as_bytes()


def test_parse_email_extracts_lead_fields():
    raw = build_raw()
    lead = imap_source.parse_email(raw)
    assert lead["subject"] == "Quote request"
    assert lead["from_addr"] == "alice@example.com"
    assert "50 units" in lead["body"]
    assert lead["message_id"].startswith("<")
    assert lead["message_id"].endswith("@example.com>")


def test_parse_email_multipart_returns_text_and_attachments():
    raw = build_raw(attach={"name": "spec.pdf", "data": b"%PDF-fake"})
    lead = imap_source.parse_email(raw)
    assert "50 units" in lead["body"]
    assert len(lead["attachments"]) == 1
    att = lead["attachments"][0]
    assert att["name"] == "spec.pdf"
    import base64
    assert base64.b64decode(att["content_b64"]) == b"%PDF-fake"


def test_parse_email_no_attachments_gives_empty_list():
    lead = imap_source.parse_email(build_raw())
    assert lead["attachments"] == []
