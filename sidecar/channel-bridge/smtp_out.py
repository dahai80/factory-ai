import asyncio
import logging
import smtplib
from email import policy
from email.parser import BytesParser
from email.utils import make_msgid

from fusion_channel.adapters.email_imap import EmailImapAdapter
from fusion_channel.models import Conversation, OutboundMessage

logger = logging.getLogger("channel-bridge.smtp")

ADAPTER_CHANNEL_ID = "factory-ai-email"
SMTP_TIMEOUT = 15


def build_adapter(params: dict, password: str, holder: dict) -> EmailImapAdapter:
    # The injected smtp_send is the fusion-channel extension point: the
    # adapter builds the MIME and drives the send, the wrapper stamps the
    # RFC-5322 Message-ID (the adapter does not set one) and reports it back
    # through the holder dict. The resolved password is passed explicitly
    # into the wrapper — the adapter's credentials dict is not visible to it,
    # and params never carries plaintext secrets over the IPC boundary.
    username = params.get("username", "") or params.get("from", "")
    return EmailImapAdapter(
        ADAPTER_CHANNEL_ID,
        credentials={
            "host": params.get("host", ""),
            "username": username,
            "password": password,
            "from_address": params.get("from") or username,
            "smtp_port": str(params.get("port") or 587),
        },
        config={"smtp_send": _stamping_send(params, username, password, holder)},
    )


def _stamping_send(params: dict, username: str, password: str, holder: dict):
    # username/password come from the caller's keychain resolution (the IPC
    # params carry only the credential reference, never the secret).
    host = params.get("host", "")
    port = int(params.get("port") or 587)

    def send_mime(from_addr: str, to_addr: str, mime_bytes: bytes):
        msg = BytesParser(policy=policy.default).parsebytes(mime_bytes)
        message_id = str(msg.get("Message-ID", "") or "").strip()
        if not message_id:
            message_id = make_msgid(domain="factory-ai.local")
            msg["Message-ID"] = message_id
        raw = msg.as_bytes()
        with smtplib.SMTP(host, port, timeout=SMTP_TIMEOUT) as conn:
            conn.starttls()
            conn.login(username, password)
            conn.sendmail(from_addr, [to_addr], raw)
        holder["message_id"] = message_id
        logger.info(
            "email sent to=%s subject=%r message_id=%s",
            to_addr, str(msg.get("Subject", ""))[:40], message_id,
        )

    return send_mime


def send_email(params: dict, to: str, subject: str, body: str, in_reply_to: str = "") -> str:
    # One outbound email through the fusion-channel adapter SMTP path. The
    # password is resolved sidecar-side from the keychain ref carried in
    # params — no plaintext secret crosses the IPC boundary. Returns the
    # sidecar-assigned Message-ID for the transmit receipt.
    from keychain import resolve_secret

    password = resolve_secret(params.get("credential", ""))
    holder = {}
    adapter = build_adapter(params, password, holder)
    message = OutboundMessage(
        channel_id=ADAPTER_CHANNEL_ID,
        conversation=Conversation(type="direct", id=to),
        text=body,
        reply_to=in_reply_to or None,
        meta={"subject": subject, "rendered": {"text": body}},
    )
    result = asyncio.run(adapter.send(message))
    if not result.ok:
        raise RuntimeError(result.error or "email send failed")
    return holder.get("message_id", "")
