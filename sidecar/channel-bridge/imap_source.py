import base64
import contextlib
import json
import logging
import os
import time
from email import policy
from email.parser import BytesParser
from email.utils import parsedate_to_datetime

from fusion_channel.adapters.email_imap import EmailImapAdapter
from fusion_channel.models import ChannelRequest

logger = logging.getLogger("channel-bridge.imap")

RULE_FIELDS = ("subject", "from", "body")
DEFAULT_POLL_LIMIT = 20
ADAPTER_CHANNEL_ID = "factory-ai-email"
DEFAULT_LIST_LIMIT = 20
MAX_LIST_LIMIT = 50
EXCERPT_CHARS = 2000


def _request(raw: bytes) -> ChannelRequest:
    return ChannelRequest(method="POST", url="imap://local/INBOX", body=raw)


def extract_attachments(raw: bytes) -> list[dict]:
    # fusion-channel's parse_inbound returns MediaRef metadata only (no
    # content), so attachment bytes are extracted here for the lead tree.
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    out = []
    for part in msg.walk():
        filename = part.get_filename()
        if not filename:
            continue
        payload = part.get_payload(decode=True) or b""
        out.append({
            "name": filename,
            "content_b64": base64.b64encode(payload).decode("ascii"),
        })
    return out


def parse_email(raw: bytes) -> dict:
    # One raw RFC-5322 message -> the lead shape the Go side ingests. Text
    # and addressing come from fusion-channel's EmailImapAdapter MIME parse.
    adapter = EmailImapAdapter(ADAPTER_CHANNEL_ID, credentials={}, config={})
    envelope = adapter.parse_inbound(_request(raw))
    return {
        "subject": envelope.raw.get("subject", ""),
        "from_addr": envelope.sender.external_id,
        "body": envelope.text,
        "message_id": envelope.message_id,
        "attachments": extract_attachments(raw),
    }


def match_rules(lead: dict, rules: list[dict]) -> bool:
    # Inclusion filter with OR semantics: the lead passes when ANY rule
    # matches (case-insensitive substring). An empty or all-invalid rule set
    # matches nothing — no rules, no leads (fail-closed).
    if not rules:
        return False
    for rule in rules:
        field = str(rule.get("field", ""))
        needle = str(rule.get("matches", "")).strip().lower()
        if field not in RULE_FIELDS or not needle:
            continue
        key = "from_addr" if field == "from" else field
        haystack = str(lead.get(key, "")).lower()
        if needle in haystack:
            return True
    return False


class SeenStore:
    # Poll state persisted beside the factory-ai data dir so it survives
    # sidecar respawns. Two layers:
    #   - seen: message_id -> timestamp dedup (the Go-side lead.create UNIQUE
    #     (source, external_ref) index stays the authoritative dedup).
    #   - uids: per-folder last-fetched IMAP UID cursor. The adapter's plain
    #     "newest poll_limit UNSEEN" window permanently starves the oldest
    #     mail under a burst larger than poll_limit (readonly selects never
    #     set \Seen, so UNSEEN never drains). The cursor fetches UNSEEN UIDs
    #     greater than the cursor, oldest first, so every message is
    #     eventually examined regardless of burst size. Consequence (explicit
    #     M2 tradeoff): a fetched message is evaluated ONCE — rules changes do
    #     not re-scan history.
    # File format: {"seen": {...}, "uids": {...}}; a legacy flat
    # message_id -> timestamp dict loads as seen-only.
    def __init__(self, path: str):
        self.path = path
        self._seen = {}
        self._uids = {}
        self._load()

    def _load(self):
        if not self.path or not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            if not isinstance(data, dict):
                return
            if "seen" in data or "uids" in data:
                seen = data.get("seen") or {}
                uids = data.get("uids") or {}
                if isinstance(seen, dict):
                    self._seen = {
                        str(key): val for key, val in seen.items()
                        if isinstance(val, (int, float))
                    }
                if isinstance(uids, dict):
                    self._uids = {
                        str(key): int(val) for key, val in uids.items()
                        if isinstance(val, (int, float))
                    }
                return
            # Legacy format: a flat message_id -> timestamp map.
            self._seen = {
                str(key): val for key, val in data.items()
                if isinstance(val, (int, float))
            }
        except Exception as exc:
            logger.warning("seen state load failed path=%s err=%s", self.path, exc)

    def seen(self, message_id: str) -> bool:
        return message_id in self._seen

    def mark(self, message_id: str):
        self._seen[message_id] = int(time.time())
        self._save()

    def uid(self, folder: str) -> int:
        return int(self._uids.get(folder, 0))

    def advance_uid(self, folder: str, uid: int):
        # Called once per poll cycle, after the full batch was fetched and
        # returned by the adapter (see settle_uid_cursor) — never mid-batch.
        # A crash before this point re-fetches the same batch next cycle and
        # Go-side lead dedup (message_id UNIQUE) prevents double-ingestion.
        # Residual M2 window: a crash between this advance and the Go-side
        # lead.create can still drop one poll batch.
        if uid <= self.uid(folder):
            return
        self._uids[folder] = int(uid)
        self._save()

    def _save(self):
        if not self.path:
            return
        try:
            parent = os.path.dirname(self.path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as handle:
                json.dump({"seen": self._seen, "uids": self._uids}, handle)
            os.replace(tmp, self.path)
        except Exception as exc:
            logger.warning("seen state save failed path=%s err=%s", self.path, exc)


class UidBatch:
    # Outcome of one UID fetch cycle, filled by the fetch closure and read by
    # poll_email after adapter.poll() returns. The cursor advance is a
    # batch-end decision, not a per-message one. complete is True only when
    # the batch selected at least one UID and every one of them was fetched
    # OK; max_uid is then the cursor advance candidate.
    def __init__(self):
        self.complete = False
        self.max_uid = 0

    def reset(self):
        self.complete = False
        self.max_uid = 0

    def record(self, uids: list, all_fetched: bool):
        self.complete = all_fetched and bool(uids)
        self.max_uid = max(uids) if uids else 0


def settle_uid_cursor(folder: str, state: SeenStore, batch: UidBatch, requests: list):
    # Advance the UID cursor once per poll cycle, only after the full batch
    # was fetched AND the adapter returned it. adapter.poll() swallows fetch
    # exceptions and returns [] — an empty result means no progress, never
    # success. An incomplete batch (a per-message fetch failure) holds the
    # cursor too: the whole batch re-fetches next cycle and the Go lead
    # UNIQUE (source, external_ref) index absorbs the overlap.
    if not requests:
        logger.info("uid cursor held folder=%s reason=empty_poll", folder)
        return
    if not batch.complete:
        logger.warning("uid cursor held folder=%s reason=incomplete_batch max_uid=%d", folder, batch.max_uid)
        return
    state.advance_uid(folder, batch.max_uid)
    logger.info("uid cursor advanced folder=%s uid=%d", folder, batch.max_uid)


def collect_leads(fetch, rules: list[dict], seen: SeenStore) -> list[dict]:
    # fetch() -> list of raw RFC-5322 bytes (injectable for offline tests;
    # production wraps EmailImapAdapter.poll). Messages without a Message-ID
    # are dropped (they cannot dedup), duplicates are skipped, and selection
    # rules decide inclusion.
    raws = fetch() or []
    leads = []
    for raw in raws:
        lead = parse_email(raw)
        message_id = lead.get("message_id", "")
        if not message_id:
            logger.warning("email without Message-ID dropped subject=%r", str(lead.get("subject", ""))[:40])
            continue
        if seen.seen(message_id):
            logger.info("duplicate email skipped message_id=%s", message_id)
            continue
        if not match_rules(lead, rules):
            continue
        seen.mark(message_id)
        leads.append(lead)
    logger.info("email poll done fetched=%d leads=%d", len(raws), len(leads))
    return leads


def build_fetch(params: dict, password: str, state: SeenStore, batch: UidBatch):
    # UID-cursor IMAP fetch injected through the adapter's imap_fetch
    # extension point, replacing the adapter's default "newest poll_limit
    # UNSEEN" window (which permanently starves the oldest mail under a
    # burst larger than poll_limit, because readonly selects never set
    # \Seen). This fetch reads the persisted per-folder UID cursor, searches
    # UNSEEN UIDs greater than it, takes the OLDEST poll_limit first, and
    # records the batch outcome on `batch` — it never touches the cursor
    # itself. settle_uid_cursor advances it once per cycle, after the full
    # batch was fetched and the adapter returned it (a crash mid-batch
    # re-fetches the same messages next cycle; Go-side lead dedup by
    # message_id prevents double-ingestion). Every message is examined
    # eventually; each fetched message is evaluated at least once (see
    # SeenStore for the rules-rescan tradeoff).
    import imaplib

    host = params.get("host", "")
    port = int(params.get("imap_port") or 993)
    username = params.get("username", "")
    folder = params.get("folder") or "INBOX"
    limit = int(params.get("poll_limit") or DEFAULT_POLL_LIMIT)

    def fetch() -> list[bytes]:
        batch.reset()
        conn = imaplib.IMAP4_SSL(host, port)
        try:
            conn.login(username, password)
            conn.select(folder, readonly=True)
            status, data = conn.uid("search", None, "UNSEEN")
            if status != "OK":
                logger.warning("imap uid search failed folder=%s status=%s", folder, status)
                return []
            uids = sorted(int(u) for u in data[0].split())
            cursor = state.uid(folder)
            uids = [u for u in uids if u > cursor][:limit]
            out = []
            all_fetched = True
            for u in uids:
                status, msg_data = conn.uid("fetch", str(u), "(RFC822)")
                if status == "OK" and msg_data and msg_data[0] is not None:
                    out.append(msg_data[0][1])
                else:
                    all_fetched = False
                    logger.warning("imap uid fetch failed folder=%s uid=%d status=%s", folder, u, status)
            batch.record(uids, all_fetched)
            logger.info("imap uid fetch done folder=%s cursor=%d fetched=%d complete=%s", folder, cursor, len(out), batch.complete)
            return out
        finally:
            with contextlib.suppress(Exception):
                conn.logout()

    return fetch


def build_adapter(params: dict, password: str, state: SeenStore, batch: UidBatch) -> EmailImapAdapter:
    credentials = {
        "host": params.get("host", ""),
        "username": params.get("username", ""),
        "password": password,
    }
    config = {
        "folder": params.get("folder") or "INBOX",
        "imap_fetch": build_fetch(params, password, state, batch),
    }
    return EmailImapAdapter(ADAPTER_CHANNEL_ID, credentials=credentials, config=config)


async def poll_email(params: dict) -> list[dict]:
    # Production entry: params carry the Go-parsed sources/email.yaml values
    # plus the seen-state path. The password is resolved sidecar-side from
    # the keychain ref — no plaintext secret crosses the IPC boundary.
    from keychain import resolve_secret

    password = resolve_secret(params.get("credential", ""))
    state = SeenStore(params.get("seen_path", ""))
    batch = UidBatch()
    adapter = build_adapter(params, password, state, batch)
    requests = await adapter.poll()
    settle_uid_cursor(params.get("folder") or "INBOX", state, batch, requests)
    return collect_leads(lambda: [req.body for req in requests], params.get("rules") or [], state)


def normalize_list_limit(value) -> int:
    # Browse limit: default 20, values <1 (or unparsable) clamp to the
    # default, hard cap 50 bounds the fetch window.
    try:
        limit = int(value)
    except (TypeError, ValueError):
        return DEFAULT_LIST_LIMIT
    if limit < 1:
        return DEFAULT_LIST_LIMIT
    return min(limit, MAX_LIST_LIMIT)


def iso_date_from_raw(raw: bytes) -> str:
    # Date header -> ISO-8601 string; "" on a missing or unparseable date.
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    return iso_date_from_header(str(msg.get("Date", "") or "").strip())


def iso_date_from_header(value: str) -> str:
    # Raw Date header string -> ISO-8601; "" on a missing or unparseable
    # value. fusion-channel's list() rows carry the raw header, so the
    # conversion happens here without a second MIME parse.
    value = str(value or "").strip()
    if not value:
        return ""
    try:
        return parsedate_to_datetime(value).isoformat()
    except (TypeError, ValueError):
        logger.warning("email Date header unparseable value=%r", value[:60])
        return ""


def build_read_adapter(params: dict, password: str) -> EmailImapAdapter:
    # Read-side adapter for browse/ingest-by-uid (P6 cutover): all IMAP
    # session/PEEK/search plumbing lives in fusion-channel's EmailImapAdapter
    # (v0.1.10 list/fetch, strictly read-only). Injectable in tests via
    # monkeypatch. The poll path is NOT cut over: adapter.list caps at 50
    # (newest window) which would permanently starve the oldest mail in a
    # backlog larger than 50 — the UID-cursor UNSEEN search has no upstream
    # equivalent, so poll keeps its imap_fetch injection.
    credentials = {
        "host": params.get("host", ""),
        "username": params.get("username", ""),
        "password": password,
    }
    config = {"folder": params.get("folder") or "INBOX"}
    return EmailImapAdapter(ADAPTER_CHANNEL_ID, credentials=credentials, config=config)


async def list_email(params: dict) -> dict:
    # Production entry behind the list_email RPC (P6 cutover): headers come
    # from adapter.list (newest-first, readonly BODY.PEEK[HEADER]), each
    # row's excerpt from a per-uid adapter.fetch (readonly BODY.PEEK[]).
    # fusion-channel opens one stateless session per call — no batch fetch
    # exists upstream, so a page costs one session per row. Pure read: no
    # SeenStore, no cursor, no state writes. Wire shape unchanged (uid int,
    # ISO date, 2000-char excerpt); rows without a Message-ID list with "".
    from keychain import resolve_secret

    password = resolve_secret(params.get("credential", ""))
    limit = normalize_list_limit(params.get("limit"))
    adapter = build_read_adapter(params, password)
    headers = await adapter.list(limit)
    rows = []
    for row in headers:
        uid = int(row.get("uid", 0))
        excerpt = ""
        raw = await adapter.fetch(str(uid))
        message_id = str(row.get("message_id", "") or "")
        if raw is not None:
            lead = parse_email(raw)
            excerpt = str(lead.get("body", ""))[:EXCERPT_CHARS]
            if not message_id:
                # Header row without a Message-ID: fall back to the parsed
                # full MIME (the raw may still carry one; a truly missing
                # id stays "").
                message_id = str(lead.get("message_id", "") or "")
            if not row.get("date"):
                row["date"] = iso_date_from_raw(raw)
        rows.append({
            "uid": uid,
            "message_id": message_id,
            "subject": str(row.get("subject", "") or ""),
            "from_addr": str(row.get("from_address", "") or ""),
            "date": iso_date_from_header(row.get("date", "")),
            "excerpt": excerpt,
        })
    logger.info("list_email done rows=%d limit=%d", len(rows), limit)
    return {"messages": rows}


async def fetch_email(params: dict):
    # Production entry behind the fetch_email RPC (P6 cutover): one readonly
    # full-MIME fetch through adapter.fetch; None when the uid is absent
    # (the RPC handler turns that into a -32000 error).
    from keychain import resolve_secret

    uid = int(params.get("uid"))
    password = resolve_secret(params.get("credential", ""))
    adapter = build_read_adapter(params, password)
    raw = await adapter.fetch(str(uid))
    if raw is None:
        return None
    lead = parse_email(raw)
    return {
        "message_id": str(lead.get("message_id", "")),
        "subject": str(lead.get("subject", "")),
        "from_addr": str(lead.get("from_addr", "")),
        "body": str(lead.get("body", "")),
        "date": iso_date_from_raw(raw),
        "attachments": extract_attachments(raw),
    }
