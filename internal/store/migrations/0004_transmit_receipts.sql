-- Schema v4 (M2 task 4): outbound.transmit receipts. One row per successful
-- real send: the sidecar message id, the artifact hash the send was approved
-- against (param_hash), and the send timestamp. Draft-mode fallbacks write
-- nothing here (a draft that was not sent leaves no receipt), so an existing
-- receipt row is the duplicate-send guard for a delivery.
-- Timestamps are RFC-3339 UTC text; ids are set by application code.

CREATE TABLE transmit_receipts (
    id          TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL REFERENCES delivery(id),
    message_id  TEXT,
    param_hash  TEXT,
    sent_at     TEXT NOT NULL
);

CREATE INDEX idx_transmit_receipts_delivery ON transmit_receipts(delivery_id);
