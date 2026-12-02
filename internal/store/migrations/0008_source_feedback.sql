-- 0008: source_feedback (M4b). One labeled row per browsed message the
-- operator marked accept/reject — the induction input for source rule
-- proposals. UNIQUE(source, external_ref) keeps one decision per message;
-- the write path UPSERTs so flipping a decision updates the row in place.
CREATE TABLE IF NOT EXISTS source_feedback (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    external_ref TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('accept', 'reject')),
    subject TEXT NOT NULL DEFAULT '',
    from_addr TEXT NOT NULL DEFAULT '',
    excerpt TEXT NOT NULL DEFAULT '',
    decided_at TEXT NOT NULL,
    UNIQUE(source, external_ref)
);
