-- Schema v5 (M2 task 10): weekly commercial report ledger. One row per
-- generated report artifact: the markdown lives under <config-root>/reports/
-- (path records the absolute location), generated_at is the build timestamp,
-- and sent_at stays NULL until the sidecar self-send to the configured
-- operator address actually completes (sidecar down or credentials missing =
-- artifact-only, fail-visible). Timestamps are RFC-3339 UTC text; ids are
-- set by application code.

CREATE TABLE reports (
    id           TEXT PRIMARY KEY,
    path         TEXT NOT NULL,
    generated_at TEXT NOT NULL,
    sent_at      TEXT
);
