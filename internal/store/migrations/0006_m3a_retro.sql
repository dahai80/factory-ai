-- Schema v6 (M3a task 4): project-bound approvals for quote price capture at
-- G1. project_id optionally binds an approval row to the factory-ai project it
-- belongs to (NULL for legacy unbound rows), so LatestApprovedPrice can look
-- up the newest approved price_override for one project+action (latest wins).
-- The price itself rides the existing channel_snapshot_json price_override
-- written by approvals.Decide (M2 mechanism, unchanged). Existence is
-- validated at the RPC layer before the row is written; the column stays a
-- plain nullable TEXT so an unbound row is always legal. Forward-only:
-- ALTER TABLE ADD COLUMN backfills existing rows with NULL.

ALTER TABLE approvals ADD COLUMN project_id TEXT;
