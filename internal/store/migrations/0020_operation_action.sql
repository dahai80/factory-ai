-- Operation rows must remember the plain policy action ("bid.submit") they
-- were reserved under, so outbound-compliance LatestPass lookups key the same
-- namespace the approval was issued in (action_key embeds the intent id).
ALTER TABLE operation ADD COLUMN action TEXT NOT NULL DEFAULT '';
