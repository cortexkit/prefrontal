-- Answered questions to the person are kept forever, so ask retention deletes
-- only asks of other recipient kinds. Kept user asks would otherwise collect at
-- the front of the resolution retention index, and every retention pass would
-- step over all of them before reaching a deletable ask. This index leaves
-- them out; the retention queries repeat its WHERE terms exactly so SQLite can
-- use it. The previous index served only those queries, so it goes.
CREATE INDEX IF NOT EXISTS ask_requests_nonuser_resolution_retention_idx
  ON ask_requests(resolution_at, request_id)
  WHERE resolution_at IS NOT NULL AND recipient_kind <> 'user';
DROP INDEX IF EXISTS ask_requests_resolution_retention_idx;
