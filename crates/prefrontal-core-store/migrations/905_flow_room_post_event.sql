-- A flow's post in a shared room gets its sequence number only when the hub
-- returns it, after the receipt is saved. The receipt names the post's event, so
-- a repeated request finds the post it already sent instead of sending another.
-- Receipts of posts in local rooms, and all older ones, have no event here.
ALTER TABLE flow_sink_receipt ADD COLUMN hub_event_id TEXT;
CREATE INDEX flow_sink_receipt_hub_event ON flow_sink_receipt(hub_event_id)
  WHERE hub_event_id IS NOT NULL;
