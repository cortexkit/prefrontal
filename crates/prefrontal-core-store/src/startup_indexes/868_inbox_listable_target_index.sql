-- Pull listing needs unseen summaries and unfinished items, not the retained
-- delivery history for every task. Build after the store starts serving.
CREATE INDEX IF NOT EXISTS inbox_item_listable_target_idx
    ON inbox_item(target_kind, target_id, item_id)
    WHERE state IN ('pending','in_flight','unconfirmed')
       OR (state='landed' AND landing_kind='summary' AND read_at_ms IS NULL);
