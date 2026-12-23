-- Built after startup so the retained inbox history does not delay opening the store.
CREATE INDEX IF NOT EXISTS inbox_item_undelivered_state_idx
    ON inbox_item(state, target_kind, created_at_ms, attempt_id)
    WHERE state IN ('pending','in_flight','unconfirmed');
