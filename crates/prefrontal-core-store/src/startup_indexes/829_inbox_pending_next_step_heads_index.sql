CREATE INDEX IF NOT EXISTS inbox_item_pending_next_step_heads ON inbox_item(target_id)
WHERE state='pending' AND target_kind='head' AND runner_next_step=1;
