CREATE INDEX IF NOT EXISTS board_open_campaign_work_idx
    ON work_items(campaign_id, id)
    WHERE campaign_id IS NOT NULL AND status NOT IN ('done','cancelled');
