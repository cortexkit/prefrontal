CREATE INDEX IF NOT EXISTS campaign_settled_work_cover
    ON campaign(campaign_id, integration_ref, phase, updated_at, spec_rounds_used);
