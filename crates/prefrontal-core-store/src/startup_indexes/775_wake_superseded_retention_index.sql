CREATE INDEX wake_fire_superseded_retention_idx ON wake_fire(superseded_at,fire_id)
    WHERE delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NOT NULL;
