CREATE INDEX agent_delivery_body_retention_idx
    ON agent_delivery(COALESCE(bounced_at_ms, queued_at_ms))
    WHERE (state = 'accepted_delivered' OR bounced_at_ms IS NOT NULL)
      AND length(canonical_body_bytes) > 0
      AND COALESCE(bounced_at_ms, queued_at_ms) IS NOT NULL;
