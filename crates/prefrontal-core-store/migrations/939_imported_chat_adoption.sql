ALTER TABLE runner_head_first_send ADD COLUMN import_rejected_identity TEXT;
ALTER TABLE runner_head_first_send ADD COLUMN import_compaction_wait_identity TEXT;

CREATE INDEX runner_head_unreserved_first_send ON runner_head_first_send(agent_id)
    WHERE send_id IS NULL AND awaited_identity IS NOT NULL
      AND awaited_identity IS NOT import_rejected_identity;
