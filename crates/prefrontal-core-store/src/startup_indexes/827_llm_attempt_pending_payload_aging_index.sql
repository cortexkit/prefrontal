-- Build after startup, in the same transaction that marks payload-free history.
CREATE INDEX idx_llm_attempt_pending_payload_aging ON llm_attempt(created_at,attempt_id)
    WHERE payload_aging_complete=0 AND state IN ('replied','failed','canceled','dead','superseded');
DROP INDEX IF EXISTS idx_llm_attempt_split_payload_aging;
DROP INDEX IF EXISTS idx_llm_attempt_payload_aging;
