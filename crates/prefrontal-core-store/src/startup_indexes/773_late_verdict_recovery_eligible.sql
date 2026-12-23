CREATE INDEX idx_llm_attempt_late_verdict_eligible
  ON llm_attempt(late_recovery_retry_at, consult_id, created_at, attempt_id)
  WHERE phase='fanout' AND subject_key GLOB 'slot[0-9]*:*' AND state='dead'
    AND error_json LIKE '%member_outcome_unknown%'
    AND (late_recovery_status IS NULL OR late_recovery_status='probing');
