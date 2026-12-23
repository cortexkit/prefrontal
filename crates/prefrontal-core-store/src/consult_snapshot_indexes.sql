-- Build only in the explicit post-startup preparation step, not during boot.
-- Keep polling clocks out of the metadata index: changing a clock must
-- not rewrite large registry, rejection or error text on every refresh.
CREATE INDEX IF NOT EXISTS llm_attempt_snapshot_static_idx ON llm_attempt(
  consult_id, phase, round, phase_epoch, created_at, attempt_n,
  attempt_id, subject_key, input_evidence_watermark, payload_digest,
  session_id, send_id, registry_context_json, rejected_text, error_json
);
CREATE INDEX IF NOT EXISTS llm_attempt_snapshot_state_idx ON llm_attempt(
  attempt_id, state, next_action_at, probe_attempts,
  cancel_requested_at, cancel_grace_at, result_ref, usage_json,
  late_recovery_status, sent_at, settled_at
);
