CREATE INDEX IF NOT EXISTS ask_parent_answer_revival_candidates_idx
  ON ask_requests(answered_at, request_id)
  WHERE recipient_kind = 'parent_session' AND blocking = 1 AND task_id IS NOT NULL
    AND answered_at IS NOT NULL AND delivered_at IS NULL AND canceled_at IS NULL
    AND (consumed_at IS NULL OR claimed_at IS NOT NULL);
