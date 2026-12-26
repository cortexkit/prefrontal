SELECT t.consult_id,
       (SELECT COUNT(*) FROM llm_attempt a INDEXED BY llm_attempt_consult_session_idx
        WHERE a.consult_id=t.consult_id)
FROM consult_terminal_tombstone t
LEFT JOIN consult c ON c.consult_id=t.consult_id
WHERE t.terminal_at<=?1 AND t.consult_id>?3
  AND (c.consult_id IS NULL OR c.phase IN ('done','failed','superseded'))
  -- A partial close can be reopened, and the campaign then ends again later.
  AND (t.terminal_reason!='partial' OR c.consult_id IS NULL OR c.updated_at<=?1)
  AND EXISTS (SELECT 1 FROM llm_attempt a INDEXED BY llm_attempt_consult_session_idx
              WHERE a.consult_id=t.consult_id)
  AND NOT EXISTS (SELECT 1 FROM campaign successor WHERE successor.refired_from=t.consult_id)
  -- Keep the whole group if a fanout send still references any of its attempts.
  AND NOT EXISTS (
      SELECT 1 FROM llm_attempt referenced INDEXED BY llm_attempt_consult_session_idx
      JOIN campaign_fanout_send send ON send.attempt_id=referenced.attempt_id
      WHERE referenced.consult_id=t.consult_id
  )
ORDER BY t.consult_id LIMIT ?2
