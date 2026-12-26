-- The queue of runs to stop after their consult or campaign ended used to hold
-- only attempts whose send had been acknowledged. A send that was written down
-- before that may have reached the runner as well, so it belongs in the queue.
-- An attempt that was never sent has no such note.
DROP INDEX llm_attempt_parent_cancel_idx;
CREATE INDEX llm_attempt_parent_cancel_idx ON llm_attempt(settled_at, attempt_id)
WHERE cancel_grace_at IS NULL
  AND ((state='canceled'
        AND CASE WHEN json_valid(error_json)
                 THEN json_extract(error_json,'$.code') END IN ('parent_terminal','parent_parked')
        AND (sent_at IS NOT NULL
             OR CASE WHEN json_valid(registry_context_json)
                     THEN json_extract(registry_context_json,'$.brocaSend.sendId')=send_id END))
    OR (state='superseded' AND json_extract(error_json,'$.phase_advanced')=1));
