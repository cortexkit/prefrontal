-- Build after startup so opening the store does not scan effect history.
CREATE INDEX IF NOT EXISTS effect_intent_unsettled_task_idx ON effect_intent(task_id)
WHERE status IN ('sent_pending','outcome_unknown');
