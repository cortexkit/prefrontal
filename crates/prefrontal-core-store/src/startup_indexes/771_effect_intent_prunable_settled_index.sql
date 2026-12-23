-- Keep permanent delivery and stop evidence out of the retention walk.
-- Match the row-local predicates in prune_settled_intents so SQLite can use this index.
CREATE INDEX effect_intent_prunable_settled_idx ON effect_intent(settled_at)
  WHERE status IN ('completed','terminal','not_sent','superseded')
    AND settled_at IS NOT NULL
    AND NOT (effect_type IN ('notify_parent','renudge_parent','prompt_session') AND status = 'terminal')
    AND NOT (effect_type = 'kill_worker_scope' AND status = 'terminal');
