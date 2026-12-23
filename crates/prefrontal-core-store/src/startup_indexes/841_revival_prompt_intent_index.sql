CREATE INDEX IF NOT EXISTS effect_intent_revival_prompt_idx
    ON effect_intent(task_id, created_at, effect_id)
    WHERE effect_type = 'prompt_session';
