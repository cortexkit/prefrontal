SELECT attempt_id, consult_id, phase, round, subject_key, attempt_n, replacement_n,
  session_id, state, created_at, sent_at, settled_at, model_key,
  CASE WHEN json_valid(registry_context_json) THEN COALESCE(
    json_extract(registry_context_json,'$.member.seatVariant.variant'),
    json_extract(registry_context_json,'$.member.promptParams.variant')) END,
  CASE WHEN json_valid(error_json) THEN json_extract(error_json,'$.code') END,
  CASE WHEN json_valid(error_json) THEN
    CASE WHEN json_type(error_json,'$.cause')='text' THEN json_extract(error_json,'$.cause') END
  END
FROM llm_attempt WHERE consult_id IN (SELECT value FROM json_each(?1));
