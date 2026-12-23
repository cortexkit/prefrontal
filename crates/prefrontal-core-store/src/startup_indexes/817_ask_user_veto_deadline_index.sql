CREATE INDEX IF NOT EXISTS ask_user_veto_deadline_idx ON ask_requests(
    CASE WHEN json_valid(silence_policy_json) THEN
        CASE WHEN json_extract(silence_policy_json, '$.mode') = 'veto_window'
                   AND json_type(silence_policy_json, '$.waitUntil') = 'integer'
             THEN json_extract(silence_policy_json, '$.waitUntil') END
    END
)
WHERE recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL
  AND auto_proceeded_at IS NULL AND silence_policy_json IS NOT NULL;
