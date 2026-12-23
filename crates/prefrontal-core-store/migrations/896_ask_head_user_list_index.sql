-- A head's prior-session user asks can be read in list order by seeking the
-- stored asker or the legacy rows with no stored attribution.
CREATE INDEX IF NOT EXISTS ask_requests_list_head_user_idx
    ON ask_requests(asker_agent_id, asked_at DESC, request_id DESC, asker_session_id,
                    answered_at, canceled_at, auto_proceeded_at)
    WHERE recipient_kind = 'user' AND task_id IS NULL;
