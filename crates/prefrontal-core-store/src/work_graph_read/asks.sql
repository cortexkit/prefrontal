SELECT request_id, scope, purpose, asked_at, answered_at, canceled_at, auto_proceeded_at, spec_round
FROM ask_requests WHERE asker_session_id=?1;
