CREATE TABLE chat_command_receipt (
    subject TEXT NOT NULL,
    request_id TEXT NOT NULL,
    body TEXT NOT NULL,
    args_digest TEXT NOT NULL,
    principal TEXT NOT NULL,
    target TEXT,
    reply TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (subject, request_id)
);
CREATE INDEX chat_command_receipt_created_at ON chat_command_receipt(created_at);

CREATE INDEX chat_command_quick_session ON quick_sessions(runner, harness, session)
    WHERE opened=1 AND scope_live=1 AND delete_step=0;
