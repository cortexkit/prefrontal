-- A chat that switched harness with its older messages left in place has more
-- to delete than its current session: every session it ran in before, and every
-- sealed part that holds its older messages. The runner that wrote a part may be
-- away for hours, and the rows of the agent and its switches can be gone by the
-- time it answers. So each part gets a row that holds the whole request.
CREATE TABLE runner_history_part_release (
    store TEXT NOT NULL,
    locator TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    -- The retired agent whose chat the part belonged to.
    agent_id TEXT NOT NULL,
    -- Never changes, so that a repeated request is one the runner knows.
    request_key TEXT NOT NULL,
    requested_at_ms INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at_ms INTEGER NOT NULL,
    last_error TEXT,
    finished_at_ms INTEGER,
    outcome TEXT,
    PRIMARY KEY (store, locator, incarnation)
) WITHOUT ROWID;
CREATE INDEX runner_history_part_release_due
    ON runner_history_part_release (next_attempt_at_ms) WHERE finished_at_ms IS NULL;
-- Set for the sessions of such a chat. A part is released after the chat's
-- current session, and a session a part holds messages of only after the part.
ALTER TABLE runner_session_release ADD COLUMN history_agent_id TEXT;
CREATE INDEX runner_session_release_by_history_agent
    ON runner_session_release (history_agent_id)
    WHERE history_agent_id IS NOT NULL AND finished_at_ms IS NULL;
