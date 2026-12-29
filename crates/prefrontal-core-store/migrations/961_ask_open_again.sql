ALTER TABLE ask_kept_for_later ADD COLUMN by TEXT NOT NULL DEFAULT 'person'
    CHECK (by IN ('person', 'asker'));

CREATE TABLE ask_previous_outcome (
    request_id TEXT PRIMARY KEY NOT NULL REFERENCES ask_requests(request_id) ON DELETE CASCADE,
    outcome TEXT NOT NULL CHECK (outcome IN ('answered', 'dismissed', 'default')),
    answer TEXT,
    at_ms INTEGER NOT NULL,
    note TEXT,
    reopened_by TEXT NOT NULL CHECK (reopened_by IN ('person', 'asker')),
    reopened_at_ms INTEGER NOT NULL,
    revision INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TRIGGER ask_end_previous_outcome
AFTER UPDATE OF answered_at, canceled_at, auto_proceeded_at, resolution, resolution_at ON ask_requests
WHEN NEW.answered_at IS NOT NULL OR NEW.canceled_at IS NOT NULL OR NEW.auto_proceeded_at IS NOT NULL
     OR NEW.resolution IS NOT NULL OR NEW.resolution_at IS NOT NULL
BEGIN
    DELETE FROM ask_previous_outcome WHERE request_id = NEW.request_id;
END;

CREATE INDEX ask_requests_list_supervisor_idx
    ON ask_requests(supervisor_agent_id, asked_at DESC, request_id DESC, asker_session_id,
                    answered_at, canceled_at, auto_proceeded_at)
    WHERE supervisor_agent_id IS NOT NULL;
