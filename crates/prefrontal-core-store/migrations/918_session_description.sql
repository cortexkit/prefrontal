-- What a plan says about the session it was sent to. A plan's body is replaced
-- and deleted while a program or a tool call still goes by it, so this record
-- outlives it. `scope_ref` names a row of `session_scope` or the `scope` of a
-- quick session, so it can have no foreign key.
CREATE TABLE session_description (
    scope_ref TEXT NOT NULL,
    -- The lowercase hex SHA-256 of the plan's RFC 8785 bytes, as sent.
    plan_id TEXT NOT NULL
        CHECK (length(plan_id) = 64 AND plan_id NOT GLOB '*[^0-9a-f]*'),
    -- The scope's epoch when the plan was last sent for the first time in it.
    scope_epoch INTEGER NOT NULL CHECK (scope_epoch >= 1),
    -- Whom and which project the session works for. The answer for one plan
    -- must not change while the scope's epoch stays, so both are kept here.
    agent_id TEXT,
    project_id TEXT,
    role_contract TEXT,
    role_package TEXT,
    role_package_version TEXT,
    read_only INTEGER NOT NULL CHECK (read_only IN (0, 1)),
    step_transforms_json TEXT NOT NULL CHECK (json_type(step_transforms_json) = 'array'),
    recorded_at_ms INTEGER NOT NULL,
    -- When the runner last took the plan. NULL for a Fonso's plan: its runner
    -- can apply an accepted plan much later, which the plan journal records.
    applied_at_ms INTEGER,
    replaced_at_ms INTEGER,
    ended_at_ms INTEGER,
    PRIMARY KEY (scope_ref, plan_id)
) WITHOUT ROWID;

-- One plan of a session is the newest.
CREATE UNIQUE INDEX session_description_newest ON session_description(scope_ref)
    WHERE replaced_at_ms IS NULL;
CREATE INDEX session_description_replaced ON session_description(replaced_at_ms)
    WHERE replaced_at_ms IS NOT NULL;
CREATE INDEX session_description_ended ON session_description(ended_at_ms)
    WHERE ended_at_ms IS NOT NULL;

-- Many writers end, revive and rename a scope, so the records follow the row.
CREATE TRIGGER session_description_scope_removed
AFTER UPDATE OF removed_at ON session_scope
WHEN OLD.removed_at IS NOT NEW.removed_at
BEGIN
    UPDATE session_description SET ended_at_ms = NEW.removed_at WHERE scope_ref = NEW.scope_ref;
END;
CREATE TRIGGER session_description_scope_deleted
AFTER DELETE ON session_scope
BEGIN
    UPDATE session_description
       SET ended_at_ms = COALESCE(ended_at_ms, OLD.removed_at, OLD.updated_at)
     WHERE scope_ref = OLD.scope_ref;
END;
-- A Fonso that arrives from another computer keeps the ref it had there.
CREATE TRIGGER session_description_scope_renamed
AFTER UPDATE OF scope_ref ON session_scope
WHEN OLD.scope_ref <> NEW.scope_ref
BEGIN
    DELETE FROM session_description WHERE scope_ref = NEW.scope_ref;
    UPDATE session_description SET scope_ref = NEW.scope_ref WHERE scope_ref = OLD.scope_ref;
END;
CREATE TRIGGER session_description_quick_scope_released
AFTER UPDATE OF scope_live ON quick_sessions
WHEN OLD.scope_live = 1 AND NEW.scope_live = 0
BEGIN
    UPDATE session_description SET ended_at_ms = unixepoch() * 1000 WHERE scope_ref = NEW.scope;
END;
CREATE TRIGGER session_description_quick_scope_abandoned
AFTER DELETE ON quick_sessions
WHEN OLD.scope_live = 1
BEGIN
    UPDATE session_description SET ended_at_ms = unixepoch() * 1000 WHERE scope_ref = OLD.scope;
END;
