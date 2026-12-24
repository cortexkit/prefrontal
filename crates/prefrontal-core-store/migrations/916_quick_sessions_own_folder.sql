CREATE TABLE quick_sessions_new (
    id TEXT PRIMARY KEY NOT NULL REFERENCES quick_session_names(id),
    session TEXT NOT NULL UNIQUE REFERENCES quick_session_names(session),
    project_id TEXT,
    folder TEXT NOT NULL,
    persona TEXT NOT NULL,
    persona_version TEXT NOT NULL,
    persona_incarnation TEXT NOT NULL,
    persona_revision_json TEXT NOT NULL,
    persona_templates_json TEXT NOT NULL,
    title TEXT,
    model_provider TEXT NOT NULL,
    model_id TEXT NOT NULL,
    model_variant TEXT,
    model_service_tier TEXT,
    runner TEXT NOT NULL,
    harness TEXT NOT NULL,
    scope TEXT NOT NULL UNIQUE,
    created_at_ms INTEGER NOT NULL,
    open_request_key TEXT NOT NULL UNIQUE,
    opened INTEGER NOT NULL DEFAULT 0,
    scope_live INTEGER NOT NULL DEFAULT 1,
    first_send_json TEXT,
    context_provider TEXT,
    delete_request_key TEXT UNIQUE,
    delete_step INTEGER NOT NULL DEFAULT 0,
    own_folder INTEGER NOT NULL DEFAULT 0 CHECK (own_folder IN (0,1))
);

INSERT INTO quick_sessions_new (
    rowid, id, session, project_id, folder, persona, persona_version, persona_incarnation,
    persona_revision_json, persona_templates_json, title, model_provider, model_id, model_variant,
    model_service_tier, runner, harness, scope, created_at_ms, open_request_key, opened, scope_live,
    first_send_json, context_provider, delete_request_key, delete_step
)
SELECT rowid, id, session, project_id, folder, persona, persona_version, persona_incarnation,
    persona_revision_json, persona_templates_json, title, model_provider, model_id, model_variant,
    model_service_tier, runner, harness, scope, created_at_ms, open_request_key, opened, scope_live,
    first_send_json, context_provider, delete_request_key, delete_step
FROM quick_sessions;

DROP TABLE quick_sessions;
ALTER TABLE quick_sessions_new RENAME TO quick_sessions;

CREATE INDEX quick_sessions_created ON quick_sessions(created_at_ms DESC, id DESC) WHERE opened = 1 AND delete_step = 0;
CREATE INDEX quick_sessions_project_created ON quick_sessions(project_id, created_at_ms DESC, id DESC) WHERE opened = 1 AND delete_step = 0;

CREATE TRIGGER quick_session_scope_added AFTER INSERT ON quick_sessions BEGIN
    UPDATE scope_input_revision SET revision=revision+1 WHERE singleton=1;
END;
CREATE TRIGGER quick_session_scope_released AFTER UPDATE OF scope_live ON quick_sessions
WHEN OLD.scope_live<>NEW.scope_live BEGIN
    UPDATE scope_input_revision SET revision=revision+1 WHERE singleton=1;
END;
CREATE TRIGGER quick_session_scope_abandoned AFTER DELETE ON quick_sessions
WHEN OLD.scope_live=1 BEGIN
    UPDATE scope_input_revision SET revision=revision+1 WHERE singleton=1;
END;
