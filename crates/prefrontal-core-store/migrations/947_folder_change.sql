CREATE TABLE folder_change (
    id INTEGER PRIMARY KEY,
    project_id TEXT NOT NULL,
    from_root TEXT NOT NULL,
    to_root TEXT,
    request_key TEXT NOT NULL UNIQUE,
    held_at_ms INTEGER NOT NULL,
    held_until_ms INTEGER NOT NULL,
    confirmed_at_ms INTEGER,
    refusal_json TEXT CHECK (refusal_json IS NULL OR json_valid(refusal_json)),
    release_reason TEXT,
    binding_json TEXT CHECK (binding_json IS NULL OR json_valid(binding_json)),
    publication_done INTEGER NOT NULL DEFAULT 0 CHECK (publication_done IN (0,1)),
    ended_at_ms INTEGER,
    outcome TEXT CHECK (outcome IN ('followed', 'released')),
    releasing INTEGER NOT NULL DEFAULT 0 CHECK (releasing IN (0,1)),
    chat_count INTEGER NOT NULL DEFAULT 0,
    rewrite_cursor TEXT,
    rewrite_left INTEGER NOT NULL DEFAULT 0,
    CHECK ((ended_at_ms IS NULL) = (outcome IS NULL))
);

CREATE UNIQUE INDEX folder_change_open ON folder_change(project_id, from_root)
    WHERE ended_at_ms IS NULL;
CREATE INDEX folder_change_rewriting ON folder_change(project_id, id)
    WHERE rewrite_cursor IS NOT NULL OR (to_root IS NOT NULL AND ended_at_ms IS NULL);
CREATE INDEX folder_change_checkout_protection ON folder_change(from_root,project_id)
    WHERE ended_at_ms IS NULL OR rewrite_cursor IS NOT NULL;
CREATE INDEX folder_change_pending ON folder_change(id)
    WHERE ended_at_ms IS NULL OR rewrite_cursor IS NOT NULL OR publication_done=0;
CREATE INDEX folder_change_hire_pending ON hire_requests(bound_folder) WHERE state='pending';

-- A joined request must still find its original hold after that hold ends.
CREATE TABLE folder_change_request (
    request_key TEXT PRIMARY KEY,
    change_id INTEGER NOT NULL REFERENCES folder_change(id)
);

-- A relocation uses restore_head_folder keys and quick_sessions.restore_folder
-- to stop chats. Membership keeps the restore driver from rebinding those chats.
CREATE TABLE folder_change_chat (
    kind TEXT NOT NULL CHECK (kind IN ('head', 'quick')),
    chat_id TEXT NOT NULL,
    change_id INTEGER NOT NULL REFERENCES folder_change(id),
    old_path TEXT NOT NULL,
    scope_epoch INTEGER,
    PRIMARY KEY (kind, chat_id)
);
CREATE INDEX folder_change_chat_change ON folder_change_chat(change_id, kind, chat_id);

CREATE TABLE folder_change_rewrite_skip (
    change_id INTEGER NOT NULL REFERENCES folder_change(id),
    source TEXT NOT NULL,
    row_key TEXT NOT NULL,
    PRIMARY KEY (change_id, source, row_key)
);

-- When A is inside B a rewritten path can still be inside A. Remember those
-- rows explicitly, since the next scoped index pass could otherwise move them twice.
CREATE TABLE folder_change_rewrite_seen (
    change_id INTEGER NOT NULL REFERENCES folder_change(id),
    source TEXT NOT NULL,
    row_key TEXT NOT NULL,
    PRIMARY KEY (change_id, source, row_key)
);

CREATE TABLE folder_change_checkout (
    change_id INTEGER NOT NULL REFERENCES folder_change(id),
    task_id TEXT NOT NULL,
    checkout_path TEXT NOT NULL,
    git_admin_id TEXT,
    from_common TEXT NOT NULL,
    to_common TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    retry_at_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (change_id, task_id)
) WITHOUT ROWID;
CREATE INDEX folder_change_checkout_due ON folder_change_checkout(retry_at_ms, change_id, task_id);
CREATE INDEX folder_change_checkout_task ON folder_change_checkout(task_id);

CREATE TABLE folder_change_plan_refresh (
    change_id INTEGER NOT NULL REFERENCES folder_change(id),
    agent_id TEXT NOT NULL,
    PRIMARY KEY (change_id, agent_id)
) WITHOUT ROWID;
