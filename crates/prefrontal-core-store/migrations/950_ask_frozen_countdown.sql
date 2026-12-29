CREATE TABLE ask_frozen_countdown (
    request_id TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL REFERENCES agent_move_freeze(cut_id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    original_deadline INTEGER NOT NULL,
    adjusted_deadline INTEGER NOT NULL
);
CREATE INDEX ask_frozen_countdown_by_cut ON ask_frozen_countdown(cut_id);
