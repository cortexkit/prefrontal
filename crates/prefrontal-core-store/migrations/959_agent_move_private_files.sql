CREATE TABLE agent_move_private_files (
    cut_id TEXT PRIMARY KEY NOT NULL,
    agent_id TEXT NOT NULL,
    journal_json TEXT NOT NULL
);
