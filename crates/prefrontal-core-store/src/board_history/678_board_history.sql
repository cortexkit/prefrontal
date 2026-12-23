CREATE TABLE IF NOT EXISTS board_history_plan (
    room_id TEXT NOT NULL REFERENCES board_cutover_room(room_id),
    block_id TEXT NOT NULL,
    last_planned_seq INTEGER NOT NULL,
    complete INTEGER NOT NULL CHECK (complete IN (0, 1)),
    PRIMARY KEY (room_id, block_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS board_history_occurrence (
    room_id TEXT NOT NULL REFERENCES board_cutover_room(room_id),
    block_id TEXT NOT NULL,
    legacy_key TEXT NOT NULL,
    start_ordinal INTEGER NOT NULL,
    start_seq INTEGER NOT NULL,
    last_seen_seq INTEGER NOT NULL,
    end_seq INTEGER,
    assigned_id TEXT NOT NULL,
    PRIMARY KEY (room_id, block_id, legacy_key, start_ordinal, start_seq),
    CHECK (last_seen_seq >= start_seq AND (end_seq IS NULL OR end_seq >= last_seen_seq))
) STRICT, WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS board_history_ledger (
    room_id TEXT NOT NULL REFERENCES board_cutover_room(room_id),
    seq INTEGER NOT NULL,
    entry_count INTEGER NOT NULL CHECK (entry_count > 0),
    PRIMARY KEY (room_id, seq)
) STRICT, WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS board_history_room (
    room_id TEXT PRIMARY KEY REFERENCES board_cutover_room(room_id),
    status TEXT NOT NULL CHECK (status IN ('verified', 'opaque')),
    opaque_seq INTEGER,
    CHECK ((status = 'opaque') = (opaque_seq IS NOT NULL))
) STRICT, WITHOUT ROWID;
