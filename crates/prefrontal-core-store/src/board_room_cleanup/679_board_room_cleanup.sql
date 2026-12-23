CREATE TABLE IF NOT EXISTS board_room_cleanup (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    phase TEXT NOT NULL CHECK (phase IN ('deleting', 'held', 'complete'))
) STRICT;
