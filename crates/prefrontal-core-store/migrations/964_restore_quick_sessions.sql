CREATE TABLE restore_quick_sessions (
    restore_run TEXT NOT NULL,
    session TEXT NOT NULL PRIMARY KEY,
    runner TEXT NOT NULL,
    harness TEXT NOT NULL,
    kept INTEGER NOT NULL CHECK (kept IN (0, 1))
);
