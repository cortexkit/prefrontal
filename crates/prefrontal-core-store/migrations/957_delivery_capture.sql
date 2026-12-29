-- A follow-up keeps its payload slot but must prove the new run was captured.
CREATE TABLE delivery_capture (
    background_task_id TEXT PRIMARY KEY,
    work_item_id TEXT NOT NULL,
    execution_generation INTEGER NOT NULL,
    run_start INTEGER NOT NULL,
    declaration_ordinal INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','captured','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    failure TEXT,
    captured_at INTEGER,
    UNIQUE(work_item_id, execution_generation)
);
CREATE INDEX delivery_capture_pending ON delivery_capture(background_task_id) WHERE state='pending';
