CREATE INDEX held_worker_ask_live_scope_idx ON held_worker_ask(scope_ref)
    WHERE state IN ('held', 'published');
