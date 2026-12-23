CREATE INDEX IF NOT EXISTS runner_head_journal_pending ON runner_head_journal (
    agent_id, generation, archived_outcome, archived_requested_at_ms,
    archived_deferred_at_ms, archived_immediate
) WHERE archived = 1;
DROP INDEX IF EXISTS runner_head_journal_history;
