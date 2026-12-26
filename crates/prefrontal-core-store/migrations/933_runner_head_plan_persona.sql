CREATE TABLE runner_head_plan_persona (
    agent_id TEXT NOT NULL REFERENCES runner_head_binding(agent_id) ON DELETE CASCADE,
    generation INTEGER NOT NULL,
    source_revision_hash TEXT NOT NULL REFERENCES persona_source_revision(source_revision_hash),
    recorded_at_ms INTEGER NOT NULL,
    private_digest TEXT,
    PRIMARY KEY (agent_id, generation)
) WITHOUT ROWID;

CREATE INDEX runner_head_plan_persona_source ON runner_head_plan_persona(source_revision_hash);
