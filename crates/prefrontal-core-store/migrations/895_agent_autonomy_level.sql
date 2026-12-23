ALTER TABLE agent_configuration ADD COLUMN autonomy_level REAL
    CHECK (autonomy_level BETWEEN 0.0 AND 1.0);
ALTER TABLE agent_configuration ADD COLUMN autonomy_only INTEGER NOT NULL DEFAULT 0
    CHECK (autonomy_only IN (0, 1));

ALTER TABLE ask_requests ADD COLUMN filing_head_agent_id TEXT
    CHECK (filing_head_agent_id = '' OR length(trim(filing_head_agent_id)) > 0);
