CREATE TABLE agent_ability_flow (
    agent_id TEXT NOT NULL,
    package TEXT NOT NULL,
    ability TEXT NOT NULL,
    PRIMARY KEY (agent_id, package, ability)
) WITHOUT ROWID;
