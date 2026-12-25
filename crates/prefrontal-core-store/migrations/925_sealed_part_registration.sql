-- Agents and Projects moves and archives a Fonso from its own list of the
-- Fonso's data. A sealed part with older messages of a chat is on that list
-- only because core put it there. One row for each Fonso whose list core has
-- sent, or tried to send.
CREATE TABLE sealed_part_registration (
    agent_id TEXT PRIMARY KEY,
    -- The parts of the last list that was confirmed, as [{store, locator}].
    -- NULL while it isn't known which list Agents and Projects has.
    acknowledged_json TEXT,
    -- A list that was refused in a way that repeating can't change. The same
    -- list isn't sent again.
    refused_json TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at_ms INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
) WITHOUT ROWID;
