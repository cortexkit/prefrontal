CREATE TABLE inbox_move_hold_claim_new (
    agent_id TEXT NOT NULL,
    claim TEXT NOT NULL CHECK (claim IN ('person', 'restart', 'move', 'replaced')),
    until_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    set_at_ms INTEGER,
    CHECK (claim != 'restart' OR until_ms IS NOT NULL),
    CHECK (claim != 'replaced' OR until_ms IS NULL),
    PRIMARY KEY (agent_id, claim)
);
INSERT INTO inbox_move_hold_claim_new(agent_id,claim,until_ms,created_at_ms,set_at_ms)
    SELECT agent_id,claim,until_ms,created_at_ms,set_at_ms FROM inbox_move_hold_claim;
DROP TABLE inbox_move_hold_claim;
ALTER TABLE inbox_move_hold_claim_new RENAME TO inbox_move_hold_claim;
CREATE INDEX inbox_move_hold_claim_expiry ON inbox_move_hold_claim(until_ms);
CREATE INDEX inbox_move_hold_person ON inbox_move_hold_claim(agent_id) WHERE claim='person';
CREATE TRIGGER move_fence_inbox_move_hold_claim_INSERT BEFORE INSERT ON inbox_move_hold_claim
    WHEN NEW.claim='person' AND EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=NEW.agent_id)
    BEGIN SELECT RAISE(ABORT, 'agent_move_frozen'); END;
CREATE TRIGGER move_fence_inbox_move_hold_claim_UPDATE BEFORE UPDATE ON inbox_move_hold_claim
    WHEN (OLD.claim='person' AND EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=OLD.agent_id))
      OR (NEW.claim='person' AND EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=NEW.agent_id))
    BEGIN SELECT RAISE(ABORT, 'agent_move_frozen'); END;
CREATE TRIGGER move_fence_inbox_move_hold_claim_DELETE BEFORE DELETE ON inbox_move_hold_claim
    WHEN OLD.claim='person' AND EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=OLD.agent_id)
    BEGIN SELECT RAISE(ABORT, 'agent_move_frozen'); END;

CREATE TABLE replaced_computer_work (
    replacement_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    work_id TEXT NOT NULL,
    sub_id TEXT NOT NULL DEFAULT '',
    agent_id TEXT,
    display_id TEXT NOT NULL,
    title TEXT NOT NULL,
    outcome TEXT,
    PRIMARY KEY (replacement_id,kind,work_id,sub_id)
);

CREATE TABLE replaced_computer_noticed (
    replacement_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    PRIMARY KEY (replacement_id,agent_id)
);

-- Identity updates and incoming moves can add Fonsos as well as local hires.
-- Put their inboxes on hold in the same write that makes their residence local.
CREATE VIEW replaced_computer_local_fonso AS
    SELECT a.agent_id, max(a.updated_at_ms, c.updated_at) AS held_at_ms
    FROM agent a JOIN machine_binding m ON m.machine_id=a.residence_machine_id
    JOIN module_config c ON c.key='replaced_computer'
    WHERE m.binding_kind='local' AND a.terminal_reason IS NULL
      AND a.role IN ('head','hiree','workspace_head')
      AND json_extract(c.value_json,'$.state')='replaced';

CREATE TRIGGER replaced_computer_new_residence AFTER INSERT ON agent_residence
WHEN EXISTS(SELECT 1 FROM replaced_computer_local_fonso WHERE agent_id=NEW.agent_id)
BEGIN
    INSERT INTO inbox_move_hold_claim(agent_id,claim,created_at_ms,set_at_ms)
        SELECT agent_id,'replaced',held_at_ms,held_at_ms
        FROM replaced_computer_local_fonso WHERE agent_id=NEW.agent_id
        ON CONFLICT(agent_id,claim) DO NOTHING;
    INSERT INTO inbox_dnd_layer(layer,agent_id,created_at_ms,updated_at_ms)
        SELECT 'move_hold',agent_id,held_at_ms,held_at_ms
        FROM replaced_computer_local_fonso WHERE agent_id=NEW.agent_id
        ON CONFLICT(layer,agent_id) DO UPDATE SET until_ms=NULL,updated_at_ms=excluded.updated_at_ms;
END;

CREATE TRIGGER replaced_computer_rebound_residence AFTER UPDATE OF residence_machine_id ON agent_residence
WHEN OLD.residence_machine_id IS NOT NEW.residence_machine_id
 AND EXISTS(SELECT 1 FROM replaced_computer_local_fonso WHERE agent_id=NEW.agent_id)
BEGIN
    INSERT INTO inbox_move_hold_claim(agent_id,claim,created_at_ms,set_at_ms)
        SELECT agent_id,'replaced',held_at_ms,held_at_ms
        FROM replaced_computer_local_fonso WHERE agent_id=NEW.agent_id
        ON CONFLICT(agent_id,claim) DO NOTHING;
    INSERT INTO inbox_dnd_layer(layer,agent_id,created_at_ms,updated_at_ms)
        SELECT 'move_hold',agent_id,held_at_ms,held_at_ms
        FROM replaced_computer_local_fonso WHERE agent_id=NEW.agent_id
        ON CONFLICT(layer,agent_id) DO UPDATE SET until_ms=NULL,updated_at_ms=excluded.updated_at_ms;
END;
