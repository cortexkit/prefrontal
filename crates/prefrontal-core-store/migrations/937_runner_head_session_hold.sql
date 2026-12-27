CREATE TABLE runner_head_session_hold (
    agent_id TEXT PRIMARY KEY REFERENCES runner_head_binding(agent_id) ON DELETE CASCADE,
    runner_module TEXT NOT NULL,
    harness TEXT NOT NULL,
    native_session TEXT NOT NULL,
    confirmed_on INTEGER CHECK (confirmed_on IN (0, 1)),
    confirmed_rev TEXT,
    sent_rev TEXT,
    CHECK ((confirmed_on IS NULL) = (confirmed_rev IS NULL))
);

CREATE TRIGGER runner_head_session_hold_forget_replaced_chat
AFTER UPDATE OF runner_module, harness, native_session ON runner_head_binding
WHEN OLD.runner_module != NEW.runner_module OR OLD.harness != NEW.harness
     OR OLD.native_session != NEW.native_session
BEGIN
    DELETE FROM runner_head_session_hold WHERE agent_id=NEW.agent_id;
END;

CREATE TRIGGER runner_head_session_hold_forget_aborted_switch
AFTER UPDATE OF phase ON runner_head_harness_switch
WHEN NEW.phase='aborted' AND json_type(NEW.progress_json,'$._session_hold') IS NOT NULL
BEGIN
    UPDATE runner_head_harness_switch
    SET progress_json=nullif(json_remove(progress_json,'$._session_hold'),'{}')
    WHERE switch_id=NEW.switch_id;
END;
