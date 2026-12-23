CREATE TABLE agent_move_source_scope (
    cut_id TEXT PRIMARY KEY NOT NULL REFERENCES agent_move_cut(cut_id),
    owner_module_id TEXT NOT NULL,
    scope_ref TEXT,
    retired_epoch INTEGER CHECK (retired_epoch >= 1),
    removal_confirmed INTEGER NOT NULL DEFAULT 0 CHECK (removal_confirmed IN (0, 1)),
    restoring INTEGER NOT NULL DEFAULT 0 CHECK (restoring IN (0, 1)),
    CHECK ((scope_ref IS NULL) = (retired_epoch IS NULL))
);

-- Export revokes route access, but already-admitted work can still finish and
-- forward its result to the destination, just as it could after release.
DROP TRIGGER awaited_work_head_end;
CREATE TRIGGER awaited_work_head_end
AFTER UPDATE OF removed_at ON session_scope
WHEN NEW.kind = 'head' AND OLD.removed_at IS NULL AND NEW.removed_at IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM agent_move_tombstone t JOIN agent a USING (agent_id)
      WHERE t.agent_id = NEW.agent_id AND a.terminal_reason IS NULL
  )
  AND NOT EXISTS (
      SELECT 1 FROM agent_move_freeze f JOIN agent_move_source_scope s USING (cut_id)
      WHERE f.agent_id = NEW.agent_id AND s.scope_ref = NEW.scope_ref AND s.restoring = 0
  )
BEGIN
    INSERT INTO awaited_work_owner_end VALUES ('head', NEW.scope_ref, NEW.removed_at);
END;
