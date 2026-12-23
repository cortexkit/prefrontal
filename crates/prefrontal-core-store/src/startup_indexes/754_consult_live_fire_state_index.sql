-- The campaign lease pass reads `fire_state` of every live spec consult on each
-- pass. The consult row stores it after `prompt_json`, so reading it from the
-- row walks the prompt's overflow pages every time. This index holds the
-- columns that read takes, for live consults only, so the read never visits
-- the row. Finished consults are left out. The index is built after startup.
CREATE INDEX IF NOT EXISTS consult_live_fire_state
  ON consult(consult_kind, phase, fire_state, consult_id)
  WHERE phase NOT IN ('done','failed','superseded');
