-- When this move-hold claim was last set. `created_at_ms` keeps the start of the
-- continuous hold for expiry-pause accounting and is not rewritten on a re-set,
-- so it cannot tell a Sleep that was set again from one that began earlier.
ALTER TABLE inbox_move_hold_claim ADD COLUMN set_at_ms INTEGER;

-- Rows of a Fonso frozen for a move refuse claim updates by trigger. They keep
-- NULL here and readers fall back to `created_at_ms`, which those rows carry.
UPDATE inbox_move_hold_claim SET set_at_ms=created_at_ms
 WHERE set_at_ms IS NULL
   AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=inbox_move_hold_claim.agent_id);
