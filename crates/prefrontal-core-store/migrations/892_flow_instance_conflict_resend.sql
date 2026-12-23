-- Automations answers generation_conflict when it already holds this
-- instance's generation number with a different op or version. Agent
-- Coordination then resends the same intent once, one number higher. This
-- column records the generation of that single resend, so a second conflict at
-- the same number parks the row instead of resending again. NULL means no
-- resend has been made, which includes rows parked by builds that never
-- resent; recovery gives those their one resend.
ALTER TABLE flow_instance ADD COLUMN conflict_resend_generation INTEGER;
