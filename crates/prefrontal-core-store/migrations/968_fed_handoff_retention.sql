ALTER TABLE fed_handoff ADD COLUMN settled_at_ms INTEGER;
ALTER TABLE fed_handoff_received ADD COLUMN last_used_at_ms INTEGER;
