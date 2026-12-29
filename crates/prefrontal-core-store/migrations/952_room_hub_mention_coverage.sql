-- Older hub intake appended posts without their local mention facts. Keep the
-- already backfilled prefix; warm the rest in small batches after startup.
UPDATE room_person_mention_state AS s
SET complete = 0
WHERE s.complete = 1
  AND EXISTS (
      SELECT 1 FROM rooms r WHERE r.room_id = s.room_id
        AND (r.hub_mode != 'local' OR r.hub_kept_local = 1)
  );
