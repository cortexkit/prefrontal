INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement)
VALUES(?1,?2,?3,?4)
ON CONFLICT(kind,execution_id) DO UPDATE SET
  moved_at_ms=excluded.moved_at_ms,movement=excluded.movement
WHERE excluded.moved_at_ms>moved_at_ms
  AND (?5=0 OR excluded.moved_at_ms-moved_at_ms>=60000)
