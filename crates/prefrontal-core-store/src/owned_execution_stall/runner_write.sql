INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
VALUES(?1,?2,?3,?5,
  COALESCE(?4,?6),CASE WHEN ?4 IS NOT NULL THEN 'runner_step' ELSE 'created' END)
ON CONFLICT(session_id) DO UPDATE SET run_id=excluded.run_id,state=excluded.state,
  ended_at_ms=CASE WHEN excluded.ended_at_ms IS NOT NULL AND run_id=excluded.run_id
    THEN COALESCE(ended_at_ms,excluded.ended_at_ms) ELSE excluded.ended_at_ms END,
  moved_at_ms=max(moved_at_ms,COALESCE(?4,moved_at_ms)),
  movement=CASE WHEN ?4>moved_at_ms THEN 'runner_step' ELSE movement END
WHERE run_id!=excluded.run_id OR (
    movement!='run_cancelled' AND (state!=excluded.state OR ?4-moved_at_ms>=60000)
)
