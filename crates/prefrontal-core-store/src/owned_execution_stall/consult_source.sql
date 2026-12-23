-- A phase outside consult_candidates.sql's watched list counts as terminal here,
-- so an open stall clears quietly when a consult moves into a waiting phase.
SELECT o.agent_id,MAX(c.created_at,COALESCE((SELECT MAX(p.resumed_at)
    FROM consult_pause p WHERE p.consult_id=c.consult_id),0)),
  c.phase NOT IN ('classify','gather','plan','acquire','provision','fanout','execute',
    'bank','discuss','teardown','report','synthesize',
    'spec_rounds_pending','merge','mint_pending','mint','close')
    OR EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=c.consult_id AND p.resumed_at IS NULL),
  NULL,NULL
FROM consult c JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
WHERE c.consult_id=?1
