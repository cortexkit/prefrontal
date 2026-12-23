-- Only phases where the consult itself drives model work can stall. A campaign
-- in dispatch waits on its slices, which are watched as their own tasks; a
-- consult awaiting children waits on child consults, watched the same way; and
-- approval and clarify wait on an answer from the owner. None of those move the
-- consult's own clock, so watching them would report every long wait as a stall.
SELECT consult_id FROM consult INDEXED BY ownership_live_consults
WHERE phase NOT IN ('done','failed','superseded')
  AND phase IN ('classify','gather','plan','acquire','provision','fanout','execute',
    'bank','discuss','teardown','report','synthesize',
    'spec_rounds_pending','merge','mint_pending','mint','close')
UNION
SELECT execution_id FROM owned_execution_stall WHERE kind='consult'
