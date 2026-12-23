-- A head that already switched harness kept its consults under the session it
-- left, so it is refused as the owner of campaigns it started. Point them at
-- the session it lives in now. Reading the current binding, not the switch's
-- own destination, lands a head that switched several times in one step.
UPDATE consult SET
    caller_session = moved.native_session,
    caller_harness = CASE WHEN COALESCE(consult.caller_harness, '') = ''
        THEN consult.caller_harness ELSE moved.harness END
FROM (
    SELECT DISTINCT c.consult_id, b.native_session, b.harness
    FROM runner_head_harness_switch s
    CROSS JOIN runner_head_binding b ON b.agent_id = s.agent_id
    CROSS JOIN consult c ON c.caller_session = json_extract(s.source_binding_json, '$.native_session')
    CROSS JOIN work_owner o ON o.kind = 'consult' AND o.id = c.consult_id AND o.agent_id = s.agent_id
    WHERE s.phase = 'committed' AND c.caller_session <> b.native_session
) AS moved
WHERE consult.consult_id = moved.consult_id;
