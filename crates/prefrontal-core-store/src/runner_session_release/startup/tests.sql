-- Insert terminal owners directly; status transitions would seed the ledger before startup.
INSERT INTO manager_task(background_task_id, session_id, task_state, status_snapshot, time_created,
                         time_updated, parent_directory, terminal_reason, substrate,
                         worktree_json, model_json, substrate_run_json)
VALUES
    ('worker-default', 'worker-default', 'completed', '{}', 1, 2, '/parent', NULL,
        'broca', NULL, '{"runner":{"module":"broca","harness":"ignored"}}', NULL),
    ('worker-explicit', 'worker-explicit', 'cancelled', '{}', 1, 2, '/parent', 'cancelled',
        'broca', '{"path":"/worktree"}', '{"runner":{"module":"external","harness":"driver"}}',
        '{"scope_send_refusal":{"code":"another_refusal"}}'),
    ('worker-invalid-json', 'worker-invalid-json', 'error', '{}', 1, 2, '/parent', NULL,
        'thalamus-opencode', 'bad', 'bad', 'bad'),
    ('worker-empty', 'worker-empty', 'interrupt', '{}', 1, 2, NULL, NULL,
        'broca', '{"path":""}', '{"runner":{"module":""}}', '{"wal_newer_writer":null}'),
    ('worker-runner-fallback', 'worker-runner-fallback', 'completed', '{}', 1, 2, '/parent', NULL,
        'broca', NULL, '{"runner":{"module":"external"}}', NULL),
    ('worker-deleted', 'worker-deleted', 'completed', '{}', 1, 2, '/parent', 'session_deleted',
        NULL, NULL, NULL, NULL),
    ('worker-owner-mismatch', 'worker-owner-mismatch', 'completed', '{}', 1, 2, '/parent', 'scope_owner_mismatch',
        NULL, NULL, NULL, NULL),
    ('worker-newer-wal', 'worker-newer-wal', 'completed', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, '{"wal_newer_writer":false}'),
    ('worker-refused', 'worker-refused', 'completed', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, '{"scope_send_refusal":{"code":"scope_owner_mismatch"}}'),
    ('worker-head', 'worker-head', 'completed', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, NULL),
    ('worker-ended-run', 'worker-ended-run', 'completed', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, NULL),
    ('worker-idle-run', 'worker-idle-run', 'completed', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, NULL),
    ('worker-no-run', 'worker-no-run', 'completed', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, NULL),
    ('worker-live', 'worker-live', 'running', '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, NULL),
    ('lane-worker', 'lane-worker', NULL, '{}', 1, 2, '/parent', NULL,
        NULL, NULL, NULL, NULL);

INSERT INTO agent_sidekick_work(request_id, title, status, started_at_ms, module_id, caller_session)
VALUES ('answered', 'answered', 'answered', 1, 'caller', 'head'),
       ('failed', 'failed', 'failed', 1, 'caller', 'head'),
       ('lost', 'lost', 'lost', 1, 'caller', 'head'),
       ('cancelled', 'cancelled', 'cancelled', 1, 'caller', 'head'),
       ('timed_out', 'timed_out', 'timed_out', 1, 'caller', 'head'),
       ('live', 'live', 'running', 1, 'caller', 'head');

INSERT INTO agent_sidekick_task_session(request_id, session_id, task_position, model_json, resume_json)
VALUES ('answered', 'lane-default', 1, '{}', '{"root":"/sink","route":{"runner":{"harness":"ignored"}}}'),
       ('failed', 'lane-failed', 1, '{}', '{"root":"/sink","route":{"runner":{"module":"external"}}}'),
       ('failed', 'lane-default', 2, '{}', '{"root":"/second-owner"}'),
       ('lost', 'lane-lost', 1, '{}', '{"root":"/sink","route":{"runner":{"module":"external","harness":"driver"}}}'),
       ('cancelled', 'lane-finished-release', 1, '{}', 'bad'),
       ('timed_out', 'lane-timed-out', 1, '{}', '{"root":"/sink"}'),
       ('live', 'lane-live', 1, '{}', '{"root":"/sink"}'),
       ('live', 'lane-reused', 2, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-reused', 2, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-worker', 3, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-head', 4, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-pending', 5, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-empty-release-root', 6, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-empty', 7, '{}', '{"root":""}'),
       ('answered', 'lane-no-root', 8, '{}', 'bad'),
       ('answered', 'lane-ended-run', 9, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-idle-run', 10, '{}', '{"root":"/sink"}'),
       ('answered', 'lane-no-run', 11, '{}', '{"root":"/sink"}');

INSERT INTO runner_session_release(project_root, session_id, reason, requested_at_ms, next_attempt_at_ms,
                                   runner, harness, finished_at_ms)
VALUES ('/release-root', 'lane-finished-release', 'request_finished', 1, 1, 'external', 'release-driver', 2),
       ('/other-release-root', 'lane-finished-release', 'request_finished', 1, 1, 'broca', 'ignored', 2),
       ('', 'lane-empty-release-root', 'request_finished', 1, 1, 'broca', 'broca', 2),
       ('/release-root', 'lane-pending', 'request_finished', 1, 1, 'broca', 'broca', NULL);

INSERT INTO runner_head_binding(agent_id, runner_module, harness, native_session, project_root,
                                model_json, plan_json, plan_identity, created_at_ms, updated_at_ms)
VALUES ('', 'broca', 'broca', 'worker-head', '/root', '{}', '{}', 'plan', 1, 1),
       ('head-agent', 'broca', 'broca', 'lane-head', '/root', '{}', '{}', 'plan', 1, 1);

INSERT INTO owned_execution_runner(session_id, run_id, state, ended_at_ms, moved_at_ms, movement)
SELECT session_id, 'run-' || session_id,
       CASE WHEN session_id LIKE '%idle-run' THEN 'idle'
            WHEN session_id IN ('worker-explicit', 'lane-failed') THEN 'paused'
            WHEN session_id IN ('worker-empty', 'lane-lost') THEN 'waiting'
            ELSE 'active' END,
       CASE WHEN session_id LIKE '%ended-run' THEN 3 END, 1, 'created'
FROM (
    SELECT session_id FROM manager_task UNION
    SELECT session_id FROM agent_sidekick_task_session UNION
    SELECT 'runner-with-no-owner'
)
WHERE session_id NOT LIKE '%no-run';

WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<256)
INSERT INTO owned_execution_runner(session_id, run_id, state, ended_at_ms, moved_at_ms, movement)
SELECT 'history-' || i, 'old-run-' || i, 'completed', 3, 3, 'ended' FROM n;
