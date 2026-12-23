-- A switch can now leave a chat's older messages where they were written and
-- move only the messages still in use. `history` says which kind a switch is,
-- and `sealed_json` keeps what the source runner answered when it froze: the
-- list of sealed parts, whether the rest fits the new model, and the newest
-- message. A committed switch's list is the only record of where a chat's older
-- messages are, so its row stays as long as the agent does.
--
-- SQLite can't change a CHECK in place, so the table is rebuilt to admit Pi as a
-- destination. Only a switch that leaves the older messages in place can go to
-- Pi: no runner translates a whole chat into it, so a copy there stays refused.
CREATE TABLE runner_head_harness_switch_next (
    switch_id TEXT PRIMARY KEY NOT NULL,
    agent_id TEXT NOT NULL,
    source_binding_json TEXT NOT NULL,
    source_epoch INTEGER NOT NULL,
    target_harness TEXT NOT NULL CHECK (target_harness IN ('opencode2', 'claude-code', 'broca', 'antigravity', 'pi')),
    target_model_json TEXT NOT NULL,
    held_at_ms INTEGER,
    source_received INTEGER NOT NULL DEFAULT 0,
    destination_binding_json TEXT,
    host_start_requested INTEGER NOT NULL DEFAULT 0,
    host_start_reply_json TEXT,
    scope_staged INTEGER NOT NULL DEFAULT 0,
    phase TEXT NOT NULL DEFAULT 'open' CHECK (phase IN ('open', 'committed', 'aborted')),
    origin TEXT NOT NULL DEFAULT 'operator' CHECK (origin IN ('operator', 'app')),
    state TEXT NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'stuck', 'done', 'aborted')),
    step TEXT,
    step_states_json TEXT,
    destination_name TEXT,
    attempted_calls_json TEXT NOT NULL DEFAULT '[]',
    call_replies_json TEXT NOT NULL DEFAULT '{}',
    first_send_reply_json TEXT,
    until_ms INTEGER,
    progress_json TEXT,
    cancellable INTEGER NOT NULL DEFAULT 0,
    point_of_no_return_at_ms INTEGER,
    retry_deadline_ms INTEGER,
    cancel_at_ms INTEGER,
    abort_code TEXT,
    abort_message TEXT,
    abort_step TEXT,
    recheck INTEGER NOT NULL DEFAULT 0,
    stopped_code TEXT,
    stopped_message TEXT,
    started_at_ms INTEGER,
    ended_at_ms INTEGER,
    done_notice_sent INTEGER NOT NULL DEFAULT 0,
    stuck_episode INTEGER NOT NULL DEFAULT 0,
    stuck_notice_sent_through INTEGER NOT NULL DEFAULT 0,
    abort_detail_json TEXT,
    destination_route_projection_json TEXT,
    history TEXT NOT NULL DEFAULT 'copy' CHECK (history IN ('copy', 'sealed')),
    sealed_json TEXT,
    CHECK ((phase = 'open' AND state IN ('running', 'stuck'))
        OR (phase = 'committed' AND state = 'done')
        OR (phase = 'aborted' AND state = 'aborted')),
    CHECK (target_harness <> 'pi' OR history = 'sealed')
);
-- Row ids carry over because "the agent's latest switch" is read by row id.
INSERT INTO runner_head_harness_switch_next(rowid,
    switch_id, agent_id, source_binding_json, source_epoch, target_harness, target_model_json,
    held_at_ms, source_received, destination_binding_json, host_start_requested,
    host_start_reply_json, scope_staged, phase, origin, state, step, step_states_json,
    destination_name, attempted_calls_json, call_replies_json, first_send_reply_json, until_ms,
    progress_json, cancellable, point_of_no_return_at_ms, retry_deadline_ms, cancel_at_ms,
    abort_code, abort_message, abort_step, recheck, stopped_code, stopped_message, started_at_ms,
    ended_at_ms, done_notice_sent, stuck_episode, stuck_notice_sent_through, abort_detail_json,
    destination_route_projection_json)
SELECT rowid,
    switch_id, agent_id, source_binding_json, source_epoch, target_harness, target_model_json,
    held_at_ms, source_received, destination_binding_json, host_start_requested,
    host_start_reply_json, scope_staged, phase, origin, state, step, step_states_json,
    destination_name, attempted_calls_json, call_replies_json, first_send_reply_json, until_ms,
    progress_json, cancellable, point_of_no_return_at_ms, retry_deadline_ms, cancel_at_ms,
    abort_code, abort_message, abort_step, recheck, stopped_code, stopped_message, started_at_ms,
    ended_at_ms, done_notice_sent, stuck_episode, stuck_notice_sent_through, abort_detail_json,
    destination_route_projection_json
FROM runner_head_harness_switch;
DROP TABLE runner_head_harness_switch;
ALTER TABLE runner_head_harness_switch_next RENAME TO runner_head_harness_switch;
CREATE UNIQUE INDEX runner_head_harness_switch_open
    ON runner_head_harness_switch(agent_id) WHERE phase='open';
-- The table's other index, runner_head_harness_switch_retired_release_idx, goes
-- with the old table. The start-up index build creates it again after each open,
-- as in a new store, and its readers wait for that.
