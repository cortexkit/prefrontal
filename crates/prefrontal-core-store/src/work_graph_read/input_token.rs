//! A cheap token for "would `work.graph` read anything different now?".
//!
//! The work graph watch wakes on commits to any of its input tables, and most
//! of them (task progress and heartbeats, effect intents, attempts, asks) are
//! shared by the whole fleet. Rebuilding the graph for each of those commits
//! repeats every per-node read while nothing in this graph changed. This token
//! reads, in one snapshot, the graph's own rows plus, for all of its tasks and
//! all of its attempt sessions, the columns of those shared tables that the
//! build reads. When the token is unchanged, a rebuild would read the same
//! values; when it changed, the rebuild starts from the rows read here.

use std::collections::HashMap;

use rusqlite::types::Value as SqlValue;
use rusqlite::Connection;

use super::{read_consult_rows, read_root, snapshot, GraphRoot, GraphRows};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Shared tables whose commits the token covers row by row. A commit to any
/// other input table of the watch is not covered and always rebuilds.
/// `manager_task_mason_report_retry` feeds only run-document keys the graph
/// does not show, so no token value depends on it.
pub const ROW_SCOPED_INPUTS: &[&str] = &[
    "manager_task",
    "manager_task_pause",
    "manager_task_pause_event",
    "manager_task_run_heartbeat",
    "manager_task_mason_report_retry",
    "awaited_work",
    "effect_intent",
    "ask_requests",
    "llm_attempt",
    "agent_sidekick_task_session",
    "observe_runs",
];

/// Everything the graph's per-node state reads for each execution's task, one
/// row per id in the JSON array `?1`; an id without a task has no row. The array
/// `?2` names the progress entries for spending waits. After the
/// id come placement and lifecycle columns, the progress entries the
/// waiting and paused states read, the run document's revision (it changes with every write to the
/// run), the heartbeat's active run and observation keys, the pause row and
/// pause history, the work-wait reason (`task_work_wait`) and effect intents
/// in `sent_pending` or `outcome_unknown`. The effects are ordered by ID so
/// the token stays the same when the post-start index appears. The last column
/// is 1 while an owner pause is open: its paused total then grows with the
/// clock, which no token can follow.
const TASK_SQL: &str = "SELECT t.background_task_id, t.session_id, t.parent_session_id, t.substrate, t.model_json,
    t.task_state, t.status_snapshot, t.finalized_at, t.started_at, t.time_created,
    CASE WHEN json_valid(t.progress_json) THEN t.progress_json -> '$.slot_prompt' END,
    CASE WHEN json_valid(t.progress_json) THEN t.progress_json -> '$.masonAccountLaunchWait' END,
    CASE WHEN json_valid(t.progress_json) THEN t.progress_json -> '$.spend_limit_pause' END,
    CASE WHEN json_valid(t.progress_json) THEN (
        SELECT json_group_array(t.progress_json -> value) FROM json_each(?2)
    ) END,
    t.substrate_run_archive_sha256, s.revision, h.active_run_id, h.active_at,
    h.run_observation_json IS NULL,
    CASE WHEN json_valid(h.run_observation_json) THEN h.run_observation_json -> '$.active_run_id' END,
    CASE WHEN json_valid(h.run_observation_json) THEN h.run_observation_json -> '$.latest_run_id' END,
    CASE WHEN json_valid(h.run_observation_json) THEN h.run_observation_json -> '$.ended_run' END,
    (SELECT json_array(p.paused_at, p.resumed_at, p.reason) FROM manager_task_pause p
        WHERE p.background_task_id=t.background_task_id),
    (SELECT json_array(count(*), max(e.seq), sum(e.created_at)) FROM manager_task_pause_event e
        WHERE e.background_task_id=t.background_task_id),
    CASE WHEN EXISTS(SELECT 1 FROM ask_requests a
            WHERE a.task_id=t.background_task_id AND a.recipient_kind='parent_session'
            AND a.parent_session_id=t.parent_session_id AND a.answered_at IS NULL
            AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL) THEN 'answer'
        WHEN EXISTS(SELECT 1 FROM awaited_work w WHERE w.module_id='prefrontal'
            AND w.owner_kind='worker' AND w.owner_id=t.background_task_id AND w.state='open')
            THEN 'research' END,
    (SELECT json_group_array(json_array(i.effect_id, i.status, i.created_at, i.error_json) ORDER BY i.effect_id)
        FROM effect_intent i WHERE i.status IN ('sent_pending','outcome_unknown')
        AND i.task_id=t.background_task_id),
    t.finalized_at IS NULL AND EXISTS(SELECT 1 FROM manager_task_pause_event e
        WHERE e.background_task_id=t.background_task_id AND e.kind='paused'
        AND NOT EXISTS(SELECT 1 FROM manager_task_pause_event later
            WHERE later.background_task_id=e.background_task_id AND later.seq>e.seq))
FROM json_each(?1) AS wanted CROSS JOIN manager_task t ON t.background_task_id=wanted.value
LEFT JOIN manager_task_run_structure s USING(background_task_id)
LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)";

/// Where each attempt session gets its worker placement
/// (`task_placement_for_session`, then `transient_worker_placement`), after the
/// session itself. `?1` is the JSON array of the sessions.
const SESSION_SQL: &str = "SELECT wanted.value,
    (SELECT json_array(model_json, substrate) FROM manager_task WHERE session_id=wanted.value),
    (SELECT json_array(model_json, substrate) FROM manager_task WHERE background_task_id=wanted.value),
    (SELECT json_extract(registry_context_json,'$.workerPlacement') FROM llm_attempt
        WHERE session_id=wanted.value ORDER BY created_at DESC LIMIT 1),
    (SELECT json_extract(resume_json,'$.route') FROM agent_sidekick_task_session
        WHERE session_id=wanted.value LIMIT 1),
    (SELECT json_extract(detail_json,'$.workerPlacement') FROM observe_runs
        WHERE kind='oneshot' AND run_key=wanted.value)
FROM json_each(?1) AS wanted";

/// What the graph shows, and what tells a later look whether it would still
/// show the same.
#[derive(Debug, Clone, Default)]
pub struct GraphInput {
    /// `None` while any of the graph's tasks has an open owner pause, whose
    /// paused total follows the clock and so needs a fresh build every time.
    pub token: Option<[u8; 32]>,
    /// The graph's own rows, read in the token's snapshot, so that a build can
    /// start from them. `None` when no consult or campaign has the id.
    pub rows: Option<(GraphRoot, GraphRows)>,
}

/// The row of each key in `keys` (`?1`), by the key in its first column and without it.
/// A statement with a `?2` gets the names of the progress entries for spending waits.
fn rows_by_key(
    conn: &Connection,
    sql: &str,
    keys: &[&str],
) -> rusqlite::Result<HashMap<String, Vec<SqlValue>>> {
    let spending_waits: Vec<_> = prefrontal_core::spending_wait::SpendingWait::all()
        .map(|wait| wait.progress_key())
        .collect();
    let params = [
        serde_json::to_string(keys).expect("ids serialize"),
        serde_json::to_string(&spending_waits).expect("progress keys serialize"),
    ];
    let mut statement = conn.prepare_cached(sql)?;
    let columns = statement.column_count();
    let params = rusqlite::params_from_iter(&params[..statement.parameter_count()]);
    let rows = statement.query_map(params, |row| {
        let values = (1..columns)
            .map(|index| row.get(index))
            .collect::<rusqlite::Result<_>>()?;
        Ok((row.get(0)?, values))
    })?;
    rows.collect()
}

fn read_input(conn: &Connection, id: &str) -> rusqlite::Result<GraphInput> {
    let mut hasher = blake3::Hasher::new();
    let Some(root) = read_root(conn, id)? else {
        return Ok(GraphInput {
            token: Some(*hasher.update(b"missing").finalize().as_bytes()),
            rows: None,
        });
    };
    let rows = read_consult_rows(conn, id)?;
    hasher.update(format!("{root:?}{rows:?}").as_bytes());
    let mut tasks: Vec<&str> = rows
        .executions
        .iter()
        .map(|execution| execution.background_task_id.as_str())
        .collect();
    tasks.sort_unstable();
    tasks.dedup();
    let mut values = rows_by_key(conn, TASK_SQL, &tasks)?;
    let mut clock_dependent = false;
    for task in tasks {
        let mut values = values.remove(task).unwrap_or_default();
        clock_dependent |= values.pop() == Some(SqlValue::Integer(1));
        hasher.update(format!("{task:?}{values:?}").as_bytes());
    }
    let token = if clock_dependent {
        None
    } else {
        let mut sessions: Vec<&str> = rows
            .attempts
            .iter()
            .map(|attempt| crate::attribution::unwrap_broca_session(&attempt.session_id))
            .collect();
        sessions.sort_unstable();
        sessions.dedup();
        let mut values = rows_by_key(conn, SESSION_SQL, &sessions)?;
        for session in sessions {
            let values = values.remove(session).unwrap_or_default();
            hasher.update(format!("{session:?}{values:?}").as_bytes());
        }
        Some(*hasher.finalize().as_bytes())
    };
    Ok(GraphInput {
        token,
        rows: Some((root, GraphRows::Consult(rows))),
    })
}

impl AlfonsoCoreStore {
    /// The graph's token and rows, from one snapshot.
    pub fn work_graph_input(&self, id: &str) -> Result<GraphInput, CoreStoreError> {
        self.with_read(|conn| snapshot(conn, |conn| read_input(conn, id)))
    }
}

#[cfg(test)]
#[path = "input_token_tests.rs"]
mod tests;
