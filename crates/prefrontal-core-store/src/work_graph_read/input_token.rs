//! A cheap token for "would `work.graph` read anything different now?".
//!
//! The work graph watch wakes on commits to any of its input tables, and most
//! of them (task progress and heartbeats, effect intents, attempts, asks) are
//! shared by the whole fleet. Rebuilding the graph for each of those commits
//! repeats every per-node read while nothing in this graph changed. This token
//! reads, in one snapshot, the graph's own rows plus, for each of its tasks and
//! attempt sessions, the columns of those shared tables that the build reads.
//! When the token is unchanged, a rebuild would read the same values.

use rusqlite::types::Value as SqlValue;
use rusqlite::Connection;

use super::{read_consult_rows, read_root, snapshot};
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

/// Everything the graph's per-node state reads for one execution's task:
/// placement and lifecycle columns, the two progress entries the waiting state
/// reads, the run document's revision (it changes with every write to the
/// run), the heartbeat's active run and observation keys, the pause row and
/// pause history, the work-wait reason (`task_work_wait`) and effect intents
/// in `sent_pending` or `outcome_unknown`. The effects are ordered by ID so
/// the token stays the same when the post-start index appears. The last column
/// is 1 while an owner pause is open: its paused total then grows with the
/// clock, which no token can follow.
const TASK_SQL: &str = "SELECT t.session_id, t.parent_session_id, t.substrate, t.model_json,
    t.task_state, t.status_snapshot, t.finalized_at, t.started_at, t.time_created,
    CASE WHEN json_valid(t.progress_json) THEN t.progress_json -> '$.slot_prompt' END,
    CASE WHEN json_valid(t.progress_json) THEN t.progress_json -> '$.masonAccountLaunchWait' END,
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
FROM manager_task t LEFT JOIN manager_task_run_structure s USING(background_task_id)
LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
WHERE t.background_task_id=?1";

/// Where an attempt's session gets its worker placement
/// (`task_placement_for_session`, then `transient_worker_placement`).
const SESSION_SQL: &str = "SELECT
    (SELECT json_array(model_json, substrate) FROM manager_task WHERE session_id=?1),
    (SELECT json_array(model_json, substrate) FROM manager_task WHERE background_task_id=?1),
    (SELECT json_extract(registry_context_json,'$.workerPlacement') FROM llm_attempt
        WHERE session_id=?1 ORDER BY created_at DESC LIMIT 1),
    (SELECT json_extract(resume_json,'$.route') FROM agent_sidekick_task_session
        WHERE session_id=?1 LIMIT 1),
    (SELECT json_extract(detail_json,'$.workerPlacement') FROM observe_runs
        WHERE kind='oneshot' AND run_key=?1)";

fn row_values(conn: &Connection, sql: &str, key: &str) -> rusqlite::Result<Vec<SqlValue>> {
    let mut statement = conn.prepare_cached(sql)?;
    let columns = statement.column_count();
    let mut rows = statement.query([key])?;
    let mut values = Vec::new();
    if let Some(row) = rows.next()? {
        for index in 0..columns {
            values.push(row.get::<_, SqlValue>(index)?);
        }
    }
    Ok(values)
}

impl AlfonsoCoreStore {
    /// The token for the graph `id`, or `None` while any of its tasks has an
    /// open owner pause, whose paused total follows the clock and so needs a
    /// fresh build every time.
    pub fn work_graph_input_token(&self, id: &str) -> Result<Option<[u8; 32]>, CoreStoreError> {
        self.with_read(|conn| {
            snapshot(conn, |conn| {
                let mut hasher = blake3::Hasher::new();
                let Some(root) = read_root(conn, id)? else {
                    return Ok(Some(*hasher.update(b"missing").finalize().as_bytes()));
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
                for task in tasks {
                    let mut values = row_values(conn, TASK_SQL, task)?;
                    if values.pop() == Some(SqlValue::Integer(1)) {
                        return Ok(None);
                    }
                    hasher.update(format!("{task:?}{values:?}").as_bytes());
                }
                let mut sessions: Vec<&str> = rows
                    .attempts
                    .iter()
                    .map(|attempt| crate::attribution::unwrap_broca_session(&attempt.session_id))
                    .collect();
                sessions.sort_unstable();
                sessions.dedup();
                for session in sessions {
                    let values = row_values(conn, SESSION_SQL, session)?;
                    hasher.update(format!("{session:?}{values:?}").as_bytes());
                }
                Ok(Some(*hasher.finalize().as_bytes()))
            })
        })
    }
}

#[cfg(test)]
#[path = "input_token_tests.rs"]
mod tests;
