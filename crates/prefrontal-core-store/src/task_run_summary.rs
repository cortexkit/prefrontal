//! The task fields a work-state summary reads, without the task's run document.
//!
//! A running worker's run document keeps every request it sent and grows to
//! megabytes. The work graph's per-node state (`work_run_state::for_task` in
//! prefrontal-base) reads three of its top-level keys: `active_run_id`,
//! `latest_run_id` and `ended_run`. Once a worker's runs have been observed,
//! the heartbeat row's observation overlay holds all three and replaces the
//! run document's copies on every full task read, so this read takes them from
//! the overlay and leaves the run document in the store. Only a live task that
//! has no overlay yet has its run document read, and then only split at the top
//! level, never decoded.

use std::collections::BTreeMap;

use prefrontal_core::manager::ManagerTaskRecord;
use rusqlite::OptionalExtension;
use serde_json::{value::RawValue, Map, Value};

use crate::{AlfonsoCoreStore, CoreStoreError};

/// The run-document keys the summary keeps. All three are observation keys
/// (`task_run_observation::KEYS`), which an overlay replaces as a whole.
const SUMMARY_KEYS: [&str; 3] = ["active_run_id", "latest_run_id", "ended_run"];

/// A full read applies the overlay only to a run that is a JSON object; the
/// store writes every run as an object serialized by serde_json, so a stored
/// run counts as one here. `typeof` reads only the column's type, not its
/// megabytes. The run text itself is selected only for a live task without an
/// overlay, and [`summary_run`] then checks that it is an object. Only an open
/// task counts as archived: a finished task's work state never reads its run,
/// so there is nothing to restore for it. Archiving a run leaves a small
/// projection in its column, which isn't the run and doesn't count as one.
const TASK_RUN_SUMMARY_SQL: &str = "SELECT t.background_task_id, t.session_id,
    t.parent_session_id, t.substrate, t.model_json, t.task_state, t.status_snapshot,
    t.finalized_at, t.started_at, t.time_created, t.progress_json,
    t.finalized_at IS NULL AND (t.substrate_run_archive_sha256 IS NOT NULL
        OR t.substrate_run_scan_json IS NOT NULL),
    typeof(t.substrate_run_json) = 'text' AND t.substrate_run_archive_sha256 IS NULL
        AND t.substrate_run_scan_json IS NULL,
    CASE WHEN json_valid(h.run_observation_json) AND json_type(h.run_observation_json)='object'
        THEN h.run_observation_json END,
    CASE WHEN t.finalized_at IS NULL AND NOT COALESCE(json_valid(h.run_observation_json)
            AND json_type(h.run_observation_json)='object', 0)
        THEN t.substrate_run_json END
FROM manager_task t LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
WHERE t.background_task_id=?1";

// Details displays account waits in addition to run activity. Keep the current
// send's id for the legacy admission lookup, not its retained request body.
const DETAILS_TASK_RUN_SQL: &str = "WITH task AS MATERIALIZED (
    SELECT t.background_task_id,t.session_id,t.parent_session_id,t.substrate,t.model_json,
        t.task_state,t.status_snapshot,t.finalized_at,t.started_at,t.time_created,
        CASE WHEN t.finalized_at IS NULL THEN t.progress_json
            WHEN COALESCE(t.task_state,t.status_snapshot) IN ('error','interrupt')
                AND json_valid(t.progress_json)
            THEN json_object('providerPolicyRefusal', t.progress_json -> '$.providerPolicyRefusal',
                             'runnerCauses', t.progress_json -> '$.runnerCauses')
            END AS progress_json,
        CASE WHEN t.finalized_at IS NULL AND json_valid(t.substrate_run_json)
            AND json_type(t.substrate_run_json)='object' THEN jsonb(t.substrate_run_json) END AS run,
        CASE WHEN json_valid(h.run_observation_json) AND json_type(h.run_observation_json)='object'
            THEN h.run_observation_json END AS observed,
        t.terminal_reason,
        CASE WHEN COALESCE(t.task_state,t.status_snapshot) IN ('error','interrupt')
            THEN t.last_error END AS failure
    FROM manager_task t LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
    WHERE t.background_task_id=?1
), status AS (
    SELECT *, CASE WHEN observed IS NOT NULL THEN observed ELSE run END AS run_activity
    FROM task
)
SELECT background_task_id,session_id,parent_session_id,substrate,model_json,task_state,
    status_snapshot,finalized_at,started_at,time_created,progress_json,
    CASE WHEN run IS NOT NULL AND COALESCE(json_type(run,'$.run_sends'),'object')='object'
        AND NOT EXISTS (SELECT 1 FROM jsonb_each(run, '$.run_sends') AS s
            WHERE CASE WHEN s.type='object' THEN
                json_type(s.value,'$.send_id') IS NOT 'text'
                OR json_type(s.value,'$.request') IS NULL
                ELSE 1 END)
    THEN json_object(
        'active_run_id', run_activity -> '$.active_run_id',
        'latest_run_id', run_activity -> '$.latest_run_id',
        'ended_run', run_activity -> '$.ended_run',
        'last_account_admission_at', run -> '$.last_account_admission_at',
        'last_send_refusal', run -> '$.last_send_refusal',
        'run_sends', json(COALESCE((SELECT json_object(s.key,
                json_object('send_id', s.value -> '$.send_id', 'request', NULL))
            FROM jsonb_each(run, '$.run_sends') AS s
            WHERE s.key=COALESCE(run_activity ->> '$.latest_run_id',run_activity ->> '$.active_run_id')
                AND s.type='object' AND json_type(s.value,'$.send_id')='text'
                AND json_type(s.value,'$.request') IS NOT NULL
            LIMIT 1), '{}'))
    ) END,
    terminal_reason,failure
FROM status";

/// The small run document: the summary keys from the overlay when there is
/// one, else from the run's top level. `None` for a missing run, or a run
/// without an overlay that is not a JSON object; either decodes to the same
/// empty run state a full read gives.
fn summary_run(stored: bool, observed: Option<&str>, run: Option<&str>) -> Option<String> {
    if !stored {
        return None;
    }
    let mut kept = Map::new();
    if let Some(observed) = observed {
        let observed: Map<String, Value> = serde_json::from_str(observed).ok()?;
        for key in SUMMARY_KEYS {
            if let Some(value) = observed.get(key) {
                kept.insert(key.to_owned(), value.clone());
            }
        }
    } else if let Some(run) = run {
        let root: BTreeMap<String, &RawValue> = serde_json::from_str(run).ok()?;
        for key in SUMMARY_KEYS {
            if let Some(raw) = root.get(key) {
                kept.insert(key.to_owned(), serde_json::from_str(raw.get()).ok()?);
            }
        }
    }
    Some(Value::Object(kept).to_string())
}

/// What [`AlfonsoCoreStore::task_run_summary`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRunSummary {
    /// The task with its lifecycle columns, placement, progress and a run
    /// document holding only `active_run_id`, `latest_run_id` and `ended_run`
    /// as a full read would hydrate them. Every other field is left empty. A
    /// finalized task without an overlay gets an empty run document, and one
    /// whose run was archived or deleted gets none: its work state no longer
    /// reads the run.
    Reduced(ManagerTaskRecord),
    /// An open or reopened task whose run lives in the payload archive, which
    /// only a full task read restores.
    Archived,
}

/// A task's session and the columns its worker placement derives from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSessionPlacement {
    pub session_id: Option<String>,
    pub substrate: Option<String>,
    pub model_json: Option<String>,
}

impl AlfonsoCoreStore {
    /// Only the lifecycle and run fields used by Details, without restoring
    /// finalized task payloads. Finalized tasks show pause totals but no turn state.
    /// `last_error` is filled only for a task that failed, and a finalized one
    /// that failed keeps only the provider policy refusal and the runner's causes.
    pub fn details_task_run_summary(
        &self,
        task_id: &str,
    ) -> Result<Option<ManagerTaskRecord>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(DETAILS_TASK_RUN_SQL)?
                .query_row([task_id], |row| {
                    Ok(ManagerTaskRecord {
                        background_task_id: row.get(0)?,
                        session_id: row.get(1)?,
                        parent_session_id: row.get(2)?,
                        substrate: row.get(3)?,
                        model_json: row.get(4)?,
                        task_state: row.get(5)?,
                        status_snapshot: row.get(6)?,
                        finalized_at: row.get(7)?,
                        started_at: row.get(8)?,
                        time_created: row.get(9)?,
                        progress_json: row.get(10)?,
                        substrate_run_json: row.get(11)?,
                        terminal_reason: row.get(12)?,
                        last_error: row.get(13)?,
                        ..ManagerTaskRecord::default()
                    })
                })
                .optional()
        })
    }

    /// [`TaskSessionPlacement`] for one task, or `None` when no task has that
    /// id. None of these columns is archived, so this narrow read answers what
    /// a full task read would.
    pub fn task_session_placement(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskSessionPlacement>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT session_id,substrate,model_json FROM manager_task WHERE background_task_id=?1",
            )?
            .query_row([task_id], |row| {
                Ok(TaskSessionPlacement {
                    session_id: row.get(0)?,
                    substrate: row.get(1)?,
                    model_json: row.get(2)?,
                })
            })
            .optional()
        })
    }

    /// The task as a work-state summary reads it, or `None` when no task has
    /// that id. A run document that is missing or not a JSON object reads as
    /// no run document, which decodes to the same empty run state.
    pub fn task_run_summary(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskRunSummary>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(TASK_RUN_SUMMARY_SQL)?
                .query_row([task_id], |row| {
                    if row.get::<_, bool>(11)? {
                        return Ok(TaskRunSummary::Archived);
                    }
                    let observed: Option<String> = row.get(13)?;
                    let run: Option<String> = row.get(14)?;
                    Ok(TaskRunSummary::Reduced(ManagerTaskRecord {
                        background_task_id: row.get(0)?,
                        session_id: row.get(1)?,
                        parent_session_id: row.get(2)?,
                        substrate: row.get(3)?,
                        model_json: row.get(4)?,
                        task_state: row.get(5)?,
                        status_snapshot: row.get(6)?,
                        finalized_at: row.get(7)?,
                        started_at: row.get(8)?,
                        time_created: row.get(9)?,
                        progress_json: row.get(10)?,
                        substrate_run_json: summary_run(
                            row.get(12)?,
                            observed.as_deref(),
                            run.as_deref(),
                        ),
                        ..ManagerTaskRecord::default()
                    }))
                })
                .optional()
        })
    }
}

#[cfg(test)]
#[path = "task_run_summary_tests.rs"]
mod tests;
