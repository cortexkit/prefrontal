//! Mutable report-recovery cursors, independent of retained worker run payloads.
//!
//! Task readers still expose the run-state JSON view used by contract checks.
//! Once the retry table exists, hydration replaces the legacy retry map, even
//! when the stored map is empty. Older read-only schemas keep inline retry state.

use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::ManagerTaskRecord;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MasonReportRetry {
    pub started_at: i64,
    pub last_attempt_at: i64,
    pub first_failure_at: Option<i64>,
    pub failures: u32,
    pub fallback_at: Option<i64>,
    pub nudged_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

type Retries = BTreeMap<String, MasonReportRetry>;

#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_RECOVERY_PREPARE: std::cell::RefCell<Option<Box<dyn FnOnce(&AlfonsoCoreStore)>>> = Default::default();
}

fn row_retry(r: &rusqlite::Row<'_>) -> rusqlite::Result<MasonReportRetry> {
    Ok(MasonReportRetry {
        started_at: r.get(0)?,
        last_attempt_at: r.get(1)?,
        first_failure_at: r.get(2)?,
        failures: r.get(3)?,
        fallback_at: r.get(4)?,
        nudged_at: r.get(5)?,
        failure_reason: r.get(6)?,
    })
}

fn read(c: &Connection, task: &str) -> rusqlite::Result<Retries> {
    let mut stmt = c.prepare_cached(
        "SELECT started_at,last_attempt_at,first_failure_at,failures,fallback_at,nudged_at,failure_reason,run_id
         FROM manager_task_mason_report_retry WHERE background_task_id=?1",
    )?;
    let rows = stmt
        .query_map([task], |r| Ok((r.get(7)?, row_retry(r)?)))?
        .collect();
    rows
}

fn retry_table_available(c: &Connection) -> rusqlite::Result<bool> {
    const KEY: &[u8] = b"prefrontal.mason_report_retry.available\0";
    unsafe extern "C" fn drop_cached_bool(value: *mut std::ffi::c_void) {
        // SAFETY: only Box<bool> pointers registered below use this destructor.
        drop(unsafe { Box::from_raw(value.cast::<bool>()) });
    }
    // SAFETY: the connection owns this named client-data slot. rusqlite does not
    // allow concurrent use of the borrowed connection; SQLite removes it on close.
    let cached = unsafe { rusqlite::ffi::sqlite3_get_clientdata(c.handle(), KEY.as_ptr().cast()) };
    if !cached.is_null() {
        // SAFETY: this slot contains the Box<bool> registered below, still owned
        // by SQLite for the lifetime of the borrowed connection.
        return Ok(unsafe { *cached.cast::<bool>() });
    }
    // Store migrations finish before readers begin; a connection's schema does
    // not change during serving. Cache absence too for older read-only stores.
    let available: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='manager_task_mason_report_retry')", [], |r| r.get(0))?;
    let value = Box::into_raw(Box::new(available));
    // SAFETY: the static key is NUL-terminated. SQLite invokes the destructor on
    // close, replacement, or allocation failure, so Rust must not free value again.
    let code = unsafe {
        rusqlite::ffi::sqlite3_set_clientdata(
            c.handle(),
            KEY.as_ptr().cast(),
            value.cast(),
            Some(drop_cached_bool),
        )
    };
    if code != rusqlite::ffi::SQLITE_OK {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            None,
        ));
    }
    Ok(available)
}

pub(crate) fn updated_since_union(c: &Connection) -> rusqlite::Result<&'static str> {
    Ok(if retry_table_available(c)? {
        " UNION SELECT background_task_id FROM manager_task_mason_report_retry WHERE time_updated >= ?1"
    } else {
        ""
    })
}

#[cfg(test)]
pub(crate) fn hydrate(
    c: &Connection,
    task: ManagerTaskRecord,
) -> rusqlite::Result<ManagerTaskRecord> {
    let mut parsed = crate::task_run_heartbeat::ParsedTask::new(task);
    hydrate_parsed(c, &mut parsed)?;
    Ok(parsed.finish())
}

pub(crate) fn hydrate_parsed(
    c: &Connection,
    parsed: &mut crate::task_run_heartbeat::ParsedTask,
) -> rusqlite::Result<()> {
    let task = &parsed.task;
    if task.substrate_run_json.is_none() || !retry_table_available(c)? {
        return Ok(());
    }
    let retries = read(c, &task.background_task_id)?;
    let updated: Option<i64> = c
        .prepare_cached(
            "SELECT MAX(time_updated) FROM manager_task_mason_report_retry WHERE background_task_id=?1",
        )?
        .query_row([&task.background_task_id], |r| r.get(0))?;
    hydrate_snapshot(parsed, retries, updated.unwrap_or(0));
    Ok(())
}

/// Read the update time a report retry contributes to the task's displayed timestamp.
/// SQLite's `typeof` checks for the run without reading its body.
pub(crate) fn task_retry_overlay_time(c: &Connection, task: &str) -> rusqlite::Result<Option<i64>> {
    if !retry_table_available(c)? {
        return Ok(None);
    }
    c.prepare_cached(
        "SELECT COALESCE((SELECT MAX(time_updated) FROM manager_task_mason_report_retry
                          WHERE background_task_id=?1),0)
         FROM manager_task WHERE background_task_id=?1
           AND (typeof(substrate_run_json)<>'null' OR substrate_run_archive_sha256 IS NOT NULL
             OR substrate_run_scan_json IS NOT NULL)",
    )?
    .query_row([task], |row| row.get(0))
    .optional()
}

fn hydrate_snapshot(
    parsed: &mut crate::task_run_heartbeat::ParsedTask,
    retries: Retries,
    updated: i64,
) {
    parsed.task.time_updated = parsed.task.time_updated.max(updated);
    parsed.set_run_key(
        "mason_report_retries",
        (!retries.is_empty()).then(|| serde_json::to_value(retries).unwrap()),
    );
}

#[cfg(test)]
pub(crate) fn hydrate_many(
    c: &Connection,
    tasks: Vec<ManagerTaskRecord>,
) -> rusqlite::Result<Vec<ManagerTaskRecord>> {
    hydrate_many_parsed(
        c,
        tasks
            .into_iter()
            .map(crate::task_run_heartbeat::ParsedTask::new)
            .collect(),
    )
    .map(|tasks| {
        tasks
            .into_iter()
            .map(crate::task_run_heartbeat::ParsedTask::finish)
            .collect()
    })
}

pub(crate) fn hydrate_many_parsed(
    c: &Connection,
    tasks: Vec<crate::task_run_heartbeat::ParsedTask>,
) -> rusqlite::Result<Vec<crate::task_run_heartbeat::ParsedTask>> {
    if tasks.is_empty() || !retry_table_available(c)? {
        return Ok(tasks);
    }
    let mut snapshots: BTreeMap<String, (Retries, i64)> = BTreeMap::new();
    for chunk in tasks.chunks(500) {
        let marks = std::iter::repeat_n("?", chunk.len())
            .collect::<Vec<_>>()
            .join(",");
        let mut stmt = c.prepare(&format!(
            "SELECT started_at,last_attempt_at,first_failure_at,failures,fallback_at,nudged_at,failure_reason,run_id,background_task_id,time_updated
             FROM manager_task_mason_report_retry WHERE background_task_id IN ({marks})"
        ))?;
        let rows = stmt.query_map(
            rusqlite::params_from_iter(chunk.iter().map(|task| &task.task.background_task_id)),
            |r| {
                Ok((
                    r.get::<_, String>(8)?,
                    r.get::<_, String>(7)?,
                    row_retry(r)?,
                    r.get::<_, i64>(9)?,
                ))
            },
        )?;
        for row in rows {
            let (task, run, retry, at) = row?;
            let (retries, updated) = snapshots.entry(task).or_default();
            retries.insert(run, retry);
            *updated = (*updated).max(at);
        }
    }
    Ok(tasks
        .into_iter()
        .map(|mut task| {
            let (retries, updated) = snapshots
                .remove(&task.task.background_task_id)
                .unwrap_or_default();
            hydrate_snapshot(&mut task, retries, updated);
            task
        })
        .collect())
}

pub(crate) fn split(raw: Option<&str>) -> (Option<String>, Option<Retries>) {
    let Some(raw) = raw else {
        return (None, Some(Retries::new()));
    };
    let Ok(mut value) = serde_json::from_str::<Value>(raw) else {
        return (Some(raw.into()), None);
    };
    let Some(root) = value.as_object_mut() else {
        return (Some(raw.into()), None);
    };
    let retries = root
        .remove("mason_report_retries")
        .unwrap_or_else(|| serde_json::json!({}));
    (
        Some(value.to_string()),
        serde_json::from_value(retries).ok(),
    )
}

pub(crate) fn changed(
    c: &Connection,
    task: &str,
    retries: Option<&Retries>,
) -> rusqlite::Result<bool> {
    let Some(retries) = retries else {
        return Ok(false);
    };
    let old = read(c, task)?;
    Ok(old != preserve_reasons(retries, &old))
}

// Contract readers deserialize the compatibility JSON into an older record type
// without the diagnostic reason. A write of the task's run-state JSON must not
// discard that reason.
fn preserve_reasons(retries: &Retries, old: &Retries) -> Retries {
    retries
        .iter()
        .map(|(run, retry)| {
            let mut retry = retry.clone();
            if let Some(previous) = old.get(run) {
                if retry.failure_reason.is_none()
                    && retry.failures > 0
                    && retry.started_at == previous.started_at
                    && retry.first_failure_at == previous.first_failure_at
                {
                    retry.failure_reason = previous.failure_reason.clone();
                }
            }
            (run.clone(), retry)
        })
        .collect()
}

fn write(
    c: &Connection,
    task: &str,
    run: &str,
    retry: &MasonReportRetry,
    now: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "INSERT INTO manager_task_mason_report_retry
         (background_task_id,run_id,started_at,last_attempt_at,first_failure_at,failures,fallback_at,nudged_at,failure_reason,time_updated)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(background_task_id,run_id) DO UPDATE SET
         started_at=excluded.started_at,last_attempt_at=excluded.last_attempt_at,first_failure_at=excluded.first_failure_at,
         failures=excluded.failures,fallback_at=excluded.fallback_at,nudged_at=excluded.nudged_at,
         failure_reason=excluded.failure_reason,time_updated=excluded.time_updated",
        params![task,run,retry.started_at,retry.last_attempt_at,retry.first_failure_at,retry.failures,
            retry.fallback_at,retry.nudged_at,retry.failure_reason,now],
    )
}

pub(crate) fn replace(
    c: &Connection,
    task: &str,
    retries: Option<&Retries>,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(retries) = retries else {
        return Ok(());
    };
    let old = read(c, task)?;
    let retries = preserve_reasons(retries, &old);
    for run in old.keys().filter(|run| !retries.contains_key(*run)) {
        c.execute(
            "DELETE FROM manager_task_mason_report_retry WHERE background_task_id=?1 AND run_id=?2",
            params![task, run],
        )?;
    }
    for (run, retry) in &retries {
        if old.get(run) != Some(retry) {
            // Ignore replacements for a task that was deleted during observation.
            if c.query_row(
                "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1)",
                [task],
                |r| r.get::<_, bool>(0),
            )? {
                write(c, task, run, retry, now)?;
            }
        }
    }
    Ok(())
}

// Recovery scans use retained metadata, never archived bodies. Readers can
// still open an older schema containing only the inline column.
pub(crate) fn recovery_sql(c: &Connection) -> rusqlite::Result<String> {
    let archived_schema: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('manager_task') WHERE name='substrate_run_archive_sha256')", [], |r| r.get(0))?;
    let run = if archived_schema {
        "CASE WHEN substrate_run_archive_sha256 IS NOT NULL THEN substrate_run_scan_json ELSE substrate_run_json END"
    } else {
        "substrate_run_json"
    };
    let retries = if retry_table_available(c)? {
        "json('{}')"
    } else {
        "json(COALESCE(run -> '$.mason_report_retries','{}'))"
    };
    Ok(include_str!("mason_report_recovery.sql")
        .replace("__RUN_JSON__", run)
        .replace("__RETRY_JSON__", retries))
}

fn recovery_table_available(c: &Connection) -> rusqlite::Result<bool> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='manager_task_mason_recovery' AND type='table')", [], |r| r.get(0))
}

pub(crate) fn current_run_id(run: &Value) -> Option<&str> {
    run["active_run_id"]
        .as_str()
        .or_else(|| run["latest_run_id"].as_str())
}

/// Update the stall scan's narrow evidence while the accepted run report is
/// being written. Recovery's lazy summary can be invalid until its next pass.
pub(crate) fn project_accepted_submission(
    c: &Connection,
    task: &str,
    run: &Value,
) -> rusqlite::Result<()> {
    let evidence = current_run_id(run).and_then(|id| {
        let submission = &run["mason_submissions"][id];
        let report = &submission["report"];
        if submission["run_id"].as_str() != Some(id)
            || report["mode"] != "submit_tool"
            || report["validation"] != "passed"
            || !report["enforcement"].is_string()
            || !report["value"].is_object()
        {
            return None;
        }
        let initial_start = (run["mason_initial_run_id"].as_str() == Some(id))
            .then(|| run["mason_initial_started_at"].as_i64())
            .flatten();
        Some((
            id,
            submission["started_at"].as_i64()?,
            submission["snapshotted_at"].as_i64()?,
            initial_start,
        ))
    });
    if let Some((id, anchor, captured, first_start)) = evidence {
        let first_start = if run["mason_initial_run_id"].as_str() == Some(id) {
            crate::task_run_observation::stored_observations(c, task)?
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                .and_then(|overlay| overlay["mason_initial_started_at"].as_i64())
                .or(first_start)
        } else {
            first_start
        };
        c.execute(
            "WITH evidence AS (
                SELECT background_task_id, CASE
                    WHEN ?4>=COALESCE(started_at,time_created) AND (?3>=COALESCE(started_at,time_created)
                        OR (?3>=time_created AND ?5>=COALESCE(started_at,time_created))) THEN ?2 END AS run_id
                FROM manager_task_mason_recovery WHERE background_task_id=?1
             )
             UPDATE manager_task_mason_recovery SET accepted_submission_run_id=e.run_id FROM evidence e
             WHERE manager_task_mason_recovery.background_task_id=e.background_task_id
               AND accepted_submission_run_id IS NOT e.run_id",
            params![task, id, anchor, captured, first_start],
        )?;
    } else {
        clear_accepted_submission(c, task, None)?;
    }
    Ok(())
}

/// On a new run, keep a report only if it belongs to that run. Its terminal
/// report can be recorded before a delayed start observation arrives.
pub(crate) fn clear_accepted_submission(
    c: &Connection,
    task: &str,
    keep_run: Option<&str>,
) -> rusqlite::Result<()> {
    c.prepare_cached(
        "UPDATE manager_task_mason_recovery SET accepted_submission_run_id=NULL
         WHERE background_task_id=?1 AND accepted_submission_run_id IS NOT NULL
           AND accepted_submission_run_id IS NOT ?2",
    )?
    .execute(params![task, keep_run])?;
    Ok(())
}

// Keep the compatibility shape used by candidate predicates, but not request or
// declaration bodies. A non-null report value only matters as evidence that a
// passed report was captured; actions always reload the original report.
fn recovery_summary(raw: Option<&str>) -> Value {
    let source: Value = raw
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let mut result = serde_json::json!({"_core_archive_projection": 1, "active_run_id":null,
        "latest_run_id":null,"queued_send_ids":[],"abort_initiated":false,"mason_run_anchors":{},
        "mason_submissions":{},"mason_initial_run_id":null,"mason_initial_started_at":null});
    for key in [
        "active_run_id",
        "latest_run_id",
        "abort_initiated",
        "control_terminal_run_id",
        "queued_send_ids",
        "mason_run_anchors",
        "mason_anchor_repaired_through",
        "mason_submissions",
        "mason_initial_run_id",
        "mason_initial_started_at",
        "mason_submit_tool",
    ] {
        if let Some(value) = source.get(key) {
            result[key] = value.clone();
        }
    }
    if let Some(submissions) = result
        .get_mut("mason_submissions")
        .and_then(Value::as_object_mut)
    {
        for submission in submissions.values_mut() {
            if let Some(report) = submission.get_mut("report").and_then(Value::as_object_mut) {
                if let Some(value) = report.get_mut("value").filter(|v| !v.is_null()) {
                    *value = Value::Bool(true);
                }
                // Errors are decoded leniently and their contents do not affect capture.
                if report.contains_key("errors") {
                    report.insert("errors".into(), serde_json::json!([]));
                }
            }
        }
    }
    let offers = |send: &Value| {
        send.pointer("/request/structured_output/mode")
            .and_then(Value::as_str)
            == Some("submit_tool")
    };
    result["_mason_last_send_submit"] = Value::Bool(source.get("last_send").is_some_and(offers));
    result["_mason_submit_runs"] = source
        .get("run_sends")
        .and_then(Value::as_object)
        .map(|sends| {
            Value::Array(
                sends
                    .iter()
                    .filter(|(_, send)| offers(send))
                    .map(|(run, _)| Value::String(run.clone()))
                    .collect(),
            )
        })
        .unwrap_or_else(|| serde_json::json!([]));
    result
}

struct RecoveryRepair {
    id: String,
    substrate: Option<String>,
    agent: Option<String>,
    state: Option<String>,
    recovery: Option<String>,
    start: Option<i64>,
    created: i64,
    session: Option<String>,
    progress: String,
    summary: String,
    revision: Option<Vec<u8>>,
}

pub(crate) fn prepare_recovery_rows_sql() -> String {
    // Repeat the implied non-terminal predicate so SQLite can use the live-set
    // partial index; it does not infer NOT IN terminal states from IN live states.
    format!(
        "SELECT t.background_task_id,t.substrate,t.agent,t.task_state,t.recovery_state,
         t.started_at,t.time_created,t.session_id,{},
          CASE WHEN t.substrate_run_archive_sha256 IS NOT NULL THEN t.substrate_run_scan_json ELSE t.substrate_run_json END
          ,r.revision
          FROM manager_task t LEFT JOIN manager_task_mason_recovery d USING(background_task_id)
          LEFT JOIN manager_task_run_structure r USING(background_task_id)
           WHERE t.recovery_state!='terminal' AND t.task_state IN ('running','starting') AND t.agent='mason'
           AND t.task_state NOT IN ('completed','error','cancelled','interrupt')
           AND (d.background_task_id IS NULL OR d.run_json IS NULL)", recovery_progress_sql("t.progress_json"))
}

fn prepare_recovery_rows(c: &Connection) -> rusqlite::Result<Vec<RecoveryRepair>> {
    // Decode retained bodies on a reader snapshot. The writer publishes prepared
    // summaries only while their run revision and recovery fields still match it.
    let mut stmt = c.prepare(&prepare_recovery_rows_sql())?;
    let rows = stmt
        .query_map([], |r| {
            let raw: Option<String> = r.get(9)?;
            Ok(RecoveryRepair {
                id: r.get(0)?,
                substrate: r.get(1)?,
                agent: r.get(2)?,
                state: r.get(3)?,
                recovery: r.get(4)?,
                start: r.get(5)?,
                created: r.get(6)?,
                session: r.get(7)?,
                progress: r.get(8)?,
                summary: recovery_summary(raw.as_deref()).to_string(),
                revision: r.get(10)?,
            })
        })?
        .collect();
    rows
}

fn populate_recovery_rows(c: &Connection, rows: &[RecoveryRepair]) -> rusqlite::Result<bool> {
    for row in rows {
        if crate::task_run_observation::run_revision(c, &row.id)? != row.revision {
            return Ok(false);
        }
    }
    for row in rows {
        // Metadata triggers may have advanced the cache while the body was being
        // decoded. Only seed missing legacy rows; never replace current metadata.
        c.execute("INSERT INTO manager_task_mason_recovery
            (background_task_id,substrate,agent,task_state,recovery_state,started_at,time_created,session_id,progress_json,run_json)
            SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10 FROM manager_task
            WHERE background_task_id=?1 AND recovery_state!='terminal' AND task_state IN ('running','starting') AND agent='mason'
            ON CONFLICT(background_task_id) DO NOTHING",
            params![row.id,row.substrate,row.agent,row.state,row.recovery,row.start,row.created,row.session,row.progress,row.summary])?;
        c.execute("UPDATE manager_task_mason_recovery SET run_json=?2 WHERE background_task_id=?1 AND run_json IS NULL", params![row.id,row.summary])?;
    }
    c.execute("UPDATE manager_task_mason_recovery_state SET initialized=1 WHERE singleton=1 AND initialized=0", [])?;
    Ok(true)
}

fn recovery_progress_sql(column: &str) -> String {
    format!("json_object('brocaProviderRetry',json(COALESCE(CASE WHEN json_valid({column}) THEN {column} END -> '$.brocaProviderRetry','null')),
        'brocaInterruptResume',json(COALESCE(CASE WHEN json_valid({column}) THEN {column} END -> '$.brocaInterruptResume','null')))")
}

fn recovery_rows_missing(c: &Connection) -> rusqlite::Result<bool> {
    c.query_row("SELECT NOT initialized OR EXISTS(SELECT 1 FROM manager_task_mason_recovery
        WHERE recovery_state!='terminal' AND task_state IN ('running','starting') AND agent='mason' AND run_json IS NULL)
        FROM manager_task_mason_recovery_state WHERE singleton=1", [], |r| r.get(0))
}

fn read_recovery_rows(c: &Connection, indexed: bool) -> rusqlite::Result<Vec<ManagerTaskRecord>> {
    let start = "COALESCE(d.started_at,d.time_created)";
    let cursor = "COALESCE(h.run_observation_json -> '$.mason_anchor_repaired_through',
                           d.run_json -> '$.mason_anchor_repaired_through')";
    let after = format!(
        "CASE WHEN ({cursor} ->> '$.session')=d.session_id
         AND ({cursor} ->> '$.started_at')={start}
         THEN COALESCE({cursor} ->> '$.sequence',-1) ELSE -1 END"
    );
    let candidates =
        crate::inbox::mason_anchors::candidates_sql(indexed, "d.background_task_id", start, &after);
    let mut stmt = c.prepare(&format!("SELECT d.background_task_id,substrate,agent,task_state,started_at,time_created,progress_json,run_json,session_id,
        EXISTS(SELECT 1 {candidates})
        FROM manager_task_mason_recovery d LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
        WHERE recovery_state!='terminal' AND task_state IN ('running','starting') AND agent='mason'
        ORDER BY time_created"))?;
    let tasks = stmt
        .query_map([], |r| {
            Ok(ManagerTaskRecord {
                background_task_id: r.get(0)?,
                substrate: r.get(1)?,
                agent: r.get(2)?,
                task_state: r.get(3)?,
                started_at: r.get(4)?,
                time_created: r.get(5)?,
                progress_json: r.get(6)?,
                substrate_run_json: {
                    let raw: String = r.get(7)?;
                    let mut value: Value = serde_json::from_str(&raw)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                    value["_mason_anchor_repair_pending"] = Value::Bool(r.get(9)?);
                    Some(value.to_string())
                },
                session_id: r.get(8)?,
                ..Default::default()
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let tasks = crate::task_run_heartbeat::hydrate_many(c, tasks)?;
    Ok(tasks
        .into_iter()
        .map(|mut task| {
            if let Some(mut value) = task
                .substrate_run_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            {
                let run = value
                    .get("latest_run_id")
                    .and_then(Value::as_str)
                    .or_else(|| value.get("active_run_id").and_then(Value::as_str));
                let offered = value
                    .get("_mason_last_send_submit")
                    .and_then(Value::as_bool)
                    == Some(true)
                    || value
                        .get("_mason_submit_runs")
                        .and_then(Value::as_array)
                        .is_some_and(|runs| runs.iter().any(|r| r.as_str() == run));
                if value.get("mason_submit_tool").is_none_or(Value::is_null) {
                    value["mason_submit_tool"] = Value::Bool(offered);
                }
                let root = value.as_object_mut().unwrap();
                root.remove("_mason_last_send_submit");
                root.remove("_mason_submit_runs");
                task.substrate_run_json = Some(value.to_string());
            }
            task
        })
        .collect())
}

impl AlfonsoCoreStore {
    /// Partial task views for candidate selection only; fetch the selected task before acting.
    pub fn list_mason_report_recovery_tasks(
        &self,
    ) -> Result<Vec<ManagerTaskRecord>, CoreStoreError> {
        use prefrontal_core::write_ledger::{current_store_label, with_store_label};
        let parent = current_store_label().unwrap_or_else(|| "mason_report_recovery".into());
        let narrow = self
            .with_read(recovery_table_available)
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        if narrow {
            loop {
                let ready = self
                    .with_read(|c| {
                        if recovery_rows_missing(c)? {
                            Ok(None)
                        } else {
                            read_recovery_rows(c, self.mason_anchor_index_ready()).map(Some)
                        }
                    })
                    .map_err(|e| CoreStoreError::new(e.to_string()))?;
                if let Some(tasks) = ready {
                    return Ok(tasks);
                }
                if self.is_read_only() {
                    break;
                }
                let rows = with_store_label(format!("{parent}:prepare"), || {
                    self.with_read(prepare_recovery_rows)
                })
                .map_err(|e| CoreStoreError::new(e.to_string()))?;
                #[cfg(test)]
                AFTER_RECOVERY_PREPARE.with(|hook| {
                    if let Some(hook) = hook.take() {
                        hook(self);
                    }
                });
                with_store_label(format!("{parent}:publish"), || {
                    self.with_conn(|c| {
                        let tx = c.unchecked_transaction()?;
                        if populate_recovery_rows(&tx, &rows)? {
                            tx.commit()?;
                        }
                        Ok(())
                    })
                })
                .map_err(|e| CoreStoreError::new(e.to_string()))?;
            }
        }
        self.with_read(|c| {
            let mut stmt = c.prepare(&recovery_sql(c)?)?;
            let tasks = stmt
                .query_map([], |r| {
                    Ok(ManagerTaskRecord {
                        background_task_id: r.get(0)?,
                        substrate: r.get(1)?,
                        agent: r.get(2)?,
                        task_state: r.get(3)?,
                        started_at: r.get(4)?,
                        time_created: r.get(5)?,
                        progress_json: r.get(6)?,
                        substrate_run_json: r.get(7)?,
                        ..Default::default()
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if narrow {
                return crate::task_run_heartbeat::hydrate_many(c, tasks);
            }
            hydrate_many_parsed(
                c,
                tasks
                    .into_iter()
                    .map(crate::task_run_heartbeat::ParsedTask::new)
                    .collect(),
            )
            .map(|tasks| {
                tasks
                    .into_iter()
                    .map(crate::task_run_heartbeat::ParsedTask::finish)
                    .collect()
            })
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// The task's effective start time and one retry cursor, without loading the run snapshot.
    pub fn mason_report_retry(
        &self,
        task: &str,
        run: &str,
    ) -> Result<Option<(i64, MasonReportRetry)>, CoreStoreError> {
        self.with_read(|c| {
            let start: Option<i64> = c.query_row(
                "SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?1", [task], |r| r.get(0),
            ).optional()?;
            let Some(start) = start else { return Ok(None); };
            let mut retry = c.query_row(
                "SELECT started_at,last_attempt_at,first_failure_at,failures,fallback_at,nudged_at,failure_reason
                 FROM manager_task_mason_report_retry WHERE background_task_id=?1 AND run_id=?2",
                params![task,run], row_retry,
            ).optional()?.unwrap_or_default();
            if retry.started_at < start { retry = MasonReportRetry { started_at: start, ..Default::default() }; }
            Ok(Some((start, retry)))
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Fence a cursor update against task revival, even if the caller's task view is old.
    pub fn set_mason_report_retry(
        &self,
        task: &str,
        run: &str,
        expected_start: i64,
        retry: &MasonReportRetry,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let valid: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1 AND COALESCE(started_at,time_created)<=?2)",
                params![task, expected_start], |r| r.get(0),
            )?;
            if valid { write(&tx, task, run, retry, now)?; }
            tx.commit()?;
            Ok(valid)
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }
}
