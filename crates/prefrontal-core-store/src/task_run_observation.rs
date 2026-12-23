//! Small run observations share the heartbeat row, independently of retained sends and plans.

use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::ManagerTaskRecord;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

#[cfg(test)]
thread_local! {
    pub(crate) static STRUCTURAL_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Hash a deterministic structural serialization, preserving JSON number types
/// just as the semantic comparison does. Opaque input and SQL NULL have distinct
/// domains, so malformed documents retain their exact-byte comparison semantics.
pub(crate) fn structural_digest(raw: Option<&str>) -> String {
    match raw.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) {
        Some(value) => structural_value_digest(value),
        None => opaque_structure_digest(raw),
    }
}

pub(crate) fn opaque_structure_digest(raw: Option<&str>) -> String {
    let mut hash = Sha256::new();
    match raw {
        None => hash.update(b"none:"),
        Some(raw) => {
            hash.update(b"opaque:");
            hash.update(raw.as_bytes());
        }
    }
    format!("{:x}", hash.finalize())
}

pub(crate) fn structural_value_digest(mut value: Value) -> String {
    if let Some(root) = value.as_object_mut() {
        for key in KEYS.iter().copied().chain([
            "last_active_status_at",
            "last_control_event_at",
            "mason_report_retries",
        ]) {
            root.remove(key);
        }
    }
    value.sort_all_objects();
    serialized_structure_digest(&value.to_string())
}

pub(crate) fn serialized_structure_digest(raw: &str) -> String {
    #[cfg(test)]
    STRUCTURAL_HASHES.with(|count| count.set(count.get() + 1));
    let mut hash = Sha256::new();
    hash.update(b"json:");
    hash.update(raw.as_bytes());
    format!("{:x}", hash.finalize())
}

pub(crate) fn remember_structure(c: &Connection, task: &str, digest: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO manager_task_run_structure(background_task_id,structural_sha256)
         SELECT background_task_id,?2 FROM manager_task WHERE background_task_id=?1
         ON CONFLICT(background_task_id) DO UPDATE SET structural_sha256=excluded.structural_sha256
         WHERE structural_sha256 IS NOT excluded.structural_sha256",
        rusqlite::params![task, digest],
    )?;
    Ok(())
}

pub(crate) fn run_revision(c: &Connection, task: &str) -> rusqlite::Result<Option<Vec<u8>>> {
    c.prepare_cached("SELECT revision FROM manager_task_run_structure WHERE background_task_id=?1")?
        .query_row([task], |r| r.get(0))
        .optional()
}

pub(crate) const KEYS: &[&str] = &[
    "active_run_id",
    "latest_run_id",
    "last_terminal_probe_at",
    "ended_run",
    "control_started_runs",
    "control_step_cursor",
    "control_terminal_run_id",
    "control_tool_run_id",
    "control_tool_calls",
    "control_tool_results",
    "abort_initiated",
    "usage",
    "mason_anchor_repaired_through",
    "mason_initial_started_at",
];

const MASON_BOOKKEEPING_KEYS: [&str; 2] =
    ["mason_anchor_repaired_through", "mason_initial_started_at"];

pub(crate) fn replaced_keys() -> impl Iterator<Item = &'static str> {
    // Older runs still carry these fields inline. An overlay without a value must let
    // readers see the legacy copy, rather than clear it like a run-local observation.
    KEYS.iter()
        .copied()
        .filter(|key| !MASON_BOOKKEEPING_KEYS.contains(key))
}

/// A runner status update may replace observations from an older read. Keep
/// the current bookkeeping fields, which advance independently of status.
pub(crate) fn preserve_mason_bookkeeping(previous: Option<&str>, next: &str) -> Option<String> {
    let previous = previous.filter(|raw| *raw != next && raw.contains("\"mason_"))?;
    let previous: Map<String, Value> = serde_json::from_str(previous).ok()?;
    let mut next_value: Map<String, Value> = serde_json::from_str(next).ok()?;
    let mut changed = false;
    for key in MASON_BOOKKEEPING_KEYS {
        if let Some(value) = previous.get(key).filter(|value| !value.is_null()) {
            if next_value.get(key) != Some(value) {
                next_value.insert(key.into(), value.clone());
                changed = true;
            }
        }
    }
    changed.then(|| Value::Object(next_value).to_string())
}

pub(crate) fn differs_beyond_terminal_probe(previous: Option<&str>, next: &str) -> bool {
    let without_probe = |raw: &str| {
        let mut fields: Map<String, Value> = serde_json::from_str(raw).ok()?;
        fields.remove("last_terminal_probe_at");
        Some(fields)
    };
    match (without_probe(previous.unwrap_or("{}")), without_probe(next)) {
        (Some(previous), Some(next)) => previous != next,
        _ => true,
    }
}

pub(crate) fn attribution_runs_changed(previous: Option<&str>, next: &Value) -> bool {
    #[derive(serde::Deserialize)]
    struct RunIds {
        active_run_id: Option<String>,
        latest_run_id: Option<String>,
    }
    previous
        .and_then(|raw| serde_json::from_str::<RunIds>(raw).ok())
        .is_none_or(|previous| {
            previous.active_run_id.as_deref() != next["active_run_id"].as_str()
                || previous.latest_run_id.as_deref() != next["latest_run_id"].as_str()
        })
}

/// The inbox uses the active and latest run IDs, and the ended-run record, to
/// decide whether a late awaited result can start a turn. Cursor, usage and
/// tool changes on the same run do not affect that decision.
pub(crate) fn inbox_run_changed(previous: Option<&str>, next: &str) -> bool {
    #[derive(serde::Deserialize, PartialEq)]
    struct RunFacts {
        active_run_id: Option<String>,
        latest_run_id: Option<String>,
        ended_run: Option<Value>,
    }
    if previous == Some(next) {
        return false;
    }
    // When the overlay first takes ownership it can hide a retained run.
    match (
        previous.and_then(|raw| serde_json::from_str::<RunFacts>(raw).ok()),
        serde_json::from_str::<RunFacts>(next),
    ) {
        (Some(previous), Ok(next)) => previous != next,
        _ => true,
    }
}

/// A stored object, including an empty one, clears any retained legacy observations.
/// Invalid/non-object documents remain opaque and do not replace the overlay.
pub(crate) fn split(raw: Option<&str>) -> (Option<String>, Option<String>) {
    let (retained, observations, _) = split_with_first_send_confirmation(raw);
    (retained, observations)
}

/// A baseline object proves the inline run is excluded by the first-send selector.
/// Use this on decoded objects that the writer serializes, not legacy raw text.
pub(crate) fn first_send_confirmation(value: Option<&Value>) -> Option<bool> {
    value?
        .get("plan")?
        .get("baseline")?
        .is_object()
        .then_some(true)
}

pub(crate) fn split_with_first_send_confirmation(
    raw: Option<&str>,
) -> (Option<String>, Option<String>, Option<bool>) {
    let Some(raw) = raw else {
        return (None, Some("{}".into()), None);
    };
    let Ok(mut value) = serde_json::from_str::<Value>(raw) else {
        return (Some(raw.into()), None, None);
    };
    let Some(root) = value.as_object_mut() else {
        return (Some(raw.into()), None, None);
    };
    let mut observations = Map::new();
    for key in KEYS {
        if let Some(value) = root.remove(*key) {
            observations.insert((*key).into(), value);
        }
    }
    (
        Some(value.to_string()),
        Some(Value::Object(observations).to_string()),
        first_send_confirmation(Some(&value)),
    )
}

pub(crate) fn merge(value: &mut Value, observations: Option<&str>) {
    if let Some(root) = value.as_object_mut() {
        if let Some(Value::Object(observations)) =
            observations.and_then(|raw| serde_json::from_str(raw).ok())
        {
            for key in replaced_keys() {
                root.remove(key);
            }
            root.extend(observations);
        }
    }
}

pub(crate) fn replace(
    c: &Connection,
    task: &str,
    observations: Option<&str>,
    now: i64,
) -> rusqlite::Result<bool> {
    if let Some(raw) = observations {
        let previous = stored_observations(c, task)?;
        let merged = preserve_mason_bookkeeping(previous.as_deref(), raw);
        return replace_observations(c, task, merged.as_deref().unwrap_or(raw), now);
    }
    Ok(false)
}

pub(crate) fn stored_observations(c: &Connection, task: &str) -> rusqlite::Result<Option<String>> {
    Ok(c.prepare_cached(
        "SELECT run_observation_json FROM manager_task_run_heartbeat WHERE background_task_id=?1",
    )?
    .query_row([task], |row| row.get::<_, Option<String>>(0))
    .optional()?
    .flatten())
}

pub(crate) fn replace_observations(
    c: &Connection,
    task: &str,
    raw: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    Ok(c.execute(
            "INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated)
             SELECT background_task_id,?2,?3 FROM manager_task WHERE background_task_id=?1
             ON CONFLICT(background_task_id) DO UPDATE SET
              run_observation_json=excluded.run_observation_json,time_updated=excluded.time_updated
             WHERE run_observation_json IS NOT excluded.run_observation_json",
            params![task, raw, now],
        )? != 0)
}

enum MasonBookkeeping {
    RepairedThrough(i64),
    InitialStarted,
}

impl AlfonsoCoreStore {
    pub fn advance_mason_anchor_repair_cursor(
        &self,
        task: &ManagerTaskRecord,
        through: i64,
    ) -> Result<(), CoreStoreError> {
        self.write_mason_bookkeeping(task, MasonBookkeeping::RepairedThrough(through))
    }

    pub fn record_mason_initial_started_at(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<(), CoreStoreError> {
        self.write_mason_bookkeeping(task, MasonBookkeeping::InitialStarted)
    }

    fn write_mason_bookkeeping(
        &self,
        task: &ManagerTaskRecord,
        update: MasonBookkeeping,
    ) -> Result<(), CoreStoreError> {
        use serde_json::json;

        let id = &task.background_task_id;
        let start = task.started_at.unwrap_or(task.time_created);
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let stored = stored_observations(&tx, id)?;
            // Before the first overlay write, the retained run may still own ordinary
            // observations. Seed them as well so their hydration does not change.
            let mut overlay: Map<String, Value> = stored.as_deref().and_then(|raw| serde_json::from_str(raw).ok())
                .or_else(|| split(task.substrate_run_json.as_deref()).1.and_then(|s| serde_json::from_str(&s).ok()))
                .unwrap_or_default();
            match update {
                MasonBookkeeping::RepairedThrough(through) => {
                    let Some(session) = task.session_id.as_deref() else { return Ok(()) };
                    if overlay.get("mason_anchor_repaired_through").is_some_and(|cursor| {
                        cursor["session"].as_str() == Some(session)
                        && cursor["started_at"].as_i64() == Some(start)
                        && cursor["sequence"].as_i64().is_some_and(|previous| previous >= through)
                    }) {
                        return Ok(());
                    }
                    overlay.insert("mason_anchor_repaired_through".into(), json!({"session": session, "started_at": start, "sequence": through}));
                }
                MasonBookkeeping::InitialStarted => {
                    if task.started_at.is_none() || overlay.get("mason_initial_started_at").and_then(Value::as_i64).is_some() {
                        return Ok(());
                    }
                    overlay.insert("mason_initial_started_at".into(), json!(start));
                }
            }
            let written = tx.prepare_cached(
                "INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated)
                 SELECT background_task_id,?4,time_updated FROM manager_task
                 WHERE background_task_id=?1 AND session_id IS ?2 AND COALESCE(started_at,time_created)=?3
                 ON CONFLICT(background_task_id) DO UPDATE SET run_observation_json=excluded.run_observation_json",
            )?.execute(params![id, task.session_id, start, Value::Object(overlay).to_string()])?;
            if written != 0 && matches!(update, MasonBookkeeping::InitialStarted) {
                // The initial-start proof can make an already captured report eligible
                // for the accepted-submission projection used by the stall scan.
                if let Some(run) = task.substrate_run_json.as_deref()
                    .filter(|raw| raw.contains("\"mason_submissions\""))
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                {
                    crate::mason_report_retry::project_accepted_submission(&tx, id, &run)?;
                }
            }
            tx.commit()?;
            Ok(())
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

/// Once the heartbeat owns observations, structural edits must remove their stale
/// copies from the retained run JSON instead of storing those copies again.
pub(crate) fn strip_retained(
    c: &Connection,
    task: &str,
    raw: Option<String>,
) -> rusqlite::Result<Option<String>> {
    let authoritative: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task_run_heartbeat
         WHERE background_task_id=?1 AND run_observation_json IS NOT NULL)",
        [task],
        |r| r.get(0),
    )?;
    Ok(if authoritative {
        let (raw, _) = crate::mason_report_retry::split(raw.as_deref());
        let (raw, _, _) = crate::task_run_heartbeat::split_run_json(raw.as_deref());
        split(raw.as_deref()).0
    } else {
        raw
    })
}
