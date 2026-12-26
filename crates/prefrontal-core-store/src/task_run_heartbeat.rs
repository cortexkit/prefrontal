//! Run observations and freshness clocks live outside the wide task row. The task's
//! lifecycle state, and the row values that compare-and-swap task updates check, stay
//! on manager_task; an observation write changes neither.

use crate::task_read::{
    read_overlay_revision, read_revision, TaskReadKey, TaskReadRevision, TaskReadSnapshot,
};
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::ManagerTaskRecord;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::{borrow::Cow, collections::BTreeMap};

const ACTIVE_KEY: &str = "brocaLastActiveRun";

#[cfg(test)]
thread_local! { static HYDRATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_RUN_COMPARE: std::cell::RefCell<Option<Box<dyn FnOnce(&AlfonsoCoreStore)>>> = Default::default();
}

/// Runner routing, run identity and heartbeat timestamps without reconstructing
/// a full task record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunProjection {
    pub task_id: String,
    pub task_state: Option<String>,
    pub substrate: Option<String>,
    pub parent_directory: Option<String>,
    pub worktree_path: Option<String>,
    pub run_id: Option<String>,
    pub abort_initiated: bool,
    pub heartbeat: Option<TaskRunHeartbeat>,
}

/// The values a worker's open stream rechecks on each control frame, read by
/// [`AlfonsoCoreStore::task_run_state_by_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunState {
    pub task_state: Option<String>,
    pub abort_initiated: bool,
}

/// Whether the task's current run was asked to abort: the observation row's flag once
/// the run has an observation, otherwise the flag in the run document. Both task
/// run reads by session use this one expression so they cannot disagree.
macro_rules! abort_initiated_sql {
    () => {
        "CASE WHEN o.run_observation_json IS NOT NULL THEN o.abort_initiated
              WHEN json_valid(COALESCE(substrate_run_scan_json,substrate_run_json)) THEN
              json_extract(COALESCE(substrate_run_scan_json,substrate_run_json),'$.abort_initiated') END"
    };
}

// The observation view expands to a LEFT JOIN USING. Keep the plus on the
// parameter so clearing a cached statement's bindings does not expire its plan.
macro_rules! observation_by_session_sql {
    ($columns:literal) => {
        concat!(
            "SELECT ", $columns, ", ", abort_initiated_sql!(),
            " FROM manager_task t JOIN manager_task_run_observation o USING(background_task_id) WHERE session_id=+?1"
        )
    };
}

pub(crate) const TASK_RUN_STATE_BY_SESSION_SQL: &str = observation_by_session_sql!("task_state");
pub(crate) const TASK_RUN_PROJECTION_BY_SESSION_SQL: &str = observation_by_session_sql!(
    "t.background_task_id, task_state, substrate, parent_directory,
     CASE WHEN json_valid(worktree_json) THEN json_extract(worktree_json, '$.path') END,
     COALESCE(o.active_run_id,o.latest_run_id)"
);

impl AlfonsoCoreStore {
    /// Fresh full payload with overlays merged into a parsed run document. The
    /// compatibility string is not rebuilt for callers that immediately decode it.
    pub fn task_with_run_value(
        &self,
        task: &str,
    ) -> Result<Option<(ManagerTaskRecord, Option<Value>)>, CoreStoreError> {
        self.with_read(|c| {
            let task = c
                .prepare_cached("SELECT * FROM manager_task WHERE background_task_id=?1")?
                .query_row([task], |row| crate::payload_archive::full_task(c, row))
                .optional()?;
            task.map(|task| {
                hydrate_parsed(c, task).map(|parsed| {
                    let run = parsed.run_value();
                    (parsed.task, run)
                })
            })
            .transpose()
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn task_run_projection_by_session(
        &self,
        session: &str,
    ) -> Result<Option<TaskRunProjection>, CoreStoreError> {
        self.with_read(|c| {
            let task = c
                .prepare_cached(TASK_RUN_PROJECTION_BY_SESSION_SQL)?
                .query_row([session], |r| {
                    Ok(TaskRunProjection {
                        task_id: r.get(0)?,
                        task_state: r.get(1)?,
                        substrate: r.get(2)?,
                        parent_directory: r.get(3)?,
                        worktree_path: r.get(4)?,
                        run_id: r.get(5)?,
                        abort_initiated: r.get::<_, Option<bool>>(6)?.unwrap_or(false),
                        heartbeat: None,
                    })
                })
                .optional()?;
            task.map(|mut task| {
                task.heartbeat = read(c, &task.task_id)?;
                Ok(task)
            })
            .transpose()
        })
    }

    /// The two values of [`Self::task_run_projection_by_session`] that can change while a
    /// worker's stream is open: the task state and the abort flag. A stream checks them on
    /// every control frame. The substrate, parent directory and worktree path are fixed at
    /// launch, and the row stores them after the prompt, the routing JSON and the initial
    /// prompt, so leaving them out spares each frame the walk over those overflow pages.
    pub fn task_run_state_by_session(
        &self,
        session: &str,
    ) -> Result<Option<TaskRunState>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(TASK_RUN_STATE_BY_SESSION_SQL)?
                .query_row([session], |r| {
                    Ok(TaskRunState {
                        task_state: r.get(0)?,
                        abort_initiated: r.get::<_, Option<bool>>(1)?.unwrap_or(false),
                    })
                })
                .optional()
        })
    }

    /// Check whether any task is bound to the session with an existence query.
    pub fn has_task_session(&self, session: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached("SELECT EXISTS(SELECT 1 FROM manager_task WHERE session_id=?1)")?
                .query_row([session], |r| r.get(0))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunHeartbeat {
    pub(crate) run_observation_json: Option<String>,
    pub active_run_id: Option<String>,
    pub active_at: Option<i64>,
    pub last_active_status_at: Option<i64>,
    pub last_control_event_at: Option<i64>,
    pub model_content_run_id: Option<String>,
    pub last_model_content_at: Option<i64>,
    pub time_updated: i64,
}

fn read(c: &Connection, task: &str) -> rusqlite::Result<Option<TaskRunHeartbeat>> {
    c.prepare_cached(
        "SELECT active_run_id, active_at, last_active_status_at, time_updated, last_control_event_at,
                model_content_run_id, last_model_content_at, run_observation_json
         FROM manager_task_run_heartbeat WHERE background_task_id=?1",
    )?
    .query_row([task], |r| {
        Ok(TaskRunHeartbeat {
            active_run_id: r.get(0)?,
            active_at: r.get(1)?,
            last_active_status_at: r.get(2)?,
            time_updated: r.get(3)?,
            last_control_event_at: r.get(4)?,
            model_content_run_id: r.get(5)?,
            last_model_content_at: r.get(6)?,
            run_observation_json: r.get(7)?,
        })
    })
    .optional()
}

pub(crate) fn hydrate(
    c: &Connection,
    task: ManagerTaskRecord,
) -> rusqlite::Result<ManagerTaskRecord> {
    hydrate_parsed(c, task).map(ParsedTask::finish)
}

/// A task read with its run document's hydration overlays held as top-level
/// edits. Every overlay hydration applies (run observations, freshness clocks,
/// report retries) sets or removes one top-level key, so a read that needs only
/// the document's text patches those keys into the stored text at the top level
/// instead of building and re-serializing the whole document.
pub(crate) struct ParsedTask {
    pub task: ManagerTaskRecord,
    /// The overlay keys: `Some` sets the key, `None` removes it.
    edits: BTreeMap<String, Option<Value>>,
    /// Whether a heartbeat row or the retry table overlays the run. The overlay
    /// applies only when the stored run is a JSON object; any other run is left
    /// exactly as stored.
    pub serialize_run: bool,
}

#[cfg(any(test, feature = "test-support"))]
thread_local! { pub(crate) static RUN_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(any(test, feature = "test-support"))]
thread_local! { static RUN_WRITE_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { pub(crate) static RUN_VALUE_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Full run-document parses made by task reads on the calling thread, for tests
/// in dependent crates that bound how many whole-task reads a path makes.
#[cfg(feature = "test-support")]
pub fn run_parses_on_this_thread() -> usize {
    RUN_PARSES.with(std::cell::Cell::get)
}

/// Full incoming run-document parses on the store's text write path.
#[cfg(any(test, feature = "test-support"))]
pub fn run_write_parses_on_this_thread() -> usize {
    RUN_WRITE_PARSES.with(std::cell::Cell::get)
}

impl ParsedTask {
    pub(crate) fn new(task: ManagerTaskRecord) -> Self {
        #[cfg(any(test, feature = "test-support"))]
        if task.substrate_run_json.is_some() {
            RUN_PARSES.with(|count| count.set(count.get() + 1));
        }
        Self {
            task,
            edits: BTreeMap::new(),
            serialize_run: false,
        }
    }

    /// Set (`Some`) or remove (`None`) one top-level key of the hydrated run.
    /// A later edit of the same key replaces an earlier one, as it would on the
    /// parsed document.
    pub(crate) fn set_run_key(&mut self, key: &str, value: Option<Value>) {
        if self.task.substrate_run_json.is_some() {
            self.serialize_run = true;
            self.edits.insert(key.to_owned(), value);
        }
    }

    /// The stored observations replace every observation key of the run, as
    /// `task_run_observation::merge` does. Overlays that are not a JSON object
    /// leave the run unchanged.
    fn merge_observations(&mut self, observations: Option<&str>) {
        if let Some(Value::Object(observations)) =
            observations.and_then(|raw| serde_json::from_str(raw).ok())
        {
            for key in crate::task_run_observation::replaced_keys() {
                self.set_run_key(key, None);
            }
            for (key, value) in observations {
                self.set_run_key(&key, Some(value));
            }
        }
    }

    /// The hydrated run as a parsed document, for readers that use its fields.
    /// `None` when the stored run is missing or is not JSON.
    pub(crate) fn run_value(&self) -> Option<Value> {
        let mut run: Value = serde_json::from_str(self.task.substrate_run_json.as_deref()?).ok()?;
        #[cfg(test)]
        RUN_VALUE_BUILDS.with(|count| count.set(count.get() + 1));
        if let Some(root) = run.as_object_mut() {
            for (key, value) in &self.edits {
                match value {
                    Some(value) => root.insert(key.clone(), value.clone()),
                    None => root.remove(key),
                };
            }
        }
        Some(run)
    }

    /// The task with its hydrated run text. Only the top level of the stored run
    /// is split, into raw values; untouched keys are copied as stored, and the
    /// keys are written in the order a parsed document would write them.
    pub(crate) fn finish(mut self) -> ManagerTaskRecord {
        if self.serialize_run {
            if let Some(text) = self
                .task
                .substrate_run_json
                .as_deref()
                .and_then(|raw| patch_run_top_level(raw, &self.edits))
            {
                self.task.substrate_run_json = Some(text);
            }
        }
        self.task
    }
}

/// `raw` with `edits` applied to its top-level keys, or `None` when `raw` is not
/// a JSON object (such a run is never overlaid).
fn patch_run_top_level(raw: &str, edits: &BTreeMap<String, Option<Value>>) -> Option<String> {
    use serde_json::value::RawValue;
    let mut root: BTreeMap<String, &RawValue> = serde_json::from_str(raw).ok()?;
    let set = edits
        .iter()
        .filter_map(|(key, value)| {
            Some((key, serde_json::value::to_raw_value(value.as_ref()?).ok()?))
        })
        .collect::<Vec<_>>();
    for (key, value) in edits {
        if value.is_none() {
            root.remove(key);
        }
    }
    for (key, value) in &set {
        root.insert((*key).clone(), &**value);
    }
    serde_json::to_string(&root).ok()
}

pub(crate) fn hydrate_parsed(
    c: &Connection,
    task: ManagerTaskRecord,
) -> rusqlite::Result<ParsedTask> {
    let beat = read(c, &task.background_task_id)?;
    let mut parsed = ParsedTask::new(task);
    hydrate_with_beat(&mut parsed, beat);
    crate::mason_report_retry::hydrate_parsed(c, &mut parsed)?;
    Ok(parsed)
}

fn hydrate_with_beat(parsed: &mut ParsedTask, beat: Option<TaskRunHeartbeat>) {
    #[cfg(test)]
    HYDRATIONS.with(|count| count.set(count.get() + 1));
    if let Some(beat) = beat {
        let task = &mut parsed.task;
        if let (Some(run), Some(at)) = (beat.active_run_id, beat.active_at) {
            let mut progress: Value = task
                .progress_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok())
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            progress[ACTIVE_KEY] = json!({"runId": run, "at": at});
            task.progress_json = Some(progress.to_string());
        }
        // Public activity timestamps include observations, but the CAS token is
        // exclusively the version of the semantic task payload.
        task.time_updated = task.time_updated.max(beat.time_updated);
        parsed.merge_observations(beat.run_observation_json.as_deref());
        for (key, at) in [
            ("last_active_status_at", beat.last_active_status_at),
            ("last_control_event_at", beat.last_control_event_at),
        ] {
            parsed.set_run_key(key, at.map(|at| json!(at)));
        }
    }
}

/// Re-apply a changed heartbeat to a task that was already hydrated under the heartbeat
/// `before`, giving the task [`hydrate_parsed`] would build under `after`, without reading
/// the task row or parsing the run document. This holds only while the task row, its
/// retry rows and the observation overlay are unchanged, which the caller checks for the
/// row and retries; an ordinary status poll can change just the heartbeat's
/// clocks and active-run pair. `None` when the result can't be derived from the hydrated
/// task alone, and the caller then reads the task in full.
pub(crate) fn rehydrate_clocks(
    task: Cow<'_, ManagerTaskRecord>,
    before: &TaskRunHeartbeat,
    after: &TaskRunHeartbeat,
) -> Option<ManagerTaskRecord> {
    if before.run_observation_json != after.run_observation_json {
        return None;
    }
    rehydrate_heartbeat(task, before, after, false)
}

/// The caller has verified that only the heartbeat changed and that it contains
/// the observations and clocks just written by this reader.
pub(crate) fn rehydrate_written_overlay(
    task: &ManagerTaskRecord,
    before: Option<&TaskRunHeartbeat>,
    after: &TaskRunHeartbeat,
) -> Option<ManagerTaskRecord> {
    // The first heartbeat has nothing to undo in the hydrated task.
    let empty = TaskRunHeartbeat {
        run_observation_json: None,
        active_run_id: None,
        active_at: None,
        last_active_status_at: None,
        last_control_event_at: None,
        model_content_run_id: None,
        last_model_content_at: None,
        time_updated: i64::MIN,
    };
    rehydrate_heartbeat(Cow::Borrowed(task), before.unwrap_or(&empty), after, true)
}

fn rehydrate_heartbeat(
    task: Cow<'_, ManagerTaskRecord>,
    before: &TaskRunHeartbeat,
    after: &TaskRunHeartbeat,
    apply_observations: bool,
) -> Option<ManagerTaskRecord> {
    // Hydration keeps the larger of the row's time and the heartbeat's. A heartbeat time
    // that went back below the hydrated time is derivable only when the row's own time
    // was the larger one.
    let time_updated = if after.time_updated >= task.time_updated {
        after.time_updated
    } else if task.time_updated > before.time_updated {
        task.time_updated
    } else {
        return None;
    };
    let before_active = before.active_run_id.as_deref().zip(before.active_at);
    let after_active = after.active_run_id.as_deref().zip(after.active_at);
    let progress_json = if before_active != after_active {
        // Hydration replaced the row's own active-run entry with the earlier pair, so
        // the row's entry can't be restored from the hydrated task.
        let (run, at) = after_active?;
        let mut progress: Value = task
            .progress_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        progress[ACTIVE_KEY] = json!({"runId": run, "at": at});
        Some(progress.to_string())
    } else {
        None
    };
    let substrate_run_json = match task.substrate_run_json.as_deref() {
        Some(raw)
            if apply_observations
                || before.last_active_status_at != after.last_active_status_at
                || before.last_control_event_at != after.last_control_event_at =>
        {
            let mut edits = BTreeMap::from([
                (
                    "last_active_status_at".into(),
                    after.last_active_status_at.map(|at| json!(at)),
                ),
                (
                    "last_control_event_at".into(),
                    after.last_control_event_at.map(|at| json!(at)),
                ),
            ]);
            if apply_observations {
                for key in crate::task_run_observation::replaced_keys() {
                    edits.insert(key.into(), None);
                }
                let observations: serde_json::Map<String, Value> =
                    serde_json::from_str(after.run_observation_json.as_deref()?).ok()?;
                edits.extend(
                    observations
                        .into_iter()
                        .map(|(key, value)| (key, Some(value))),
                );
            }
            Some(patch_run_top_level(raw, &edits)?)
        }
        _ => None,
    };
    let mut task = match task {
        Cow::Owned(mut task) => {
            if let Some(run) = substrate_run_json {
                task.substrate_run_json = Some(run);
            }
            if let Some(progress) = progress_json {
                task.progress_json = Some(progress);
            }
            task
        }
        Cow::Borrowed(task) => task.clone_with_run_and_progress(
            substrate_run_json.or_else(|| task.substrate_run_json.clone()),
            progress_json.or_else(|| task.progress_json.clone()),
        ),
    };
    task.time_updated = time_updated;
    Some(task)
}

pub(crate) fn hydrate_many(
    c: &Connection,
    tasks: Vec<ManagerTaskRecord>,
) -> rusqlite::Result<Vec<ManagerTaskRecord>> {
    let mut beats = std::collections::HashMap::new();
    for chunk in tasks.chunks(500) {
        let marks = std::iter::repeat_n("?", chunk.len())
            .collect::<Vec<_>>()
            .join(",");
        let mut stmt = c.prepare(&format!(
            "SELECT background_task_id,active_run_id,active_at,last_active_status_at,time_updated,last_control_event_at,
                    model_content_run_id,last_model_content_at,run_observation_json
            FROM manager_task_run_heartbeat WHERE background_task_id IN ({marks})"
        ))?;
        let rows = stmt.query_map(
            rusqlite::params_from_iter(chunk.iter().map(|t| &t.background_task_id)),
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    TaskRunHeartbeat {
                        active_run_id: r.get(1)?,
                        active_at: r.get(2)?,
                        last_active_status_at: r.get(3)?,
                        time_updated: r.get(4)?,
                        last_control_event_at: r.get(5)?,
                        model_content_run_id: r.get(6)?,
                        last_model_content_at: r.get(7)?,
                        run_observation_json: r.get(8)?,
                    },
                ))
            },
        )?;
        for row in rows {
            let (id, beat) = row?;
            beats.insert(id, beat);
        }
    }
    let tasks = tasks
        .into_iter()
        .map(|task| {
            let beat = beats.remove(&task.background_task_id);
            let mut parsed = ParsedTask::new(task);
            hydrate_with_beat(&mut parsed, beat);
            parsed
        })
        .collect();
    crate::mason_report_retry::hydrate_many_parsed(c, tasks)
        .map(|tasks| tasks.into_iter().map(ParsedTask::finish).collect())
}

pub(crate) fn model_content_at(c: &Connection, task: &str) -> rusqlite::Result<Option<i64>> {
    c.query_row(
        "SELECT h.last_model_content_at FROM manager_task_run_heartbeat h
         JOIN manager_task_run_observation o ON o.background_task_id=h.background_task_id
         WHERE h.background_task_id=?1 AND h.model_content_run_id=
           COALESCE(o.active_run_id,o.latest_run_id)",
        [task],
        |r| r.get(0),
    )
    .optional()
    .map(Option::flatten)
}

pub(crate) fn without_active_at(raw: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(raw) else {
        return raw.into();
    };
    if value
        .get_mut(ACTIVE_KEY)
        .and_then(Value::as_object_mut)
        .and_then(|active| active.remove("at"))
        .is_some()
    {
        value.to_string()
    } else {
        raw.into()
    }
}

pub(crate) fn split_run_json(raw: Option<&str>) -> (Option<String>, Option<i64>, Option<i64>) {
    let Some(raw) = raw else {
        return (None, None, None);
    };
    let Ok(mut value) = serde_json::from_str::<Value>(raw) else {
        return (Some(raw.into()), None, None);
    };
    let activity = value.get("last_active_status_at").and_then(Value::as_i64);
    let control = value.get("last_control_event_at").and_then(Value::as_i64);
    if value.get("last_active_status_at").is_none() && value.get("last_control_event_at").is_none()
    {
        return (Some(raw.into()), None, None);
    }
    if let Some(root) = value.as_object_mut() {
        root.remove("last_active_status_at");
        root.remove("last_control_event_at");
    }
    (Some(value.to_string()), activity, control)
}

/// The run document attribution reads: the stored run with the write's
/// observations merged back in, as one JSON value.
fn observation_attribution(observations: Option<&str>) -> Value {
    let mut document = json!({});
    crate::task_run_observation::merge(&mut document, observations);
    document
}

fn compare_run_payload(
    c: &Connection,
    task: &str,
    raw: Option<&str>,
    incoming: Option<&Value>,
    incoming_digest: &str,
    stored_digest: Option<&str>,
) -> rusqlite::Result<(bool, String)> {
    // A stored digest always describes the stored body: every writer of the body
    // stores the new body's digest in the same transaction, and the invalidation
    // trigger clears it on any other change to the body. So a different digest
    // already proves a structural change, and reading, parsing and hashing the
    // stored body again would only confirm it. Only a row without a digest (one
    // written before digests existed, or changed by raw SQL) is compared in full.
    // A digest from an older digest scheme reads as a change once; that write
    // stores the current digest.
    if let Some(stored) = stored_digest {
        return Ok((stored != incoming_digest, stored.to_owned()));
    }
    let previous: Option<(Option<String>, Option<String>)> = c
        .query_row(
            "SELECT background_task_id,substrate_run_json,substrate_run_archive_sha256
             FROM manager_task WHERE background_task_id=?1",
            [task],
            |r| {
                Ok((
                    crate::payload_archive::task_column(
                        c,
                        r,
                        "substrate_run_json",
                        "substrate_run_archive_sha256",
                    )?,
                    r.get(2)?,
                ))
            },
        )
        .optional()?;
    let previous_raw = previous.as_ref().and_then(|(raw, _)| raw.as_deref());
    let removing_reference = raw.is_none()
        && previous
            .as_ref()
            .is_some_and(|(_, reference)| reference.is_some());
    let previous = previous_raw.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let same = previous_raw == raw
        || previous
            .as_ref()
            .zip(incoming)
            .is_some_and(|(previous, incoming)| {
                match (previous.as_object(), incoming.as_object()) {
                    (Some(previous), Some(incoming)) => {
                        previous
                            .iter()
                            .filter(|(key, _)| !is_run_overlay_key(key))
                            .all(|(key, value)| incoming.get(key) == Some(value))
                            && previous
                                .keys()
                                .filter(|key| !is_run_overlay_key(key))
                                .count()
                                == incoming
                                    .keys()
                                    .filter(|key| !is_run_overlay_key(key))
                                    .count()
                    }
                    _ => previous == incoming,
                }
            });
    let previous_digest = previous.map_or_else(
        || crate::task_run_observation::opaque_structure_digest(previous_raw),
        crate::task_run_observation::structural_value_digest,
    );
    Ok((removing_reference || !same, previous_digest))
}

pub(crate) fn write_activity(
    c: &Connection,
    task: &str,
    activity: Option<i64>,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(at) = activity {
        c.prepare_cached(
            "INSERT INTO manager_task_run_heartbeat(background_task_id,last_active_status_at,time_updated)
             SELECT background_task_id,?2,?3 FROM manager_task WHERE background_task_id=?1
             ON CONFLICT(background_task_id) DO UPDATE SET last_active_status_at=excluded.last_active_status_at,time_updated=excluded.time_updated
             WHERE last_active_status_at IS NOT excluded.last_active_status_at",
        )?
        .execute(params![task, at, now])?;
    } else {
        c.prepare_cached(
            "UPDATE manager_task_run_heartbeat SET last_active_status_at=NULL,time_updated=?2
            WHERE background_task_id=?1 AND last_active_status_at IS NOT NULL",
        )?
        .execute(params![task, now])?;
    }
    Ok(())
}

pub(crate) fn write_control_activity(
    c: &Connection,
    task: &str,
    control: Option<i64>,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(at) = control {
        c.prepare_cached(
            "INSERT INTO manager_task_run_heartbeat(background_task_id,last_control_event_at,time_updated)
             SELECT background_task_id,?2,?3 FROM manager_task WHERE background_task_id=?1
             ON CONFLICT(background_task_id) DO UPDATE SET last_control_event_at=excluded.last_control_event_at,time_updated=excluded.time_updated
             WHERE last_control_event_at IS NOT excluded.last_control_event_at",
        )?
        .execute(params![task, at, now])?;
    } else {
        c.prepare_cached(
            "UPDATE manager_task_run_heartbeat SET last_control_event_at=NULL,time_updated=?2
             WHERE background_task_id=?1 AND last_control_event_at IS NOT NULL",
        )?
        .execute(params![task, now])?;
    }
    Ok(())
}

// The partial live-set index bounds this pass to live tasks, not task history.
// CASE checks the heartbeat key before SQLite evaluates the legacy JSON.
const BACKFILL_SQL: &str = "INSERT OR IGNORE INTO manager_task_run_heartbeat
         (background_task_id, active_run_id, active_at, last_active_status_at, time_updated, last_control_event_at)
         SELECT background_task_id,
            CASE WHEN json_valid(progress_json) THEN CASE WHEN json_type(progress_json,'$.brocaLastActiveRun.runId')='text' THEN json_extract(progress_json,'$.brocaLastActiveRun.runId') END END,
            CASE WHEN json_valid(progress_json) THEN CASE WHEN json_type(progress_json,'$.brocaLastActiveRun.at')='integer' THEN json_extract(progress_json,'$.brocaLastActiveRun.at') END END,
            CASE WHEN json_valid(substrate_run_json) THEN CASE WHEN json_type(substrate_run_json,'$.last_active_status_at')='integer' THEN json_extract(substrate_run_json,'$.last_active_status_at') END END,
           time_updated,
            CASE WHEN json_valid(substrate_run_json) THEN CASE WHEN json_type(substrate_run_json,'$.last_control_event_at')='integer' THEN json_extract(substrate_run_json,'$.last_control_event_at') END END
         FROM manager_task AS task INDEXED BY manager_task_live_set_idx
         WHERE recovery_state != 'terminal'
           AND task_state NOT IN ('completed','error','cancelled','interrupt')
           AND CASE WHEN EXISTS (
                 SELECT 1 FROM manager_task_run_heartbeat beat WHERE beat.background_task_id=task.background_task_id
               ) THEN 0 ELSE
                 (CASE WHEN json_valid(progress_json) THEN json_type(progress_json,'$.brocaLastActiveRun.at')='integer' ELSE 0 END
                  OR CASE WHEN json_valid(substrate_run_json) THEN json_type(substrate_run_json,'$.last_active_status_at')='integer' OR json_type(substrate_run_json,'$.last_control_event_at')='integer' ELSE 0 END)
               END";

pub(crate) fn backfill(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(BACKFILL_SQL, [])
}

/// Whether `key` is a top-level run key stored beside the run rather than in it: a
/// run observation, one of the two freshness clocks, or the Mason report retries.
/// A caller that changed only these keys can write them with
/// [`AlfonsoCoreStore::set_task_run_overlay`].
pub fn is_run_overlay_key(key: &str) -> bool {
    crate::task_run_observation::KEYS.contains(&key)
        || matches!(
            key,
            "last_active_status_at" | "last_control_event_at" | "mason_report_retries"
        )
}

type RunOverlay = (
    Option<std::collections::BTreeMap<String, crate::mason_report_retry::MasonReportRetry>>,
    Option<i64>,
    Option<i64>,
    String,
);

/// Take the overlay keys out of a run object: the Mason report retries, the
/// activity and control clocks, and the run observations as their stored text.
fn split_run_overlay(root: &mut serde_json::Map<String, Value>) -> RunOverlay {
    let activity = root.get("last_active_status_at").and_then(Value::as_i64);
    let control = root.get("last_control_event_at").and_then(Value::as_i64);
    let retries = serde_json::from_value(
        root.remove("mason_report_retries")
            .unwrap_or_else(|| json!({})),
    )
    .ok();
    root.remove("last_active_status_at");
    root.remove("last_control_event_at");
    let mut overlay = serde_json::Map::new();
    for key in crate::task_run_observation::KEYS {
        if let Some(value) = root.remove(*key) {
            overlay.insert((*key).into(), value);
        }
    }
    (
        retries,
        activity,
        control,
        Value::Object(overlay).to_string(),
    )
}

impl AlfonsoCoreStore {
    /// First-use boot cost, captured during open before later passes can warm the
    /// heartbeat backfill. Read-only handles do not run a backfill.
    pub fn task_run_heartbeat_boot_report(&self) -> Option<(usize, std::time::Duration)> {
        self.task_run_heartbeat_backfill
    }

    /// Record output in the narrow heartbeat row without changing task JSON,
    /// lifecycle compare-and-swap versions, or board generations. Only the current run may write.
    pub fn record_worker_model_content(
        &self,
        task_id: &str,
        run_id: &str,
        at: i64,
    ) -> Result<(), String> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task_run_heartbeat(background_task_id,model_content_run_id,last_model_content_at,time_updated)
                  SELECT t.background_task_id,?2,?3,?3 FROM manager_task t
                  JOIN manager_task_run_observation o USING(background_task_id)
                  WHERE t.background_task_id=?1 AND t.substrate='broca'
                   AND COALESCE(o.active_run_id,o.latest_run_id)=?2
                 ON CONFLICT(background_task_id) DO UPDATE SET
                  model_content_run_id=excluded.model_content_run_id,last_model_content_at=excluded.last_model_content_at,
                  time_updated=MAX(time_updated,excluded.time_updated)
                 WHERE model_content_run_id IS NOT excluded.model_content_run_id
                    OR last_model_content_at IS NULL OR last_model_content_at<excluded.last_model_content_at",
                params![task_id, run_id, at],
            )?;
            Ok(())
        }).map_err(|error| error.to_string())
    }

    pub fn worker_model_content_at(&self, task: &str) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|c| model_content_at(c, task))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn set_task_run_observation(
        &self,
        task: &str,
        raw: Option<&str>,
        active: Option<(&str, i64)>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let mut document = raw.and_then(|raw| {
            #[cfg(any(test, feature = "test-support"))]
            RUN_WRITE_PARSES.with(|count| count.set(count.get() + 1));
            serde_json::from_str::<Value>(raw).ok()
        });
        if document
            .as_ref()
            .is_some_and(|value| value.get("_core_archive_projection").is_some())
        {
            return Err(CoreStoreError::new(
                "this write carries the slim summary of an archived run, not its full record; refusing it so the archived record isn't replaced".into(),
            ));
        }
        let (retries, activity, control, observations, retained) = match document.as_mut() {
            Some(Value::Object(root)) => {
                let (retries, activity, control, observations) = split_run_overlay(root);
                let retained = document.as_ref().map(Value::to_string);
                (retries, activity, control, Some(observations), retained)
            }
            _ if raw.is_none() => (
                Some(Default::default()),
                None,
                None,
                Some("{}".into()),
                None,
            ),
            _ => (None, None, None, None, raw.map(str::to_owned)),
        };
        let incoming_digest = if let Some(value) = document.as_mut() {
            value.sort_all_objects();
            let digest =
                crate::task_run_observation::serialized_structure_digest(&value.to_string());
            crate::task_run_observation::merge(value, observations.as_deref());
            digest
        } else {
            crate::task_run_observation::opaque_structure_digest(raw)
        };
        self.persist_run_observation(
            task,
            retained,
            retries,
            activity,
            control,
            observations.as_deref(),
            Some(incoming_digest),
            active,
            now,
            document,
            None,
        )
        .map(|_| ())
    }

    /// Persist a document already decoded by a locked run-state operation, without
    /// encoding and reparsing the full compatibility document between overlays.
    pub fn set_task_run_value(
        &self,
        task: &str,
        value: Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.persist_task_run_value(task, None, value, None, now)
    }

    /// The caller holds its run-state lock and supplies the value it just read.
    /// Changes confined to run observations, retry counters and freshness clocks
    /// need neither a structural hash nor a retained-payload write.
    pub fn set_task_run_value_if_changed(
        &self,
        task: &str,
        previous: Value,
        value: Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if value.get("_core_archive_projection").is_some() {
            return Err(CoreStoreError::new("this write carries the slim summary of an archived run, not its full record; refusing it so the archived record isn't replaced".into()));
        }
        if previous == value {
            return Ok(());
        }
        self.persist_task_run_value(task, Some(previous), value, None, now)
    }

    /// Persist a run edit the caller knows stayed inside the run overlay: `overlay`
    /// holds every overlay key (see [`is_run_overlay_key`]) as serializing the whole
    /// edited run would write it, and no other key. The rest of the stored run is
    /// neither read, compared nor rewritten, which is what a runner control frame
    /// inside a running step needs on every tool call.
    pub fn set_task_run_overlay(
        &self,
        task: &str,
        overlay: Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.write_task_run_overlay(task, overlay, now, None, false)
            .map(|_| ())
    }

    /// Keep a reader's decoded run reusable after its own overlay write. If
    /// another writer changed the retained row, retries or the written overlay,
    /// the write still succeeded but the caller must not relabel its old decode.
    pub fn set_task_run_overlay_and_refresh(
        &self,
        prior_revision: &TaskReadRevision,
        prior_task: &ManagerTaskRecord,
        overlay: Value,
        now: i64,
    ) -> Result<Option<TaskReadSnapshot>, CoreStoreError> {
        self.write_task_run_overlay(
            &prior_task.background_task_id,
            overlay,
            now,
            Some((prior_revision, prior_task)),
            false,
        )
        .map(|(_, snapshot)| snapshot)
    }

    /// A delayed write must not overwrite observations read before another writer
    /// moved the task, run or clocks. False means the caller must read again.
    pub fn set_task_run_overlay_if_current(
        &self,
        prior_revision: &TaskReadRevision,
        prior_task: &ManagerTaskRecord,
        overlay: Value,
        now: i64,
    ) -> Result<(bool, Option<TaskReadSnapshot>), CoreStoreError> {
        self.write_task_run_overlay(
            &prior_task.background_task_id,
            overlay,
            now,
            Some((prior_revision, prior_task)),
            true,
        )
    }

    fn write_task_run_overlay(
        &self,
        task: &str,
        overlay: Value,
        now: i64,
        prior: Option<(&TaskReadRevision, &ManagerTaskRecord)>,
        require_current: bool,
    ) -> Result<(bool, Option<TaskReadSnapshot>), CoreStoreError> {
        let Value::Object(mut root) = overlay else {
            return Err(CoreStoreError::new(
                "a run overlay write needs a JSON object".into(),
            ));
        };
        if let Some(key) = root.keys().find(|key| !is_run_overlay_key(key)) {
            return Err(CoreStoreError::new(format!(
                "a run overlay write can't carry {key}, which belongs to the stored run"
            )));
        }
        let (retries, activity, control, observations) = split_run_overlay(&mut root);
        let (current, revision) = self.persist_run_observation(
            task,
            None,
            retries,
            activity,
            control,
            Some(&observations),
            None,
            None,
            now,
            None,
            prior.map(|(revision, _)| (revision, require_current)),
        )?;
        let snapshot = prior
            .zip(revision)
            .and_then(|((prior_revision, prior_task), revision)| {
                prior_revision.with_written_overlay(
                    prior_task,
                    revision,
                    observations,
                    activity,
                    control,
                )
            });
        Ok((current, snapshot))
    }

    /// A worker status poll's write: `previous` is the run the poll read under its run-state
    /// lock, `value` that run after folding in Broca's status, and `active` the active-run
    /// heartbeat the poll proved, as [`Self::set_task_run_observation`] takes it. A poll that
    /// changed only observations, clocks or that heartbeat neither re-serializes nor hashes
    /// the retained run document, which is most polls of a live worker.
    pub fn set_task_run_poll_value(
        &self,
        task: &str,
        previous: Value,
        value: Value,
        active: Option<(&str, i64)>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if value.get("_core_archive_projection").is_some() {
            return Err(CoreStoreError::new("this write carries the slim summary of an archived run, not its full record; refusing it so the archived record isn't replaced".into()));
        }
        if previous == value && active.is_none() {
            return Ok(());
        }
        self.persist_task_run_value(task, Some(previous), value, active, now)
    }

    fn persist_task_run_value(
        &self,
        task: &str,
        previous: Option<Value>,
        mut value: Value,
        active: Option<(&str, i64)>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if value.get("_core_archive_projection").is_some() {
            return Err(CoreStoreError::new(
                "this run state is the short copy an archived task keeps, so it can't replace the full one".into(),
            ));
        }
        let (retries, activity, control, observations) = match value.as_object_mut() {
            Some(root) => {
                let (retries, activity, control, observations) = split_run_overlay(root);
                (retries, activity, control, Some(observations))
            }
            None => (None, None, None, None),
        };
        let structural_changed = previous.is_none_or(|mut previous| {
            if let Some(root) = previous.as_object_mut() {
                for key in crate::task_run_observation::KEYS.iter().copied().chain([
                    "mason_report_retries",
                    "last_active_status_at",
                    "last_control_event_at",
                ]) {
                    root.remove(key);
                }
            }
            previous != value
        });
        let (raw, incoming_digest, attribution) = if structural_changed {
            value.sort_all_objects();
            let raw = value.to_string();
            let digest = crate::task_run_observation::serialized_structure_digest(&raw);
            crate::task_run_observation::merge(&mut value, observations.as_deref());
            (Some(raw), Some(digest), Some(value))
        } else {
            (None, None, None)
        };
        self.persist_run_observation(
            task,
            raw,
            retries,
            activity,
            control,
            observations.as_deref(),
            incoming_digest,
            active,
            now,
            attribution,
            None,
        )
        .map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_run_observation(
        &self,
        task: &str,
        raw: Option<String>,
        retries: Option<
            std::collections::BTreeMap<String, crate::mason_report_retry::MasonReportRetry>,
        >,
        activity: Option<i64>,
        control: Option<i64>,
        observations: Option<&str>,
        incoming_digest: Option<String>,
        active: Option<(&str, i64)>,
        now: i64,
        mut attribution_doc: Option<Value>,
        refresh: Option<(&TaskReadRevision, bool)>,
    ) -> Result<(bool, Option<TaskReadRevision>), CoreStoreError> {
        use prefrontal_core::write_ledger::{current_store_label, with_store_label};
        enum Write {
            Conflict,
            Committed {
                wakes_inbox: bool,
                overlay_revision: Option<TaskReadRevision>,
            },
        }
        let expected = refresh
            .filter(|(_, fenced)| *fenced)
            .map(|(revision, _)| revision);
        let parent = current_store_label()
            .map(|label| format!("{label}:"))
            .unwrap_or_default();
        let mut replace_payload = None;
        // A structural write already supplies its decoded run for attribution.
        // An overlay-only write only needs the observations it is changing.
        let incoming_is_json = attribution_doc.is_some();
        let first_send_confirmed =
            crate::task_run_observation::first_send_confirmation(attribution_doc.as_ref());
        loop {
            // The narrow digest avoids fetching the wide record for ordinary polls.
            // Legacy rows fall back to the full comparison and initialize lazily.
            let (
                payload_changed,
                clocks_changed,
                retries_changed,
                observations_changed,
                refresh_heartbeat,
                digest_missing,
                previous_digest,
                revision,
                facts_to_record,
                no_op,
            ) = with_store_label(format!("{parent}task_run_observation.compare"), || {
                self.with_read(|c| {
            let task_row = c
                .prepare_cached(
                    "SELECT t.task_state,s.structural_sha256 FROM manager_task t
                     LEFT JOIN manager_task_run_structure s USING(background_task_id)
                     WHERE t.background_task_id=+?1",
                )?
                .query_row(
                    [task],
                    |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<String>>(1)?)),
                )
                .optional()?;
            let stored_digest = task_row.as_ref().and_then(|(_, digest)| digest.as_deref());
            let digest_missing = incoming_digest.is_some() && task_row.is_some() && stored_digest.is_none();
            let (payload_changed, previous_digest) = if let Some(digest) = &incoming_digest {
                 compare_run_payload(c, task, raw.as_deref(), attribution_doc.as_ref().filter(|_| incoming_is_json), digest, stored_digest)?
            } else { (false, String::new()) };
            // A clock-only legacy poll may initialize a digest, but never acquires
            // permission to replace the payload if a competing writer advances it.
            let payload_changed = *replace_payload.get_or_insert(payload_changed) && payload_changed;
            let revision = crate::task_run_observation::run_revision(c, task)?;
            let beat = read(c, task)?;
            let mut combined = false;
            let mut active_changed = false;
            if let Some((run, at)) = active {
                if task_row.as_ref().and_then(|(state, _)| state.as_deref()) == Some("running") {
                    combined = beat.as_ref().is_some_and(|beat| {
                        beat.active_run_id.as_deref() == Some(run)
                            && beat.active_at == Some(at)
                            && activity.is_none_or(|at| beat.last_active_status_at == Some(at))
                    });
                    if !combined {
                        let paused: bool = c.prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)",
                        )?.query_row([task], |r| r.get(0))?;
                        active_changed = !paused;
                        combined = active_changed;
                    }
                }
            }
            let activity_changed = !combined
                && beat.as_ref().and_then(|beat| beat.last_active_status_at) != activity
                && (activity.is_none() || task_row.is_some());
            let control_changed = beat.as_ref().and_then(|beat| beat.last_control_event_at) != control
                && (control.is_none() || task_row.is_some());
            let retries_changed = crate::mason_report_retry::changed(c, task, retries.as_ref())?;
             let previous = beat.as_ref().and_then(|beat| beat.run_observation_json.as_deref());
               let merged = observations.and_then(|raw| crate::task_run_observation::preserve_mason_bookkeeping(previous, raw));
               let observations = merged.as_deref().or(observations);
               let observations_changed = observations.is_some_and(|raw| previous != Some(raw));
             let clocks_changed = active_changed || activity_changed || control_changed;
             // Probing for a missed completion is not worker activity. In particular,
             // it must not postpone the stale-row transcript sweep that follows it.
              let refresh_heartbeat = clocks_changed || (observations_changed && observations
                 .is_some_and(|raw| crate::task_run_observation::differs_beyond_terminal_probe(previous, raw)));
             // An observation-only update with unchanged active/latest IDs names no
             // new runs. Missing facts left by another write can be picked up when
             // the run payload or IDs change.
              let facts_to_record = if payload_changed || observations_changed {
                  let doc: &Value = attribution_doc.get_or_insert_with(|| {
                       observation_attribution(observations)
                 });
                 if payload_changed || crate::task_run_observation::attribution_runs_changed(previous, doc) {
                     Some(crate::attribution::task_facts_to_record(c, task, Some(doc), now)?)
                 } else {
                     None
                 }
             } else {
                 None
             };
              let no_op = !(payload_changed || clocks_changed || retries_changed || observations_changed || digest_missing);
              let no_op = no_op.then(|| {
                  // The comparison has already seen these observations in this snapshot.
                   (merged.is_none() && refresh.is_some()).then(|| read_overlay_revision(c, task).ok().flatten()).flatten()
              });
              Ok((payload_changed, clocks_changed, retries_changed, observations_changed, refresh_heartbeat, digest_missing, previous_digest, revision, facts_to_record, no_op))
        })
            })?;
            if let Some(revision) = no_op {
                return Ok((true, revision));
            }
            let step = if payload_changed { "structural" } else { "hot" };
            #[cfg(test)]
            AFTER_RUN_COMPARE.with(|hook| {
                if let Some(hook) = hook.take() {
                    hook(self);
                }
            });
            let committed =
                with_store_label(format!("{parent}task_run_observation.{step}"), || {
                    self.with_conn(|c| {
                         let tx = crate::board_generations::transaction(c)?;
                         if let Some(expected) = expected {
                             if read_revision(&tx, TaskReadKey::Id(task))?.as_ref() != Some(expected) {
                                return Ok(Some(Write::Conflict));
                            }
                        }
                        if (payload_changed || digest_missing)
                            && crate::task_run_observation::run_revision(&tx, task)? != revision
                        {
                             // Recompute on a reader, not while holding the writer. The
                             // token also fences raw SQL and archive-reference changes.
                             return Ok(None);
                         }
                         // Compare against the transaction's prior overlay, not the reader's:
                         // another control frame can commit between the comparison and write.
                          let new_overlay = observations.filter(|_| observations_changed);
                           let previous = if new_overlay.is_some()
                               || (refresh.is_some() && new_overlay.is_none() && expected.is_none())
                           {
                               crate::task_run_observation::stored_observations(&tx, task)?
                           } else {
                               None
                           };
                           let merged = new_overlay.and_then(|raw| crate::task_run_observation::preserve_mason_bookkeeping(previous.as_deref(), raw));
                           let new_overlay = merged.as_deref().or(new_overlay);
                          let run_changed = new_overlay.filter(|_| !payload_changed).is_some_and(|next| {
                              crate::task_run_observation::inbox_run_changed(previous.as_deref(), next)
                          });
                         let mut overlay_written = false;
                         if active.is_none() && (observations_changed || clocks_changed) {
                             overlay_written = tx.prepare_cached(
                                "INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,last_active_status_at,last_control_event_at,time_updated)
                                  SELECT background_task_id,?2,?3,?4,CASE WHEN ?6 THEN ?5 ELSE time_updated END
                                    FROM manager_task WHERE background_task_id=?1
                                 ON CONFLICT(background_task_id) DO UPDATE SET
                                  run_observation_json=CASE WHEN ?2 IS NOT NULL THEN excluded.run_observation_json ELSE run_observation_json END,
                                   last_active_status_at=excluded.last_active_status_at,last_control_event_at=excluded.last_control_event_at,
                                   time_updated=CASE WHEN ?6 THEN excluded.time_updated ELSE manager_task_run_heartbeat.time_updated END
                                 WHERE (?2 IS NOT NULL AND run_observation_json IS NOT ?2)
                                     OR last_active_status_at IS NOT ?3 OR last_control_event_at IS NOT ?4",
                             )?.execute(params![task, new_overlay, activity, control, now, refresh_heartbeat])? != 0;
                          } else if let Some(new_overlay) = new_overlay {
                               overlay_written = crate::task_run_observation::replace_observations(
                                  &tx,
                                  task,
                                  new_overlay,
                                 now,
                            )?;
                        }
                        if retries_changed {
                            crate::mason_report_retry::replace(&tx, task, retries.as_ref(), now)?;
                        }
                        if payload_changed || digest_missing {
                            let digest = if payload_changed {
                                write_run_structure(&tx, task, raw.as_deref(), now, first_send_confirmed)?;
                                incoming_digest.as_ref().expect("structural change has a digest")
                            } else {
                                &previous_digest
                            };
                            crate::task_run_observation::remember_structure(&tx, task, digest)?;
                        }
                        if active.is_some() {
                        let combined = if let Some((run, at)) = active {
                            persist_active(
                                &tx,
                                task,
                                Some(&json!({"runId":run,"at":at})),
                                activity,
                                now,
                            )?
                        } else {
                            false
                        };
                        if !combined {
                            write_activity(&tx, task, activity, now)?;
                        }
                        write_control_activity(&tx, task, control, now)?;
                        }
                          if payload_changed || observations_changed {
                               let attribution: &Value = attribution_doc.get_or_insert_with(|| {
                                  observation_attribution(observations)
                            });
                            if payload_changed {
                                crate::mason_report_retry::project_accepted_submission(&tx, task, attribution)?;
                            } else if let Some(run) = crate::mason_report_retry::current_run_id(attribution) {
                                crate::mason_report_retry::clear_accepted_submission(&tx, task, Some(run))?;
                            }
                         }
                         if let Some(facts) = facts_to_record.as_ref() {
                             if !facts.record(&tx, task, now)? {
                                 return Ok(None);
                             }
                         }
                          // The upsert either set the observation text or found it already equal.
                          // If this write touched only clocks/retries, verify what it actually kept.
                          let overlay_revision = refresh.and_then(|_| {
                              let kept = expected.map_or(previous.as_deref(), TaskReadRevision::run_observation_json);
                               // A concurrent bookkeeping write may have changed the text.
                               // Do not hand back a snapshot labeled with the caller's older overlay.
                               if merged.is_none() && (new_overlay.is_some() || kept == observations) {
                                  read_overlay_revision(&tx, task).ok().flatten()
                              } else {
                                  None
                              }
                          });
                          tx.commit()?;
                          Ok(Some(Write::Committed { wakes_inbox: overlay_written && run_changed, overlay_revision }))
                     })
                 })
                 .map_err(|e| CoreStoreError::new(e.to_string()))?;
            match committed {
                Some(Write::Conflict) => return Ok((false, None)),
                Some(Write::Committed {
                    wakes_inbox,
                    overlay_revision,
                }) => {
                    if wakes_inbox {
                        self.background_pass_changed(crate::background_pass::PassOwner::Inbox)?;
                    }
                    return Ok((true, overlay_revision));
                }
                None => continue,
            }
        }
    }

    pub fn task_active_run_progress(&self, task: &str) -> Result<Option<String>, CoreStoreError> {
        Ok(self.task_run_heartbeat(task)?.and_then(|beat| {
            Some(
                json!({
                    ACTIVE_KEY: {"runId": beat.active_run_id?, "at": beat.active_at?}
                })
                .to_string(),
            )
        }))
    }

    pub fn task_run_heartbeat(
        &self,
        task: &str,
    ) -> Result<Option<TaskRunHeartbeat>, CoreStoreError> {
        self.with_read(|c| read(c, task))
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn backfill_task_run_heartbeats(&self) -> Result<usize, CoreStoreError> {
        self.with_conn(backfill)
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// Persist the active-run observation atomically with any run-identity change.
    /// A timestamp-only poll never changes the task CAS version. The write lock
    /// and the owner-pause predicate fence lifecycle changes exactly as progress CAS does.
    pub fn persist_task_active_run(
        &self,
        task: &str,
        value: Option<&Value>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        // Most active polls repeat the stored observation. Decide that on a
        // reader so an unchanged poll never waits for or holds the writer.
        if let ActiveCheck::Done(applied) = self
            .with_read(|c| check_active(c, task, value, None))
            .map_err(|e| CoreStoreError::new(e.to_string()))?
        {
            return Ok(applied);
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let applied = persist_active(&tx, task, value, None, now)?;
            tx.commit()?;
            Ok(applied)
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }
}

/// Whether an active-run observation still needs a write.
enum ActiveCheck {
    /// Nothing to write; the value is what `persist_active` returns.
    Done(bool),
    /// The observation differs from the stored heartbeat (shown here).
    Write(Option<TaskRunHeartbeat>),
}

fn check_active(
    conn: &Connection,
    task: &str,
    value: Option<&Value>,
    activity: Option<i64>,
) -> rusqlite::Result<ActiveCheck> {
    let state: Option<String> = conn
        .prepare_cached("SELECT task_state FROM manager_task WHERE background_task_id=?1")?
        .query_row([task], |r| r.get(0))
        .optional()?
        .flatten();
    if state.as_deref() != Some("running") {
        return Ok(ActiveCheck::Done(false));
    }
    let old = read(conn, task)?;
    let run = value.and_then(|v| v["runId"].as_str());
    let at = value.and_then(|v| v["at"].as_i64());
    if old.as_ref().is_some_and(|b| {
        b.active_run_id.as_deref() == run
            && b.active_at == at
            && activity.is_none_or(|at| b.last_active_status_at == Some(at))
    }) {
        return Ok(ActiveCheck::Done(true));
    }
    Ok(ActiveCheck::Write(old))
}

fn persist_active(
    tx: &Connection,
    task: &str,
    value: Option<&Value>,
    activity: Option<i64>,
    now: i64,
) -> rusqlite::Result<bool> {
    let old = match check_active(tx, task, value, activity)? {
        ActiveCheck::Done(applied) => return Ok(applied),
        ActiveCheck::Write(old) => old,
    };
    let run = value.and_then(|v| v["runId"].as_str());
    let at = value.and_then(|v| v["at"].as_i64());
    let paused: bool = tx
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)")?
        .query_row([task], |r| r.get(0))?;
    if paused {
        return Ok(false);
    }
    if old.as_ref().and_then(|b| b.active_run_id.as_deref()) != run {
        tx.execute(
                "UPDATE manager_task SET progress_json=CASE WHEN ?2 IS NULL THEN json_remove(CASE WHEN json_valid(progress_json) THEN CASE WHEN json_type(progress_json)='object' THEN progress_json ELSE '{}' END ELSE '{}' END,'$.brocaLastActiveRun')
                 ELSE json_set(CASE WHEN json_valid(progress_json) THEN CASE WHEN json_type(progress_json)='object' THEN progress_json ELSE '{}' END ELSE '{}' END,'$.brocaLastActiveRun',json_object('runId',?2)) END,
                 row_version=row_version+1, time_updated=?3
                 WHERE background_task_id=?1 AND
                 (CASE WHEN json_valid(progress_json) THEN json_extract(progress_json,'$.brocaLastActiveRun.runId') END) IS NOT ?2",
                params![task, run, now],
            )?;
    }
    tx.prepare_cached(
        "INSERT INTO manager_task_run_heartbeat(background_task_id,active_run_id,active_at,time_updated,last_active_status_at) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(background_task_id) DO UPDATE SET active_run_id=excluded.active_run_id,active_at=excluded.active_at,time_updated=excluded.time_updated,
         last_active_status_at=COALESCE(excluded.last_active_status_at,last_active_status_at)",
    )?
    .execute(params![task, run, at, now, activity])?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};

    fn store(label: &str) -> AlfonsoCoreStore {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "heartbeat-{label}-{}-{nanos}.sqlite",
            std::process::id()
        ));
        crate::open_migrated_for_tests(&crate::dev_descriptor(label, path.to_string_lossy()))
            .unwrap()
    }

    fn seed(store: &AlfonsoCoreStore) {
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,time_created,time_updated,progress_json,substrate_run_json)
             VALUES('task','running','running','live',1,2,'{\"brocaLastActiveRun\":{\"runId\":\"run-a\",\"at\":100}}','{\"last_active_status_at\":110}');"
        )).unwrap();
    }

    #[test]
    fn unchanged_active_poll_takes_no_writer() {
        let store = store("unchanged-active");
        seed(&store);
        let poll = json!({"runId":"run-a","at":120});
        assert!(store
            .persist_task_active_run("task", Some(&poll), 120)
            .unwrap());
        let before = store.writer_access_call_count();
        assert!(store
            .persist_task_active_run("task", Some(&poll), 121)
            .unwrap());
        assert_eq!(
            store.writer_access_call_count() - before,
            0,
            "a repeated active poll entered the writer"
        );
        // A changed observation still reaches the writer and is stored.
        let later = json!({"runId":"run-a","at":130});
        assert!(store
            .persist_task_active_run("task", Some(&later), 130)
            .unwrap());
        let stored = store.with_read(|c| read(c, "task")).unwrap().unwrap();
        assert_eq!(stored.active_at, Some(130));
    }

    #[test]
    fn typed_run_projection_reads_identity_and_clocks_without_full_task_hydration() {
        let store = store("projection");
        seed(&store);
        store.with_conn(|c| c.execute_batch("UPDATE manager_task SET session_id='worker',substrate='broca',
            parent_directory='/parent',worktree_json='{\"path\":\"/worktree\"}',
            substrate_run_json='{\"active_run_id\":\"active\",\"latest_run_id\":\"later\",\"abort_initiated\":true}';")).unwrap();
        store
            .persist_task_active_run("task", Some(&json!({"runId":"clock-run", "at":123})), 124)
            .unwrap();
        HYDRATIONS.with(|count| count.set(0));
        let projection = store
            .task_run_projection_by_session("worker")
            .unwrap()
            .unwrap();
        assert_eq!(projection.task_id, "task");
        assert_eq!(projection.task_state.as_deref(), Some("running"));
        assert_eq!(projection.substrate.as_deref(), Some("broca"));
        assert_eq!(projection.parent_directory.as_deref(), Some("/parent"));
        assert_eq!(projection.worktree_path.as_deref(), Some("/worktree"));
        assert_eq!(
            projection.run_id.as_deref(),
            Some("active"),
            "run identity is semantic, not the latest heartbeat's run"
        );
        assert!(projection.abort_initiated);
        assert_eq!(projection.heartbeat.unwrap().active_at, Some(123));
        assert!(store.has_task_session("worker").unwrap());
        assert!(!store.has_task_session("missing").unwrap());
        assert!(store
            .task_run_projection_by_session("missing")
            .unwrap()
            .is_none());
        HYDRATIONS.with(|count| assert_eq!(count.get(), 0));
        store.get_task("task").unwrap().unwrap();
        HYDRATIONS
            .with(|count| assert_eq!(count.get(), 1, "the counter must detect a full-task read"));
        store
            .with_conn(|c| {
                c.execute_batch(
                    "UPDATE manager_task SET substrate_run_json='not-json',worktree_json=NULL;",
                )
            })
            .unwrap();
        let projection = store
            .task_run_projection_by_session("worker")
            .unwrap()
            .unwrap();
        assert!(!projection.abort_initiated);
        assert!(projection.run_id.is_none());
    }

    /// The per-frame read gives the task state and abort flag the full projection gives,
    /// in every abort source, and reads none of the launch-time columns that sit behind
    /// the prompt, the routing JSON and the initial prompt.
    #[test]
    fn run_state_matches_the_projection_and_skips_launch_time_columns() {
        let store = store("run-state");
        seed(&store);
        store
            .with_conn(|c| {
                c.execute_batch(
                    "UPDATE manager_task SET session_id='worker',substrate='broca',
            parent_directory='/parent',worktree_json='{\"path\":\"/worktree\"}',
            substrate_run_json='{\"active_run_id\":\"active\",\"abort_initiated\":true}';",
                )
            })
            .unwrap();
        store
            .persist_task_active_run("task", Some(&json!({"runId":"clock-run", "at":123})), 124)
            .unwrap();
        let same = |label: &str| {
            let projection = store
                .task_run_projection_by_session("worker")
                .unwrap()
                .unwrap();
            let state = store.task_run_state_by_session("worker").unwrap().unwrap();
            assert_eq!(
                (state.task_state.clone(), state.abort_initiated),
                (projection.task_state, projection.abort_initiated),
                "{label}"
            );
            state
        };
        // Abort flag from the run document: the heartbeat has no observation yet.
        assert!(same("run document").abort_initiated);
        // Abort flag from the observation row once there is one.
        for (observation, aborted) in [
            (r#"{"abort_initiated":false}"#, false),
            (r#"{"abort_initiated":true}"#, true),
        ] {
            store
                .with_conn(|c| {
                    c.execute(
                        "UPDATE manager_task_run_heartbeat SET run_observation_json=?1 WHERE background_task_id='task'",
                        [observation],
                    )
                })
                .unwrap();
            assert_eq!(same(observation).abort_initiated, aborted);
        }
        store
            .with_conn(|c| c.execute_batch("UPDATE manager_task SET task_state='completed'"))
            .unwrap();
        assert_eq!(same("terminal").task_state.as_deref(), Some("completed"));
        assert!(store
            .task_run_state_by_session("missing")
            .unwrap()
            .is_none());

        let (columns, read) = store
            .with_read(|c| {
                let columns = c
                    .prepare("PRAGMA table_info(manager_task)")?
                    .query_map([], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let root: i64 = c.query_row(
                    "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='manager_task'",
                    [],
                    |row| row.get(0),
                )?;
                let program = c
                    .prepare(&format!("EXPLAIN {TASK_RUN_STATE_BY_SESSION_SQL}"))?
                    .query_map(["worker"], |row| {
                        Ok((
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let cursors: Vec<i64> = program
                    .iter()
                    .filter(|(op, _, page)| op == "OpenRead" && *page == root)
                    .map(|(_, cursor, _)| *cursor)
                    .collect();
                let read: std::collections::BTreeSet<i64> = program
                    .iter()
                    .filter(|(op, cursor, _)| op == "Column" && cursors.contains(cursor))
                    .map(|(_, _, column)| *column)
                    .collect();
                Ok((columns, read))
            })
            .unwrap();
        let name = |n: &i64| columns.iter().find(|(at, _)| at == n).unwrap().1.clone();
        let read: Vec<String> = read.iter().map(name).collect();
        assert!(read.contains(&"task_state".to_string()), "{read:?}");
        for launch_time in [
            "substrate",
            "parent_directory",
            "worktree_json",
            "routing_json",
            "initial_prompt_json",
        ] {
            assert!(
                !read.contains(&launch_time.to_string()),
                "the per-frame read takes {launch_time}: {read:?}"
            );
        }
    }

    #[test]
    fn full_task_reads_patch_overlays_into_the_stored_run_without_building_it() {
        let store = store("patched-run");
        seed(&store);
        let raw = json!({
            "plan": {"steps": [{"b": 1, "a": "first"}, {"text": "x".repeat(4096)}]},
            "active_run_id": "run-a", "latest_run_id": "run-b", "abort_initiated": false,
            "last_active_status_at": 110, "last_control_event_at": 120,
        })
        .to_string();
        store
            .set_task_run_observation("task", Some(&raw), Some(("run-a", 100)), 120)
            .unwrap();
        // The hydrated document as the full parse built it: stored run, then the
        // observation overlay, the two clocks and the (empty) retry overlay.
        let (stored, beat) = store
            .with_read(|c| {
                let stored: String = c.query_row(
                    "SELECT substrate_run_json FROM manager_task WHERE background_task_id='task'",
                    [],
                    |r| r.get(0),
                )?;
                Ok((stored, read(c, "task")?.unwrap()))
            })
            .unwrap();
        let mut expected: Value = serde_json::from_str(&stored).unwrap();
        crate::task_run_observation::merge(&mut expected, beat.run_observation_json.as_deref());
        let root = expected.as_object_mut().unwrap();
        for (key, at) in [
            ("last_active_status_at", beat.last_active_status_at),
            ("last_control_event_at", beat.last_control_event_at),
        ] {
            match at {
                Some(at) => root.insert(key.into(), json!(at)),
                None => root.remove(key),
            };
        }
        root.remove("mason_report_retries");
        assert_ne!(
            expected.to_string(),
            stored,
            "the overlays must change the run"
        );

        RUN_VALUE_BUILDS.with(|count| count.set(0));
        let task = store.get_task("task").unwrap().unwrap();
        assert_eq!(task.substrate_run_json, Some(expected.to_string()));
        let listed = store.list_non_terminal_tasks().unwrap();
        let listed = listed
            .iter()
            .find(|t| t.background_task_id == "task")
            .unwrap();
        assert_eq!(listed.substrate_run_json, Some(expected.to_string()));
        RUN_VALUE_BUILDS.with(|count| {
            assert_eq!(
                count.get(),
                0,
                "a full task read built the whole run document"
            )
        });
        // Readers of the parsed run still get the same hydrated document.
        let (_, run) = store.task_with_run_value("task").unwrap().unwrap();
        assert_eq!(run, Some(expected));

        // A run that is not a JSON object is never overlaid.
        store
            .with_conn(|c| c.execute_batch("UPDATE manager_task SET substrate_run_json='[1, 2]';"))
            .unwrap();
        let task = store.get_task("task").unwrap().unwrap();
        assert_eq!(task.substrate_run_json.as_deref(), Some("[1, 2]"));
    }

    #[test]
    fn unchanged_run_observations_finish_while_writer_is_held() {
        let store = store("unchanged-reader");
        seed(&store);
        let raw = json!({
            "active_run_id": "run-a", "last_active_status_at": 110,
            "last_control_event_at": 120, "plan": "x".repeat(1024 * 1024),
        })
        .to_string();
        store
            .set_task_run_observation("task", Some(&raw), Some(("run-a", 100)), 120)
            .unwrap();
        let held = store.write_ledger_gate.lock().unwrap();
        std::thread::scope(|scope| {
            let (send, receive) = std::sync::mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                let result = store
                    .set_task_run_observation("task", Some(&raw), Some(("run-a", 100)), 121)
                    .and_then(|()| store.set_task_run_observation("task", Some(&raw), None, 122));
                let _ = send.send(result);
            });
            let result = receive.recv_timeout(std::time::Duration::from_secs(2));
            // Release before asserting so a blocked regression can finish its thread.
            drop(held);
            result.unwrap().unwrap();
        });
        assert_eq!(
            store
                .task_run_heartbeat("task")
                .unwrap()
                .unwrap()
                .time_updated,
            120
        );
    }

    #[test]
    fn clock_only_run_observations_do_not_read_payload_on_writer() {
        unsafe extern "C" fn deny_payload_read(
            _: *mut std::ffi::c_void,
            action: i32,
            table: *const std::ffi::c_char,
            column: *const std::ffi::c_char,
            _: *const std::ffi::c_char,
            _: *const std::ffi::c_char,
        ) -> i32 {
            if action == rusqlite::ffi::SQLITE_READ
                && !table.is_null()
                && !column.is_null()
                && unsafe { std::ffi::CStr::from_ptr(table) }.to_bytes() == b"manager_task"
                && unsafe { std::ffi::CStr::from_ptr(column) }.to_bytes() == b"substrate_run_json"
            {
                rusqlite::ffi::SQLITE_DENY
            } else {
                rusqlite::ffi::SQLITE_OK
            }
        }
        let store = store("clock-reader");
        seed(&store);
        let mut state = json!({"active_run_id":"run-a", "last_active_status_at":110,
            "last_control_event_at":120, "plan":"x".repeat(1024 * 1024)});
        store
            .set_task_run_observation("task", Some(&state.to_string()), Some(("run-a", 100)), 120)
            .unwrap();
        store
            .with_conn(|c| {
                assert_eq!(
                    unsafe {
                        rusqlite::ffi::sqlite3_set_authorizer(
                            c.handle(),
                            Some(deny_payload_read),
                            std::ptr::null_mut(),
                        )
                    },
                    rusqlite::ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();
        state["last_active_status_at"] = json!(111);
        state["last_control_event_at"] = json!(121);
        let result = store.set_task_run_observation(
            "task",
            Some(&state.to_string()),
            Some(("run-a", 101)),
            121,
        );
        store
            .with_conn(|c| {
                assert_eq!(
                    unsafe {
                        rusqlite::ffi::sqlite3_set_authorizer(
                            c.handle(),
                            None,
                            std::ptr::null_mut(),
                        )
                    },
                    rusqlite::ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();
        result.unwrap();
        let beat = store.task_run_heartbeat("task").unwrap().unwrap();
        assert_eq!(beat.active_at, Some(101));
        assert_eq!(beat.last_active_status_at, Some(111));
        assert_eq!(beat.last_control_event_at, Some(121));
    }

    #[test]
    fn control_frames_write_only_narrow_clocks_until_run_state_changes() {
        let store = store("control-clock");
        seed(&store);
        let mut state = json!({
            "active_run_id": "run-a", "last_control_event_at": 10,
            "last_active_status_at": 110, "plan": "x".repeat(256 * 1024),
        });
        store
            .set_task_substrate_run_json("task", Some(&state.to_string()), 10)
            .unwrap();
        let initial = store.get_task("task").unwrap().unwrap();
        let raw_before: String = store
            .with_read(|c| {
                c.query_row(
                    "SELECT substrate_run_json FROM manager_task WHERE background_task_id='task'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        store
            .with_conn(|c| {
                c.execute_batch(
                    "CREATE TABLE control_write_counts(kind TEXT);
             CREATE TRIGGER count_control_wide AFTER UPDATE ON manager_task
               BEGIN INSERT INTO control_write_counts VALUES('wide'); END;
             CREATE TRIGGER count_control_narrow_insert AFTER INSERT ON manager_task_run_heartbeat
               BEGIN INSERT INTO control_write_counts VALUES('narrow'); END;
             CREATE TRIGGER count_control_narrow_update AFTER UPDATE ON manager_task_run_heartbeat
               BEGIN INSERT INTO control_write_counts VALUES('narrow'); END;",
                )
            })
            .unwrap();
        for at in 11..=18 {
            state["last_control_event_at"] = json!(at);
            store
                .set_task_substrate_run_json("task", Some(&state.to_string()), at)
                .unwrap();
        }
        let count = |kind: &str| {
            store
                .with_read(|c| {
                    c.query_row(
                        "SELECT count(*) FROM control_write_counts WHERE kind=?1",
                        [kind],
                        |r| r.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        assert_eq!(
            count("wide"),
            0,
            "control clocks must not rewrite the wide run snapshot"
        );
        assert_eq!(count("narrow"), 8);
        let fresh = store.get_task("task").unwrap().unwrap();
        let hydrated: Value =
            serde_json::from_str(fresh.substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(hydrated["last_control_event_at"], 18);
        assert_eq!(hydrated["last_active_status_at"], 110);
        assert_eq!(fresh.row_version, initial.row_version);
        assert_eq!(fresh.time_updated, 18);
        let raw_after: String = store
            .with_read(|c| {
                c.query_row(
                    "SELECT substrate_run_json FROM manager_task WHERE background_task_id='task'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(raw_after, raw_before);
        let bulk = store.with_read(|c| hydrate_many(c, vec![initial])).unwrap();
        let hydrated: Value =
            serde_json::from_str(bulk[0].substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(hydrated["last_control_event_at"], 18);
        store
            .set_task_substrate_run_json("task", Some(&state.to_string()), 19)
            .unwrap();
        assert_eq!(count("narrow"), 8, "an identical frame must be a no-op");
        state["active_run_id"] = json!("run-b");
        store
            .set_task_substrate_run_json("task", Some(&state.to_string()), 20)
            .unwrap();
        assert_eq!(
            count("wide"),
            0,
            "run observations belong to the narrow row"
        );
        let changed = store.get_task("task").unwrap().unwrap();
        let changed: Value =
            serde_json::from_str(changed.substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(changed["active_run_id"], "run-b");
        state
            .as_object_mut()
            .unwrap()
            .remove("last_control_event_at");
        store
            .set_task_substrate_run_json("task", Some(&state.to_string()), 21)
            .unwrap();
        let cleared = store.get_task("task").unwrap().unwrap();
        let hydrated: Value =
            serde_json::from_str(cleared.substrate_run_json.as_deref().unwrap()).unwrap();
        assert!(hydrated.get("last_control_event_at").is_none());
    }

    #[test]
    fn legacy_control_clock_changes_and_clears_never_rewrite_task_json() {
        let store = store("legacy-control-clock");
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,time_created,time_updated,substrate_run_json)
             VALUES('task','running','running','live',1,2,'{\"active_run_id\":\"run-a\",\"last_control_event_at\":10}');
             CREATE TRIGGER forbid_control_clock_wide BEFORE UPDATE ON manager_task
               BEGIN SELECT RAISE(FAIL,'control clock wrote wide row'); END;"
        )).unwrap();
        store.backfill_task_run_heartbeats().unwrap();
        store
            .set_task_substrate_run_json(
                "task",
                Some(r#"{"active_run_id":"run-a","last_control_event_at":20}"#),
                20,
            )
            .unwrap();
        assert_eq!(
            store
                .task_run_heartbeat("task")
                .unwrap()
                .unwrap()
                .last_control_event_at,
            Some(20)
        );
        store
            .set_task_substrate_run_json("task", Some(r#"{"active_run_id":"run-a"}"#), 21)
            .unwrap();
        let task = store.get_task("task").unwrap().unwrap();
        assert_eq!(
            task.substrate_run_json.as_deref(),
            Some(r#"{"active_run_id":"run-a"}"#)
        );
        assert_eq!(task.time_updated, 21);
    }

    #[test]
    fn control_only_legacy_clock_backfills_without_touching_task() {
        let store = store("control-backfill");
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,time_created,time_updated,substrate_run_json)
             VALUES('task','running','running','live',1,2,'{\"last_control_event_at\":42}');
             CREATE TRIGGER forbid_control_backfill_wide BEFORE UPDATE ON manager_task
               BEGIN SELECT RAISE(FAIL,'backfill wrote wide row'); END;"
        )).unwrap();
        assert_eq!(store.backfill_task_run_heartbeats().unwrap(), 1);
        assert_eq!(store.backfill_task_run_heartbeats().unwrap(), 0);
        assert_eq!(
            store
                .task_run_heartbeat("task")
                .unwrap()
                .unwrap()
                .last_control_event_at,
            Some(42)
        );
        let task = store.get_task("task").unwrap().unwrap();
        assert_eq!(
            task.substrate_run_json.as_deref(),
            Some(r#"{"last_control_event_at":42}"#)
        );
    }

    #[test]
    fn heartbeat_backfill_is_narrow_idempotent_and_preserves_legacy_clocks() {
        let store = store("backfill");
        seed(&store);
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,time_created,time_updated,progress_json)
             VALUES('history','completed','completed','terminal',1,2,'{\"brocaLastActiveRun\":{\"runId\":\"old\",\"at\":1}}'),
                   ('malformed','running','running','live',1,2,'not json');
             CREATE TRIGGER forbid_heartbeat_backfill_wide BEFORE UPDATE ON manager_task BEGIN SELECT RAISE(FAIL,'backfill wrote wide row'); END;"
        )).unwrap();
        assert_eq!(store.backfill_task_run_heartbeats().unwrap(), 1);
        assert_eq!(store.backfill_task_run_heartbeats().unwrap(), 0);
        let beat = store.task_run_heartbeat("task").unwrap().unwrap();
        assert_eq!(beat.active_run_id.as_deref(), Some("run-a"));
        assert_eq!(beat.active_at, Some(100));
        assert_eq!(beat.last_active_status_at, Some(110));
        assert!(store.task_run_heartbeat("history").unwrap().is_none());
        assert!(store.task_run_heartbeat("malformed").unwrap().is_none());
        let task = store.get_task("task").unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(task.progress_json.as_deref().unwrap()).unwrap()
                [ACTIVE_KEY]["at"],
            100
        );
    }

    #[test]
    fn heartbeat_backfill_probes_keys_before_reading_legacy_json() {
        use rusqlite::{functions::FunctionFlags, types::ValueRef};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let store = store("backfill-key-probe");
        store.with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<40)
                 INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,time_created,time_updated,progress_json,substrate_run_json)
                 SELECT 'seeded-'||i,'running','running','live',1,2,
                        json_object('seeded',hex(zeroblob(131072)),'brocaLastActiveRun',json_object('at',1)),
                        json_object('seeded',hex(zeroblob(131072)),'last_active_status_at',1) FROM n;
                 INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,active_run_id,active_at)
                 SELECT background_task_id,8,'current',7 FROM manager_task;
                 INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,time_created,time_updated,progress_json,substrate_run_json)
                 VALUES ('missing','running','running','live',1,2,'{\"brocaLastActiveRun\":{\"runId\":\"legacy\",\"at\":42}}','{\"last_control_event_at\":44}'),
                        ('bad-document','running','running','live',1,2,'malformed','malformed'),
                        ('no-clocks','running','running','live',1,2,'{}','{}');"
            )?;
            let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {BACKFILL_SQL}"))?
                .query_map([], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
            assert!(plan.contains("SCAN task USING INDEX manager_task_live_set_idx"), "{plan}");
            assert!(plan.lines().any(|line| line.starts_with("SEARCH beat ") && line.contains("(background_task_id=?)")), "{plan}");

            let evaluations = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0), AtomicUsize::new(0)]);
            let counted = evaluations.clone();
            conn.create_scalar_function("json_valid", 1, FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS | FunctionFlags::SQLITE_DETERMINISTIC, move |ctx| {
                let ValueRef::Text(doc) = ctx.get_raw(0) else { return Ok(false); };
                let cohort = if doc.starts_with(br#"{"seeded":"#) { 0 }
                    else if doc == b"malformed" || doc == b"{}" { 1 } else { 2 };
                counted[cohort].fetch_add(1, Ordering::Relaxed);
                Ok(serde_json::from_slice::<Value>(doc).is_ok())
            })?;
            assert_eq!(backfill(conn)?, 1);
            let counts = || evaluations.each_ref().map(|count| count.load(Ordering::Relaxed));
            let [seeded, unusable, legacy] = counts();
            assert_eq!(seeded, 0, "already-seeded tasks must skip both legacy JSON columns");
            assert_eq!(unusable, 4, "only the missing heartbeat rows are checked for legacy data");
            assert!(legacy > 0);
            assert_eq!(backfill(conn)?, 0);
            assert_eq!(counts(), [0, 8, legacy], "the newly seeded row no longer reads its JSON");
            conn.execute("UPDATE manager_task SET recovery_state='terminal' WHERE background_task_id IN ('bad-document','no-clocks')", [])?;
            let before = counts();
            assert_eq!(backfill(conn)?, 0);
            assert_eq!(counts(), before, "a fully seeded live set does not read run documents");
            Ok(())
        }).unwrap();
        let existing = store.task_run_heartbeat("seeded-1").unwrap().unwrap();
        assert_eq!(
            (
                existing.active_run_id.as_deref(),
                existing.active_at,
                existing.time_updated
            ),
            (Some("current"), Some(7), 8)
        );
        let seeded = store.task_run_heartbeat("missing").unwrap().unwrap();
        assert_eq!(
            (
                seeded.active_run_id.as_deref(),
                seeded.active_at,
                seeded.last_control_event_at
            ),
            (Some("legacy"), Some(42), Some(44))
        );
        assert!(store.task_run_heartbeat("bad-document").unwrap().is_none());
        assert!(store.task_run_heartbeat("no-clocks").unwrap().is_none());
    }

    #[test]
    fn heartbeat_boot_report_measures_the_first_backfill() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "heartbeat-boot-{}-{nanos}.sqlite",
            std::process::id()
        ));
        let descriptor = crate::dev_descriptor("heartbeat-boot", path.to_string_lossy());
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        seed(&store);
        drop(store);
        let reopened = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(reopened.task_run_heartbeat_boot_report().unwrap().0, 1);
        assert_eq!(reopened.backfill_task_run_heartbeats().unwrap(), 0);
        assert_eq!(reopened.task_run_heartbeat_boot_report().unwrap().0, 1);
    }

    #[test]
    fn stale_progress_cas_cannot_overwrite_independent_heartbeat() {
        let store = store("cas");
        seed(&store);
        store.backfill_task_run_heartbeats().unwrap();
        let before = store.get_task("task").unwrap().unwrap();
        assert!(store
            .persist_task_active_run("task", Some(&json!({"runId":"run-a","at":120})), 120)
            .unwrap());
        let mut progress: Value =
            serde_json::from_str(before.progress_json.as_deref().unwrap()).unwrap();
        progress["semantic"] = json!("changed");
        assert!(matches!(
            store
                .update_task_state(
                    "task",
                    &TaskStateUpdate {
                        progress_json: Some(progress.to_string()),
                        ..Default::default()
                    },
                    before.row_version,
                    121
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert_eq!(
            store.task_run_heartbeat("task").unwrap().unwrap().active_at,
            Some(120)
        );
        assert!(matches!(
            store
                .update_task_state("task", &TaskStateUpdate::default(), before.row_version, 122)
                .unwrap(),
            TaskCasOutcome::Lost
        ));
        assert!(store
            .persist_task_active_run("task", Some(&json!({"runId":"run-b","at":123})), 123)
            .unwrap());
        let after = store.get_task("task").unwrap().unwrap();
        assert!(after.row_version > before.row_version);
        assert_eq!(
            serde_json::from_str::<Value>(after.progress_json.as_deref().unwrap()).unwrap()
                [ACTIVE_KEY]["runId"],
            "run-b"
        );
    }

    #[test]
    fn heartbeat_freshness_reaches_bulk_activity_and_stale_candidate_readers() {
        let store = store("activity-readers");
        seed(&store);
        store.with_conn(|c| c.execute("UPDATE manager_task SET session_id='session',parent_session_id='parent' WHERE background_task_id='task'", [])).unwrap();
        store.backfill_task_run_heartbeats().unwrap();
        assert!(store
            .persist_task_active_run("task", Some(&json!({"runId":"run-a","at":150})), 150)
            .unwrap());
        assert_eq!(
            store.list_non_terminal_tasks().unwrap()[0].time_updated,
            150
        );
        assert_eq!(
            store.list_tasks_updated_since(149).unwrap()[0].time_updated,
            150
        );
        assert_eq!(
            store.list_nonterminal_children("parent").unwrap()[0].time_updated,
            150
        );
        let writers = store.writer_access_call_count();
        assert!(store
            .list_stale_completion_sweep_candidates(149, 10)
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .list_stale_completion_sweep_candidates(150, 10)
                .unwrap()[0]
                .time_updated,
            150
        );
        assert_eq!(store.writer_access_call_count(), writers);
        let raw: i64 = store
            .with_read(|c| {
                c.query_row(
                    "SELECT time_updated FROM manager_task WHERE background_task_id='task'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert!(raw < 150);
    }

    #[test]
    fn terminal_recovery_probe_does_not_refresh_completion_sweep_candidates() {
        let store = store("stale-completion-probe");
        seed(&store);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET session_id='session' WHERE background_task_id='task'",
                    [],
                )
            })
            .unwrap();
        let state = json!({"latest_run_id":"run-a"});
        store
            .set_task_run_value("task", state.clone(), 150)
            .unwrap();
        let initial = store.get_task("task").unwrap().unwrap();

        for at in [180, 210, 240] {
            let mut probe = state.clone();
            probe["last_terminal_probe_at"] = json!(at);
            store
                .set_task_substrate_run_json("task", Some(&probe.to_string()), at)
                .unwrap();
            let fresh = store.get_task("task").unwrap().unwrap();
            let observed: Value =
                serde_json::from_str(fresh.substrate_run_json.as_deref().unwrap()).unwrap();
            assert_eq!(observed["last_terminal_probe_at"], at);
            assert_eq!(fresh.time_updated, initial.time_updated);
            assert_eq!(
                store
                    .list_stale_completion_sweep_candidates(initial.time_updated, 10)
                    .unwrap()
                    .len(),
                1
            );
        }
    }

    #[test]
    fn heartbeat_observation_repairs_non_object_progress_like_progress_cas() {
        let store = store("invalid-progress");
        seed(&store);
        for raw in ["null", "[]", "5", "not json"] {
            store
                .with_conn(|c| {
                    c.execute("DELETE FROM manager_task_run_heartbeat", [])?;
                    c.execute(
                        "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='task'",
                        [raw],
                    )?;
                    Ok(())
                })
                .unwrap();
            assert!(store
                .persist_task_active_run("task", Some(&json!({"runId":"run-a","at":120})), 120)
                .unwrap());
            let task = store.get_task("task").unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(task.progress_json.as_deref().unwrap()).unwrap(),
                json!({ACTIVE_KEY:{"runId":"run-a","at":120}})
            );
        }
    }
}

fn write_run_structure(
    conn: &rusqlite::Connection,
    task: &str,
    raw: Option<&str>,
    now: i64,
    first_send_confirmed: Option<bool>,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE manager_task SET substrate_run_json=?2,time_updated=?3,
        substrate_run_archive_sha256=NULL,substrate_run_scan_json=NULL,first_send_confirmed=?4
        WHERE background_task_id=?1",
        params![task, raw, now, first_send_confirmed],
    )?;
    Ok(())
}

/// The observation writer's transactional form for control operations that also
/// update task ownership. The caller already owns the task's run-state lock.
pub(crate) fn replace_run_in_transaction(
    conn: &rusqlite::Connection,
    task: &str,
    raw: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if serde_json::from_str::<Value>(raw)
        .ok()
        .is_some_and(|value| value.get("_core_archive_projection").is_some())
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let (raw, retries) = crate::mason_report_retry::split(Some(raw));
    let (raw, activity, control) = split_run_json(raw.as_deref());
    let (raw, observations, first_send_confirmed) =
        crate::task_run_observation::split_with_first_send_confirmation(raw.as_deref());
    crate::task_run_observation::replace(conn, task, observations.as_deref(), now)?;
    crate::mason_report_retry::replace(conn, task, retries.as_ref(), now)?;
    write_run_structure(conn, task, raw.as_deref(), now, first_send_confirmed)?;
    let digest = crate::task_run_observation::structural_digest(raw.as_deref());
    crate::task_run_observation::remember_structure(conn, task, &digest)?;
    write_activity(conn, task, activity, now)?;
    write_control_activity(conn, task, control, now)?;
    Ok(())
}
