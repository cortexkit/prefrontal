//! Shared, revision-checked task and decoded-run reads for attached workers.

use crate::llm_runner_consumer::LlmRunnerRunState;
use prefrontal_core::held_memory::TryHold;
use prefrontal_core::manager::ManagerTaskRecord;
use prefrontal_core_store::{
    task_read::{TaskRead, TaskReadKey, TaskReadRevision},
    AlfonsoCoreStore, CoreStoreError,
};
use std::{
    collections::{HashSet, VecDeque},
    mem::size_of,
    ops::Deref,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MAX_READINGS: usize = 64;
// The cache must fit a full rotation of live workers, not just the busiest few.
const MAX_RETAINED_BYTES: usize = 64 * 1024 * 1024;
/// How much of the cache the readings of ended workers may take. A few late readers follow
/// the end of a run; after them nothing asks for the reading again, and a busy
/// day would otherwise fill the whole cache with it.
const MAX_ENDED_BYTES: usize = 8 * 1024 * 1024;
/// Heap charged per `{`, `[`, `:` or `,` of a run document by [`decoded_charge`].
const DECODED_BYTES_PER_TOKEN: usize = 128;

pub struct WorkerReading {
    revision: TaskReadRevision,
    pub task: ManagerTaskRecord,
    pub state: LlmRunnerRunState,
    /// Whether `state` was decoded from the run document, rather than defaulted because the
    /// document was absent or did not decode.
    decoded: bool,
    decoded_charge: usize,
    charge: usize,
    last_read: Mutex<Instant>,
}

impl WorkerReading {
    fn is_running(&self) -> bool {
        self.task
            .task_state
            .as_deref()
            .unwrap_or(&self.task.status_snapshot)
            == "running"
    }

    fn has_ended(&self) -> bool {
        crate::state_token::is_terminal_stored_state(
            self.task
                .task_state
                .as_deref()
                .unwrap_or(&self.task.status_snapshot),
        )
    }

    pub(super) fn heartbeat_updated_at(&self) -> Option<i64> {
        self.revision.heartbeat_updated_at()
    }

    fn new(
        revision: TaskReadRevision,
        task: ManagerTaskRecord,
        decoded: Option<LlmRunnerRunState>,
        decoded_charge: usize,
    ) -> Self {
        let is_decoded = decoded.is_some();
        let mut state = decoded.unwrap_or_default();
        crate::llm_runner_consumer::service_tier::sync(&task, &mut state);
        // The text belongs to the task snapshot even if it did not decode. In that case
        // there is no decoded document to charge separately.
        let decoded_charge = if is_decoded { decoded_charge } else { 0 };
        let charge = size_of::<Self>()
            + 2 * size_of::<usize>() // Arc reference counts
            + task_payload_capacity(&task)
            + revision.payload_capacity()
            + decoded_charge;
        Self {
            revision,
            task,
            state,
            decoded: is_decoded,
            decoded_charge,
            charge,
            last_read: Mutex::new(Instant::now()),
        }
    }
}

fn task_payload_capacity(task: &ManagerTaskRecord) -> usize {
    let strings = [
        &task.session_id,
        &task.root_session_id,
        &task.parent_session_id,
        &task.parent_message_id,
        &task.parent_tool_call_id,
        &task.parent_directory,
        &task.description,
        &task.prompt,
        &task.agent,
        &task.parent_agent,
        &task.substrate,
        &task.substrate_run_json,
        &task.task_state,
        &task.terminal_reason,
        &task.last_error,
        &task.progress_json,
        &task.owner_provider_id,
        &task.parent_provider_id,
        &task.detach_reason,
        &task.resume_kind,
        &task.shutdown_kind,
        &task.resume_nudge_claim_id,
        &task.parent_model_json,
        &task.parent_tools_json,
        &task.model_json,
        &task.fallback_chain_json,
        &task.system_content,
        &task.session_permission_json,
        &task.initial_prompt_json,
        &task.worktree_json,
        &task.internal_doc_launch_hashes_json,
        &task.routing_json,
        &task.concurrency_group,
        &task.output_file_path,
    ];
    task.background_task_id.capacity()
        + task.status_snapshot.capacity()
        + task.recovery_state.capacity()
        + task.worker_role.as_ref().map_or(0, |role| {
            role.id.capacity()
                + role.digest.as_ref().map_or(0, String::capacity)
                + role.agent_id.as_ref().map_or(0, String::capacity)
        })
        + strings
            .into_iter()
            .filter_map(Option::as_ref)
            .map(String::capacity)
            .sum::<usize>()
}

/// Estimate the heap behind the decoded run without allocating another copy of it.
/// Small JSON values are cheap in the wire document but each object or array slot
/// can own a map entry, string or nested container in the typed run.
///
/// This charges retained allocations, not the peak during decoding. The row's own raw
/// text is charged separately. The estimate is calibrated against cached readings with
/// sends that carry prompts and tool schemas.
fn decoded_charge(raw: Option<&str>) -> usize {
    let mut charge = DecodedCharge::default();
    charge.add(raw.unwrap_or_default().as_bytes());
    charge.bytes
}

/// [`decoded_charge`] of a decoded run, which holds a request once that its document
/// spells out several times.
fn shared_decoded_charge(raw: Option<&str>, state: &LlmRunnerRunState) -> usize {
    let mut held = HashSet::new();
    let mut repeated = DecodedCharge::default();
    for send in state.recorded_sends() {
        if !held.insert(Arc::as_ptr(&send.request)) {
            serde_json::to_writer(&mut repeated, &*send.request).expect("counting can't fail");
        }
    }
    decoded_charge(raw).saturating_sub(repeated.bytes)
}

#[derive(Default)]
struct DecodedCharge {
    bytes: usize,
    quoted: bool,
    escaped: bool,
}

impl DecodedCharge {
    fn add(&mut self, json: &[u8]) {
        self.bytes += 2 * json.len();
        for byte in json {
            if self.escaped {
                self.escaped = false;
            } else if self.quoted && *byte == b'\\' {
                self.escaped = true;
            } else if *byte == b'"' {
                self.quoted = !self.quoted;
            } else if !self.quoted && matches!(byte, b'{' | b'[' | b':' | b',') {
                self.bytes += DECODED_BYTES_PER_TOKEN;
            }
        }
    }
}

impl std::io::Write for DecodedCharge {
    fn write(&mut self, json: &[u8]) -> std::io::Result<usize> {
        self.add(json);
        Ok(json.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Deref for WorkerReading {
    type Target = ManagerTaskRecord;

    fn deref(&self) -> &Self::Target {
        &self.task
    }
}

/// A run decode that is either shared with a worker reading or parsed for one caller.
pub enum RunStateRef {
    Shared(Arc<WorkerReading>),
    Parsed(LlmRunnerRunState),
}

impl Deref for RunStateRef {
    type Target = LlmRunnerRunState;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Shared(reading) => &reading.state,
            Self::Parsed(state) => state,
        }
    }
}

#[derive(Default)]
pub struct WorkerReads {
    readings: Mutex<VecDeque<Arc<WorkerReading>>>,
}

impl WorkerReads {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        // The readings are shared, so they are measured after the lock is free.
        let readings = self
            .readings
            .try_hold(prefrontal_core::held_memory::LOCK_WAIT, |readings| {
                readings.iter().cloned().collect::<Vec<_>>()
            });
        let Some(readings) = readings else {
            return report.push("work.worker_reads", None);
        };
        let tasks = readings.iter().map(|reading| {
            std::mem::size_of::<WorkerReading>()
                + prefrontal_core::held_memory::serialized_bytes(&reading.task)
                + reading.revision.payload_capacity()
        });
        let tasks = tasks.sum();
        let mut states = 0;
        for reading in &readings {
            states += prefrontal_core::held_memory::serialized_bytes(&reading.state);
            // One request can be recorded under its send, its run and as the last
            // send. The state then shares it, but serializes it every time.
            for send in reading.state.recorded_sends() {
                if !report.meter().first_visit(Arc::as_ptr(&send.request)) {
                    states -= prefrontal_core::held_memory::serialized_bytes(&*send.request);
                }
            }
        }
        report.push("work.worker_reads", Some((readings.len(), tasks)));
        report.push("work.worker_run_states", Some((readings.len(), states)));
    }
}

impl WorkerReads {
    /// The decoded run of `task`: borrowed from the shared reading when `task` is that
    /// reading's own row, else parsed from the row. Only for reads; the shared decode
    /// also carries the service-tier fields synced from the task's routing, which a parse
    /// of the row alone does not.
    pub fn run_state(&self, task: &ManagerTaskRecord) -> RunStateRef {
        match self.for_task(task) {
            Some(reading) => RunStateRef::Shared(reading),
            None => RunStateRef::Parsed(crate::task_lifecycle::parse_llm_runner_run_state(task)),
        }
    }
    /// Drop every reading that nobody has asked for in `idle`. The last read of
    /// a worker is often made while it still runs, so the reading looks live
    /// long after the worker has ended.
    pub fn drop_unread(&self, idle: Duration) {
        self.readings
            .lock()
            .expect("worker readings poisoned")
            .retain(|reading| {
                let last = reading.last_read.lock().expect("reading time poisoned");
                last.elapsed() < idle
            });
    }

    /// Reuse the decode of this exact borrowed snapshot, not a newer row for
    /// the same task. Callers that need fresh state still validate through read.
    pub fn for_task(&self, task: &ManagerTaskRecord) -> Option<Arc<WorkerReading>> {
        self.readings
            .lock()
            .expect("worker readings poisoned")
            .iter()
            .find(|r| std::ptr::eq(&r.task, task))
            .cloned()
    }

    pub fn by_session(
        &self,
        store: &AlfonsoCoreStore,
        session: &str,
    ) -> Result<Option<Arc<WorkerReading>>, CoreStoreError> {
        self.read(store, TaskReadKey::Session(session))
    }

    pub fn by_id(
        &self,
        store: &AlfonsoCoreStore,
        id: &str,
    ) -> Result<Option<Arc<WorkerReading>>, CoreStoreError> {
        self.read(store, TaskReadKey::Id(id))
    }

    pub(super) fn write_overlay(
        &self,
        store: &AlfonsoCoreStore,
        reading: &WorkerReading,
        overlay: serde_json::Value,
        now: i64,
    ) -> Result<Option<prefrontal_core_store::task_read::TaskReadSnapshot>, CoreStoreError> {
        if !reading.decoded {
            return store
                .set_task_run_overlay(&reading.background_task_id, overlay, now)
                .map(|()| None);
        }
        store.set_task_run_overlay_and_refresh(&reading.revision, &reading.task, overlay, now)
    }

    pub(super) fn write_overlay_if_current(
        &self,
        store: &AlfonsoCoreStore,
        reading: &WorkerReading,
        overlay: serde_json::Value,
        now: i64,
    ) -> Result<
        (
            bool,
            Option<prefrontal_core_store::task_read::TaskReadSnapshot>,
        ),
        CoreStoreError,
    > {
        let (current, snapshot) = store.set_task_run_overlay_if_current(
            &reading.revision,
            &reading.task,
            overlay,
            now,
        )?;
        Ok((current, snapshot.filter(|_| reading.decoded)))
    }

    pub(super) fn remember_overlay(
        &self,
        prior: &Arc<WorkerReading>,
        snapshot: prefrontal_core_store::task_read::TaskReadSnapshot,
        state: LlmRunnerRunState,
    ) -> Option<Arc<WorkerReading>> {
        let mut readings = self.readings.lock().expect("worker readings poisoned");
        if readings.iter().any(|reading| {
            reading.background_task_id == prior.background_task_id && !Arc::ptr_eq(reading, prior)
        }) {
            return None;
        }
        let charge = prior
            .decoded_charge
            .saturating_sub(decoded_charge(prior.revision.run_observation_json()))
            .saturating_add(decoded_charge(snapshot.revision.run_observation_json()));
        let reading = Arc::new(WorkerReading::new(
            snapshot.revision,
            snapshot.task,
            Some(state),
            charge,
        ));
        remember(&mut readings, &reading, MAX_RETAINED_BYTES);
        Some(reading)
    }

    fn read(
        &self,
        store: &AlfonsoCoreStore,
        key: TaskReadKey<'_>,
    ) -> Result<Option<Arc<WorkerReading>>, CoreStoreError> {
        let matches = |reading: &&Arc<WorkerReading>| match key {
            TaskReadKey::Id(id) => reading.background_task_id == id,
            TaskReadKey::Session(session) => reading.session_id.as_deref() == Some(session),
        };
        let previous = self
            .readings
            .lock()
            .expect("worker readings poisoned")
            .iter()
            .find(matches)
            .cloned();
        // Validate on every call, including after an await or a run-state lock.
        // A failed lookup is not permission to reuse a previous task or run.
        let reading = match store
            .task_read_if_changed_from(key, previous.as_ref().map(|r| (&r.revision, &r.task)))?
        {
            TaskRead::Missing => {
                self.readings
                    .lock()
                    .expect("worker readings poisoned")
                    .retain(|r| !matches(&r));
                return Ok(None);
            }
            TaskRead::Unchanged => previous.expect("unchanged requires a prior revision"),
            TaskRead::Changed(snapshot) => {
                // The store hands over the run as text with its overlays patched in.
                // Decoding that text directly costs about half of what going through
                // a `serde_json::Value` of the whole run does.
                let raw = snapshot.task.substrate_run_json.as_deref();
                let decoded = super::decode_run_state(raw);
                let charge = decoded
                    .as_ref()
                    .map_or(0, |state| shared_decoded_charge(raw, state));
                Arc::new(WorkerReading::new(
                    snapshot.revision,
                    snapshot.task,
                    decoded,
                    charge,
                ))
            }
            TaskRead::Clocks(snapshot) => {
                let previous = previous.expect("a clock change requires a prior reading");
                // The run document differs from the previous one only in its two top-level
                // clocks, so the previous decode is reused with them replaced.
                let (decoded, charge) = if previous.decoded {
                    let mut state = previous.state.clone();
                    state.last_active_status_at = snapshot.last_active_status_at;
                    state.last_control_event_at = snapshot.last_control_event_at;
                    (Some(state), previous.decoded_charge)
                } else {
                    let raw = snapshot.task.substrate_run_json.as_deref();
                    let decoded = super::decode_run_state(raw);
                    let charge = decoded
                        .as_ref()
                        .map_or(0, |state| shared_decoded_charge(raw, state));
                    (decoded, charge)
                };
                Arc::new(WorkerReading::new(
                    snapshot.revision,
                    snapshot.task,
                    decoded,
                    charge,
                ))
            }
        };
        let mut readings = self.readings.lock().expect("worker readings poisoned");
        remember(&mut readings, &reading, MAX_RETAINED_BYTES);
        Ok(Some(reading))
    }
}

fn remember(
    readings: &mut VecDeque<Arc<WorkerReading>>,
    reading: &Arc<WorkerReading>,
    budget: usize,
) {
    readings.retain(|r| r.background_task_id != reading.background_task_id);
    // Return oversized rows to the caller but don't let their historical sends fill the cache.
    if reading.charge > budget {
        return;
    }
    *reading.last_read.lock().expect("reading time poisoned") = Instant::now();
    readings.push_back(Arc::clone(reading));
    let mut charged: usize = readings.iter().map(|r| r.charge).sum();
    while readings.len() > MAX_READINGS || charged > budget {
        // Even a just-read idle task loses to a running worker. Within each
        // group, evict the least recently read entry.
        let victim = readings.iter().position(|r| !r.is_running()).unwrap_or(0);
        charged -= readings
            .remove(victim)
            .expect("cache has an entry to evict")
            .charge;
    }
    // Always keep the one just read: the end of a run reads its worker several times.
    let mut ended = 0;
    for index in (0..readings.len()).rev() {
        if !readings[index].has_ended() {
            continue;
        }
        let latest = ended == 0;
        ended += readings[index].charge;
        if !latest && ended > MAX_ENDED_BYTES {
            readings.remove(index);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use serde_json::json;

    fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            "worker-reads",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap()
    }

    fn record_worker(store: &AlfonsoCoreStore, id: &str, status: &str, run: &str) {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(status.into()),
                    status_snapshot: status.into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store.set_task_substrate_run_json(id, Some(run), 2).unwrap();
    }

    #[test]
    fn worker_readings_evict_send_payloads_at_the_byte_budget_before_the_count_cap() {
        let scratch = ScratchDir::new("worker-read-budget");
        let store = store(&scratch);
        let cache = WorkerReads::default();
        let run = json!({"send_requests":{"send":{"send_id":"send","request":{"prompt":"x".repeat(800_000)}}}}).to_string();
        const WORKERS: usize = 40;
        assert!(WORKERS < MAX_READINGS);
        for i in 0..WORKERS {
            let id = format!("worker-{i}");
            record_worker(&store, &id, "running", &run);
            assert!(cache
                .by_id(&store, &id)
                .unwrap()
                .unwrap()
                .state
                .send_requests
                .contains_key("send"));
            let readings = cache.readings.lock().unwrap();
            assert!(readings.iter().map(|r| r.charge).sum::<usize>() <= MAX_RETAINED_BYTES);
        }
        let readings = cache.readings.lock().unwrap();
        assert!(readings.len() < WORKERS);
        assert_eq!(readings.back().unwrap().background_task_id, "worker-39");
        assert!(!readings.iter().any(|r| r.background_task_id == "worker-0"));
        let newest = readings.back().unwrap();
        let mut too_small = VecDeque::new();
        remember(&mut too_small, newest, newest.charge - 1);
        assert!(
            too_small.is_empty(),
            "a single oversized reading is not retained"
        );
        drop(readings);
        assert!(cache
            .by_id(&store, "worker-0")
            .unwrap()
            .unwrap()
            .state
            .send_requests
            .contains_key("send"));
    }

    #[test]
    fn worker_readings_of_ended_workers_keep_only_the_latest_few() {
        let scratch = ScratchDir::new("worker-read-ended");
        let store = store(&scratch);
        let cache = WorkerReads::default();
        let run = json!({"retained": "x".repeat(400_000)}).to_string();
        let ids = |state: &str| (0..12).map(|i| format!("{state}-{i}")).collect::<Vec<_>>();
        for state in ["running", "completed"] {
            for id in ids(state) {
                record_worker(&store, &id, state, &run);
                cache.by_id(&store, &id).unwrap().unwrap();
            }
        }
        let readings = cache.readings.lock().unwrap();
        let held = |id: &String| readings.iter().any(|r| r.background_task_id == *id);
        assert!(ids("running").iter().all(held), "live workers stay cached");
        let ended: usize = readings
            .iter()
            .filter(|r| r.has_ended())
            .map(|r| r.charge)
            .sum();
        assert!(ended <= MAX_ENDED_BYTES, "{ended}");
        assert!(held(&"completed-11".to_owned()));
        assert!(!held(&"completed-0".to_owned()));
    }

    #[test]
    fn worker_readings_nobody_asks_for_are_dropped_and_a_read_renews_them() {
        let scratch = ScratchDir::new("worker-read-unread");
        let store = store(&scratch);
        let cache = WorkerReads::default();
        for id in ["left", "polled"] {
            record_worker(&store, id, "running", "{}");
            let reading = cache.by_id(&store, id).unwrap().unwrap();
            let earlier = Instant::now()
                .checked_sub(Duration::from_secs(60))
                .expect("the clock reaches back a minute");
            *reading.last_read.lock().unwrap() = earlier;
        }
        cache.by_id(&store, "polled").unwrap().unwrap();
        cache.drop_unread(Duration::from_secs(30));
        let held = |cache: &WorkerReads| {
            let readings = cache.readings.lock().unwrap();
            readings
                .iter()
                .map(|r| r.background_task_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(held(&cache), ["polled"]);
        assert!(cache.by_id(&store, "left").unwrap().is_some());
    }

    #[test]
    fn worker_readings_evict_finished_workers_before_running_workers() {
        let scratch = ScratchDir::new("worker-read-priority");
        let store = store(&scratch);
        let cache = WorkerReads::default();
        let readings = ["old-running", "finished", "new-running"].map(|id| {
            let status = if id == "finished" {
                "completed"
            } else {
                "running"
            };
            record_worker(&store, id, status, "{}");
            cache.by_id(&store, id).unwrap().unwrap()
        });
        let [old, finished, new] = &readings;
        let budget = old.charge + finished.charge.max(new.charge);
        let mut constrained = VecDeque::new();
        remember(&mut constrained, old, budget);
        remember(&mut constrained, finished, budget);
        assert!(constrained.iter().any(|r| Arc::ptr_eq(r, finished)));
        remember(&mut constrained, new, budget);
        assert!(Arc::ptr_eq(&constrained[0], old));
        assert!(Arc::ptr_eq(&constrained[1], new));

        remember(&mut constrained, finished, budget);
        assert!(Arc::ptr_eq(&constrained[0], old));
        assert!(Arc::ptr_eq(&constrained[1], new));
    }

    #[test]
    fn worker_readings_share_row_and_decoded_run_until_that_worker_changes() {
        let scratch = ScratchDir::new("worker-read-cache");
        let store = open_migrated_for_tests(&dev_descriptor(
            "worker-read",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "worker".into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_session("worker", "session", task.row_version, 2)
            .unwrap();
        store
            .set_task_substrate_run_json(
                "worker",
                Some(&json!({"latest_run_id":"run", "retained":"x".repeat(600_000)}).to_string()),
                3,
            )
            .unwrap();
        let cache = WorkerReads::default();
        let first = cache.by_session(&store, "session").unwrap().unwrap();
        assert_eq!(first.state.status_run_id(), Some("run"));
        let parses = prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
        let before = parses();
        for _ in 0..100 {
            let next = cache.by_id(&store, "worker").unwrap().unwrap();
            assert!(
                Arc::ptr_eq(&first, &next),
                "row and typed run must not be cloned"
            );
        }
        assert_eq!(
            parses(),
            before,
            "unchanged worker must not reparse its run"
        );
        store
            .set_task_substrate_run_json("worker", Some("{\"latest_run_id\":\"replacement\"}"), 4)
            .unwrap();
        let fresh = cache.by_session(&store, "session").unwrap().unwrap();
        assert!(!Arc::ptr_eq(&first, &fresh));
        assert_eq!(fresh.state.status_run_id(), Some("replacement"));
        let before = parses();
        assert!(Arc::ptr_eq(
            &fresh,
            &cache.by_id(&store, "worker").unwrap().unwrap()
        ));
        assert_eq!(parses(), before);
        static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        store
            .set_task_substrate_run_json("worker", Some("{\"latest_run_id\":\"after-error\"}"), 5)
            .unwrap();
        store.deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        assert!(
            cache.by_session(&store, "session").is_err(),
            "a failed changed read must not reuse the cached run"
        );
        store.clear_sql_fault();
        assert_eq!(
            cache
                .by_id(&store, "worker")
                .unwrap()
                .unwrap()
                .state
                .status_run_id(),
            Some("after-error")
        );
    }

    /// A miss decodes the run text the store hands over, with the observation overlay
    /// patched in (the overlay the runner's tool-call and tool-result events write). It
    /// must give the same state as reading the task in full and decoding its run.
    #[test]
    fn a_miss_decodes_the_same_run_as_a_full_read_with_an_overlay() {
        let scratch = ScratchDir::new("worker-read-overlay");
        let store = open_migrated_for_tests(&dev_descriptor(
            "worker-read-overlay",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "worker".into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let send = |n: usize| {
            json!({"send_id": format!("send-{n}"), "request": {"send_id": format!("send-{n}"),
                "prompt": "x".repeat(4096), "model": {"provider": "p", "id": "m"}}})
        };
        let run = json!({"latest_run_id": "run-1", "active_run_id": "run-1",
            "send_requests": {"send-0": send(0), "send-1": send(1)},
            "run_sends": {"run-0": send(0), "run-1": send(1)},
            "control_tool_calls": ["call-0"]});
        store
            .set_task_substrate_run_json("worker", Some(&run.to_string()), 2)
            .unwrap();
        store
            .set_task_run_overlay(
                "worker",
                json!({"latest_run_id": "run-1", "active_run_id": "run-1",
                    "control_tool_calls": ["call-1", "call-2"], "control_tool_results": ["call-1"]}),
                3,
            )
            .unwrap();
        let miss = WorkerReads::default()
            .by_id(&store, "worker")
            .unwrap()
            .unwrap();
        let full = store.get_task("worker").unwrap().unwrap();
        let mut expected: LlmRunnerRunState =
            serde_json::from_str(full.substrate_run_json.as_deref().unwrap()).unwrap();
        crate::llm_runner_consumer::service_tier::sync(&full, &mut expected);
        assert_eq!(miss.task.substrate_run_json, full.substrate_run_json);
        assert_eq!(
            serde_json::to_value(&miss.state).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
        assert_eq!(miss.state.send_requests.len(), 2);
        assert_eq!(
            miss.state.control_tool_calls.iter().collect::<Vec<_>>(),
            ["call-1", "call-2"],
            "the overlay replaces the stored observations"
        );
    }

    /// The stored document repeats a request for every record of it. The decoded run
    /// holds it once, and never puts one request in the place of another.
    #[test]
    fn a_decoded_run_shares_the_requests_it_records_several_times() {
        let send = |id: &str, prompt: &str| json!({"send_id": id, "request": {"send_id": id, "prompt": prompt}});
        let run = json!({"latest_run_id": "run-1",
            "send_requests": {"first": send("first", "x"), "changed": send("changed", "x")},
            "run_sends": {"run-0": send("first", "x"), "run-1": send("last", "x")},
            "last_send": send("last", "x"),
            "inbox_queued_sends": {"changed": send("changed", "y")}})
        .to_string();
        let state = super::super::decode_run_state(Some(&run)).unwrap();
        let shared = |a: &str, b: &str| {
            let request = |at: &str| match at.split_once('/') {
                Some(("send_requests", id)) => &state.send_requests[id].request,
                Some(("run_sends", run)) => &state.run_sends[run].request,
                Some(("inbox_queued_sends", id)) => &state.inbox_queued_sends[id].request,
                _ => &state.last_send.as_ref().unwrap().request,
            };
            Arc::ptr_eq(request(a), request(b))
        };
        assert!(shared("send_requests/first", "run_sends/run-0"));
        assert!(shared("run_sends/run-1", "last_send"));
        assert!(!shared("run_sends/run-0", "last_send"));
        assert!(!shared(
            "send_requests/changed",
            "inbox_queued_sends/changed"
        ));
        let copied: LlmRunnerRunState = serde_json::from_str(&run).unwrap();
        assert_eq!(
            serde_json::to_value(&state).unwrap(),
            serde_json::to_value(&copied).unwrap()
        );
    }

    /// A worker run with several recorded requests and a single `run_sends` entry.
    /// The first send, the `run_sends` entry and `last_send` carry full tool schemas.
    fn rotation_run() -> String {
        let tools: Vec<_> = (0..44)
            .map(|n| {
                json!({"name": format!("tool_{n}"),
                    "description": format!("Tool {n}. {}", "Reads or edits files in the worker checkout and reports what changed. ".repeat(2)),
                    "parameters": {"type": "object", "properties": {
                        "path": {"type": "string", "description": "Repository-relative path."},
                        "startLine": {"type": "integer", "minimum": 1},
                        "endLine": {"type": "integer", "minimum": 1},
                        "pattern": {"type": "string"},
                        "flags": {"type": "array", "items": {"type": "string", "enum": ["a", "b", "c"]}}},
                        "required": ["path"]}})
            })
            .collect();
        let send = |id: &str, prompt: usize, with_tools: bool| {
            let mut request = json!({"send_id": id, "prompt": "p".repeat(prompt),
                "model": {"provider": "p", "id": "m"}});
            if with_tools {
                request["tools"] = json!(tools);
                request["system"] = json!("s".repeat(6_000));
            }
            json!({"send_id": id, "request": request})
        };
        json!({"latest_run_id": "run-0", "active_run_id": "run-0",
            "send_requests": {"send-0": send("send-0", 12_000, true), "send-1": send("send-1", 16_000, false),
                "send-2": send("send-2", 16_000, false), "send-3": send("send-3", 16_000, false)},
            "run_sends": {"run-0": send("send-r", 46_000, true)},
            "last_send": send("send-l", 42_000, true)})
        .to_string()
    }

    #[test]
    fn worker_readings_keep_twelve_live_sized_runs_hot_in_rotation() {
        let scratch = ScratchDir::new("worker-read-rotation");
        let store = store(&scratch);
        let cache = WorkerReads::default();
        let run = rotation_run();
        assert!((225_000..245_000).contains(&run.len()), "{}", run.len());
        let warmed: Vec<_> = (0..12)
            .map(|i| {
                let id = format!("worker-{i}");
                record_worker(&store, &id, "running", &run);
                let reading = cache.by_id(&store, &id).unwrap().unwrap();
                assert_eq!(reading.state.send_requests.len(), 4);
                reading
            })
            .collect();
        for _ in 0..10 {
            for warm in &warmed {
                let read = cache
                    .by_id(&store, &warm.background_task_id)
                    .unwrap()
                    .unwrap();
                assert!(
                    Arc::ptr_eq(warm, &read),
                    "cache miss for {}",
                    warm.background_task_id
                );
            }
        }
    }

    /// A long-running worker can carry repeated prompts and tool schemas in both
    /// `send_requests` and `run_sends`. Compare the charge with the whole retained
    /// reading, including the raw run in its task row, rather than decode-time peak.
    #[test]
    fn a_typical_reading_is_charged_close_to_its_retained_heap() {
        let tools: Vec<_> = (0..20)
            .map(|n| {
                json!({"name": format!("tool_{n}"),
                    "description": format!("Runs operation {n} on the worker checkout and reports what changed."),
                    "parameters": {"type": "object", "properties": {"path": {"type": "string"},
                        "limit": {"type": "integer"}}, "required": ["path"]}})
            })
            .collect();
        let send = |n: usize| {
            json!({"send_id": format!("send-{n}"), "request": {"send_id": format!("send-{n}"),
                "prompt": "x".repeat(4096), "tools": tools, "model": {"provider": "p", "id": "m"}}})
        };
        let run = json!({"latest_run_id": "run-15",
            "send_requests": (0..16).map(|n| (format!("send-{n}"), send(n))).collect::<serde_json::Map<_, _>>(),
            "run_sends": (0..16).map(|n| (format!("run-{n}"), send(n))).collect::<serde_json::Map<_, _>>()})
        .to_string();
        assert!((250_000..300_000).contains(&run.len()), "{}", run.len());
        let scratch = ScratchDir::new("worker-read-charge");
        let store = store(&scratch);
        record_worker(&store, "worker", "running", &run);
        let original = WorkerReads::default()
            .by_id(&store, "worker")
            .unwrap()
            .unwrap();
        let (reading, heap) = crate::test_heap::retained_heap_bytes(|| {
            Arc::new(WorkerReading::new(
                original.revision.clone(),
                original.task.clone(),
                super::super::decode_run_state(original.substrate_run_json.as_deref()),
                original.decoded_charge,
            ))
        });
        assert_eq!(reading.state.send_requests.len(), 16);
        let charge = reading.charge;
        let error = charge.abs_diff(heap) as f64 / heap as f64;
        assert!(
            error <= 0.2,
            "charged {charge} bytes for a reading that holds {heap} ({:.0} % off)",
            error * 100.0
        );
    }
}
