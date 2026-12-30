//! Core's fleet view: the live status of every agent, held in memory.
//!
//! The phone and desktop draw their fleet screen from `fleet.status` and
//! `fleet.status_watch`. Both serve from one view this module holds, instead
//! of each request re-reading the store. One writer task keeps the view
//! current: the store's change feed names the tables each commit touched, the
//! writer re-reads only the groups of facts those tables feed (see
//! `prefrontal_core_store::FleetGroup`), and every field whose value changed
//! gets a new version. A read is then a memory copy, an unchanged poll is one
//! comparison, and a watch sends only the fields newer than its cursor. The
//! cost of keeping the view follows how often the fleet changes, not how
//! often clients ask or how long the history is.
//!
//! Every five minutes the writer also re-reads everything and compares. A
//! difference means a commit to some table never reached the view (a table a
//! group reads but does not declare); it is logged, recorded for
//! self-diagnosis and replaced with the fresh value.

use prefrontal_core::causes::turn::turn_failed;
use prefrontal_core::held_memory::HeldBytes;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::FleetLastTurnFailure;
use prefrontal_ground::cause_answer;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use prefrontal_core_store::{
    fleet_status_input_tables, AlfonsoCoreStore, FleetAgent, FleetAsksPart, FleetBoardPart,
    FleetBoardStamp, FleetGroup, FleetGroupFailure, FleetRead, FleetResidenceStamp,
    FleetStatusReadError,
};
use rand_core::{OsRng, RngCore};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

use crate::session_activity::SessionActivityTracker;

pub const OP_FLEET_STATUS: &str = "fleet.status";

pub fn last_turn_failure_view(failure: &FleetLastTurnFailure) -> Value {
    let mut value = json!(failure);
    if let Ok(count) = u64::try_from(failure.in_a_row) {
        cause_answer::add_to(&mut value, [turn_failed(count)]);
    }
    value
}

/// The writer re-reads at most once per this interval, so a burst of commits
/// costs one pass.
const PASS_INTERVAL: Duration = Duration::from_millis(500);
/// How often the writer re-reads everything to catch a missed change.
const DRIFT_INTERVAL: Duration = Duration::from_secs(300);
/// After a failed read the writer tries again this long later.
const RETRY_AFTER: Duration = Duration::from_secs(2);
/// How long an agent that left is remembered, so a reconnecting watch learns
/// it left. A cursor older than the oldest forgotten removal gets a resync.
const REMOVAL_MEMORY: Duration = Duration::from_secs(3600);
/// How long a read waits for the view's first build before refusing.
pub const READY_WAIT: Duration = Duration::from_secs(10);
/// Recent drift events kept for self-diagnosis.
const DRIFT_EVENTS_KEPT: usize = 20;

/// The fields of an agent's row, in the order the arrays below use.
const FIELDS: [&str; 27] = [
    "residence",
    "board",
    "work",
    "pendingAskCount",
    "latestActivityMs",
    "activity",
    "activityAtMs",
    "dnd_until_ms",
    "dnd_layers",
    "unavailableGroups",
    "unreadNoticeCount",
    "project",
    "releasedHere",
    "probe",
    "switch",
    "supervisorAgentId",
    "seat",
    "plan",
    "workspace",
    "reports_to",
    "computer",
    "waitingModules",
    "waitingModulesKnown",
    "status",
    "last_turn_failed",
    "waitingCounts",
    "paused",
];
/// Fields a full row carries even when absent (as null); the others are
/// omitted when absent. A patch carries a field that became absent as null.
const ALWAYS_PRESENT: [bool; FIELDS.len()] = [
    true, false, false, false, false, true, false, false, false, false, true, false, false, false,
    false, false, false, false, false, false, false, false, true, false, false, false, false,
];
/// Activity comes from memory, and project information includes filesystem
/// config. Neither is a store-only value the drift check can compare.
const STORE_FIELDS: [bool; FIELDS.len()] = [
    true, true, true, true, true, false, false, true, true, true, true, false, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetStatusError {
    pub code: &'static str,
    pub message: String,
}

impl FleetStatusError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// Whether the view can be served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Readiness {
    /// The first build has not finished.
    Building,
    Ready,
    /// The store cannot answer the fleet read yet (the registry replica is not
    /// ready, or no workspace placement is committed). Reads refuse with this
    /// code; watches wait.
    Unavailable {
        code: &'static str,
        message: String,
    },
}

/// One agent's row: each field's value and the view version at which it last
/// changed, plus the version at which the agent entered the view.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    entered: u64,
    values: [Value; FIELDS.len()],
    versions: [u64; FIELDS.len()],
}
prefrontal_core::held_bytes!(Row { values });

/// An immutable state of the view. Readers hold an `Arc` to one; the writer
/// publishes a new one when anything a client can see changes.
#[derive(Debug, Clone)]
pub struct FleetSnapshot {
    unread_notice_count: i64,
    epoch: Arc<str>,
    version: u64,
    status: Readiness,
    rows: BTreeMap<String, Row>,
    /// Agents that left, with the version at which they left.
    removed: BTreeMap<String, (u64, Instant)>,
    /// A cursor below this may have missed a removal that is no longer
    /// remembered, so it gets a resync.
    removal_floor: u64,
}
prefrontal_core::held_bytes!(entries(rows) FleetSnapshot { rows, removed });

impl FleetSnapshot {
    fn building(epoch: Arc<str>) -> Self {
        Self {
            unread_notice_count: 0,
            epoch,
            version: 0,
            status: Readiness::Building,
            rows: BTreeMap::new(),
            removed: BTreeMap::new(),
            removal_floor: 0,
        }
    }

    pub fn status(&self) -> &Readiness {
        &self.status
    }

    pub fn unread_notice_count(&self) -> i64 {
        self.unread_notice_count
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    /// The token `fleet.status` replies with and the cursor a watch notice
    /// carries: this core process's epoch and the view version.
    pub fn token(&self) -> String {
        format!("{}:{}", self.epoch, self.version)
    }

    /// The view version a token or cursor names, when it was issued by this
    /// core process; None for another process's token or a malformed one.
    pub fn version_of(&self, token: &str) -> Option<u64> {
        let (epoch, version) = token.rsplit_once(':')?;
        (epoch == &*self.epoch).then(|| version.parse().ok())?
    }

    /// Every row, in agent id order.
    pub fn full_rows(&self) -> Vec<Value> {
        self.rows
            .iter()
            .map(|(agent_id, row)| full_row(agent_id, row))
            .collect()
    }

    /// What changed after `version`: a full row for an agent that entered
    /// since, a patch with only the newer fields for one that changed, and
    /// `{agentId, removed: true}` for one that left. None when `version`
    /// cannot be answered (ahead of the view, or older than the removals it
    /// still remembers), so the caller resyncs instead.
    pub fn changes_since(&self, version: u64) -> Option<Vec<Value>> {
        if version > self.version || version < self.removal_floor {
            return None;
        }
        let mut changes: BTreeMap<&str, Value> = BTreeMap::new();
        for (agent_id, row) in &self.rows {
            if row.entered > version {
                changes.insert(agent_id, full_row(agent_id, row));
                continue;
            }
            let mut patch = Map::new();
            for (index, field) in FIELDS.iter().enumerate() {
                if row.versions[index] > version {
                    patch.insert((*field).to_string(), row.values[index].clone());
                }
            }
            // An unknown observation clears the client's list even if the last read found no waits.
            if patch.get("waitingModulesKnown") == Some(&Value::Bool(false)) {
                patch.insert("waitingModules".into(), Value::Null);
            }
            if !patch.is_empty() {
                patch.insert("agentId".into(), json!(agent_id));
                changes.insert(agent_id, Value::Object(patch));
            }
        }
        for (agent_id, (removed_at, _)) in &self.removed {
            if *removed_at > version {
                changes.insert(agent_id, json!({"agentId": agent_id, "removed": true}));
            }
        }
        Some(changes.into_values().collect())
    }
}

fn full_row(agent_id: &str, row: &Row) -> Value {
    let mut object = Map::new();
    object.insert("agentId".into(), json!(agent_id));
    for (index, field) in FIELDS.iter().enumerate() {
        if ALWAYS_PRESENT[index] || !row.values[index].is_null() {
            object.insert((*field).to_string(), row.values[index].clone());
        }
    }
    Value::Object(object)
}

/// What the writer last read for one agent. Groups not re-read in a pass keep
/// these values, which are current because none of their inputs changed.
#[derive(Debug, Clone)]
struct Inputs {
    agent: FleetAgent,
    project: Value,
    board: FleetBoardPart,
    work: BTreeMap<String, i64>,
    waiting_counts: BTreeMap<String, i64>,
    asks: FleetAsksPart,
    dnd: Vec<prefrontal_core_store::FleetDndLayer>,
    notices: i64,
    switch: Value,
    plan: Value,
    last_turn_failed: Value,
    paused: Value,
    unavailable: BTreeSet<FleetGroup>,
}

impl Inputs {
    fn new(agent: FleetAgent) -> Self {
        Self {
            project: Value::Null,
            agent,
            board: FleetBoardPart::default(),
            work: BTreeMap::new(),
            waiting_counts: BTreeMap::new(),
            asks: FleetAsksPart::default(),
            dnd: Vec::new(),
            notices: 0,
            switch: Value::Null,
            plan: Value::Null,
            last_turn_failed: Value::Null,
            paused: Value::Null,
            unavailable: BTreeSet::new(),
        }
    }

    /// The served value of every field, given the session's activity.
    fn values(&self, activity: Option<(&'static str, i64)>) -> [Value; FIELDS.len()] {
        let agent = &self.agent;
        let residence = match &agent.harness {
            Some(harness) => {
                let mut residence = json!({
                    "harness": harness,
                    "state": "active",
                });
                if let Some(session) = &agent.session {
                    residence["session"] = json!(session);
                }
                residence
            }
            None => Value::Null,
        };
        let mut board = json!({
            "lanes": self.board.lanes.lanes,
            "truncated": self.board.lanes.truncated,
        });
        if let Some(status) = &self.board.status {
            if let Some(text) = &status.status_text {
                board["statusText"] = json!(text);
            }
            if let Some(state) = &status.status_state {
                board["statusState"] = json!(state);
            }
            board["updatedAtMs"] = json!(status.updated_at_ms);
        }
        let count = |kind: &str| self.work.get(kind).copied().unwrap_or(0);
        let work = json!({
            "masons": count("mason"),
            "sidekicks": count("sidekick"),
            "consults": count("consult"),
            "campaigns": count("spec_campaign"),
        });
        let latest = self
            .asks
            .latest_asked_at_ms
            .into_iter()
            .chain(
                self.board
                    .status
                    .as_ref()
                    .map(|status| status.updated_at_ms),
            )
            .max();
        let dnd = crate::inbox::phone::committed_status(self.dnd.clone());
        let available = |group| !self.unavailable.contains(&group);
        [
            residence,
            if available(FleetGroup::Board) {
                board
            } else {
                Value::Null
            },
            if available(FleetGroup::Work) {
                work
            } else {
                Value::Null
            },
            if available(FleetGroup::Asks) {
                self.asks.count.map_or(Value::Null, |count| json!(count))
            } else {
                Value::Null
            },
            if available(FleetGroup::Board) && available(FleetGroup::Asks) {
                latest.map_or(Value::Null, |at| json!(at))
            } else {
                Value::Null
            },
            json!(activity.map_or("unknown", |(state, _)| state)),
            activity.map_or(Value::Null, |(_, at)| json!(at)),
            dnd.dnd_until_ms.map_or(Value::Null, |until| json!(until)),
            if dnd.dnd_layers.is_empty() {
                Value::Null
            } else {
                json!(dnd.dnd_layers)
            },
            if self.unavailable.is_empty() {
                Value::Null
            } else {
                json!(self
                    .unavailable
                    .iter()
                    .map(|group| group.name())
                    .collect::<Vec<_>>())
            },
            json!(self.notices),
            self.project.clone(),
            json!(agent.released_here),
            if agent.probe {
                json!(true)
            } else {
                Value::Null
            },
            self.switch.clone(),
            json!(agent.supervisor_agent_id),
            json!(agent.seat),
            self.plan.clone(),
            json!(agent.workspace),
            json!(agent.reports_to),
            json!(agent.computer),
            if !agent.waiting_modules_known || agent.waiting_modules.is_empty() {
                Value::Null
            } else {
                json!(agent.waiting_modules)
            },
            json!(agent.waiting_modules_known),
            agent
                .start_status
                .as_ref()
                .map_or(Value::Null, crate::agent_hire::start_status::app_value),
            self.last_turn_failed.clone(),
            if available(FleetGroup::Work) && !self.waiting_counts.is_empty() {
                json!(self.waiting_counts)
            } else {
                Value::Null
            },
            self.paused.clone(),
        ]
    }
}

/// One field the drift check found stale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriftEvent {
    pub at_ms: i64,
    pub agent_id: String,
    pub field: &'static str,
}

#[derive(Debug, Default)]
struct DriftLog {
    total: u64,
    recent: VecDeque<DriftEvent>,
}

#[derive(Default)]
struct HeldInputs {
    rows: BTreeMap<String, Inputs>,
    board_stamp: Option<Arc<FleetBoardStamp>>,
    residence_stamp: Option<FleetResidenceStamp>,
}

/// The fleet view and its writer.
pub struct FleetView {
    store: Arc<AlfonsoCoreStore>,
    activity: Arc<SessionActivityTracker>,
    epoch: Arc<str>,
    current: RwLock<Arc<FleetSnapshot>>,
    /// Bumped on every publish (a new version or a readiness change).
    published: watch::Sender<u64>,
    inputs: Mutex<HeldInputs>,
    /// Held from a pass's read until its result is applied. Two passes at once
    /// could put the older read over the newer one.
    pass: tokio::sync::Mutex<()>,
    started: AtomicBool,
    drift: Mutex<DriftLog>,
    logged_failures: Mutex<BTreeSet<(String, FleetGroup, String)>>,
    /// The task-state token read with the held work counts. A later commit
    /// that leaves it unchanged changed nothing those counts read.
    work_token: Mutex<Option<Vec<u8>>>,
}

impl FleetView {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.inner_value("fleet.snapshot", &self.current, |snapshot| {
            Some(Arc::clone(snapshot))
        });
        report.measured("fleet.inputs", &self.inputs, |inputs, meter| {
            let rows = inputs.rows.iter().map(|(agent, row)| {
                std::mem::size_of::<(String, Inputs)>()
                    + agent.held_bytes(meter)
                    + row.project.held_bytes(meter)
                    + row.work.held_bytes(meter)
                    + row.waiting_counts.held_bytes(meter)
                    + row.switch.held_bytes(meter)
                    + row.plan.held_bytes(meter)
            });
            let rows: usize = rows.sum();
            (inputs.rows.len(), rows)
        });
        report.measured(
            "fleet.logged_failures",
            &self.logged_failures,
            |failures, _| {
                const EACH: usize = 256;
                (failures.len(), failures.len() * EACH)
            },
        );
    }
}

impl FleetView {
    pub fn new(store: Arc<AlfonsoCoreStore>, activity: Arc<SessionActivityTracker>) -> Arc<Self> {
        let mut random = [0; 16];
        OsRng.fill_bytes(&mut random);
        let epoch: Arc<str> = blake3::hash(&random).to_hex()[..16].into();
        Arc::new(Self {
            store,
            activity,
            current: RwLock::new(Arc::new(FleetSnapshot::building(Arc::clone(&epoch)))),
            epoch,
            published: watch::channel(0).0,
            inputs: Mutex::default(),
            pass: tokio::sync::Mutex::default(),
            started: AtomicBool::new(false),
            drift: Mutex::default(),
            logged_failures: Mutex::default(),
            work_token: Mutex::default(),
        })
    }

    /// Start the writer on the current tokio runtime; later calls do nothing.
    /// The writer holds the view weakly, so it ends when the view's owner
    /// drops it and never keeps the store open past that.
    pub fn start(self: &Arc<Self>) {
        if !self.started.swap(true, Ordering::SeqCst) {
            tokio::spawn(Self::run(Arc::downgrade(self)));
        }
    }

    pub fn snapshot(&self) -> Arc<FleetSnapshot> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Wakes after every publish.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.published.subscribe()
    }

    /// Drift found since this core process started: the total and the most
    /// recent events.
    pub fn drift(&self) -> (u64, Vec<DriftEvent>) {
        let log = self.drift.lock().unwrap_or_else(|e| e.into_inner());
        (log.total, log.recent.iter().cloned().collect())
    }

    /// The view once it can be served. Waits up to `wait` for the first build.
    pub async fn ready(
        self: &Arc<Self>,
        wait: Duration,
    ) -> Result<Arc<FleetSnapshot>, FleetStatusError> {
        self.start();
        let mut published = self.subscribe();
        let deadline = Instant::now() + wait;
        loop {
            let snapshot = self.snapshot();
            match &snapshot.status {
                Readiness::Ready => return Ok(snapshot),
                Readiness::Unavailable { code, message } => {
                    return Err(FleetStatusError::new(*code, message.clone()))
                }
                Readiness::Building => {}
            }
            tokio::select! {
                changed = published.changed() => if changed.is_err() {
                    break;
                },
                _ = tokio::time::sleep_until(deadline) => break,
            }
        }
        Err(FleetStatusError::new(
            "fleet_status_warming",
            "core is still building the fleet view; retry shortly",
        ))
    }

    /// `fleet.status {token?}`: every row, or `unchanged` when the caller's
    /// token is the current one.
    pub async fn read(self: &Arc<Self>, params: Value) -> Result<Value, FleetStatusError> {
        let request: Request = serde_json::from_value(params).map_err(|error| {
            FleetStatusError::new(
                "invalid_request",
                format!("{OP_FLEET_STATUS} params: {error}"),
            )
        })?;
        let snapshot = self.ready(READY_WAIT).await?;
        let token = snapshot.token();
        // A malformed token asks for the full payload rather than refusing.
        if request.token.as_ref().and_then(Value::as_str) == Some(token.as_str()) {
            return Ok(json!({"token": token, "unchanged": true}));
        }
        Ok(
            json!({"token": token, "unchanged": false, "agents": snapshot.full_rows(), "unreadNoticeCount":snapshot.unread_notice_count()}),
        )
    }

    fn publish(&self, snapshot: FleetSnapshot) {
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(snapshot);
        self.published.send_modify(|count| *count += 1);
    }

    fn set_status(&self, status: Readiness) {
        // Every publish happens under the inputs lock, so two publishes never
        // build on the same snapshot and reuse a version.
        let _inputs = self.inputs.lock().unwrap_or_else(|e| e.into_inner());
        let current = self.snapshot();
        if current.status != status {
            let mut next = (*current).clone();
            next.status = status;
            self.publish(next);
        }
    }

    async fn run(view: Weak<Self>) {
        let Some(this) = view.upgrade() else {
            return;
        };
        let tables: Vec<&'static str> = fleet_status_input_tables().into_iter().collect();
        // Subscribe before the first read, so a commit landing during it is
        // either in that read or wakes a later pass.
        let subscription = this.store.change_feed().subscribe(Some(&tables));
        let notify = Arc::new(Notify::new());
        let waker = Arc::clone(&notify);
        subscription.set_waker(Arc::new(move || waker.notify_one()));
        let mut activity = this.activity.subscribe_changes();
        let mut activity_seen = *activity.borrow_and_update();
        let mut activity_open = true;
        // The view's publish channel closes when the view drops, which ends
        // this loop even while it is waiting.
        let mut published = this.published.subscribe();
        drop(this);

        let mut full = true;
        let mut dirty: BTreeSet<String> = BTreeSet::new();
        let mut activity_dirty = false;
        let mut not_before = Instant::now();
        let mut next_drift = Instant::now() + DRIFT_INTERVAL;
        loop {
            if let Some(wake) = subscription.take() {
                dirty.extend(wake.tables.iter().cloned());
            }
            let pending = full || activity_dirty || !dirty.is_empty();
            tokio::select! {
                biased;
                closed = published.changed() => if closed.is_err() {
                    return;
                },
                _ = notify.notified() => {}
                changed = activity.changed(), if activity_open => match changed {
                    Ok(()) => activity_dirty = true,
                    // The tracker went away with its runtime.
                    Err(_) => activity_open = false,
                },
                _ = tokio::time::sleep_until(not_before), if pending => {
                    let Some(this) = view.upgrade() else {
                        return;
                    };
                    if let Some(wake) = subscription.take() {
                        dirty.extend(wake.tables.iter().cloned());
                    }
                    let activity_latest = *activity.borrow_and_update();
                    let activity_changed = activity_latest != activity_seen;
                    activity_seen = activity_latest;
                    let tables = std::mem::take(&mut dirty);
                    let was_full = std::mem::take(&mut full);
                    activity_dirty = false;
                    let ok = this.pass_after(&tables, was_full, activity_changed).await;
                    if ok {
                        not_before = Instant::now() + PASS_INTERVAL;
                    } else {
                        // Keep what this pass owed; a later pass covers it.
                        dirty.extend(tables);
                        full = was_full;
                        not_before = Instant::now() + RETRY_AFTER;
                    }
                }
                _ = tokio::time::sleep_until(next_drift) => {
                    let Some(this) = view.upgrade() else {
                        return;
                    };
                    next_drift = Instant::now() + DRIFT_INTERVAL;
                    if let Some(wake) = subscription.take() {
                        dirty.extend(wake.tables.iter().cloned());
                    }
                    // Pending changes are the next pass's job, and a check
                    // against them would report them as drift.
                    if !full && dirty.is_empty() {
                        let groups = BTreeSet::from(FleetGroup::ALL);
                        if !this.pass(groups, true, true).await {
                            // A failed check may have marked the view unavailable;
                            // retry a full pass soon instead of waiting for the
                            // next drift interval or an unrelated commit.
                            full = true;
                            not_before = Instant::now() + RETRY_AFTER;
                        }
                    }
                }
            }
        }
    }

    async fn pass_after(
        self: &Arc<Self>,
        tables: &BTreeSet<String>,
        full: bool,
        activity_changed: bool,
    ) -> bool {
        let groups = if full {
            BTreeSet::from(FleetGroup::ALL)
        } else {
            self.groups_to_read(tables).await
        };
        if groups.is_empty() {
            // Even without new row values, a pass can retire removal history
            // that an older cursor still relies on.
            let now = Instant::now();
            let removal_expired = self
                .snapshot()
                .removed
                .values()
                .any(|(_, removed_at)| now.duration_since(*removed_at) >= REMOVAL_MEMORY);
            if activity_changed || removal_expired {
                self.apply(None, false);
            }
            return true;
        }
        // Only tables that a board is read from decide whether the held
        // summaries still hold. A task or notice written meanwhile doesn't.
        let board_inputs = FleetGroup::Board.input_tables();
        let board_local = !full
            && tables
                .iter()
                .filter(|table| board_inputs.contains(&table.as_str()))
                .all(|table| matches!(table.as_str(), "board_item" | "board_lane" | "board_block"));
        self.pass_with_board_reuse(groups, full, false, board_local)
            .await
    }

    /// The groups a commit to `tables` may have changed. Task commits that only
    /// move ordinary progress or clocks are frequent and leave the work counts
    /// as they were. A routing hold starting or ending advances the token too.
    /// When the token still matches and no other work input changed, work is not read again.
    async fn groups_to_read(&self, tables: &BTreeSet<String>) -> BTreeSet<FleetGroup> {
        let mut groups = FleetGroup::touched_by(tables.iter().map(String::as_str));
        let work_inputs = FleetGroup::Work.input_tables();
        let only_tasks = tables
            .iter()
            .filter(|table| work_inputs.contains(&table.as_str()))
            .all(|table| table == "manager_task");
        if !groups.contains(&FleetGroup::Work) || !only_tasks {
            return groups;
        }
        let Some(held) = self
            .work_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return groups;
        };
        let store = Arc::clone(&self.store);
        let current = tokio::task::spawn_blocking(move || store.fleet_work_token()).await;
        if matches!(current, Ok(Ok(Some(current))) if current == held) {
            groups.remove(&FleetGroup::Work);
        }
        groups
    }

    /// Read `groups` (all of them when `full`) and apply the result. With
    /// `drift_check`, a read that no commit raced is compared with the held
    /// view first. False when the read failed.
    async fn pass(
        self: &Arc<Self>,
        groups: BTreeSet<FleetGroup>,
        full: bool,
        drift_check: bool,
    ) -> bool {
        self.pass_with_board_reuse(groups, full, drift_check, false)
            .await
    }

    async fn pass_with_board_reuse(
        self: &Arc<Self>,
        groups: BTreeSet<FleetGroup>,
        full: bool,
        drift_check: bool,
        board_local: bool,
    ) -> bool {
        let _pass = self.pass.lock().await;
        let (held, board_stamp, residence_stamp) = if full {
            (None, None, None)
        } else {
            let inputs = self.inputs.lock().unwrap_or_else(|e| e.into_inner());
            let agents = inputs
                .rows
                .values()
                .map(|inputs| inputs.agent.clone())
                .collect::<Vec<_>>();
            let stamp = if board_local {
                inputs.board_stamp.clone()
            } else {
                None
            };
            (Some(agents), stamp, inputs.residence_stamp)
        };
        let store = Arc::clone(&self.store);
        let result = tokio::task::spawn_blocking(move || {
            let seq_before = store.change_feed().current_seq();
            let read = store.read_fleet_status_retained(
                &groups,
                held.as_deref(),
                board_stamp.as_deref(),
                residence_stamp,
            );
            let raced = store.change_feed().current_seq() != seq_before;
            (read, raced)
        })
        .await;
        let (read, raced) = match result {
            Ok(answer) => answer,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] fleet view read task failed: {error}");
                return false;
            }
        };
        match read {
            Ok(read) => {
                self.log_failures(&read.failures);
                // Counts that failed for an agent are not current; leaving the
                // token unset makes the next task commit count work again.
                let work_token = read.work.is_some().then(|| {
                    read.work_token.clone().filter(|_| {
                        !read
                            .failures
                            .iter()
                            .any(|failure| failure.group == FleetGroup::Work)
                    })
                });
                let view = Arc::clone(self);
                let applied = tokio::task::spawn_blocking(move || {
                    view.apply(Some(read), drift_check && !raced)
                })
                .await
                .is_ok();
                if let (true, Some(token)) = (applied, work_token) {
                    *self.work_token.lock().unwrap_or_else(|e| e.into_inner()) = token;
                }
                applied
            }
            Err(FleetStatusReadError::NotActivated) => {
                self.set_status(Readiness::Unavailable {
                    code: "registry_not_activated",
                    message: self.not_activated_message(),
                });
                false
            }
            Err(FleetStatusReadError::PlacementUnavailable) => {
                self.set_status(Readiness::Unavailable {
                    code: "workspace_membership_unavailable",
                    message: "workspace membership is unavailable: no committed placement".into(),
                });
                false
            }
            Err(FleetStatusReadError::Storage(error)) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] fleet view read failed: {error}");
                false
            }
        }
    }

    fn log_failures(&self, failures: &[FleetGroupFailure]) {
        let mut logged = self
            .logged_failures
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for failure in failures {
            if logged.insert((
                failure.agent_id.clone(),
                failure.group,
                failure.code.clone(),
            )) {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] fleet view head read failed: agent_id={} group={} code={} error={}",
                    failure.agent_id, failure.group.name(), failure.code, failure.error
                );
            }
        }
    }

    /// Read everything now and apply it, as a writer pass would, so a test
    /// observes a change without waiting for the writer's next pass.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn refresh_now(self: &Arc<Self>) {
        self.pass(BTreeSet::from(FleetGroup::ALL), true, false)
            .await;
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn check_drift_now_for_test(self: &Arc<Self>) {
        self.pass(BTreeSet::from(FleetGroup::ALL), true, true).await;
    }

    /// A fixture-driven view with no background writer. Tests that write through
    /// external SQLite connections explicitly call `refresh_now` before reads;
    /// disabling the writer keeps those passes serialized and lets dropping the
    /// view release the store lease for reopen and restore tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new_manual_for_test(
        store: Arc<AlfonsoCoreStore>,
        activity: Arc<SessionActivityTracker>,
    ) -> Arc<Self> {
        let view = Self::new(store, activity);
        view.started.store(true, Ordering::SeqCst);
        view
    }

    fn not_activated_message(&self) -> String {
        match self.store.agent_identity_cutover_state() {
            Ok(Some(state)) => format!(
                "agent registry replica not ready: {}",
                serde_json::to_value(state)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_else(|| "unknown".into())
            ),
            _ => "agent registry has not been activated".into(),
        }
    }

    /// Fold a read (None when only activity changed) into the held inputs,
    /// recompute every row and publish when anything a client sees changed.
    fn apply(&self, read: Option<FleetRead>, drift_check: bool) {
        // Every publish happens under the inputs lock, so two publishes never
        // build on the same snapshot and reuse a version.
        let mut held = self.inputs.lock().unwrap_or_else(|e| e.into_inner());
        let HeldInputs {
            rows: inputs,
            board_stamp: held_board_stamp,
            residence_stamp: held_residence_stamp,
        } = &mut *held;
        let current = self.snapshot();
        let mut unread_notice_count = current.unread_notice_count;
        // An activity change before the first successful read has no rows to
        // land on; the first read picks it up.
        if read.is_none() && current.status != Readiness::Ready {
            return;
        }
        if let Some(read) = read {
            let groups = read.groups();
            let FleetRead {
                agents,
                residence_stamp,
                boards,
                reused_boards,
                board_stamp,
                work,
                waiting_counts,
                asks,
                dnd,
                notices,
                switches,
                plans,
                last_turn_failures,
                pauses,
                failures,
                work_token: _,
            } = read;
            *held_residence_stamp = residence_stamp;
            if let Some((_, total)) = &notices {
                unread_notice_count = *total;
            }
            if boards.is_some() {
                *held_board_stamp = board_stamp;
            }
            let mut next = BTreeMap::new();
            let mut repository = crate::project_information::repository_lookup();
            for agent in agents {
                let mut entry = inputs
                    .remove(&agent.agent_id)
                    .unwrap_or_else(|| Inputs::new(agent.clone()));
                entry.agent = agent;
                entry.project = crate::project_information::value_with_repository(
                    entry.agent.project_id.as_deref(),
                    entry.agent.project_name.as_deref(),
                    &entry.agent.project_roots,
                    entry.agent.working_root.as_deref(),
                    &mut repository,
                );
                entry.unavailable.retain(|group| !groups.contains(group));
                entry.unavailable.extend(
                    failures
                        .iter()
                        .filter(|failure| failure.agent_id == entry.agent.agent_id)
                        .map(|failure| failure.group),
                );
                if let Some(boards) = boards
                    .as_ref()
                    .filter(|_| !reused_boards.contains(&entry.agent.agent_id))
                {
                    entry.board = boards
                        .get(&entry.agent.agent_id)
                        .cloned()
                        .unwrap_or_default();
                }
                if let Some(work) = &work {
                    entry.work = work.get(&entry.agent.agent_id).cloned().unwrap_or_default();
                }
                if let Some(waiting) = &waiting_counts {
                    entry.waiting_counts = waiting
                        .get(&entry.agent.agent_id)
                        .cloned()
                        .unwrap_or_default();
                }
                if let Some(asks) = &asks {
                    entry.asks = asks.get(&entry.agent.agent_id).cloned().unwrap_or_default();
                }
                if let Some(dnd) = &dnd {
                    entry.dnd = dnd.get(&entry.agent.agent_id).cloned().unwrap_or_default();
                }
                if let Some((counts, _)) = &notices {
                    entry.notices = counts.get(&entry.agent.agent_id).copied().unwrap_or(0);
                }
                if let Some(switches) = &switches {
                    entry.switch = switches
                        .get(&entry.agent.agent_id)
                        .map_or(Value::Null, |row| {
                            json!({
                                "switchId": row.switch_id,
                                "state": row.state,
                                "to": {"harness": row.target_harness},
                            })
                        });
                }
                if let Some(plans) = &plans {
                    entry.plan = json!(plans.get(&entry.agent.agent_id));
                }
                if let Some(last_turn_failures) = &last_turn_failures {
                    entry.last_turn_failed = last_turn_failures
                        .get(&entry.agent.agent_id)
                        .map_or(Value::Null, last_turn_failure_view);
                }
                if let Some(pauses) = &pauses {
                    entry.paused = json!(pauses.get(&entry.agent.agent_id));
                }
                next.insert(entry.agent.agent_id.clone(), entry);
            }
            *inputs = next;
        }
        let version = current.version + 1;
        let now = Instant::now();
        let mut changed = current.status != Readiness::Ready
            || unread_notice_count != current.unread_notice_count;
        let mut rows = BTreeMap::new();
        let mut drifted = Vec::new();
        for (agent_id, entry) in inputs.iter() {
            let activity = entry
                .agent
                .harness
                .as_ref()
                .and(entry.agent.session.as_deref())
                .and_then(|session| self.activity.get(session))
                .map(|(state, at)| (state.wire(), at));
            let values = entry.values(activity);
            let row = match current.rows.get(agent_id) {
                Some(held) => {
                    let mut row = held.clone();
                    for index in 0..FIELDS.len() {
                        if row.values[index] != values[index] {
                            if drift_check && STORE_FIELDS[index] {
                                drifted.push((agent_id.clone(), FIELDS[index]));
                            }
                            row.values[index] = values[index].clone();
                            row.versions[index] = version;
                            changed = true;
                        }
                    }
                    row
                }
                None => {
                    changed = true;
                    Row {
                        entered: version,
                        values,
                        versions: [version; FIELDS.len()],
                    }
                }
            };
            rows.insert(agent_id.clone(), row);
        }
        let mut removed = current.removed.clone();
        for agent_id in current.rows.keys() {
            if !rows.contains_key(agent_id) {
                removed.insert(agent_id.clone(), (version, now));
                changed = true;
            }
        }
        // An agent that came back is a full row again; it is no longer removed.
        removed.retain(|agent_id, _| !rows.contains_key(agent_id));
        let mut removal_floor = current.removal_floor;
        removed.retain(|_, (at_version, at)| {
            let keep = now.duration_since(*at) < REMOVAL_MEMORY;
            if !keep {
                removal_floor = removal_floor.max(*at_version);
            }
            keep
        });
        if !drifted.is_empty() {
            self.record_drift(&drifted);
        }
        if !changed && removal_floor == current.removal_floor {
            return;
        }
        self.publish(FleetSnapshot {
            unread_notice_count,
            epoch: Arc::clone(&self.epoch),
            version: if changed { version } else { current.version },
            status: Readiness::Ready,
            rows,
            removed,
            removal_floor,
        });
    }

    fn record_drift(&self, drifted: &[(String, &'static str)]) {
        let at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let mut log = self.drift.lock().unwrap_or_else(|e| e.into_inner());
        for (agent_id, field) in drifted {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ERROR: fleet view drift agent={agent_id} field={field}: \
                 the held value differed from a fresh read with no commit in between, so a \
                 table this field reads is missing from its group's declared inputs"
            );
            log.total += 1;
            log.recent.push_back(DriftEvent {
                at_ms,
                agent_id: agent_id.clone(),
                field,
            });
            while log.recent.len() > DRIFT_EVENTS_KEPT {
                log.recent.pop_front();
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    token: Option<Value>,
    // Caller identity the plugin's shared route stamps onto every call. The
    // fleet is the same for every caller, so these are accepted and unused.
    #[serde(default)]
    #[allow(dead_code)]
    harness: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    session_id: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    session: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    caller_directory: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    caller_session: Option<String>,
}

#[cfg(test)]
#[path = "fleet_status_tests.rs"]
mod tests;
