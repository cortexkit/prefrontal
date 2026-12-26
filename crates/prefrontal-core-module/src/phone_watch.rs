//! Phone watch operations: subscribable replacements for the reads the phone
//! used to poll.
//!
//! Each watch is a management `query` the manifest marks with watch delivery.
//! Callosum opens a route per phone, sends one request, and relays every frame
//! the handler emits (`RequestCtx::emit`) to the phone as one notice. A watch
//! ends with StreamEnd when the phone cancels, its route goes away or core is
//! stopping, and with an Error frame when the read it replaces would now refuse.
//!
//! Comments here number the ops as the phone-watch design does:
//!
//! | op | watch                          | replaced read               |
//! |----|--------------------------------|-----------------------------|
//! | 1  | `ask.watch_pending_for_user`   | `ask.list_pending_for_user` |
//! | 2  | `fleet.status_watch`           | `fleet.status`              |
//! | 3  | `board.versions_watch`         | `board.versions`            |
//! | 6  | `rooms.watch_for_user`         | `rooms.list_for_user`       |
//! | 7  | `rooms.posts_watch`            | `rooms.read_for_user`       |
//! | 8  | `work.graph_watch`             | `work.graph`                |
//! | 9  | `artifact.list_for_user_watch` | `artifact.list_for_user`    |
//! | 10 | `review.list_for_user_watch`   | `review.list_for_user`      |
//! | 11 | `presence.delivery_watch`      | `presence.delivery_get`     |
//!
//! Ops 1 and 6 are snapshot watches with a replay journal: the first notice is
//! `resync` (or, for a resumable cursor, a `changes` replay), and later notices
//! carry the rows that changed, entered or left. Op 2 serves core's in-memory
//! fleet view (`prefrontal_core_module::fleet_status`): its first notice
//! carries every row, and later notices only the fields that changed. Op 3 sends a
//! full set of board versions, then hints. Op 7 sends room events, and its first
//! notice always carries the room's current permissions, pending and hub state.
//! The graph, content-list, persona-list and delivery watches send tagged full
//! snapshots, or a digest hint when the snapshot would exceed the relay's notice bound.
//!
//! Every watch uses the admission checks of its read, so it admits exactly the
//! callers the read admits. Rows, events and replies inside notices come from
//! the read's own code path, so they are byte-identical to what the read serves.
//!
//! Every notice body is at most [`NOTICE_BOUND`] bytes; each op has its own
//! fallback for a body that would not fit. At most [`MAX_OPEN_WATCHES`] watches
//! are open per core process. A watch awaits its own emits, so a phone that
//! stops reading parks only its own task; no commit, read or health call waits
//! on a watch, and no store lock is held while emitting.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use std::time::Duration;

#[cfg(test)]
use prefrontal_core::rooms::types::RoomKind;
use prefrontal_core_store::change_journal::JournalOp;
use prefrontal_core_store::room_hub::ROOM_HUB_LINK_INPUT;
use serde_json::{json, Map, Value};
#[cfg(test)]
use subc_client_rs::RouteHandle;
use subc_client_rs::{HandlerOutcome, RequestCtx};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind, OperationDelivery};
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

use crate::{CoreHandler, CoreState, RouteContext};

mod admission;
mod agent_configuration;
mod ask_rows;
pub(super) mod awaited_work_approvals;
mod board;
mod graph_gate;
mod harness_switch;
mod input_tables;
mod snapshot_rows;
use graph_gate::snapshot_frame;
use snapshot_rows::{injected_read_failure, SnapshotRow, WatchRows};

use admission::admit;
pub(crate) use ask_rows::stamp_ask_read;
use ask_rows::{pending_ask_row, terminal_records};

/// The largest notice body a watch emits: the serialized UTF-8 JSON passed to
/// `emit`, wrappers included. Callosum's fed relay carries at most this much per
/// notice; exactly this many bytes is allowed.
pub(crate) const NOTICE_BOUND: usize = 196_608;

/// Open watches per core process, across every route and op.
pub(crate) const MAX_OPEN_WATCHES: usize = 32;

/// Most snapshot watches evaluate at most once per this interval.
const SNAPSHOT_MIN_INTERVAL: Duration = Duration::from_secs(1);
/// A work graph rebuilds only for commits to its own rows (see `graph_gate`),
/// and those change every few seconds while its workers run. Three seconds
/// keeps a busy graph at the rate the desktop polled it before the watch existed.
const GRAPH_MIN_INTERVAL: Duration = Duration::from_secs(3);
/// After a transient failure a watch re-evaluates this long later, whether or
/// not another wake arrives.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// rooms.read_for_user serves at most this many events per read.
const MAX_ROOM_EVENTS_PER_READ: u64 = 2000;

/// The app watch operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum WatchOp {
    PendingAsks,
    FleetStatus,
    AwaitedWorkApprovals,
    HarnessSwitch,
    AgentConfiguration,
    BoardVersions,
    RoomList,
    RoomPosts,
    Notices,
    WorkGraph,
    ArtifactList,
    ReviewList,
    PersonaList,
    PresenceDelivery,
}

impl WatchOp {
    pub(crate) const ALL: [WatchOp; 14] = [
        WatchOp::PendingAsks,
        WatchOp::FleetStatus,
        WatchOp::AwaitedWorkApprovals,
        WatchOp::HarnessSwitch,
        WatchOp::AgentConfiguration,
        WatchOp::BoardVersions,
        WatchOp::RoomList,
        WatchOp::RoomPosts,
        WatchOp::Notices,
        WatchOp::WorkGraph,
        WatchOp::ArtifactList,
        WatchOp::ReviewList,
        WatchOp::PersonaList,
        WatchOp::PresenceDelivery,
    ];

    pub(crate) fn method(self) -> &'static str {
        match self {
            WatchOp::PendingAsks => "ask.watch_pending_for_user",
            WatchOp::FleetStatus => "fleet.status_watch",
            WatchOp::AwaitedWorkApprovals => prefrontal_base::awaited_work::approvals::WATCH,
            WatchOp::HarnessSwitch => crate::harness_switch_app::WATCH,
            WatchOp::AgentConfiguration => prefrontal_core_module::agent_configuration::WATCH,
            WatchOp::BoardVersions => "board.versions_watch",
            WatchOp::RoomList => "rooms.watch_for_user",
            WatchOp::RoomPosts => "rooms.posts_watch",
            WatchOp::Notices => "notice.watch",
            WatchOp::WorkGraph => "work.graph_watch",
            WatchOp::ArtifactList => "artifact.list_for_user_watch",
            WatchOp::ReviewList => "review.list_for_user_watch",
            WatchOp::PersonaList => "persona.list_watch",
            WatchOp::PresenceDelivery => "presence.delivery_watch",
        }
    }

    /// The read this watch replaces; its admission runs under this name.
    pub(crate) fn read_method(self) -> &'static str {
        match self {
            WatchOp::PendingAsks => "ask.list_pending_for_user",
            WatchOp::FleetStatus => prefrontal_core_module::fleet_status::OP_FLEET_STATUS,
            WatchOp::AwaitedWorkApprovals => prefrontal_base::awaited_work::approvals::READ,
            WatchOp::HarnessSwitch => crate::harness_switch_app::STATUS,
            WatchOp::AgentConfiguration => prefrontal_core_module::agent_configuration::READ,
            WatchOp::BoardVersions => "board.versions",
            WatchOp::RoomList => "rooms.list_for_user",
            WatchOp::RoomPosts => "rooms.read_for_user",
            WatchOp::Notices => "notice.list",
            WatchOp::WorkGraph => "work.graph",
            WatchOp::ArtifactList => prefrontal_core_module::content_lists::OP_ARTIFACT_LIST,
            WatchOp::ReviewList => prefrontal_core_module::content_lists::OP_REVIEW_LIST,
            WatchOp::PersonaList => prefrontal_core_module::persona_authoring::LIST,
            WatchOp::PresenceDelivery => prefrontal_core_module::presence_delivery::OP,
        }
    }

    pub(crate) fn from_method(method: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|op| op.method() == method)
    }

    /// Params only the watch takes. They are removed before the read's
    /// admission runs, so the read's gates and filter rewrites never see them.
    fn watch_params(self) -> &'static [&'static str] {
        match self {
            WatchOp::PendingAsks | WatchOp::FleetStatus | WatchOp::RoomList | WatchOp::Notices => {
                &["cursor"]
            }
            // agentIds replaces board.versions' `sessions`; a cursor is ignored.
            WatchOp::BoardVersions => &["agentIds", "cursor"],
            WatchOp::RoomPosts
            | WatchOp::AwaitedWorkApprovals
            | WatchOp::HarnessSwitch
            | WatchOp::AgentConfiguration
            | WatchOp::WorkGraph
            | WatchOp::ArtifactList
            | WatchOp::ReviewList
            | WatchOp::PersonaList
            | WatchOp::PresenceDelivery => &[],
        }
    }
}

/// The manifest entries: every watch is a query.
pub(crate) fn operations() -> Vec<ManagementOperation> {
    WatchOp::ALL
        .into_iter()
        .map(|op| ManagementOperation {
            name: op.method().to_string(),
            kind: ManagementOperationKind::Query,
            description: None,
        })
        .collect()
}

/// The manifest's `operation_delivery`: every watch has watch delivery.
pub(crate) fn operation_delivery() -> BTreeMap<String, OperationDelivery> {
    WatchOp::ALL
        .into_iter()
        .map(|op| (op.method().to_string(), OperationDelivery::WATCH))
        .chain([(
            crate::app_operation::quick_sessions::WATCH.to_owned(),
            OperationDelivery::WATCH,
        )])
        .collect()
}

#[path = "live_upgrade/watch_slots.rs"]
mod watch_slots;
use watch_slots::WatchSlot;
pub(crate) use watch_slots::{OpenRefusal, WatchRegistry};

#[cfg(test)]
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn error_end(code: &str, message: impl Into<String>) -> HandlerOutcome {
    crate::error_outcome(code.to_string(), message.into())
}

fn encode(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("a JSON value always serializes")
}

/// Entry point from `handle_request`: run the replaced read's gates, take a
/// capacity slot, and serve the watch until it ends.
pub(crate) async fn serve(
    handler: &CoreHandler,
    ctx: RequestCtx,
    op: WatchOp,
    params: Value,
    state: Arc<CoreState>,
    route: Option<RouteContext>,
    connection: u64,
) -> HandlerOutcome {
    let (read_params, watch_params) = split_params(op, params);
    let read_method = op.read_method();
    if op == WatchOp::HarnessSwitch {
        if let Err(refusal) = crate::harness_switch_app::admit(route.as_ref()) {
            return refusal.outcome();
        }
    }
    if let Some(refusal) = crate::breaker_method_gate(state.breaker.as_ref(), read_method) {
        return refusal;
    }
    if state.breaker.is_none()
        && !matches!(op, WatchOp::HarnessSwitch | WatchOp::AgentConfiguration)
    {
        if let Some(refusal) =
            crate::project_config_refusal(&state.manager, route.as_ref(), Some(read_method)).await
        {
            return crate::error_outcome(refusal.token(), refusal.message());
        }
    }
    let module_id = handler.inner.module_id.clone();
    let params = match admit(&state, &module_id, route.as_ref(), op, read_params.clone()) {
        Ok(params) => params,
        Err(refusal) => return refusal,
    };
    let slot = match handler
        .inner
        .phone_watches
        .open(connection, ctx.route_handle())
    {
        Ok(slot) => slot,
        Err(OpenRefusal::Capacity) => {
            return error_end(
                "watch_capacity",
                format!("core already serves {MAX_OPEN_WATCHES} open watches; close one first"),
            )
        }
        Err(OpenRefusal::Stopping) => return HandlerOutcome::Streamed,
    };
    let watch = Watch {
        ended: slot.ended.clone(),
        _slot: slot,
        registry: Arc::clone(&handler.inner.phone_watches),
        ctx,
        state,
        route,
        module_id,
        op,
        read_params,
        params,
        watch_params,
    };
    match op {
        WatchOp::PendingAsks => run_snapshot(watch, SnapshotKind::Asks).await,
        WatchOp::FleetStatus => run_fleet_status(watch).await,
        WatchOp::AwaitedWorkApprovals => awaited_work_approvals::run(watch).await,
        WatchOp::HarnessSwitch => harness_switch::run(watch).await,
        WatchOp::AgentConfiguration => agent_configuration::run(watch).await,
        WatchOp::RoomList => run_snapshot(watch, SnapshotKind::Rooms).await,
        WatchOp::BoardVersions => board::run_board_versions(watch).await,
        WatchOp::RoomPosts => run_posts(watch).await,
        WatchOp::Notices => run_snapshot(watch, SnapshotKind::Notices).await,
        WatchOp::WorkGraph
        | WatchOp::ArtifactList
        | WatchOp::ReviewList
        | WatchOp::PersonaList
        | WatchOp::PresenceDelivery => run_read_snapshot(watch).await,
    }
}

/// Separate the watch's own params from the read's.
fn split_params(op: WatchOp, params: Value) -> (Value, Map<String, Value>) {
    let mut watch_params = Map::new();
    let read_params = match params {
        Value::Object(mut object) => {
            for key in op.watch_params() {
                if let Some(value) = object.remove(*key) {
                    watch_params.insert((*key).to_string(), value);
                }
            }
            Value::Object(object)
        }
        other => other,
    };
    (read_params, watch_params)
}

/// Everything one open watch needs.
struct Watch {
    ctx: RequestCtx,
    ended: watch::Receiver<bool>,
    _slot: WatchSlot,
    registry: Arc<WatchRegistry>,
    state: Arc<CoreState>,
    route: Option<RouteContext>,
    module_id: String,
    op: WatchOp,
    /// The read's params as the phone sent them, before admission.
    read_params: Value,
    /// The params the read dispatches after admission.
    params: Value,
    watch_params: Map<String, Value>,
}

/// Why a watch stopped emitting: it was cancelled, its route is gone, core is
/// stopping, or the emit itself failed. Each ends the watch with StreamEnd.
struct Stopped;

impl Watch {
    /// The watched read's answer. `graph` holds the rows a work graph watch
    /// already read; the other watches pass `None`.
    async fn read_snapshot(
        &self,
        graph: prefrontal_core_module::work_graph_read::GraphRead,
    ) -> Result<Value, ReadFailure> {
        let params = self.readmit().map_err(ReadFailure::Refusal)?;
        let state = Arc::clone(&self.state);
        let route = self.route.clone();
        let op = self.op;
        blocking(move || match op {
            WatchOp::PresenceDelivery => {
                prefrontal_core_module::presence_delivery::build(&state.store, params).map_err(
                    |error| {
                        op_failure(crate::op_error::OpError {
                            detail: None,
                            code: error.code,
                            message: error.message,
                            retry_after_ms: None,
                        })
                    },
                )
            }
            WatchOp::WorkGraph => state.manager.work_graph_op(params, graph).map_err(|error| {
                op_failure(crate::op_error::OpError {
                    detail: None,
                    code: error.code,
                    message: error.message,
                    retry_after_ms: None,
                })
            }),
            WatchOp::ArtifactList | WatchOp::ReviewList => {
                prefrontal_core_module::content_lists::dispatch(
                    op.read_method(),
                    params,
                    &state.store,
                    crate::content_list_operator(route.as_ref()),
                )
                .map_err(|error| {
                    op_failure(crate::op_error::OpError {
                        detail: None,
                        code: error.code,
                        message: error.message,
                        retry_after_ms: None,
                    })
                })
            }
            WatchOp::PersonaList => state
                .manager
                .dispatch_persona_authoring(op.read_method(), params)
                .map_err(|error| {
                    let transient = is_transient_code(&error.code);
                    let outcome = crate::error_body_outcome(error);
                    if transient {
                        ReadFailure::Transient(outcome)
                    } else {
                        ReadFailure::Refusal(outcome)
                    }
                }),
            _ => unreachable!("only full-answer watches use read_snapshot"),
        })
        .await
        .ok_or_else(ReadFailure::worker_failed)?
    }

    fn is_stopped(&self) -> bool {
        self.ctx.cancellation_token().is_cancelled() || *self.ended.borrow()
    }

    /// Resolves once the watch must end with StreamEnd.
    async fn stopped(&self) {
        let mut ended = self.ended.clone();
        tokio::select! {
            _ = self.ctx.cancelled() => {}
            _ = ended.wait_for(|ended| *ended) => {}
        }
    }

    /// Emit one notice body. No emit starts once the watch is stopped.
    async fn emit(&self, body: Vec<u8>) -> Result<(), Stopped> {
        debug_assert!(body.len() <= NOTICE_BOUND);
        if self.is_stopped() {
            return Err(Stopped);
        }
        let sent = async {
            stalled_emit(self.ctx.route_handle().channel).await;
            self.ctx.emit(body).await
        };
        tokio::select! {
            _ = self.stopped() => Err(Stopped),
            sent = sent => sent.map_err(|_| Stopped),
        }
    }

    fn operator(&self) -> bool {
        crate::operator_app_authority::operator_route(self.route.as_ref())
    }

    pub(super) fn hire_change_titles(&self) -> bool {
        crate::dispatch::ask::hire_change_titles_requested(&self.params)
    }

    /// Run the read's admission again, so a caller the read would now refuse
    /// loses its watch with that refusal. Returns the params to dispatch.
    fn readmit(&self) -> Result<Value, HandlerOutcome> {
        admit(
            &self.state,
            &self.module_id,
            self.route.as_ref(),
            self.op,
            self.read_params.clone(),
        )
    }

    /// The digest a cursor's `scope` carries: the op, its effective params
    /// after admission and the caller identity the read stamps. A cursor from
    /// another scope never replays.
    fn scope(&self, effective: Value) -> String {
        let caller = self
            .route
            .as_ref()
            .map(|route| json!([route.harness, route.session, self.operator()]));
        let material = json!([self.op.method(), effective, caller]);
        blake3::hash(&encode(&material)).to_hex().to_string()
    }
}

/// A read failure on an open watch: transient failures emit nothing and retry;
/// a refusal ends the watch with the read's error.
enum ReadFailure {
    /// A storage or provider failure a later evaluation may not repeat. It
    /// still ends a subscribe with this outcome, as the read would answer.
    Transient(HandlerOutcome),
    Refusal(HandlerOutcome),
}

impl ReadFailure {
    /// The outcome a subscribe ends with when its first read fails.
    fn subscribe_outcome(self) -> HandlerOutcome {
        match self {
            ReadFailure::Transient(outcome) | ReadFailure::Refusal(outcome) => outcome,
        }
    }

    fn worker_failed() -> Self {
        ReadFailure::Transient(error_end(
            "executor_error",
            "the watch's read worker did not finish",
        ))
    }
}

/// Store and provider failures a later evaluation may not repeat.
fn is_transient_code(code: &str) -> bool {
    matches!(
        code,
        "store_error"
            | "store_busy"
            | "storage_error"
            | "storage"
            | "executor_error"
            | "busy"
            | "provider_unavailable"
            | "observation_unstable"
    )
}

/// Test seam: make the next N snapshot evaluations fail as a storage error
/// would, before reading anything.
#[cfg(test)]
pub(crate) static FAIL_NEXT_EVALUATIONS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
fn injected_failure() -> bool {
    use std::sync::atomic::Ordering;
    FAIL_NEXT_EVALUATIONS
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}

#[cfg(not(test))]
fn injected_failure() -> bool {
    false
}

/// Test seam: route channels whose watches' emits do not complete until the
/// test releases them, as a phone that stops reading would leave them.
#[cfg(test)]
#[derive(Clone)]
struct EmitStall {
    released: watch::Receiver<bool>,
    started: Arc<Notify>,
}

#[cfg(test)]
static STALLED_CHANNELS: std::sync::LazyLock<Mutex<HashMap<u16, EmitStall>>> =
    std::sync::LazyLock::new(Mutex::default);

/// Stall a channel's emits; sending `true` on the returned sender releases them.
#[cfg(test)]
pub(crate) fn stall_emits(channel: u16) -> watch::Sender<bool> {
    let (release, released) = watch::channel(false);
    STALLED_CHANNELS.lock().unwrap().insert(
        channel,
        EmitStall {
            released,
            started: Arc::new(Notify::new()),
        },
    );
    release
}

#[cfg(test)]
async fn stalled_emit(channel: u16) {
    let stall = STALLED_CHANNELS.lock().unwrap().get(&channel).cloned();
    if let Some(EmitStall {
        mut released,
        started,
    }) = stall
    {
        started.notify_one();
        let _ = released.wait_for(|released| *released).await;
    }
}

#[cfg(not(test))]
async fn stalled_emit(_channel: u16) {}

/// A feed subscription whose waker marks a `Notify`, plus the tables taken
/// from it that no evaluation has covered yet.
struct FeedWake {
    subscription: prefrontal_core_store::change_feed::ChangeSubscription,
    notify: Arc<Notify>,
    tables: BTreeSet<String>,
}

impl FeedWake {
    fn new(store: &prefrontal_core_store::AlfonsoCoreStore, tables: &[&str]) -> Self {
        let subscription = store.change_feed().subscribe(Some(tables));
        let notify = Arc::new(Notify::new());
        let waker = Arc::clone(&notify);
        subscription.set_waker(Arc::new(move || waker.notify_one()));
        Self {
            subscription,
            notify,
            tables: BTreeSet::new(),
        }
    }

    /// Move whatever the feed accumulated into `tables`; true when anything new
    /// arrived. A stale notify permit with nothing behind it returns false.
    fn absorb(&mut self) -> bool {
        match self.subscription.take() {
            Some(wake) if !wake.tables.is_empty() => {
                self.tables.extend(wake.tables);
                true
            }
            _ => false,
        }
    }

    fn take_tables(&mut self) -> BTreeSet<String> {
        self.absorb();
        std::mem::take(&mut self.tables)
    }

    fn dirty(&self) -> bool {
        !self.tables.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Snapshot ops with a journal: pending asks (1) and room list (6)
// ---------------------------------------------------------------------------

/// A cursor as the phone holds it: opaque to the phone, `{incarnation, seq,
/// scope}` here.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Cursor {
    incarnation: String,
    seq: u64,
    scope: String,
}

impl Cursor {
    fn parse(value: Option<&Value>) -> Option<Self> {
        let value = value?.as_object()?;
        Some(Self {
            incarnation: value.get("incarnation")?.as_str()?.to_string(),
            seq: value.get("seq")?.as_u64()?,
            scope: value.get("scope")?.as_str()?.to_string(),
        })
    }

    fn value(&self) -> Value {
        json!({"incarnation": self.incarnation, "seq": self.seq, "scope": self.scope})
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SnapshotKind {
    Asks,
    Rooms,
    Notices,
}

impl SnapshotKind {
    fn journal_op(self) -> JournalOp {
        match self {
            SnapshotKind::Asks => JournalOp::PendingAsks,
            SnapshotKind::Rooms => JournalOp::RoomList,
            SnapshotKind::Notices => JournalOp::Notices,
        }
    }

    /// Room membership hints retain their existing journal behavior. The ask
    /// watch compares served membership instead of treating writes as changes.
    fn touches_membership(self, table: &str) -> bool {
        match self {
            SnapshotKind::Asks | SnapshotKind::Notices => false,
            SnapshotKind::Rooms => !matches!(table, "room_events" | ROOM_HUB_LINK_INPUT),
        }
    }

    /// The id of one served row.
    fn id_of(self, row: &Value) -> Option<String> {
        if self == SnapshotKind::Notices {
            return Some("notices".into());
        }
        let id = match self {
            SnapshotKind::Asks => row.get("requestID"),
            SnapshotKind::Rooms => row.get("room").and_then(|room| room.get("roomId")),
            SnapshotKind::Notices => unreachable!(),
        };
        id.and_then(Value::as_str).map(str::to_string)
    }

    /// The field naming the entity in a `removed` entry; None for asks, which
    /// leave the set only by resolution and are sent once more as terminal.
    fn removed_field(self) -> Option<&'static str> {
        match self {
            SnapshotKind::Asks | SnapshotKind::Notices => None,
            SnapshotKind::Rooms => Some("roomId"),
        }
    }
}

/// One evaluation: the counter read before the read opened its snapshot, and
/// the caller's served rows as the read returned them.
struct Evaluation {
    seq: u64,
    version: Option<Value>,
    rows: Vec<SnapshotRow>,
    terminal: Vec<Value>,
    pending: RoomExtras,
}

impl Evaluation {
    fn baseline(&self) -> Baseline {
        self.rows
            .iter()
            .map(|row| (row.id.clone(), row.digest()))
            .collect()
    }
}

mod room_replies;
mod snapshot_replay;
use room_replies::{room_list_read, RoomExtras};
use snapshot_replay::replay;
/// Versions describe ordered observations, not database commits. Hold the clock
/// until the read finishes so a slow, older read cannot receive a newer version.
/// Keep versions above issued replay cursors even when quiet commits advance
/// the change feed without producing a new observation.
pub(crate) fn snapshot_version(
    clock: &mut u64,
    store: &prefrontal_core_store::AlfonsoCoreStore,
) -> Value {
    *clock = (*clock)
        .max(store.change_feed().current_seq())
        .checked_add(1)
        .expect("snapshot version exhausted");
    json!({"incarnation": store.change_feed().incarnation(), "seq": *clock})
}

fn stamp_notice(mut notice: Value, version: Option<&Value>) -> Value {
    if let Some(version) = version {
        notice["asOf"] = version.clone();
    }
    notice
}

type Baseline = HashMap<String, blake3::Hash>;

fn digest(row: &Value) -> blake3::Hash {
    blake3::hash(&encode(row))
}

fn baseline_of(rows: &[(String, Value)]) -> Baseline {
    rows.iter()
        .map(|(id, row)| (id.clone(), digest(row)))
        .collect()
}

/// The route-derived arguments `handle_request` passes to the store dispatch.
fn store_read(
    state: &CoreState,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> Result<Value, crate::op_error::OpError> {
    let route_root = route.and_then(|route| {
        route
            .caller_project_from_stamp_or_unstamped_route()
            .folder
            .map(std::path::Path::to_path_buf)
    });
    let binding = route.and_then(RouteContext::binding_snapshot);
    let principal = crate::bound_session(route);
    crate::dispatch_with_identity_and_config_with_workspace_roster(
        method,
        params,
        &state.store,
        route_root.as_deref(),
        principal,
        binding,
        None,
        crate::operator_app_authority::operator_app(route),
    )
}

fn op_failure(error: crate::op_error::OpError) -> ReadFailure {
    let transient = is_transient_code(error.code);
    let outcome = crate::op_error_outcome(error);
    if transient {
        ReadFailure::Transient(outcome)
    } else {
        ReadFailure::Refusal(outcome)
    }
}

/// Run a blocking store read off the async workers.
async fn blocking<T: Send + 'static>(read: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let label = prefrontal_core::write_ledger::current_store_label()
        .unwrap_or_else(|| "phone_watch.evaluation".to_owned());
    tokio::task::spawn_blocking(move || {
        prefrontal_core::write_ledger::with_store_label(label, read)
    })
    .await
    .ok()
}

impl Watch {
    /// The caller's served rows, read through the replaced read.
    async fn read_rows(
        &self,
        kind: SnapshotKind,
    ) -> Result<(Vec<(String, Value)>, RoomExtras), ReadFailure> {
        if injected_failure() {
            return Err(injected_read_failure());
        }
        let params = self.readmit().map_err(ReadFailure::Refusal)?;
        let mut pending = RoomExtras::default();
        let rows = match kind {
            SnapshotKind::Asks | SnapshotKind::Notices => {
                let state = Arc::clone(&self.state);
                let route = self.route.clone();
                let method = self.op.read_method();
                let page = blocking(move || store_read(&state, route.as_ref(), method, params))
                    .await
                    .ok_or_else(ReadFailure::worker_failed)?
                    .map_err(op_failure)?;
                // A page is atomic: changing a mute must carry the mutes and muted flags
                // together, even when none of that mute's notices is on this page.
                if kind == SnapshotKind::Notices {
                    return Ok((vec![("notices".into(), page)], pending));
                }
                page
            }
            SnapshotKind::Rooms => {
                let state = Arc::clone(&self.state);
                let route = self.route.clone();
                let channel = self.ctx.route_handle().channel;
                let (mut page, snapshot) =
                    blocking(move || room_list_read(&state, route.as_ref(), channel, params))
                        .await
                        .ok_or_else(ReadFailure::worker_failed)?
                        .map_err(op_failure)?;
                pending = snapshot;
                page["rooms"].take()
            }
        };
        let rows = rows.as_array().cloned().unwrap_or_default();
        Ok((
            rows.into_iter()
                .filter_map(|mut row| {
                    if kind == SnapshotKind::Asks {
                        pending_ask_row(&mut row);
                    }
                    kind.id_of(&row).map(|id| (id, row))
                })
                .collect(),
            pending,
        ))
    }

    fn cursor(&self, seq: u64, scope: &str) -> Cursor {
        Cursor {
            incarnation: self.state.store.change_feed().incarnation().to_string(),
            seq,
            scope: scope.to_string(),
        }
    }
}

fn changes_notice(
    kind: SnapshotKind,
    cursor: &Cursor,
    changed: Vec<Value>,
    removed: Vec<Value>,
    ids: Vec<String>,
) -> Value {
    let mut notice = json!({
        "kind": "changes",
        "cursor": cursor.value(),
        "changed": changed,
        "ids": ids,
    });
    if kind.removed_field().is_some() {
        notice["removed"] = json!(removed);
    }
    notice
}

fn resync_notice(cursor: &Cursor) -> Value {
    json!({"kind": "resync", "cursor": cursor.value()})
}

enum LiveNotice {
    /// Nothing the caller can see changed.
    Quiet,
    Send {
        body: Vec<u8>,
        baseline: Baseline,
    },
    /// Even `ids` alone would not fit a notice.
    TooLarge,
}

/// The notice one live evaluation produces against the baseline last delivered.
async fn live_notice(
    w: &Watch,
    kind: SnapshotKind,
    scope: &str,
    evaluation: Evaluation,
    baseline: &Baseline,
    delivered: &RoomExtras,
    membership_dirty: bool,
) -> LiveNotice {
    let next = evaluation.baseline();
    let version = evaluation
        .version
        .as_ref()
        .map_or(evaluation.seq, |v| v["seq"].as_u64().unwrap());
    let mut changed = Vec::new();
    for row in &evaluation.rows {
        if baseline.get(&row.id) != next.get(&row.id) {
            let Some(value) = row.value() else {
                return LiveNotice::Send {
                    body: encode(&stamp_notice(
                        resync_notice(&w.cursor(evaluation.seq, scope)),
                        evaluation.version.as_ref(),
                    )),
                    baseline: next,
                };
            };
            let mut value = value.clone();
            if kind == SnapshotKind::Asks {
                crate::dispatch::ask::stamp_countdown_clock(&mut value, crate::now_ms() as i64);
            }
            changed.push(json!({"row": value, "version": version}));
        }
    }
    let mut departed: Vec<&String> = baseline
        .keys()
        .filter(|id| !next.contains_key(*id))
        .collect();
    departed.sort();
    let mut removed = Vec::new();
    match kind.removed_field() {
        Some(field) => {
            for id in &departed {
                removed.push(json!({field: id, "version": version}));
            }
        }
        None => {
            // Send terminal records once. The ids list drops asks that only aged out of the window.
            for row in evaluation.terminal {
                changed.push(json!({"row": row, "version": version}));
            }
        }
    }
    if changed.is_empty()
        && departed.is_empty()
        && !membership_dirty
        && !evaluation.pending.visible_changed(delivered)
    {
        return LiveNotice::Quiet;
    }
    let cursor = w.cursor(evaluation.seq, scope);
    let ids: Vec<String> = evaluation.rows.iter().map(|row| row.id.clone()).collect();
    let body = encode(&stamp_notice(
        evaluation
            .pending
            .attach(changes_notice(kind, &cursor, changed, removed, ids.clone())),
        evaluation.version.as_ref(),
    ));
    if body.len() <= NOTICE_BOUND {
        return LiveNotice::Send {
            body,
            baseline: next,
        };
    }
    if encode(&stamp_notice(
        changes_notice(kind, &cursor, Vec::new(), Vec::new(), ids),
        evaluation.version.as_ref(),
    ))
    .len()
        > NOTICE_BOUND
    {
        return LiveNotice::TooLarge;
    }
    // The changes do not fit one notice: the phone re-reads instead.
    LiveNotice::Send {
        body: encode(&evaluation.pending.resync(stamp_notice(
            resync_notice(&cursor),
            evaluation.version.as_ref(),
        ))),
        baseline: next,
    }
}

type InFlight<'a> = Pin<Box<dyn Future<Output = Result<(), Stopped>> + Send + 'a>>;

/// The earliest of `candidates`, but never before `not_before`.
fn due_at(not_before: Instant, candidates: &[Option<Instant>]) -> Option<Instant> {
    candidates
        .iter()
        .flatten()
        .min()
        .map(|at| (*at).max(not_before))
}

async fn run_snapshot(w: Watch, kind: SnapshotKind) -> HandlerOutcome {
    let store = Arc::clone(&w.state.store);
    let tables = w.op.input_tables().expect("snapshot ops read store tables");
    // Register with the feed before the first read, so a commit landing
    // during setup is either in that read or wakes a later evaluation.
    let mut feed = FeedWake::new(&store, &tables);
    let notify = Arc::clone(&feed.notify);
    let journal = Arc::new(store.watch_journal(kind.journal_op()));
    let effective = match kind {
        SnapshotKind::Asks => w.params.get("askerSessionID").cloned(),
        SnapshotKind::Rooms => w.params.get("kind").cloned(),
        SnapshotKind::Notices => Some(w.params.clone()),
    }
    .unwrap_or(Value::Null);
    let scope = w.scope(effective);
    let resumable = Cursor::parse(w.watch_params.get("cursor")).filter(|cursor| {
        let change_feed = store.change_feed();
        cursor.incarnation == change_feed.incarnation()
            && cursor.scope == scope
            && cursor.seq <= change_feed.current_seq()
    });

    let replayed = match &resumable {
        Some(cursor) => match replay(&w, kind, &journal, cursor, &scope).await {
            Ok(replayed) => replayed,
            Err(outcome) => return outcome,
        },
        None => None,
    };
    let mut watch_rows = WatchRows::default();
    let (first_body, mut baseline, first_pending) = match replayed {
        Some(first) => first,
        None => {
            let evaluation = match w
                .evaluate_snapshot(kind, None, &mut watch_rows, BTreeSet::new())
                .await
            {
                Ok(evaluation) => evaluation,
                Err(failure) => return failure.subscribe_outcome(),
            };
            let cursor = w.cursor(evaluation.seq, &scope);
            let resync = resync_notice(&cursor);
            let body = encode(&stamp_notice(
                evaluation.pending.attach(resync.clone()),
                evaluation.version.as_ref(),
            ));
            (
                if body.len() <= NOTICE_BOUND {
                    body
                } else {
                    encode(
                        &evaluation
                            .pending
                            .resync(stamp_notice(resync, evaluation.version.as_ref())),
                    )
                },
                evaluation.baseline(),
                evaluation.pending,
            )
        }
    };

    watch_rows.discard_delivered(&baseline);
    let mut in_flight: Option<InFlight<'_>> = Some(Box::pin(w.emit(first_body)));
    let mut pending: Option<Evaluation> = None;
    let mut membership_dirty = false;
    let mut last_evaluation = Instant::now();
    let mut retry_at: Option<Instant> = None;
    let mut expiry = first_pending.expires_at;
    let mut delivered = first_pending;
    loop {
        if in_flight.is_none() {
            if let Some(evaluation) = pending.take() {
                let extras = evaluation.pending.clone();
                match live_notice(
                    &w,
                    kind,
                    &scope,
                    evaluation,
                    &baseline,
                    &delivered,
                    membership_dirty,
                )
                .await
                {
                    LiveNotice::Quiet => {}
                    LiveNotice::Send {
                        body,
                        baseline: next,
                    } => {
                        membership_dirty = false;
                        baseline = next;
                        delivered = extras;
                        in_flight = Some(Box::pin(w.emit(body)));
                    }
                    LiveNotice::TooLarge => {
                        return error_end(
                            "reply_too_large",
                            "the watched set's ids alone exceed one notice",
                        )
                    }
                }
                watch_rows.discard_delivered(&baseline);
            }
        }
        let event_due = feed.dirty().then_some(last_evaluation);
        let due = due_at(
            last_evaluation + SNAPSHOT_MIN_INTERVAL,
            &[event_due, retry_at, expiry],
        );
        tokio::select! {
            biased;
            _ = w.stopped() => return HandlerOutcome::Streamed,
            sent = async { in_flight.as_mut().expect("branch guarded").await }, if in_flight.is_some() => {
                in_flight = None;
                if sent.is_err() {
                    return HandlerOutcome::Streamed;
                }
            }
            _ = notify.notified() => {
                feed.absorb();
            }
            _ = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {
                let tables = feed.take_tables();
                if tables.iter().any(|table| kind.touches_membership(table)) {
                    membership_dirty = true;
                }
                last_evaluation = Instant::now();
                retry_at = None;
                expiry = None;
                match w.evaluate_snapshot(kind, Some(&baseline), &mut watch_rows, tables).await {
                    // A newer evaluation replaces an undelivered one: notices
                    // diff against the baseline last delivered, not the last read.
                    Ok(evaluation) => {
                        expiry = evaluation.pending.expires_at;
                        pending = Some(evaluation);
                    }
                    Err(ReadFailure::Transient(_)) => {
                        watch_rows = WatchRows::default();
                        retry_at = Some(last_evaluation + RETRY_AFTER);
                    }
                    Err(ReadFailure::Refusal(outcome)) => return outcome,
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Fleet status (2): served from core's fleet view
// ---------------------------------------------------------------------------

/// Run `fleet.status_watch`.
///
/// The first notice is a `resync` carrying every row. A cursor this core
/// process issued that the view can still answer gets a `changes` notice with
/// what changed since it instead, empty when nothing did. Later notices carry
/// only what changed after the last cursor sent: a full row for an agent that
/// entered, the changed fields for one that changed (null for a field that
/// became absent), and `{agentId, removed: true}` for one that left.
///
/// A watch holds only that cursor. A phone that reads slowly gets one merged
/// notice when it is ready, never a queue. A batch over the notice bound is
/// split; every part carries the batch's cursor, only the last has
/// `final: true`, and a phone moves its cursor only on that one. While the
/// view is still building or cannot be read, the watch waits.
async fn run_fleet_status(w: Watch) -> HandlerOutcome {
    use prefrontal_core_module::fleet_status::Readiness;
    let view = Arc::clone(w.state.manager.fleet_view());
    view.start();
    let mut published = view.subscribe();
    let requested = w
        .watch_params
        .get("cursor")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut sent: Option<u64> = None;
    loop {
        let snapshot = view.snapshot();
        if *snapshot.status() == Readiness::Ready {
            // Admission is re-run before every send, as the replaced read's is
            // on every call.
            if let Err(outcome) = w.readmit() {
                return outcome;
            }
            let batch = match sent {
                None => Some(
                    match requested
                        .as_deref()
                        .and_then(|cursor| snapshot.version_of(cursor))
                        .and_then(|version| snapshot.changes_since(version))
                    {
                        Some(changes) => ("changes", changes),
                        None => ("resync", snapshot.full_rows()),
                    },
                ),
                Some(cursor) if snapshot.version() > cursor => {
                    Some(match snapshot.changes_since(cursor) {
                        Some(changes) => ("changes", changes),
                        None => ("resync", snapshot.full_rows()),
                    })
                }
                Some(_) => None,
            };
            if let Some((kind, agents)) = batch {
                let notices = match fleet_notices(
                    kind,
                    &snapshot.token(),
                    agents,
                    snapshot.unread_notice_count(),
                ) {
                    Ok(notices) => notices,
                    Err(outcome) => return outcome,
                };
                for body in notices {
                    if w.emit(body).await.is_err() {
                        return HandlerOutcome::Streamed;
                    }
                }
                sent = Some(snapshot.version());
            }
        }
        tokio::select! {
            biased;
            _ = w.stopped() => return HandlerOutcome::Streamed,
            changed = published.changed() => if changed.is_err() {
                return HandlerOutcome::Streamed;
            },
        }
    }
}

/// The notices for one fleet batch, split so each fits the notice bound. The
/// first part keeps `kind` (a resync clears the phone's rows first); later
/// parts are `changes`.
fn fleet_notices(
    kind: &str,
    cursor: &str,
    agents: Vec<Value>,
    unread_notice_count: i64,
) -> Result<Vec<Vec<u8>>, HandlerOutcome> {
    let notice = |kind: &str, agents: &[Value], last: bool| {
        encode(
            &json!({"kind": kind, "cursor": cursor, "final": last, "agents": agents, "unreadNoticeCount":unread_notice_count}),
        )
    };
    let too_large = || error_end("reply_too_large", "one fleet row alone exceeds a notice");
    let mut notices = Vec::new();
    let mut part_kind = kind;
    let mut part: Vec<Value> = Vec::new();
    for agent in agents {
        part.push(agent);
        if notice(part_kind, &part, false).len() > NOTICE_BOUND {
            let overflow = part.pop().expect("just pushed");
            if part.is_empty() {
                return Err(too_large());
            }
            notices.push(notice(part_kind, &part, false));
            part = vec![overflow];
            part_kind = "changes";
            if notice(part_kind, &part, false).len() > NOTICE_BOUND {
                return Err(too_large());
            }
        }
    }
    let last = notice(part_kind, &part, true);
    if last.len() > NOTICE_BOUND {
        return Err(too_large());
    }
    notices.push(last);
    Ok(notices)
}

async fn publication_changed<T>(receiver: &mut Option<watch::Receiver<T>>) -> bool {
    let Some(updates) = receiver else {
        return std::future::pending().await;
    };
    if updates.changed().await.is_ok() {
        true
    } else {
        *receiver = None;
        false
    }
}

/// Full-answer watches compare the exact read bytes, not table generations:
/// commits to another subject in the same table must stay quiet.
async fn run_read_snapshot(w: Watch) -> HandlerOutcome {
    let tables = w.op.input_tables().expect("snapshot reads store tables");
    let min_interval = graph_gate::min_interval(w.op);
    let mut gate = graph_gate::GraphGate::new(w.op);
    let mut feed = FeedWake::new(&w.state.store, &tables);
    let notify = Arc::clone(&feed.notify);
    // The persona list checks both installed package pins and installed flows.
    let catalog = if w.op == WatchOp::PersonaList {
        w.state.manager.persona.catalog_consumer()
    } else {
        None
    };
    let mut installs = catalog
        .as_ref()
        .map(|catalog| catalog.install_publications());
    let mut flows = catalog
        .as_ref()
        .map(|catalog| catalog.installed_flow_changes());
    let mut catalog_dirty = false;
    let mut baseline: Option<String> = None;
    let mut last_evaluation: Option<Instant> = None;
    let mut retry_at: Option<Instant> = None;
    loop {
        if let Some(last) = last_evaluation {
            loop {
                let change_due = (feed.dirty() || catalog_dirty).then_some(last);
                let due = due_at(last + min_interval, &[change_due, retry_at]);
                tokio::select! {
                    biased;
                    _ = w.stopped() => return HandlerOutcome::Streamed,
                    _ = notify.notified() => { feed.absorb(); }
                    changed = publication_changed(&mut installs) => { catalog_dirty |= changed; }
                    changed = publication_changed(&mut flows) => { catalog_dirty |= changed; }
                    _ = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => break,
                }
            }
        }
        let tables = feed.take_tables();
        catalog_dirty = false;
        let now = Instant::now();
        last_evaluation = Some(now);
        let retry_due = retry_at.is_some_and(|retry| retry <= now);
        let Some(input) = gate.check(&w, &tables, baseline.is_some(), retry_due).await else {
            continue;
        };
        let answer = match w.read_snapshot(input.rows).await {
            Ok(answer) => {
                retry_at = None;
                gate.built(input.token, answer)
            }
            Err(ReadFailure::Transient(outcome)) => {
                if baseline.is_none() {
                    return outcome;
                }
                retry_at = Some(Instant::now() + RETRY_AFTER);
                continue;
            }
            Err(ReadFailure::Refusal(outcome)) => return outcome,
        };
        if let Some((digest, body)) = snapshot_frame(answer, baseline.as_deref()) {
            if w.emit(body).await.is_err() {
                return HandlerOutcome::Streamed;
            }
            baseline = Some(digest);
            // A slow consumer must not receive two frames back-to-back when
            // commits accumulated while the previous emit was parked.
            last_evaluation = Some(Instant::now());
        }
    }
}

// ---------------------------------------------------------------------------
// Op 7: room posts
// ---------------------------------------------------------------------------

/// What one rooms.read_for_user after the watch's servedSeq returned.
mod room_posts;
use room_posts::run_posts;

#[cfg(test)]
pub(super) use tests::shared_room_app_reads;

/// End-to-end tests of the app watches through the real handler.
#[cfg(test)]
mod tests;

#[cfg(test)]
mod store_timing_tests;
