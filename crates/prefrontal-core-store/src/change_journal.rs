//! Per-op change journals for the snapshot watches that replay (ops 1 and 6:
//! pending asks and room list).
//!
//! A journal writer keeps the op's caller-independent served set from its
//! previous evaluation. Each evaluation reads the set again in one read
//! snapshot, diffs it row by row against the previous one, and journals every
//! entity whose row bytes changed, entered or left, labelled with the change
//! feed's counter read after that snapshot was opened. Because a watch reads
//! the counter for its cursor before opening its own snapshot, a change the
//! watch's snapshot missed is always journaled at a label at or above that
//! watch's cursor. Diffing rows rather than tables also catches derived
//! changes, such as an ask record whose receipt moved.
//!
//! The journal keeps the last 10 minutes or 8192 entries, whichever is
//! smaller; the entries of one evaluation share a label and are evicted
//! together. Its floor is the lowest cursor seq that can still be replayed:
//! one above the writer's starting label, raised on every eviction to one
//! above the evicted label. A cursor equal to a label may have missed that
//! label's changes, so the floor sits one above it.
//!
//! The writer runs on its own thread from an op's first watch until 10
//! minutes after its last watch closes, evaluating at most once per second on
//! change-feed events touching the op's input tables. A watch can also ask for
//! an immediate evaluation and read its own baseline inside that evaluation's
//! snapshot, so the journal and the baseline describe one state.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::held_memory::{hash_table, HeldBytes, HeldReport, Meter, TryHold, LOCK_WAIT};
use prefrontal_core::rooms::types::RoomKind;
use rusqlite::OptionalExtension;

use crate::change_feed::{app_input_is_keyed, AppCaptureGuard, ChangeSubscription, ChangeWake};
use crate::rooms::ListedRoom;
use crate::store_snapshot::{open_snapshot, StoreSnapshot};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod app_history_tests;
#[cfg(all(test, feature = "test-support"))]
mod app_pages_tests;
pub(crate) mod app_rows;
mod room_rows;
mod room_warm;

/// The ops that keep a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum JournalOp {
    /// Backs the `ask.watch_pending_for_user` watch.
    PendingAsks,
    /// Backs the `rooms.watch_for_user` watch.
    RoomList,
    /// Backs `notice.watch`; one entity describes the notice page and its mutes.
    Notices,
}

/// `PendingAsks` input tables: everything the served ask record reads.
/// Forms, threads, revisions and reminder state are columns of ask_requests;
/// Parent-notice receipts come from completed `effect_intent` records or
/// landed inbox items and their frozen send attempts;
/// agent residence identifies the inbox recipient's session. Reviews supply
/// attachment summaries and, when a round names the file, its attachment time.
const PENDING_ASK_INPUTS: &[&str] = &[
    "ask_requests",
    "ask_previous_outcome",
    "ask_kept_for_later",
    "ask_artifact",
    "ask_artifact_replacement",
    "artifact",
    "artifact_blob",
    "effect_intent",
    "review",
    "review_round",
    "review_note",
    "review_reply",
    "ask_review_news",
    "policy_parked_ask",
    "inbox_item",
    "inbox_attempt",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
];

/// `RoomList` input tables: everything `list_rooms_for_user` and the
/// operator's `room_permissions` read (`agent` is a view over the identity
/// replica, residence and runtime tables, which are listed instead).
/// `entorhinal_user_profile` caches the person's profile from Entorhinal; its
/// name and address decide which posts count as mentions of them, so a profile
/// change can change a row's `mentionCount`. `room_residence_alias` maps the
/// member identity an agent had before its residence changed harness to its
/// current seat, so a new alias can change how a room's posts and mentions are
/// counted.
const ROOM_LIST_INPUTS: &[&str] = &[
    "rooms",
    "room_events",
    "room_members",
    "room_residence_alias",
    "room_operator_read_position",
    "room_hub_repair",
    "room_person_mention",
    "room_person_mention_state",
    "entorhinal_user_profile",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
    "primary_session_evidence",
];

/// A feed row in one of these tables names its room. The board listing still
/// needs all candidates to select each owner's representative. The fingerprint
/// lets unchanged rooms keep their previous served rows. Other inputs (agent
/// identity, profiles, projects, residence aliases) can change rooms without
/// naming them, so they force a fresh projection of every listed room.
pub(crate) const ROOM_LIST_KEYED_INPUTS: &[&str] = &[
    "rooms",
    "room_events",
    "room_members",
    "room_operator_read_position",
    "room_person_mention",
    "room_person_mention_state",
];

/// Inputs covered by the per-question token when enumerating the pending set.
/// The feed cannot always capture their IDs, so reads for specific questions
/// use the feed's narrower list instead.
const PENDING_ASK_TOKEN_INPUTS: &[&str] = &[
    "ask_requests",
    "ask_previous_outcome",
    "ask_kept_for_later",
    "ask_artifact",
    "ask_artifact_replacement",
    "review",
    "review_round",
    "review_note",
    "review_reply",
    "ask_review_news",
    "policy_parked_ask",
];

/// The `PendingAsks` inputs that only a parent-session ask's served record
/// reads: its notice-delivered time comes from landed inbox items, their send
/// attempts and completed effect intents. A commit to one of them recomputes
/// every pending ask that has a parent session and reuses the others' rows.
/// Any other input (artifacts, agents) recomputes every pending ask.
const PENDING_ASK_RECEIPT_INPUTS: &[&str] = &["inbox_item", "inbox_attempt", "effect_intent"];

/// Whether every table in `tables` is a `PendingAsks` receipt input, so the
/// commits that changed them can change only the served record of an ask with
/// a parent session. False for an empty set: an evaluation no commit woke has
/// nothing to rule out.
pub fn pending_ask_receipts_only(tables: &BTreeSet<String>) -> bool {
    !tables.is_empty()
        && tables
            .iter()
            .all(|table| PENDING_ASK_RECEIPT_INPUTS.contains(&table.as_str()))
}

/// The longest a `RoomList` or `PendingAsks` baseline row is reused without a
/// full pass. The fingerprint cannot see every edit: for rooms, an edit or
/// delete of an event below the head, or a change to a room's stored person
/// mentions that leaves `room_person_mention_state` unchanged; for either op,
/// a write from a connection that publishes nothing. The first evaluation at
/// or after this age reads all rows, even if its wake names only a few.
const FULL_PASS_MS: i64 = 60_000;

/// Whether the baseline's last full pass is under `FULL_PASS_MS` old.
fn full_pass_recent(state: &WriterState) -> bool {
    state
        .full_pass_at
        .is_some_and(|at| crate::now_ms().saturating_sub(at) < FULL_PASS_MS)
}

/// Whether every table in `tables` is `room_members` (and there is one).
fn members_only(tables: &BTreeSet<String>) -> bool {
    !tables.is_empty() && tables.iter().all(|table| table == "room_members")
}

/// The board-generation counter tables that track whether a version moved:
/// the per-owner generation (`board_owner_generation`, WITHOUT ROWID), the
/// store incarnation it is prefixed with (`board_generation_state`), and the
/// owners marked dirty for a deferred bump (`board_generation_dirty_owner`,
/// WITHOUT ROWID). The store's own board-generation triggers write one of
/// these in the same commit as changes to the inputs they cover. The legacy
/// watch subscribes to these counters rather than waking on every input write.
const BOARD_GENERATION_INPUTS: [&str; 3] = [
    "board_owner_generation",
    "board_generation_state",
    "board_generation_dirty_owner",
];

/// Additional feed inputs for subscribers that keep no journal.
pub const FEED_ONLY_INPUTS: &[&str] = {
    let [owner, state, dirty_owner] = BOARD_GENERATION_INPUTS;
    &[
        owner,
        state,
        dirty_owner,
        "push_presence_delivery",
        "entorhinal_residence",
        "fed_handoff",
        "bus_quarantine",
        "wake_fire_tombstone",
        "awaited_work_instance",
        "agent_configuration",
        "agent_catalog_flow_outcome",
        "room_hub_request",
        "room_hub_store",
    ]
};

/// Agent-keyed watches observe board records and the remaining generation inputs.
pub fn board_versions_input_tables() -> impl Iterator<Item = &'static str> {
    BOARD_GENERATION_INPUTS
        .into_iter()
        .chain(crate::board_generations::AGENT_INPUTS.iter().copied())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
}

/// The change feed observes the union of journal, background, room hub, fleet,
/// board versions, and additional feed-only inputs.
pub fn feed_observed_tables() -> std::collections::BTreeSet<&'static str> {
    JournalOp::ALL
        .iter()
        .flat_map(|op| op.input_tables().iter().copied())
        .chain(crate::fleet_status::fleet_status_input_tables())
        .chain(
            crate::room_hub::RoomHubPass::ALL
                .into_iter()
                .flat_map(|pass| pass.input_tables().iter().copied()),
        )
        .chain(
            crate::background_pass::PassOwner::ALL
                .iter()
                .flat_map(|owner| owner.input_tables().iter().copied()),
        )
        .chain(FEED_ONLY_INPUTS.iter().copied())
        .chain(crate::hire_request::HIRE_APPROVAL_INPUTS.iter().copied())
        .chain(crate::change_feed::BOARD_REVIEW_TABLES.iter().copied())
        .chain(crate::change_feed::WAITING_REVIEW_TABLES.iter().copied())
        .chain(crate::change_feed::execution_observed_inputs())
        .chain(crate::payload_archive::CANDIDATE_INPUTS.iter().copied())
        .chain(crate::catalog_flow::INPUT_TABLES.iter().copied())
        .chain(crate::catalog_use::INPUT_TABLES.iter().copied())
        .chain(crate::local_persona::LIST_INPUT_TABLES.iter().copied())
        .chain(crate::worker_escape::WAIT_INPUTS.iter().copied())
        .chain(board_versions_input_tables())
        .collect()
}

impl JournalOp {
    pub const ALL: [JournalOp; 3] = [
        JournalOp::PendingAsks,
        JournalOp::RoomList,
        JournalOp::Notices,
    ];

    /// Store tables whose commits wake this op's writer, including indirect
    /// dependencies of the response but excluding stable reads.
    pub fn input_tables(self) -> &'static [&'static str] {
        match self {
            JournalOp::PendingAsks => PENDING_ASK_INPUTS,
            JournalOp::RoomList => ROOM_LIST_INPUTS,
            JournalOp::Notices => &[
                "user_notice",
                "user_notice_mute",
                "say_notice",
                "agent_identity_replica_agent",
                "agent_residence",
                "agent_runtime",
            ],
        }
    }

    /// Tables read to recover facts fixed when the corresponding row was written.
    /// For pending asks, task and scope records establish whether a worker
    /// filed the ask. Changes to these tables do not wake the watch.
    pub fn stable_read_tables(self) -> &'static [&'static str] {
        match self {
            JournalOp::PendingAsks => &["manager_task", "session_scope"],
            JournalOp::RoomList | JournalOp::Notices => &[],
        }
    }

    /// Input tables whose commits the writer cannot attribute to entities,
    /// because their effect depends on the caller. A commit to one of them
    /// journals a wildcard entry, which makes any replay spanning it resync.
    ///
    /// Neither op has such an input today. `RoomList` is served only to
    /// operator routes, and the operator's canPost/canAck do not depend on
    /// which operator route asks, so the writer folds them into each room's
    /// row instead of treating their inputs as caller-dependent.
    pub fn wildcard_tables(self) -> &'static [&'static str] {
        match self {
            JournalOp::PendingAsks | JournalOp::RoomList | JournalOp::Notices => &[],
        }
    }

    /// Whether this op's journal describes what `operator` (an attested
    /// operator route, or not) is served. `RoomList` rows fold in the operator's
    /// canPost/canAck, which hold for every operator route but not for other
    /// callers; if `rooms.watch_for_user` ever admits a non-operator caller, its permissions
    /// must become their own digest input before its replays can be used.
    pub fn serves_caller(self, operator: bool) -> bool {
        match self {
            JournalOp::RoomList => operator,
            JournalOp::PendingAsks => true,
            JournalOp::Notices => operator,
        }
    }

    fn name(self) -> &'static str {
        match self {
            JournalOp::PendingAsks => "pending-asks",
            JournalOp::RoomList => "room-list",
            JournalOp::Notices => "notices",
        }
    }
}

/// The recipient fields of an ask that decide which `list_pending_for_user`
/// filters return it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskJournalKey {
    pub recipient_kind: String,
    pub asker_session_id: String,
    pub parent_session_id: Option<String>,
}
prefrontal_core::held_bytes!(AskJournalKey {
    recipient_kind,
    asker_session_id,
    parent_session_id
});

impl AskJournalKey {
    pub fn from_ask(ask: &AskRequest) -> Self {
        Self {
            recipient_kind: ask.recipient_kind.as_str().to_owned(),
            asker_session_id: ask.asker_session_id.clone(),
            parent_session_id: ask.parent_session_id.clone(),
        }
    }

    /// `list_pending_for_user`'s recipient predicate for an effective
    /// askerSessionID (None when the read has no filter).
    pub fn passes(&self, asker_session_id: Option<&str>) -> bool {
        match asker_session_id {
            Some(session) => {
                (self.recipient_kind == "user" && self.asker_session_id == session)
                    || (self.recipient_kind == "parent_session"
                        && self.parent_session_id.as_deref() == Some(session))
            }
            None => self.recipient_kind == "user",
        }
    }
}

/// What a journal entry records about its entity besides the id, for
/// filtering a replay by the caller's params.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalKey {
    Notices,
    /// `PendingAsks`: the ask's recipient fields.
    Ask(AskJournalKey),
    /// `RoomList`: the room's kind (`RoomKind::as_str`).
    RoomKind(&'static str),
}

impl JournalKey {
    /// Whether a `RoomList` entry with this key is in the set that
    /// `list_rooms_for_user(kind)` returns. Other keys pass.
    pub fn passes_room_kind(&self, kind: Option<RoomKind>) -> bool {
        match self {
            JournalKey::RoomKind(room) => match kind {
                Some(kind) => *room == kind.as_str(),
                None => *room != RoomKind::Board.as_str(),
            },
            _ => true,
        }
    }

    /// Whether a `PendingAsks` entry with this key is in the set that
    /// `list_pending_for_user(asker_session_id)` returns. Other keys pass.
    pub fn passes_pending_for_user(&self, asker_session_id: Option<&str>) -> bool {
        match self {
            JournalKey::Ask(key) => key.passes(asker_session_id),
            _ => true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalChange {
    /// A commit the writer could not attribute to entities.
    Wildcard,
    /// An entity whose row changed, entered or left. `keys` holds its key
    /// before and after the change, once when they are equal.
    Entity { id: String, keys: Vec<JournalKey> },
}

impl HeldBytes for JournalKey {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        match self {
            Self::Notices | Self::RoomKind(_) => 0,
            Self::Ask(key) => key.held_bytes(meter),
        }
    }
}

impl HeldBytes for JournalChange {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        match self {
            Self::Wildcard => 0,
            Self::Entity { id, keys } => id.held_bytes(meter) + keys.held_bytes(meter),
        }
    }
}

#[derive(Clone, Debug)]
pub struct JournalEntry {
    pub seq: u64,
    pub change: JournalChange,
    recorded_at: Instant,
}
prefrontal_core::held_bytes!(JournalEntry { change });

/// Retention and pacing. Production uses `Default`; tests may shorten the
/// durations through `AlfonsoCoreStore::set_journal_config`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalConfig {
    pub max_entries: usize,
    pub max_age: Duration,
    /// Minimum time between two evaluations the writer starts on its own.
    pub min_interval: Duration,
    /// Delay before retrying an evaluation that failed.
    pub retry_after: Duration,
    /// How long the writer keeps running after its last watch closes.
    pub idle_stop: Duration,
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            max_entries: 8192,
            max_age: Duration::from_secs(600),
            min_interval: Duration::from_secs(1),
            retry_after: Duration::from_secs(5),
            idle_stop: Duration::from_secs(600),
        }
    }
}

/// The retained entries and the floor below which no cursor can replay.
#[derive(Debug, Default)]
pub(crate) struct Journal {
    entries: VecDeque<JournalEntry>,
    /// The lowest cursor seq that can replay. None until the writer's first
    /// evaluation, so every cursor resyncs before then.
    floor: Option<u64>,
}
prefrontal_core::held_bytes!(entries(entries) Journal { entries });

impl Journal {
    fn start(&mut self, label: u64) {
        self.entries.clear();
        self.floor = Some(label.saturating_add(1));
    }

    fn append(
        &mut self,
        seq: u64,
        changes: Vec<JournalChange>,
        now: Instant,
        config: &JournalConfig,
    ) {
        for change in changes {
            self.entries.push_back(JournalEntry {
                seq,
                change,
                recorded_at: now,
            });
        }
        self.evict(now, config);
    }

    /// Drop whole label groups from the front while the journal is over its
    /// entry cap or its oldest entry is past the age limit, raising the floor
    /// above each dropped label.
    fn evict(&mut self, now: Instant, config: &JournalConfig) {
        while let Some(front) = self.entries.front() {
            let too_many = self.entries.len() > config.max_entries;
            let too_old = now.saturating_duration_since(front.recorded_at) >= config.max_age;
            if !too_many && !too_old {
                break;
            }
            let seq = front.seq;
            while self.entries.front().is_some_and(|entry| entry.seq == seq) {
                self.entries.pop_front();
            }
            let raised = seq.saturating_add(1);
            self.floor = Some(self.floor.map_or(raised, |floor| floor.max(raised)));
        }
    }

    fn replay(&self, cursor_seq: u64, through: u64) -> JournalReplay {
        let Some(floor) = self.floor else {
            return JournalReplay::Resync(ResyncReason::NotStarted);
        };
        if cursor_seq < floor {
            return JournalReplay::Resync(ResyncReason::BelowFloor);
        }
        if cursor_seq > through {
            return JournalReplay::Resync(ResyncReason::AheadOfCurrent);
        }
        let mut entities: BTreeMap<String, ReplayedEntity> = BTreeMap::new();
        for entry in self
            .entries
            .iter()
            .filter(|entry| entry.seq >= cursor_seq && entry.seq <= through)
        {
            match &entry.change {
                JournalChange::Wildcard => return JournalReplay::Resync(ResyncReason::Wildcard),
                JournalChange::Entity { id, keys } => {
                    let replayed = entities
                        .entry(id.clone())
                        .or_insert_with(|| ReplayedEntity {
                            id: id.clone(),
                            seq: entry.seq,
                            keys: Vec::new(),
                        });
                    replayed.seq = replayed.seq.max(entry.seq);
                    for key in keys {
                        if !replayed.keys.contains(key) {
                            replayed.keys.push(key.clone());
                        }
                    }
                }
            }
        }
        JournalReplay::Changes(entities.into_values().collect())
    }
}

/// Why a cursor cannot be replayed from the journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResyncReason {
    /// The writer has no successful evaluation yet.
    NotStarted,
    /// The cursor is older than the journal's floor.
    BelowFloor,
    /// The cursor is newer than the label of the evaluation answering it.
    AheadOfCurrent,
    /// A wildcard entry lies at or after the cursor.
    Wildcard,
    /// The evaluation answering the cursor could not read the op's set, so the
    /// journal may be missing changes.
    Unavailable,
    /// The journal's rows do not describe what this caller is served (see
    /// `JournalOp::serves_caller`).
    CallerDependent,
}

/// One entity a replay must re-send: its id, its newest journal label, and
/// every key it carried in the replayed entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayedEntity {
    pub id: String,
    pub seq: u64,
    pub keys: Vec<JournalKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalReplay {
    Resync(ResyncReason),
    /// Entities journaled at or after the cursor and at or below the label of
    /// the evaluation answering it.
    Changes(Vec<ReplayedEntity>),
}

type Row = (blake3::Hash, JournalKey);

#[derive(Default)]
struct WriterState {
    journal: Journal,
    baseline: Option<HashMap<String, Row>>,
    /// `RoomList` and `PendingAsks` only: each baseline entity's fingerprint
    /// (a room's, or an ask's change token), taken in the same snapshot as the
    /// baseline.
    fingerprints: HashMap<String, blake3::Hash>,
    /// `RoomList` and `PendingAsks` only: when (store clock, ms) the baseline
    /// last came from a full pass rather than reused rows.
    full_pass_at: Option<i64>,
    /// `RoomList` only: the listing the baseline was read from.
    room_pass: Option<Arc<RoomListPass>>,
    /// `Notices` only: whether the baseline digest describes the notices as of
    /// the last evaluation. An evaluation woken by commits journals the page
    /// without reading it (see `skips_notices_read`), which leaves the digest
    /// behind until the next evaluation that reads.
    notices_digest_current: bool,
    /// `Notices` only: when (store clock, ms) the baseline digest was last read.
    notices_digest_at: Option<i64>,
    watches: usize,
    idle_since: Option<Instant>,
    running: bool,
    app_capture: Option<AppCaptureGuard>,
    /// Feed wakes taken from the subscription but not yet covered by a
    /// successful evaluation.
    pending: ChangeWake,
    dirty: bool,
    last_evaluation: Option<Instant>,
    retry_at: Option<Instant>,
}

impl HeldBytes for WriterState {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        let baseline = self.baseline.as_ref().map_or(0, |rows| {
            hash_table(rows.capacity(), size_of::<(String, Row)>())
                + rows
                    .iter()
                    .map(|(id, (_, key))| id.held_bytes(meter) + key.held_bytes(meter))
                    .sum::<usize>()
        });
        let fingerprints = hash_table(
            self.fingerprints.capacity(),
            size_of::<(String, blake3::Hash)>(),
        ) + self
            .fingerprints
            .keys()
            .map(|id| id.held_bytes(meter))
            .sum::<usize>();
        baseline
            + fingerprints
            + self.journal.held_bytes(meter)
            + self.room_pass.held_bytes(meter)
            + self.pending.tables.held_bytes(meter)
            + self.pending.app_ids.entities.held_bytes(meter)
            + self.pending.app_ids.reviews.held_bytes(meter)
    }
}

impl WriterState {
    fn collect_wakes(&mut self, subscription: &ChangeSubscription) {
        if let Some(wake) = subscription.take() {
            self.pending.merge(wake);
            self.dirty = true;
        }
    }
}

/// Runs between opening an evaluation's snapshot and reading its label.
pub type SnapshotPause = Arc<dyn Fn() + Send + Sync>;

/// What a `RoomList` or `PendingAsks` evaluation adds to its rows: every
/// served entity's fingerprint, whether the rows came from a full pass, and
/// for `RoomList` the listing it read.
struct KeyedPass {
    fingerprints: HashMap<String, blake3::Hash>,
    full_at: Option<i64>,
    room_list: Option<Arc<RoomListPass>>,
    /// None describes a complete replacement; Some describes just these IDs.
    affected: Option<BTreeSet<String>>,
}

pub(crate) struct JournalWriter {
    op: JournalOp,
    config: JournalConfig,
    subscription: ChangeSubscription,
    state: Mutex<WriterState>,
    /// Serializes evaluations, background and immediate alike.
    gate: Mutex<()>,
    snapshot_pause: Mutex<Option<SnapshotPause>>,
}

/// The journal registry on a store: one writer per op, created on first use.
#[derive(Default)]
pub(crate) struct Journals {
    writers: Mutex<HashMap<JournalOp, Arc<JournalWriter>>>,
    config: Mutex<JournalConfig>,
}

impl Journals {
    /// Each watch's journal with the fingerprints it compares the next read
    /// against. The entries counted are the journal's.
    pub(crate) fn held_memory(&self, report: &mut HeldReport) {
        report.nested(
            "store.change_journals",
            &self.writers,
            |writers, _| (0, writers.values().cloned().collect::<Vec<_>>()),
            |writer, meter| {
                writer
                    .state
                    .try_hold(LOCK_WAIT, |state| state.held_bytes(meter))
                    .unwrap_or(0)
            },
        );
    }
}

impl JournalWriter {
    fn new(store: &AlfonsoCoreStore, op: JournalOp, config: JournalConfig) -> Self {
        Self {
            op,
            config,
            subscription: store.change_feed().subscribe_journal(op),
            state: Mutex::new(WriterState::default()),
            gate: Mutex::new(()),
            snapshot_pause: Mutex::new(None),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WriterState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn take_evaluation_wake(&self) -> ChangeWake {
        let mut state = self.lock();
        state.collect_wakes(&self.subscription);
        state.dirty = false;
        std::mem::take(&mut state.pending)
    }

    fn stop_between_evaluations(&self, state: &mut WriterState) -> bool {
        // An immediate evaluation can still be applying a patch after the
        // last watch dropped. Leave its baseline intact until it is done.
        let _evaluation = match self.gate.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return false,
        };
        state.running = false;
        state.app_capture = None;
        state.journal = Journal::default();
        state.baseline = None;
        state.fingerprints.clear();
        state.full_pass_at = None;
        state.room_pass = None;
        state.notices_digest_current = false;
        state.notices_digest_at = None;
        true
    }

    /// One evaluation; `then` runs inside its read snapshot.
    fn evaluate<T>(
        &self,
        store: &AlfonsoCoreStore,
        then: impl FnOnce(&JournalEvaluation<'_>) -> T,
    ) -> Result<T, CoreStoreError> {
        let _gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        // Take wakes before the snapshot opens: every event taken here was
        // published after its commit became visible, so the snapshot holds it.
        // The owed wakes and the subscription are taken under one lock, as the
        // writer thread moves wakes from one to the other, so no wake is ever
        // in neither place for a reader of the state.
        let wake = if self.op == JournalOp::RoomList {
            match self.warm_rooms_and_take_wake(store) {
                Ok(wake) => wake,
                Err(error) => return self.finish_evaluation(Err(error), None),
            }
        } else {
            self.take_evaluation_wake()
        };
        let tables = &wake.tables;
        let pause = self
            .snapshot_pause
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut then = Some(then);
        let mut outcome: Option<Result<T, CoreStoreError>> = None;
        let read = store.with_read(|conn| {
            open_snapshot(conn)?;
            if let Some(pause) = &pause {
                pause();
            }
            let label = store.change_feed().current_seq();
            let snapshot = StoreSnapshot::new(conn);
            let available = if self.skips_notices_read(tables) {
                Ok(self.journal_notices_unread(label))
            } else if self.skips_room_list_read(store, &snapshot, &wake) {
                Ok(self.journal_unchanged())
            } else {
                match self.evaluated_rows(store, &snapshot, &wake) {
                    Err(error) => {
                        outcome = Some(Err(error));
                        return Ok(());
                    }
                    Ok((rows, room_list)) => {
                        self.record(store, &snapshot, label, rows, room_list, &wake)
                    }
                }
            };
            let available = match available {
                Ok(available) => available,
                Err(error) => {
                    outcome = Some(Err(error));
                    return Ok(());
                }
            };
            let evaluation = JournalEvaluation {
                snapshot: &snapshot,
                label,
                available,
                writer: self,
            };
            outcome = Some(Ok((then.take().expect("then runs once"))(&evaluation)));
            Ok(())
        });
        let outcome = match read {
            Err(error) => Err(error),
            Ok(()) => outcome.expect("evaluation recorded an outcome"),
        };
        self.finish_evaluation(outcome, Some(wake))
    }

    fn finish_evaluation<T>(
        &self,
        outcome: Result<T, CoreStoreError>,
        wake: Option<ChangeWake>,
    ) -> Result<T, CoreStoreError> {
        let mut state = self.lock();
        let now = Instant::now();
        state.last_evaluation = Some(now);
        match &outcome {
            Ok(_) => state.retry_at = None,
            Err(_) => {
                // The changes stay owed: keep their wake and retry later
                // even if no further commit arrives.
                if let Some(wake) = wake {
                    state.pending.merge(wake);
                }
                state.dirty = true;
                state.retry_at = Some(now + self.config.retry_after);
            }
        }
        outcome
    }

    /// The op's served set in this snapshot. For `RoomList`, also each room's
    /// fingerprint, and for `PendingAsks` each ask's change token. Entities whose
    /// fingerprint did not move keep their baseline rows only when this
    /// evaluation was woken by commits, every one of them to an input keyed by
    /// entity (for asks, also the receipt inputs), and the last full pass is
    /// under `FULL_PASS_MS` old. Any other evaluation (an immediate one from a
    /// watch, a retry, a commit to another input) recomputes every entity.
    fn evaluated_rows(
        &self,
        store: &AlfonsoCoreStore,
        snapshot: &StoreSnapshot<'_>,
        wake: &ChangeWake,
    ) -> Result<(Option<HashMap<String, Row>>, Option<KeyedPass>), CoreStoreError> {
        let tables = &wake.tables;
        let patch = match self.op {
            JournalOp::PendingAsks => self.keyed_ask_pass(store, snapshot, wake)?,
            JournalOp::RoomList => self.keyed_room_pass(store, snapshot, wake)?,
            JournalOp::Notices => None,
        };
        if let Some((rows, pass)) = patch {
            return Ok((Some(rows), Some(pass)));
        }
        let reusable_inputs: &[&[&str]] = match self.op {
            JournalOp::Notices => return Ok((served_rows(self.op, snapshot)?, None)),
            JournalOp::RoomList => &[ROOM_LIST_KEYED_INPUTS],
            JournalOp::PendingAsks => &[PENDING_ASK_TOKEN_INPUTS, PENDING_ASK_RECEIPT_INPUTS],
        };
        let now = crate::now_ms();
        let previous = {
            let state = self.lock();
            let reusable = !tables.is_empty()
                && tables.iter().all(|table| {
                    reusable_inputs
                        .iter()
                        .any(|inputs| inputs.contains(&table.as_str()))
                })
                && state
                    .full_pass_at
                    .is_some_and(|at| now.saturating_sub(at) < FULL_PASS_MS);
            reusable
                .then(|| state.baseline.clone())
                .flatten()
                .map(|rows| (rows, state.fingerprints.clone()))
        };
        let previous_rows = previous.as_ref().map(|(rows, prints)| (rows, prints));
        let (rows, fingerprints, room_list) = match self.op {
            JournalOp::PendingAsks => {
                let receipts_changed = tables
                    .iter()
                    .any(|table| PENDING_ASK_RECEIPT_INPUTS.contains(&table.as_str()));
                // An inbox write is frequent, and one open question between two
                // agents is enough to need the read, so don't read every
                // pending ask for it.
                let patched = match previous_rows {
                    Some(previous)
                        if pending_ask_receipts_only(tables)
                            && self.no_late_wake_beyond(store, pending_ask_receipts_only) =>
                    {
                        parent_ask_rows(snapshot, previous)?
                    }
                    _ => None,
                };
                let (rows, tokens) = match patched {
                    Some(patched) => patched,
                    None => pending_ask_rows(snapshot, previous_rows, receipts_changed)?,
                };
                (rows, tokens, None)
            }
            _ => {
                let (rows, fingerprints, listing) = room_list_rows(snapshot, previous_rows)?;
                (rows, fingerprints, Some(Arc::new(listing)))
            }
        };
        let pass = KeyedPass {
            fingerprints,
            full_at: previous.is_none().then_some(now),
            room_list,
            affected: None,
        };
        Ok((Some(rows), Some(pass)))
    }

    /// Store a `RoomList` or `PendingAsks` pass alongside the baseline it produced.
    fn keep_keyed_pass(state: &mut WriterState, pass: Option<KeyedPass>) {
        if let Some(pass) = pass {
            state.fingerprints = pass.fingerprints;
            if pass.full_at.is_some() {
                state.full_pass_at = pass.full_at;
            }
            if pass.room_list.is_some() {
                state.room_pass = pass.room_list;
            }
        }
    }

    /// Whether this `Notices` evaluation journals the notices page without
    /// reading it. Commits woke it (`tables` is not empty), so it journals the
    /// page entity whatever the page's digest says (see `record`): reading and
    /// hashing every retained notice could not change what it journals. It
    /// still reads when there is no baseline yet, and once every `FULL_PASS_MS`,
    /// so a later evaluation that no commit woke can usually compare against a
    /// current digest.
    fn skips_notices_read(&self, tables: &BTreeSet<String>) -> bool {
        if self.op != JournalOp::Notices || tables.is_empty() {
            return false;
        }
        let state = self.lock();
        state.baseline.is_some()
            && state
                .notices_digest_at
                .is_some_and(|at| crate::now_ms().saturating_sub(at) < FULL_PASS_MS)
    }

    /// Journal the notices page at `label` exactly as `record` does for an
    /// evaluation woken by commits, and mark the baseline digest stale.
    fn journal_notices_unread(&self, label: u64) -> bool {
        #[cfg(test)]
        NOTICE_READS_SKIPPED.with(|count| count.set(count.get() + 1));
        let mut state = self.lock();
        state.notices_digest_current = false;
        state.journal.append(
            label,
            vec![JournalChange::Entity {
                id: "notices".into(),
                keys: vec![JournalKey::Notices],
            }],
            Instant::now(),
            &self.config,
        );
        true
    }

    /// After `record` stored a baseline read in this evaluation: for
    /// `Notices`, that digest is now current.
    fn note_notices_digest(&self, state: &mut WriterState) {
        if self.op == JournalOp::Notices {
            state.notices_digest_current = true;
            state.notices_digest_at = Some(crate::now_ms());
        }
    }

    /// Whether this `RoomList` evaluation keeps its rows without the
    /// fingerprint query. Commits woke it and every one changed only
    /// `room_members`, whose rows reach a listed row only through each room's
    /// member list (`ListedRoom::members`). The read cursors most of those
    /// commits move are not in that list, so when no listed room's member
    /// digest moved, no fingerprint did and nothing is journaled. If the feed
    /// captured every affected room, the digest query reads only those rooms.
    /// With no baseline yet, or once every `FULL_PASS_MS`, it reads as usual.
    /// The commits must also pass `no_late_wake_beyond`.
    fn skips_room_list_read(
        &self,
        store: &AlfonsoCoreStore,
        snapshot: &StoreSnapshot<'_>,
        wake: &ChangeWake,
    ) -> bool {
        if self.op != JournalOp::RoomList || !members_only(&wake.tables) {
            return false;
        }
        let (pass, capturing) = {
            let state = self.lock();
            match (&state.baseline, &state.room_pass) {
                (Some(_), Some(pass)) if full_pass_recent(&state) => {
                    (Arc::clone(pass), state.app_capture.is_some())
                }
                _ => return false,
            }
        };
        let named = capturing.then(|| room_warm::named_rooms(wake)).flatten();
        let rooms = pass
            .rooms()
            .filter(|room| named.is_none_or(|ids| ids.contains(&room.attribution.room_id)))
            .collect::<Vec<_>>();
        let ids = rooms
            .iter()
            .map(|room| room.attribution.room_id.as_str())
            .collect::<Vec<_>>();
        let Ok(current) = snapshot.room_member_digests(&ids) else {
            return false;
        };
        #[cfg(test)]
        ROOM_MEMBER_CHECKS.with(|count| count.set(count.get() + 1));
        if rooms
            .iter()
            .any(|room| current.get(&room.attribution.room_id) != Some(&room.members))
        {
            return false;
        }
        // A later wake may concern a room whose members weren't read above.
        if named.is_some() {
            self.no_late_wake_beyond(store, |_| false)
        } else {
            self.no_late_wake_beyond(store, members_only)
        }
    }

    /// Reusing rows at this label assumes no unseen commit could change them.
    /// A commit is visible before its writer publishes it, so this holds the
    /// writer gate and takes the subscription once more, with no completed
    /// write waiting to publish. These new wakes, including any the writer
    /// thread already took, stay owed because they may be newer than the snapshot;
    /// tables that `allowed` refuses among them make this evaluation read
    /// instead. A busy writer makes it read too.
    fn no_late_wake_beyond(
        &self,
        store: &AlfonsoCoreStore,
        allowed: fn(&BTreeSet<String>) -> bool,
    ) -> bool {
        let Ok(_writer) = store.write_ledger_gate.try_lock() else {
            return false;
        };
        let mut state = self.lock();
        state.collect_wakes(&self.subscription);
        // Everything owed now arrived after this evaluation took its wakes.
        state.pending.tables.is_empty() || allowed(&state.pending.tables)
    }

    /// A `PendingAsks` or `RoomList` evaluation that skipped its read: nothing
    /// is journaled and the baseline stays as it is.
    fn journal_unchanged(&self) -> bool {
        #[cfg(test)]
        READS_SKIPPED.with(|count| count.set(count.get() + 1));
        let mut state = self.lock();
        state.journal.evict(Instant::now(), &self.config);
        true
    }

    /// Whether this `RoomList` writer's listing holds every commit to its
    /// inputs published so far. With no evaluation running (the evaluation
    /// gate) and no commit waiting to be published (the writer gate), that is
    /// so when neither the subscription nor the owed tables hold any wake:
    /// every wake was taken by an evaluation that has finished, and the latest
    /// one read a snapshot holding all of them.
    fn current_room_pass(&self, store: &AlfonsoCoreStore) -> RoomPassState {
        let _evaluating = self.gate.lock().unwrap_or_else(|e| e.into_inner());
        let Ok(_writer) = store.write_ledger_gate.try_lock() else {
            return RoomPassState::Unknown;
        };
        let mut state = self.lock();
        if !state.running {
            return RoomPassState::Unknown;
        }
        state.collect_wakes(&self.subscription);
        if !state.pending.tables.is_empty() || state.baseline.is_none() {
            return RoomPassState::Behind;
        }
        match &state.room_pass {
            Some(pass) => RoomPassState::Current(Arc::clone(pass)),
            None => RoomPassState::Unknown,
        }
    }

    /// Diff `rows` against the previous evaluation and journal the result at
    /// `label`. Returns whether the set was available in this snapshot.
    fn record(
        &self,
        store: &AlfonsoCoreStore,
        snapshot: &StoreSnapshot<'_>,
        label: u64,
        rows: Option<HashMap<String, Row>>,
        mut room_list: Option<KeyedPass>,
        wake: &ChangeWake,
    ) -> Result<bool, CoreStoreError> {
        let Some(rows) = rows else {
            // Nothing was read, so nothing is journaled; the baseline stays
            // and the next available evaluation diffs against it.
            self.lock().pending.merge(wake.clone());
            return Ok(false);
        };
        if let Some(affected) = room_list.as_mut().and_then(|pass| pass.affected.take()) {
            if self.record_app_patch(
                snapshot,
                label,
                rows,
                room_list.unwrap(),
                affected,
                &wake.app_ids.keeps,
            )? {
                return Ok(true);
            }
            // A missing baseline cannot be filled with a partial read.
            // Re-read in the same snapshot at the original evaluation label.
            let (rows, pass) = self.evaluated_rows(store, snapshot, &ChangeWake::default())?;
            return self.record(store, snapshot, label, rows, pass, wake);
        }
        let tables = &wake.tables;
        let previous = self.lock().baseline.take();
        let Some(previous) = previous else {
            let mut state = self.lock();
            state.journal.start(label);
            state.baseline = Some(rows);
            Self::keep_keyed_pass(&mut state, room_list);
            self.note_notices_digest(&mut state);
            return Ok(true);
        };
        let mut changes = Vec::new();
        // Live watches can read a keep mark that was cleared before the journal sampled it.
        // Replay the affected row even when both sampled digests are the same.
        let keeps = &wake.app_ids.keeps;
        for (id, (digest, key)) in &rows {
            match previous.get(id) {
                Some((old_digest, _)) if old_digest == digest && !keeps.contains(id) => {}
                Some((_, old_key)) => changes.push(entity_change(id, old_key, Some(key))),
                None => changes.push(JournalChange::Entity {
                    id: id.clone(),
                    keys: vec![key.clone()],
                }),
            }
        }
        for (id, (_, old_key)) in &previous {
            if rows.contains_key(id) {
                continue;
            }
            let current = match departed_key(self.op, snapshot, id) {
                Ok(current) => current,
                Err(error) => {
                    self.lock().baseline = Some(previous);
                    return Err(error);
                }
            };
            changes.push(entity_change(id, old_key, current.as_ref()));
        }
        let unkeyed_keep = self.op == JournalOp::PendingAsks
            && tables.contains("ask_kept_for_later")
            && keeps.is_empty();
        if unkeyed_keep
            || tables
                .iter()
                .any(|table| self.op.wildcard_tables().contains(&table.as_str()))
        {
            changes.push(JournalChange::Wildcard);
        }
        // A live notice watch can observe a mute between journal evaluations.
        // If the mute is then removed, the sampled page hashes can be equal even
        // though that caller needs the restored page. Attribute every input
        // commit to the single notice-page entity, including net-zero changes.
        if self.op == JournalOp::Notices && changes.is_empty() && !tables.is_empty() {
            changes.push(JournalChange::Entity {
                id: "notices".into(),
                keys: vec![JournalKey::Notices],
            });
        }
        // An evaluation no commit woke compares the page with the digest of the
        // last evaluation, to catch a write the feed never reported. When that
        // evaluation journaled the page without reading it, the stored digest
        // is older: a difference may be only the commits already journaled, so
        // it journals nothing and keeps the digest it read as the new baseline.
        if self.op == JournalOp::Notices && tables.is_empty() && !self.lock().notices_digest_current
        {
            changes.clear();
        }
        // Entries keep a stable order within a label so replays and tests
        // are deterministic.
        changes.sort_by(|a, b| change_order(a).cmp(&change_order(b)));
        let mut state = self.lock();
        state
            .journal
            .append(label, changes, Instant::now(), &self.config);
        state.baseline = Some(rows);
        Self::keep_keyed_pass(&mut state, room_list);
        self.note_notices_digest(&mut state);
        Ok(true)
    }
}

/// What `JournalWriter::current_room_pass` found.
enum RoomPassState {
    /// The listing holds every published commit to the journal's inputs.
    Current(Arc<RoomListPass>),
    /// Commits are waiting for an evaluation.
    Behind,
    /// The writer is busy, stopped or has no listing; the caller reads its own.
    Unknown,
}

fn change_order(change: &JournalChange) -> (u8, &str) {
    match change {
        JournalChange::Entity { id, .. } => (0, id.as_str()),
        JournalChange::Wildcard => (1, ""),
    }
}

fn entity_change(id: &str, old: &JournalKey, new: Option<&JournalKey>) -> JournalChange {
    let mut keys = vec![old.clone()];
    if let Some(new) = new.filter(|new| *new != old) {
        keys.push(new.clone());
    }
    JournalChange::Entity {
        id: id.to_owned(),
        keys,
    }
}

/// The op's caller-independent served set: id to (row digest, key). None
/// when the op's read reports the set unavailable in this snapshot.
pub(crate) fn served_rows(
    op: JournalOp,
    snapshot: &StoreSnapshot<'_>,
) -> Result<Option<HashMap<String, Row>>, CoreStoreError> {
    let storage = |error: &dyn std::fmt::Display| CoreStoreError::new(error.to_string());
    let mut rows = HashMap::new();
    match op {
        JournalOp::Notices => {
            #[cfg(test)]
            NOTICE_PAGE_READS.with(|count| count.set(count.get() + 1));
            rows.insert(
                "notices".into(),
                (
                    blake3::hash(
                        &snapshot
                            .user_notice_journal_bytes()
                            .map_err(|e| storage(&e))?,
                    ),
                    JournalKey::Notices,
                ),
            );
        }
        JournalOp::PendingAsks => {
            let asks = snapshot
                .pending_asks_for_any_user_filter()
                .map_err(|e| storage(&e))?;
            let records = snapshot
                .ask_wire_projections(&asks)
                .map_err(|e| storage(&e))?;
            for (ask, record) in asks.iter().zip(records) {
                let bytes = serde_json::to_vec(&record).map_err(|e| storage(&e))?;
                rows.insert(
                    ask.request_id.clone(),
                    (
                        blake3::hash(&bytes),
                        JournalKey::Ask(AskJournalKey::from_ask(ask)),
                    ),
                );
            }
        }
        JournalOp::RoomList => {
            rows = room_list_rows(snapshot, None)?.0;
        }
    }
    Ok(Some(rows))
}

/// `RoomList` rows and each listed room's fingerprint, and the listing they
/// were read from. With `previous` (the baseline rows and fingerprints), a room
/// whose fingerprint is unchanged keeps its baseline row and only the other
/// rooms are recomputed; without it, every listed room is.
fn room_list_rows(
    snapshot: &StoreSnapshot<'_>,
    previous: Option<(&HashMap<String, Row>, &HashMap<String, blake3::Hash>)>,
) -> Result<
    (
        HashMap<String, Row>,
        HashMap<String, blake3::Hash>,
        RoomListPass,
    ),
    CoreStoreError,
> {
    let storage = |error: &dyn std::fmt::Display| CoreStoreError::new(error.to_string());
    // Board winners are ranked by agent; non-board rooms have no agent key.
    // Splitting the sorted stream therefore preserves both lists and their order.
    let (boards, channels) = snapshot
        .all_room_list_fingerprints()
        .map_err(|e| storage(&e))?
        .into_iter()
        .partition(|room| room.mode == RoomKind::Board.as_str());
    let pass = RoomListPass { channels, boards };
    let (rows, fingerprints) =
        room_rows_from_fingerprints(snapshot, previous, &pass.channels, &pass.boards)?;
    Ok((rows, fingerprints, pass))
}

fn room_rows_from_fingerprints(
    snapshot: &StoreSnapshot<'_>,
    previous: Option<(&HashMap<String, Row>, &HashMap<String, blake3::Hash>)>,
    channels: &[ListedRoom],
    boards: &[ListedRoom],
) -> Result<(HashMap<String, Row>, HashMap<String, blake3::Hash>), CoreStoreError> {
    let storage = |error: &dyn std::fmt::Display| CoreStoreError::new(error.to_string());
    // canPost/canAck are folded into each room's digest. The
    // permissions are caller-independent because `rooms.watch_for_user` is
    // operator-only: room_permissions with operator=true ignores which
    // operator route asks. So a commit that changes them is attributed
    // to its room instead of journaling a change that applies to all rooms.
    let operator = crate::rooms::operator_identity();
    let mut rows = HashMap::new();
    let mut fingerprints = HashMap::new();
    for (kind, listing) in [(None, channels), (Some(RoomKind::Board), boards)] {
        let mut stale = Vec::new();
        for room in listing {
            let room_id = &room.attribution.room_id;
            let reused = previous.and_then(|(rows, prints)| {
                (prints.get(room_id) == Some(&room.fingerprint))
                    .then(|| rows.get(room_id).cloned())
                    .flatten()
            });
            fingerprints.insert(room_id.clone(), room.fingerprint);
            match reused {
                Some(row) => {
                    rows.insert(room_id.clone(), row);
                }
                None => {
                    stale.push(room.attribution.clone());
                }
            }
        }
        if stale.is_empty() {
            continue;
        }
        let listed = snapshot
            .rooms_from_attribution(kind, &stale)
            .map_err(|e| storage(&e))?;
        for room in listed {
            let permissions = snapshot
                .room_permissions(&room.room.room_id, &operator, true)
                .map_err(|e| storage(&e))?;
            let mut bytes = serde_json::to_vec(&room).map_err(|e| storage(&e))?;
            bytes.push(u8::from(permissions.can_post));
            bytes.push(u8::from(permissions.can_ack));
            rows.insert(
                room.room.room_id.clone(),
                (
                    blake3::hash(&bytes),
                    JournalKey::RoomKind(room.room.mode.as_str()),
                ),
            );
        }
    }
    Ok((rows, fingerprints))
}

/// The listing a `RoomList` evaluation read: each list the journal keeps, in
/// listing order, with every room's attribution, fingerprint and member-list
/// digest. An open room-list watch reads its fingerprints here instead of
/// running the same query (`AlfonsoCoreStore::current_room_list_pass`).
#[derive(Default)]
pub(crate) struct RoomListPass {
    /// `list_rooms_for_user(None)`: channels and meetings.
    channels: Vec<ListedRoom>,
    /// `list_rooms_for_user(Some(Board))`: each agent's chosen board.
    boards: Vec<ListedRoom>,
}
prefrontal_core::held_bytes!(RoomListPass { channels, boards });

impl RoomListPass {
    /// The rooms `list_rooms_for_user(kind)` lists, in its order. A channel or
    /// meeting list is the channels-and-meetings list cut to that mode, which
    /// keeps the order and the fingerprints its own query would give.
    pub(crate) fn listing(&self, kind: Option<RoomKind>) -> Vec<ListedRoom> {
        match kind {
            None => self.channels.clone(),
            Some(RoomKind::Board) => self.boards.clone(),
            Some(kind) => self
                .channels
                .iter()
                .filter(|room| room.mode == kind.as_str())
                .cloned()
                .collect(),
        }
    }

    fn rooms(&self) -> impl Iterator<Item = &ListedRoom> {
        self.channels.iter().chain(&self.boards)
    }
}

/// `PendingAsks` rows and each pending ask's change token. With `previous`
/// (the baseline rows and tokens), an ask whose token is unchanged keeps its
/// baseline row, unless `receipts_changed` and the ask has a parent session,
/// whose notice-delivered time reads the receipt inputs. Every other pending
/// ask is projected again. Without `previous`, every pending ask is.
fn pending_ask_rows(
    snapshot: &StoreSnapshot<'_>,
    previous: Option<(&HashMap<String, Row>, &HashMap<String, blake3::Hash>)>,
    receipts_changed: bool,
) -> Result<(HashMap<String, Row>, HashMap<String, blake3::Hash>), CoreStoreError> {
    let storage = |error: &dyn std::fmt::Display| CoreStoreError::new(error.to_string());
    let asks = snapshot
        .pending_asks_with_tokens()
        .map_err(|e| storage(&e))?;
    #[cfg(test)]
    PENDING_SET_READS.with(|count| count.set(count.get() + 1));
    ask_rows_from_tokens(snapshot, asks, previous, receipts_changed)
}

fn ask_rows_from_tokens(
    snapshot: &StoreSnapshot<'_>,
    asks: Vec<(AskRequest, blake3::Hash)>,
    previous: Option<(&HashMap<String, Row>, &HashMap<String, blake3::Hash>)>,
    receipts_changed: bool,
) -> Result<(HashMap<String, Row>, HashMap<String, blake3::Hash>), CoreStoreError> {
    let mut tokens = HashMap::with_capacity(asks.len());
    let mut rows = HashMap::new();
    let mut stale = Vec::new();
    for (ask, token) in asks {
        let reused = previous
            .filter(|_| !(receipts_changed && ask.parent_session_id.is_some()))
            .and_then(|(rows, tokens_before)| {
                (tokens_before.get(&ask.request_id) == Some(&token))
                    .then(|| rows.get(&ask.request_id).cloned())
                    .flatten()
            });
        tokens.insert(ask.request_id.clone(), token);
        match reused {
            Some(row) => {
                rows.insert(ask.request_id.clone(), row);
            }
            None => stale.push(ask),
        }
    }
    project_ask_rows(snapshot, &stale, &mut rows)?;
    Ok((rows, tokens))
}

/// The baseline with only its parent-session asks read and projected again,
/// for commits that changed nothing but receipt inputs: no other served record
/// reads those. None when one of these asks is no longer pending, which such a
/// commit cannot cause; the caller then reads the whole set.
fn parent_ask_rows(
    snapshot: &StoreSnapshot<'_>,
    (rows, tokens): (&HashMap<String, Row>, &HashMap<String, blake3::Hash>),
) -> Result<Option<(HashMap<String, Row>, HashMap<String, blake3::Hash>)>, CoreStoreError> {
    let (mut rows, mut tokens) = (rows.clone(), tokens.clone());
    let ids = rows
        .iter()
        .filter(|(_, (_, key))| has_parent_session(key))
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    let mut asks = Vec::with_capacity(ids.len());
    for id in ids {
        let read = snapshot
            .pending_ask_with_token(&id)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        let Some((ask, token)) = read else {
            return Ok(None);
        };
        tokens.insert(id, token);
        asks.push(ask);
    }
    project_ask_rows(snapshot, &asks, &mut rows)?;
    Ok(Some((rows, tokens)))
}

fn has_parent_session(key: &JournalKey) -> bool {
    matches!(key, JournalKey::Ask(ask) if ask.parent_session_id.is_some())
}

/// Put the served row of each of `asks` into `rows`.
fn project_ask_rows(
    snapshot: &StoreSnapshot<'_>,
    asks: &[AskRequest],
    rows: &mut HashMap<String, Row>,
) -> Result<(), CoreStoreError> {
    let storage = |error: &dyn std::fmt::Display| CoreStoreError::new(error.to_string());
    #[cfg(test)]
    PROJECTED_ASKS.with(|count| count.set(count.get() + asks.len()));
    let records = snapshot
        .ask_wire_projections(asks)
        .map_err(|e| storage(&e))?;
    for (ask, record) in asks.iter().zip(records) {
        let bytes = serde_json::to_vec(&record).map_err(|e| storage(&e))?;
        rows.insert(
            ask.request_id.clone(),
            (
                blake3::hash(&bytes),
                JournalKey::Ask(AskJournalKey::from_ask(ask)),
            ),
        );
    }
    Ok(())
}

// Pending asks whose served record the `PendingAsks` writer projected, on
// this thread, so tests can tell reused rows from recomputed ones; its reads
// of the whole pending set; the
// `PendingAsks` and `RoomList` evaluations that journaled nothing without
// reading; and the `RoomList` evaluations that compared member digests.
#[cfg(test)]
thread_local! {
    pub(crate) static PROJECTED_ASKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static PENDING_SET_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static READS_SKIPPED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static ROOM_MEMBER_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// `Notices` evaluations on this thread that read and hashed every retained
// notice, and those that journaled the page without reading it.
#[cfg(test)]
thread_local! {
    pub(crate) static NOTICE_PAGE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static NOTICE_READS_SKIPPED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One change token per pending ask (the same set
/// `pending_asks_for_any_user_filter` reads), from a single query over the
/// rows keyed to that ask: the ask row, its keep-for-later mark, what had closed it
/// before, its attachment and replacement rows, its linked reviews and last notice,
/// whether it is a parked permission ask, and its hire proposal. These
/// are the `PENDING_ASK_TOKEN_INPUTS` (plus `hire_decisions`); any column of
/// them the served record reads is in the token.
const ASK_TOKEN_SELECT: &str = "SELECT a.request_id, a.*,
            (SELECT quote(k.at_ms) || quote(k.note) || quote(k.by) FROM ask_kept_for_later k
              WHERE k.request_id = a.request_id) AS kept,
            (SELECT quote(o.outcome) || quote(o.answer) || quote(o.at_ms) || quote(o.note)
                  || quote(o.revision) FROM ask_previous_outcome o
              WHERE o.request_id = a.request_id) AS previous,
            (SELECT group_concat(quote(x.artifact_id) || quote(x.ordinal) || quote(x.is_current)
                  || quote(x.current_ordinal) || quote(x.added_revision), ',' ORDER BY x.ordinal)
               FROM ask_artifact x WHERE x.request_id = a.request_id) AS artifacts,
            (SELECT group_concat(quote(r.replacing_artifact_id) || quote(r.replaced_artifact_id)
                  || quote(r.revision) || quote(r.attached_at_ms), ','
                  ORDER BY r.replacing_artifact_id, r.replaced_artifact_id, r.revision)
               FROM ask_artifact_replacement r WHERE r.request_id = a.request_id) AS replacements,
            (SELECT group_concat(json_array(r.review_id,r.ask_request_id,r.subject_json,r.created_at_ms,
                  {review_counts},
                  (SELECT group_concat(quote(rr.snapshot_artifact_id) || quote(rr.created_at_ms), ','
                       ORDER BY rr.created_at_ms, rr.snapshot_artifact_id)
                     FROM review_round rr WHERE rr.review_id = r.review_id)), ','
                   ORDER BY r.review_id)
               FROM review r WHERE {review_link} = a.request_id) AS reviews,
            (SELECT json_array(n.notice_seq,n.notice_at_ms,n.notice_deliver,n.notice_flags)
               FROM ask_review_news n WHERE n.request_id=a.request_id AND n.notice_seq>0) AS review_notice,
            EXISTS(SELECT 1 FROM policy_parked_ask p WHERE p.ask_id = a.request_id) AS parked,
            -- Not a journal input, but the served record carries the proposal;
            -- an ask whose proposal changed is projected again the next time
            -- the writer reads the pending asks, which every evaluation does
            -- except one that only receipt inputs woke.
            (SELECT quote(h.action_json) || quote(h.agent_id) || quote(h.reply)
               FROM hire_decisions h WHERE h.ask_id = a.request_id) AS hire
          FROM ask_requests a";

pub(crate) fn ask_token_select() -> String {
    ASK_TOKEN_SELECT
        .replace("{review_counts}", crate::ask::review_news::REVIEW_COUNTS)
        .replace("{review_link}", crate::reviews::REVIEW_ASK_LINK)
}

mod ask_watch;
pub use ask_watch::WatchAskRow;

#[cfg(test)]
mod read_tests;

pub(crate) fn pending_asks_with_tokens_in(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<(AskRequest, blake3::Hash)>> {
    let mut statement = conn.prepare_cached(&format!(
        "{}
          WHERE {PENDING_ASK}
          ORDER BY a.asked_at ASC, a.request_id ASC",
        ask_token_select(),
    ))?;
    let columns = statement.column_count();
    let rows = statement.query_map([], |row| ask_with_token(row, columns))?;
    rows.collect()
}

const PENDING_ASK: &str = "a.recipient_kind IN ('user', 'parent_session')
            AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL";

fn ask_with_token(
    row: &rusqlite::Row<'_>,
    columns: usize,
) -> rusqlite::Result<(AskRequest, blake3::Hash)> {
    Ok((crate::ask::row_to_ask(row)?, hash_row_values(row, columns)?))
}

/// One ask of the set `pending_asks_with_tokens_in` reads, or None when it is
/// not in that set.
pub(crate) fn pending_ask_with_token_in(
    conn: &rusqlite::Connection,
    request_id: &str,
) -> rusqlite::Result<Option<(AskRequest, blake3::Hash)>> {
    let mut statement = conn.prepare_cached(&format!(
        "{} WHERE a.request_id = ?1 AND {PENDING_ASK}",
        ask_token_select(),
    ))?;
    let columns = statement.column_count();
    statement
        .query_row([request_id], |row| ask_with_token(row, columns))
        .optional()
}

/// A digest of every value in `row`'s first `columns` columns. A type tag and
/// a length keep adjacent values from running together.
pub(crate) fn hash_row_values(
    row: &rusqlite::Row<'_>,
    columns: usize,
) -> rusqlite::Result<blake3::Hash> {
    let mut hasher = blake3::Hasher::new();
    for index in 0..columns {
        match row.get_ref(index)? {
            rusqlite::types::ValueRef::Null => {
                hasher.update(&[0]);
            }
            rusqlite::types::ValueRef::Integer(value) => {
                hasher.update(&[1]);
                hasher.update(&value.to_le_bytes());
            }
            rusqlite::types::ValueRef::Real(value) => {
                hasher.update(&[2]);
                hasher.update(&value.to_le_bytes());
            }
            rusqlite::types::ValueRef::Text(bytes) => {
                hasher.update(&[3]);
                hasher.update(&(bytes.len() as u64).to_le_bytes());
                hasher.update(bytes);
            }
            rusqlite::types::ValueRef::Blob(bytes) => {
                hasher.update(&[4]);
                hasher.update(&(bytes.len() as u64).to_le_bytes());
                hasher.update(bytes);
            }
        }
    }
    Ok(hasher.finalize())
}

/// The current key of an entity that left the set, when it still exists.
fn departed_key(
    op: JournalOp,
    snapshot: &StoreSnapshot<'_>,
    id: &str,
) -> Result<Option<JournalKey>, CoreStoreError> {
    match op {
        JournalOp::PendingAsks => Ok(snapshot
            .ask(id)
            .map_err(|e| CoreStoreError::new(e.to_string()))?
            .map(|ask| JournalKey::Ask(AskJournalKey::from_ask(&ask)))),
        JournalOp::RoomList | JournalOp::Notices => Ok(None),
    }
}

/// One finished evaluation, valid while its read snapshot is open.
pub struct JournalEvaluation<'a> {
    snapshot: &'a StoreSnapshot<'a>,
    label: u64,
    available: bool,
    writer: &'a JournalWriter,
}

impl<'a> JournalEvaluation<'a> {
    /// The snapshot this evaluation read; read the watch's baseline here.
    pub fn snapshot(&self) -> &StoreSnapshot<'a> {
        self.snapshot
    }

    /// The change-feed counter read after this evaluation's snapshot was
    /// opened: the cursor seq of a notice reflecting this state.
    pub fn label(&self) -> u64 {
        self.label
    }

    /// The journal's floor after this evaluation.
    pub fn floor(&self) -> Option<u64> {
        self.writer.lock().journal.floor
    }

    /// Either the entities journaled from `cursor_seq` through this
    /// evaluation's label, or the reason the cursor must resync instead. The caller still
    /// checks the cursor's incarnation and scope.
    pub fn replay(&self, cursor_seq: u64) -> JournalReplay {
        if !self.available {
            return JournalReplay::Resync(ResyncReason::Unavailable);
        }
        let mut state = self.writer.lock();
        state.journal.evict(Instant::now(), &self.writer.config);
        state.journal.replay(cursor_seq, self.label)
    }

    /// `replay` for a caller, refusing callers this op's journal does not
    /// describe (see `JournalOp::serves_caller`).
    pub fn replay_for_caller(&self, cursor_seq: u64, operator: bool) -> JournalReplay {
        if !self.writer.op.serves_caller(operator) {
            return JournalReplay::Resync(ResyncReason::CallerDependent);
        }
        self.replay(cursor_seq)
    }
}

/// An open watch's hold on its op's journal writer. The writer keeps running
/// while any watch is held, and for the idle period after the last drops.
pub struct JournalWatch {
    store: Arc<AlfonsoCoreStore>,
    writer: Arc<JournalWriter>,
}

impl JournalWatch {
    pub fn op(&self) -> JournalOp {
        self.writer.op
    }

    /// Evaluate now, outside the writer's once-per-second pacing, and run
    /// `then` inside the evaluation's read snapshot. Blocks the calling
    /// thread for one read; commits, other reads and health do not wait.
    pub fn evaluate_now<T>(
        &self,
        then: impl FnOnce(&JournalEvaluation<'_>) -> T,
    ) -> Result<T, CoreStoreError> {
        self.writer.evaluate(&self.store, then)
    }

    /// The journal's current floor, None before the first evaluation.
    pub fn floor(&self) -> Option<u64> {
        let mut state = self.writer.lock();
        state.journal.evict(Instant::now(), &self.writer.config);
        state.journal.floor
    }

    /// Every retained entry, oldest first.
    pub fn entries(&self) -> Vec<JournalEntry> {
        self.writer.lock().journal.entries.iter().cloned().collect()
    }

    /// `AlfonsoCoreStore::set_journal_snapshot_pause` for a journal that no
    /// background writer drives.
    #[cfg(test)]
    pub(crate) fn set_snapshot_pause(&self, pause: Option<SnapshotPause>) {
        *self
            .writer
            .snapshot_pause
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = pause;
    }

    /// The writer's current baseline: each entity's row digest.
    #[cfg(test)]
    pub(crate) fn baseline_digests(&self) -> Option<HashMap<String, blake3::Hash>> {
        self.writer.lock().baseline.as_ref().map(|rows| {
            rows.iter()
                .map(|(id, (digest, _))| (id.clone(), *digest))
                .collect()
        })
    }
}

impl Drop for JournalWatch {
    fn drop(&mut self) {
        let mut state = self.writer.lock();
        state.watches = state.watches.saturating_sub(1);
        if state.watches == 0 {
            state.idle_since = Some(Instant::now());
        }
    }
}

impl AlfonsoCoreStore {
    /// Drive a journal on the test thread, with no background reader competing
    /// for the subscription's wakes. A background writer started by
    /// `watch_journal` evaluates once at any later moment, even with a long
    /// `min_interval`. If that falls between a commit and its publication, the
    /// change is journaled at the previous label, which a replay includes but a
    /// test that looks for newer entries misses.
    #[cfg(test)]
    pub(crate) fn watch_journal_manually(self: &Arc<Self>, op: JournalOp) -> JournalWatch {
        self.watch_journal_manually_inner(op, true)
    }

    #[cfg(test)]
    pub(crate) fn watch_journal_manually_full_enumeration(
        self: &Arc<Self>,
        op: JournalOp,
    ) -> JournalWatch {
        self.watch_journal_manually_inner(op, false)
    }

    #[cfg(test)]
    fn watch_journal_manually_inner(
        self: &Arc<Self>,
        op: JournalOp,
        capture: bool,
    ) -> JournalWatch {
        let config = *self
            .journals
            .config
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let writer = Arc::new(JournalWriter::new(self, op, config));
        {
            let mut state = writer.lock();
            state.watches = 1;
            if capture {
                state.app_capture = self.change_feed().capture_app_ids(op);
            }
        }
        JournalWatch {
            store: Arc::clone(self),
            writer,
        }
    }

    /// Hold `op`'s journal for an open watch, starting its writer if it is
    /// not running.
    pub fn watch_journal(self: &Arc<Self>, op: JournalOp) -> JournalWatch {
        let writer = {
            let mut writers = self
                .journals
                .writers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            Arc::clone(writers.entry(op).or_insert_with(|| {
                let config = *self
                    .journals
                    .config
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                Arc::new(JournalWriter::new(self, op, config))
            }))
        };
        let start = {
            let mut state = writer.lock();
            state.watches += 1;
            state.idle_since = None;
            let start = !state.running;
            if start {
                state.running = true;
                state.app_capture = self.change_feed().capture_app_ids(op);
                // A fresh start re-reads the set as its new baseline.
                state.journal = Journal::default();
                state.baseline = None;
                state.fingerprints.clear();
                state.full_pass_at = None;
                state.room_pass = None;
                state.notices_digest_current = false;
                state.notices_digest_at = None;
                state.dirty = true;
                state.last_evaluation = None;
                state.retry_at = None;
            }
            start
        };
        if start {
            let weak = Arc::downgrade(self);
            let thread_writer = Arc::clone(&writer);
            let spawned = std::thread::Builder::new()
                .name(format!("core-journal-{}", op.name()))
                .spawn(move || run_writer(weak, thread_writer));
            if let Err(error) = spawned {
                tracing::warn!(op = op.name(), %error, "journal writer thread did not start");
                let mut state = writer.lock();
                state.running = false;
                state.app_capture = None;
            }
        }
        JournalWatch {
            store: Arc::clone(self),
            writer,
        }
    }

    /// Replace the retention and pacing used by writers created after this
    /// call. Production keeps the default; tests shorten it.
    #[doc(hidden)]
    pub fn set_journal_config(&self, config: JournalConfig) {
        *self
            .journals
            .config
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = config;
    }

    /// Whether `op`'s writer thread is running.
    #[doc(hidden)]
    pub fn journal_writer_running(&self, op: JournalOp) -> bool {
        self.journals
            .writers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&op)
            .is_some_and(|writer| writer.lock().running)
    }

    /// The running `RoomList` journal's latest listing, for a room-list watch
    /// to read its fingerprints from instead of running the same query, or
    /// None when the watch should run its own. The listing serves only when
    /// it holds every commit to the journal's inputs published so far, so the
    /// watch's cursor, sampled earlier, claims nothing the listing lacks; and
    /// the watch reads its rooms in a snapshot opened after this returns, so a
    /// row is never older than the fingerprint it is kept with. When the
    /// journal has commits it has not evaluated, this evaluates them first,
    /// as the journal itself would on its next pass.
    pub(crate) fn current_room_list_pass(&self) -> Option<Arc<RoomListPass>> {
        let writer = self
            .journals
            .writers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&JournalOp::RoomList)
            .cloned()?;
        for attempt in 0..2 {
            match writer.current_room_pass(self) {
                RoomPassState::Current(pass) => return Some(pass),
                RoomPassState::Behind if attempt == 0 => {
                    writer.evaluate(self, |_| ()).ok()?;
                }
                _ => return None,
            }
        }
        None
    }

    /// Fault seam: run `pause` inside each `op` evaluation between its two
    /// ordered steps, opening the read snapshot and reading the label, so a
    /// test can land commits between them.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn set_journal_snapshot_pause(&self, op: JournalOp, pause: Option<SnapshotPause>) {
        let writer = self
            .journals
            .writers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&op)
            .cloned();
        if let Some(writer) = writer {
            *writer
                .snapshot_pause
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = pause;
        }
    }
}

/// The writer thread: evaluates on input commits at most once per
/// `min_interval`, retries failures after `retry_after`, and exits once no
/// watch has been held for `idle_stop` or the store is gone.
fn run_writer(store: Weak<AlfonsoCoreStore>, writer: Arc<JournalWriter>) {
    let config = writer.config;
    loop {
        let wait = {
            let mut state = writer.lock();
            let now = Instant::now();
            let idle = state.watches == 0
                && state
                    .idle_since
                    .is_some_and(|since| now.saturating_duration_since(since) >= config.idle_stop);
            if idle {
                if writer.stop_between_evaluations(&mut state) {
                    return;
                }
                config
                    .min_interval
                    .clamp(Duration::from_millis(1), Duration::from_secs(1))
            } else if state.dirty {
                let paced = state
                    .last_evaluation
                    .map_or(now, |last| last + config.min_interval);
                let due = state.retry_at.map_or(paced, |retry| retry.max(paced));
                due.saturating_duration_since(now)
            } else {
                // Idle: wake for the next commit, and periodically to notice
                // the idle stop or a dropped store.
                config.min_interval.min(Duration::from_secs(1))
            }
        };
        if wait.is_zero() {
            let Some(store) = store.upgrade() else {
                let mut state = writer.lock();
                state.running = false;
                state.app_capture = None;
                return;
            };
            if let Err(error) = writer.evaluate(&store, |_| ()) {
                tracing::debug!(op = writer.op.name(), %error, "journal evaluation failed; retrying");
            }
            continue;
        }
        if store.strong_count() == 0 {
            writer.lock().running = false;
            return;
        }
        let dirty = writer.lock().dirty;
        if dirty {
            // Paced: sleep out the interval; commits meanwhile accumulate in
            // the subscription and are taken by the evaluation.
            std::thread::sleep(wait);
        } else if writer.subscription.wait_pending(wait) {
            // Take the wake under the state lock: an evaluation, or a watch
            // asking whether the journal is current, then finds it either in
            // the subscription or among the owed tables, never in neither.
            writer.lock().collect_wakes(&writer.subscription);
        }
    }
}
