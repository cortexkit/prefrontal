//! Broca's run lifecycle events, read from core's EVENT durable (`m_prefrontal`,
//! shared with provider wakes, owner notices and Basal's flow-instance lifecycle subjects),
//! wake the core-side code that waits on a Broca run. The Basal events on the same
//! durable are handed to [`crate::flow_templates::TemplateTracker`]; provider
//! reads are dispatched through [`super::event_readers`] with a bounded wait.
//!
//! Broca publishes no body on the bus. A message carries the subject
//! `ck.{acct}.event.broca.run.{started,paused,ended,steer_consumed,progress}.v1`, the
//! message id `sha256(JCS([epoch, run_id, seq, subject, observation]))`, the body's
//! digest, and the headers `kind`, `run_id`, `session_ref`, `epoch` and `seq`. The
//! headers say everything a waiter needs: which session and run moved, and how. A
//! woken waiter then does its one `run.status`/`session.read` read, so no event body
//! is fetched here.
//!
//! Two kinds of waiter register here:
//! - a short call (`llm.oneshot`, a sidekick research stage) registers its session
//!   before `session.send` and waits on a [`RunWaiter`] instead of reading the
//!   transcript every two seconds;
//! - a Broca-backed worker session is noted by the status sweep, which then reads
//!   its `run.status` only when an event (or a reconcile) asks for it.
//!
//! Lifecycle events are at-least-once and idempotent on `(epoch, run_id, seq)`;
//! `run.progress` is best effort. Attaching, a WAL lineage (`epoch`) change and an
//! event for a run whose start was never seen each ask for one reconcile read.
//!
//! When Broca's bus connection comes up it does not publish queued events more
//! than two minutes old. It publishes one
//! `ck.{acct}.event.broca.run.skipped.v1` marker per affected session instead,
//! with the headers `kind`, `session_ref`, `epoch` and `seq` (the last skipped
//! position) and no `run_id`, since a marker can span runs. A marker asks that
//! session's waiters and worker for one reconcile read, so a skipped `run.ended`
//! or `run.started` is not lost. A redelivered marker (same id, recognised like
//! any event within the session's recent identities) asks for nothing.
//! While the consumer is detached, waiters fall back to a slow poll. While it is
//! attached but has delivered nothing for a waiter's session, the waiter polls at
//! the old two-second cadence only when no event of any session arrived recently
//! (the publisher may not be switched on); when other sessions' events are
//! arriving, it waits for its own with a slow backstop poll instead.
//! Seeing a run start does not disable the backstop: a lost end event must not
//! hide a completed answer until the caller's deadline.
//!
//! Besides these waiters, one listener ([`RunEventHub::report_runs_to`]) hears of
//! every run's start and end, also those of Third-Party Harnesses
//! ([`super::run_activity`]), whose events reach no waiter here.
use super::run_activity::{self, RunActivity, RunActivityListener};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{Message, StreamCursor};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Poll cadence when no event consumer runs in this process at all (tests, a
/// boot-breaker core): exactly what short calls did before run events existed.
pub const LEGACY_POLL: Duration = Duration::from_secs(2);
/// How long a short call waits after `session.send` for its session's first event
/// before deciding the publisher is silent for it.
pub const SILENT_GRACE: Duration = Duration::from_secs(3);
/// Poll cadence while attached but silent for this session. It equals
/// [`LEGACY_POLL`], the two-second transcript poll short calls used before run
/// events, so a core deployed before Broca's publisher is switched on answers as
/// fast as it did.
pub const SILENT_POLL: Duration = Duration::from_secs(2);
/// Poll cadence while the consumer is not bound to core's EVENT durable
/// (`m_prefrontal`).
pub const DETACHED_POLL: Duration = Duration::from_secs(60);
/// The publisher counts as live while the attached consumer has applied an event,
/// for any session, within this window. A short call that has not yet seen its
/// own session's first event is then late, not unserved: the consumer is behind,
/// or its run has not started yet. Falling back to [`SILENT_POLL`] in that case
/// turned every slow event into two-second `session.read` plus `run.status` polls.
pub const PUBLISHER_LIVE_WINDOW: Duration = Duration::from_secs(600);
/// Poll cadence for a waiter that has seen no event of its own session while the
/// publisher is live: a backstop for a session the publisher does not serve, not
/// the way an ordinary call learns that its run ended.
pub const LIVE_SILENT_POLL: Duration = Duration::from_secs(30);
/// Maximum wait between status probes after a session's events have begun.
/// Completion notifications can be lost even while the consumer stays attached.
pub const EVENT_STATUS_BACKSTOP: Duration = Duration::from_secs(30);
/// How often the consumer logs its counters while events arrive.
const COUNTER_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// The run kinds Broca publishes under `event.broca.`.
pub const KINDS: [RunEventKind; 5] = [
    RunEventKind::Started,
    RunEventKind::Paused,
    RunEventKind::Ended,
    RunEventKind::SteerConsumed,
    RunEventKind::Progress,
];
/// Recent event identities kept per session for deduplication.
const SEEN_PER_SESSION: usize = 256;
/// Sessions with no event for this long are forgotten once the table grows.
const SESSION_IDLE_FORGET: Duration = Duration::from_secs(3600);
/// Worker sessions the sweep has not noted for this long are forgotten.
const WORKER_IDLE_FORGET: Duration = Duration::from_secs(300);
/// Lost lifecycle events must be reconciled before the shortest fixed stall rule
/// (a cut-off tool proposal) matures. Each progress beat resets this session's
/// event-silence timer.
pub const WORKER_EVENT_SILENCE: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunEventKind {
    Started,
    Paused,
    Ended,
    SteerConsumed,
    Progress,
}

impl RunEventKind {
    /// The event name as it appears in the subject and the `kind` header.
    pub fn name(self) -> &'static str {
        match self {
            Self::Started => "run.started",
            Self::Paused => "run.paused",
            Self::Ended => "run.ended",
            Self::SteerConsumed => "run.steer_consumed",
            Self::Progress => "run.progress",
        }
    }
}

/// One verified run event, as its bus headers describe it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunEventNotice {
    pub kind: RunEventKind,
    pub run_id: String,
    pub session_ref: String,
    pub epoch: String,
    pub seq: u64,
    pub event_key: String,
}

/// The event name of the marker Broca publishes, once per session, in place of
/// queued run events that were too old to publish when its bus connection came up.
pub const SKIPPED_KIND: &str = "run.skipped";

/// One verified `run.skipped` marker: some of this session's run events (of any of
/// its runs, so no `run_id`) were never published, and the session must be read
/// once to learn what they said. `seq` is the last skipped event's WAL position
/// and `epoch` its lineage. The first skipped position is only in the body, which
/// is never fetched here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedNotice {
    pub session_ref: String,
    pub epoch: String,
    pub seq: u64,
    pub event_key: String,
}

/// A decoded Broca delivery this core acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrocaEvent {
    Run(RunEventNotice),
    Skipped(SkippedNotice),
}

/// The message id Broca gives an event: SHA-256 over the RFC 8785 encoding of
/// `[epoch, run_id, seq, subject, observation]`, as lowercase hex. Observation is
/// the event's `at_ms` for `run.progress` (several progress events can share a WAL
/// position) and `null` otherwise. JCS escapes strings exactly as serde_json does
/// and writes integers in plain decimal, so the array is built by hand.
pub fn event_key(
    epoch: &str,
    run_id: &str,
    seq: u64,
    subject: &str,
    observation: Option<u64>,
) -> String {
    let string = |value: &str| serde_json::to_string(value).expect("a string always serializes");
    let observation = observation.map_or_else(|| "null".to_owned(), |at| at.to_string());
    let jcs = format!(
        "[{},{},{seq},{},{observation}]",
        string(epoch),
        string(run_id),
        string(subject)
    );
    format!("{:x}", Sha256::digest(jcs.as_bytes()))
}

/// The commons session reference Broca stamps on every run event for the session
/// core binds as `(project_root, session_id)`: the runner-based reference, which
/// names no folder. Every reference core waits on comes from here, so this is
/// also where the folder-based reference of the same session is remembered for
/// [`crate::session_ref::current`].
pub fn session_ref_for(project_root: &Path, session_id: &str) -> String {
    let bind = crate::runner_bind_identity::bind_identity(project_root, session_id);
    crate::session_ref::broca_remembering_legacy(
        &bind.harness,
        &project_root.to_string_lossy(),
        &bind.session,
    )
}

pub fn worker_session_ref(
    placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    root: &Path,
    session: &str,
) -> String {
    if *placement == prefrontal_core::manager::substrate::WorkerPlacement::default() {
        return session_ref_for(root, session);
    }
    let bind = crate::runner_bind_identity::worker_bind_identity(placement, root, session);
    crate::session_ref::hosted(&placement.module, &bind.harness, &bind.session)
}

/// The folder-based reference Broca stamped on run events before it moved to
/// the runner-based one, for the session core binds as
/// `(project_root, session_id)`.
pub fn legacy_session_ref_for(project_root: &Path, session_id: &str) -> String {
    let bind = crate::runner_bind_identity::bind_identity(project_root, session_id);
    crate::session_ref::legacy(
        &bind.harness,
        &project_root.to_string_lossy(),
        &bind.session,
    )
}
pub fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Decode one delivery from the durable. `Ok(None)` is a Broca event of a kind this
/// core does not handle (a newer Broca's), or a valid event addressed to another
/// reader: acknowledged and ignored. `Err` is a malformed run event or an
/// unexpected subject, refused.
pub fn decode_notice(
    message: &Message,
    account: &AccountNames,
) -> Result<Option<BrocaEvent>, String> {
    let subject = account
        .parse_event_subject(&message.subject)
        .map_err(|_| format!("unexpected event subject {}", message.subject))?;
    if subject
        .reader
        .as_deref()
        .is_some_and(|reader| !prefrontal_core::is_self(&reader))
    {
        tracing::debug!(subject=%message.subject, "bus.event.other_reader_ignored");
        return Ok(None);
    }
    if subject.module != "broca" {
        return Err(format!("unexpected event subject {}", message.subject));
    }
    let is_subject = |name: &str| subject.event == name && subject.version == 1;
    let kind = KINDS.iter().copied().find(|kind| is_subject(kind.name()));
    let skipped = kind.is_none() && is_subject(SKIPPED_KIND);
    let name = match kind {
        Some(kind) => kind.name(),
        None if skipped => SKIPPED_KIND,
        None => {
            // An event kind this core does not know yet (a newer Broca) is not malformed.
            return Ok(None);
        }
    };
    let header = |name: &str| {
        message
            .headers
            .get(name)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("run event lacks the {name} header"))
    };
    if header("kind")? != name {
        return Err("run event kind header does not match its subject".into());
    }
    let epoch = header("epoch")?.clone();
    let session_ref = header("session_ref")?.clone();
    if !lower_hex(&session_ref, 32) {
        return Err("run event session_ref must be 32 lowercase hex characters".into());
    }
    // TRANSITION: a run event queued before Broca switched may still carry the
    // folder-based reference; see [`crate::session_ref::current`].
    let session_ref = crate::session_ref::current(session_ref);
    let seq_text = header("seq")?;
    let seq = seq_text
        .parse::<u64>()
        .ok()
        .filter(|seq| *seq > 0 && seq.to_string() == *seq_text)
        .ok_or("run event seq must be a positive decimal integer")?;
    let Some(kind) = kind else {
        // A marker can span several runs, so Broca sends no run_id at all; one that
        // names a run is not the marker this core knows how to reconcile.
        if message.headers.contains_key("run_id") {
            return Err("run.skipped marker must not carry a run_id header".into());
        }
        // Its id hashes the first skipped position too, which only the body carries,
        // so only the id's shape can be checked here.
        if !lower_hex(&message.id, 64) {
            return Err("run.skipped marker id must be 64 lowercase hex characters".into());
        }
        return Ok(Some(BrocaEvent::Skipped(SkippedNotice {
            session_ref,
            epoch,
            seq,
            event_key: message.id.clone(),
        })));
    };
    let run_id = header("run_id")?.clone();
    // A progress id also covers its observation time, which only the body carries.
    let id_ok = if kind == RunEventKind::Progress {
        lower_hex(&message.id, 64)
    } else {
        message.id == event_key(&epoch, &run_id, seq, &message.subject, None)
    };
    if !id_ok {
        return Err("run event message id does not match its identity headers".into());
    }
    Ok(Some(BrocaEvent::Run(RunEventNotice {
        kind,
        run_id,
        session_ref,
        epoch,
        seq,
        event_key: message.id.clone(),
    })))
}

/// Which source currently tells waiters that a run moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// No event consumer runs in this process.
    Unconfigured,
    /// The consumer runs but is not bound to core's EVENT durable.
    Detached,
    /// The consumer is bound and consuming.
    Attached,
}

impl Source {
    fn label(self) -> &'static str {
        match self {
            Self::Unconfigured => "unconfigured",
            Self::Detached => "detached",
            Self::Attached => "attached",
        }
    }
}

/// Why a [`RunWaiter`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeReason {
    /// The waited run ended.
    Ended,
    /// The waited run paused.
    Paused,
    /// Events were missed (lineage change, an event of a run whose start was not
    /// seen, or a `run.skipped` marker): read once to reconcile.
    Gap,
    /// The consumer (re)attached: read once to reconcile what happened meanwhile.
    Reconcile,
    /// A fallback poll is due (detached, or attached but silent for this session).
    Poll,
    /// The attached status timer fired. Returned only by the wait that distinguishes it.
    AttachedPoll,
    /// The caller's deadline arrived.
    Deadline,
    /// The hub or waiter mutex stayed contended for one second; reconcile or fail by name.
    LockTimeout,
}

#[derive(Default)]
pub struct WaiterState {
    run_id: Option<String>,
    seen_event: bool,
    started_runs: HashSet<String>,
    last_run: Option<String>,
    wake: Option<WakeReason>,
    counted_silent: bool,
}

pub struct WaiterCell {
    registered: Instant,
    pub state: Mutex<WaiterState>,
    pub notify: Notify,
}

impl WaiterCell {
    fn wake(&self, reason: WakeReason) {
        let mut state = self.state.lock().expect("run waiter poisoned");
        state.wake.get_or_insert(reason);
        drop(state);
        self.notify.notify_one();
    }

    fn observe(&self, notice: &RunEventNotice, lineage_changed: bool) {
        let mut state = self.state.lock().expect("run waiter poisoned");
        state.seen_event = true;
        let mine = state
            .run_id
            .as_deref()
            .is_none_or(|run| run == notice.run_id);
        let first_of_run = state.started_runs.insert(notice.run_id.clone());
        state.last_run = Some(notice.run_id.clone());
        // Any run of the session ending or pausing asks for a read: a resumed pause
        // may continue under a new run id, and a late event of an earlier run of a
        // reused session costs one read that finds nothing settled.
        let wake = match notice.kind {
            RunEventKind::Started => None,
            RunEventKind::Ended => Some(WakeReason::Ended),
            RunEventKind::Paused => Some(WakeReason::Paused),
            // This waiter registered before its send, so it saw the run start unless
            // an event was lost on the way.
            RunEventKind::SteerConsumed | RunEventKind::Progress => {
                (mine && first_of_run).then_some(WakeReason::Gap)
            }
        };
        if let Some(reason) = wake.or(lineage_changed.then_some(WakeReason::Gap)) {
            state.wake.get_or_insert(reason);
        }
        drop(state);
        self.notify.notify_one();
    }

    /// A `run.skipped` marker for this session: events of any of its runs were never
    /// published, so read once now. The marker also proves the publisher serves the
    /// session.
    fn skipped(&self) {
        let mut state = self.state.lock().expect("run waiter poisoned");
        state.seen_event = true;
        state.wake.get_or_insert(WakeReason::Gap);
        drop(state);
        self.notify.notify_one();
    }
}

struct WorkerEntry {
    session_id: String,
    provider_id: String,
    noted: Instant,
    seen_event: bool,
    run_id: Option<String>,
    /// The run core's own state names for this session, as of the sweep's last visit. A
    /// `run.started` for any other run is one core did not start in a way it knows.
    known_run: Option<String>,
    status_due: bool,
    last_status_read: Option<Instant>,
}
prefrontal_core::held_bytes!(WorkerEntry {
    session_id,
    provider_id,
    run_id,
    known_run
});

#[derive(Default)]
struct SessionLog {
    epoch: Option<String>,
    seen: VecDeque<String>,
    last_event: Option<Instant>,
    /// Only intact run observations establish flow; gap markers clear this clock.
    last_flow_event: Option<Instant>,
    /// Events applied for this session (duplicates excluded), so a reader can tell
    /// whether anything happened in the session since it last looked.
    applied: u64,
    /// Lifecycle changes invalidate transcript copies; progress beats have no body.
    changes: u64,
}
prefrontal_core::held_bytes!(SessionLog { epoch, seen });

tokio::task_local! {
    static READ_CALLER: &'static str;
}

/// Attribute actual wire reads, including every transcript page, without changing
/// the runner's public API. The caller label follows each future, so concurrent
/// tasks' reads remain separately attributed.
///
/// The labelled future is built here and returned on the heap, so an async caller
/// keeps only a pointer in its own state and poll frame. Wrapping a large read inline
/// would otherwise add another copy of it to every caller's stack in unoptimized
/// builds (see `heap_future`).
#[inline(never)]
pub fn read_as<F: std::future::Future>(
    caller: &'static str,
    future: F,
) -> std::pin::Pin<Box<impl std::future::Future<Output = F::Output>>> {
    Box::pin(READ_CALLER.scope(caller, future))
}

pub fn read_caller() -> Option<&'static str> {
    READ_CALLER.try_with(|caller| *caller).ok()
}

#[derive(Default, Clone, PartialEq, Eq)]
pub struct Counters {
    /// Every decoded run event, duplicates included.
    received: u64,
    applied: u64,
    /// Applied events whose session no waiter and no worker was registered for
    /// when they arrived. A high count beside waiters that keep falling back to
    /// polling means the event's session_ref and core's key disagree.
    unmatched: u64,
    /// Fallback polls a waiter took while attached (the two-second silent poll
    /// and the live-publisher backstop together).
    attached_polls: u64,
    duplicates: u64,
    refused: u64,
    ignored: u64,
    gaps: u64,
    reconciles: u64,
    silent_fallback_calls: u64,
    /// Keys are source/caller/method; values count requests, not logical readers.
    read_calls: BTreeMap<String, u64>,
    /// Applied `run.skipped` markers (duplicates excluded). Each wakes its session's
    /// waiters and queues one status read for its worker, if either is registered.
    skipped_markers: u64,
}

pub struct HubState {
    source: Source,
    reason: Option<String>,
    lag: Option<u64>,
    ack_pending: Option<usize>,
    sessions: HashMap<String, SessionLog>,
    waiters: HashMap<String, Vec<Weak<WaiterCell>>>,
    workers: HashMap<String, WorkerEntry>,
    worker_queue: BTreeSet<String>,
    progress_queue: BTreeSet<(String, String)>,
    counters: Counters,
    silent_logged: bool,
    unmatched_logged: bool,
    pub waiter_mismatch_logged: bool,
    last_worker_prune: Option<Instant>,
    /// When the attached consumer last applied an event of any session.
    last_applied: Option<Instant>,
    /// Keys of the long-lived watches in flight (see [`RunEventHub::claim_watch`]).
    watches: HashSet<String>,
    last_session_prune: Option<Instant>,
}
prefrontal_core::held_bytes!(entries(sessions, workers) HubState { sessions, workers, worker_queue, progress_queue, watches });

/// The stored run readings that stop being current when the hub learns of a change.
pub trait RunViewsPort: Send + Sync {
    /// Drop the readings of `session`, or of every session, until its stream reports again.
    fn disconnect(&self, session: Option<&str>);
    /// Drop the readings taken before a change in `session`.
    fn invalidate(&self, session: &str);
}

/// Stands in for the run readings, which these tests never take.
#[cfg(test)]
#[derive(Default)]
pub struct NoRunViews;

#[cfg(test)]
impl RunViewsPort for NoRunViews {
    fn disconnect(&self, _session: Option<&str>) {}
    fn invalidate(&self, _session: &str) {}
}

#[cfg(test)]
pub type BrocaRunEvents = RunEventHub<NoRunViews>;

/// The process-wide registry that turns Broca run events into wakes.
pub struct RunEventHub<V: ?Sized = dyn RunViewsPort> {
    pub state: Mutex<HubState>,
    workers_woken: Notify,
    run_listener: OnceLock<Arc<dyn RunActivityListener>>,
    pub views: V,
}

impl<V: ?Sized> RunEventHub<V> {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("bus.run_events", &self.state);
    }
}

impl<V: RunViewsPort + ?Sized> std::fmt::Debug for RunEventHub<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrocaRunEvents")
            .field("source", &self.source())
            .finish_non_exhaustive()
    }
}

impl<V: Default> Default for RunEventHub<V> {
    fn default() -> Self {
        Self {
            state: Mutex::new(HubState {
                source: Source::Unconfigured,
                reason: None,
                lag: None,
                ack_pending: None,
                sessions: HashMap::new(),
                waiters: HashMap::new(),
                workers: HashMap::new(),
                worker_queue: BTreeSet::new(),
                progress_queue: BTreeSet::new(),
                counters: Counters::default(),
                silent_logged: false,
                unmatched_logged: false,
                waiter_mismatch_logged: false,
                last_worker_prune: None,
                last_applied: None,
                watches: HashSet::new(),
                last_session_prune: None,
            }),
            workers_woken: Notify::new(),
            run_listener: OnceLock::new(),
            views: Default::default(),
        }
    }
}

/// A waiter for one Broca session. Register it before `session.send` so no event
/// of the run it starts can be missed; dropping it unregisters.
pub struct RunWaiter {
    hub: Arc<RunEventHub>,
    session_ref: String,
    pub cell: Arc<WaiterCell>,
}

#[cfg(test)]
mod retention_tests {
    use super::*;

    #[test]
    fn pending_worker_wakes_coalesce_before_the_consumer_drains_them() {
        let hub = BrocaRunEvents::default();
        hub.note_worker("worker-ref", "worker", "provider");
        hub.note_worker_run("worker-ref", Some("run"));
        for batch in 0..8 {
            for event in 0..32 {
                assert!(hub.apply(&RunEventNotice {
                    kind: RunEventKind::Started,
                    run_id: "run".into(),
                    session_ref: "worker-ref".into(),
                    epoch: "epoch".into(),
                    seq: 32 * batch + event,
                    event_key: String::new(),
                }));
                hub.subscription_status_changed("worker-ref");
            }
            {
                let state = hub.lock();
                assert_eq!(
                    (state.worker_queue.len(), state.progress_queue.len()),
                    (1, 1)
                );
            }
            let (polls, progress) = hub.take_worker_wakes();
            assert_eq!(polls, [("worker".into(), "provider".into())]);
            assert_eq!(progress, [("worker".into(), "run".into())]);
            let state = hub.lock();
            assert!(state.worker_queue.is_empty() && state.progress_queue.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_session_logs_expire_even_below_the_old_high_water_mark() {
        let hub = BrocaRunEvents::default();
        for batch in 0..8 {
            for session in 0..16 {
                assert!(BrocaRunEvents::record(
                    &mut hub.lock(),
                    &format!("historic-{batch}-{session}"),
                    "epoch",
                    "event".into()
                )
                .is_some());
            }
            tokio::time::advance(SESSION_IDLE_FORGET).await;
            assert!(
                BrocaRunEvents::record(&mut hub.lock(), "live", "epoch", batch.to_string())
                    .is_some()
            );
            assert_eq!(hub.lock().sessions.len(), 1);
        }
    }
}

impl<V: RunViewsPort + ?Sized> RunEventHub<V> {
    pub fn lock(&self) -> std::sync::MutexGuard<'_, HubState> {
        self.state.lock().expect("broca run events poisoned")
    }

    pub fn source(&self) -> Source {
        self.lock().source
    }

    /// Name the one listener for runs starting and ending. Call it before the
    /// consumer starts: an event acknowledged earlier does not come again.
    pub fn report_runs_to(&self, listener: Arc<dyn RunActivityListener>) {
        let _ = self.run_listener.set(listener);
    }

    async fn report_run(&self, activity: RunActivity, published_at_ms: Option<i64>) {
        let Some(listener) = self.run_listener.get().map(Arc::clone) else {
            return;
        };
        let at_ms = published_at_ms.unwrap_or_else(super::time::now_ms);
        // The listener writes to the store, which can wait for another writer.
        if let Err(error) =
            tokio::task::spawn_blocking(move || listener.run_changed(&activity, at_ms)).await
        {
            tracing::warn!(%error, "bus.run_activity.listener_failed");
        }
    }

    fn live_waiters(state: &mut HubState, session_ref: Option<&str>) -> Vec<Arc<WaiterCell>> {
        let mut live = Vec::new();
        state.waiters.retain(|key, cells| {
            cells.retain(|cell| match cell.upgrade() {
                Some(cell) => {
                    if session_ref.is_none_or(|wanted| wanted == key) {
                        live.push(cell);
                    }
                    true
                }
                None => false,
            });
            !cells.is_empty()
        });
        live
    }

    fn set_source(&self, source: Source, reason: Option<String>) {
        let (changed, cells) = {
            let mut state = self.lock();
            let changed = state.source != source;
            state.source = source;
            state.reason = reason.clone();
            if source != Source::Attached {
                state.lag = None;
                state.ack_pending = None;
            }
            if changed && source == Source::Attached {
                // Whatever happened while detached arrives as backlog or not at all:
                // every waiter and worker reads once to reconcile.
                state.counters.reconciles += 1;
                let queue = state.workers.keys().cloned().collect::<Vec<_>>();
                for worker in state.workers.values_mut() {
                    worker.status_due = true;
                }
                state.worker_queue.extend(queue);
            }
            (changed, Self::live_waiters(&mut state, None))
        };
        if changed {
            self.views.disconnect(None);
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] broca run events source={}{}",
                match source {
                    Source::Attached => "bus events (m_prefrontal)",
                    Source::Detached => "fallback poll every 60s (consumer detached)",
                    Source::Unconfigured => "legacy poll every 2s (no consumer)",
                },
                reason.map(|r| format!("; {r}")).unwrap_or_default()
            );
        }
        for cell in cells {
            if changed && source == Source::Attached {
                cell.wake(WakeReason::Reconcile);
            } else {
                // Recompute the poll cadence under the new source.
                cell.notify.notify_one();
            }
        }
        if changed && source == Source::Attached {
            self.workers_woken.notify_one();
        }
    }

    /// The consumer is bound to core's EVENT durable and is consuming.
    pub fn attached(&self) {
        self.set_source(Source::Attached, None);
    }

    /// The consumer runs but is not bound (no credential, bind refused, disconnected).
    pub fn detached(&self, reason: impl Into<String>) {
        self.set_source(Source::Detached, Some(reason.into()));
    }

    pub fn set_lag(&self, lag: u64, ack_pending: usize) {
        let mut state = self.lock();
        state.lag = Some(lag);
        state.ack_pending = Some(ack_pending);
    }

    /// Record one event in its session's log and in the counters. `None` for a
    /// duplicate (an `identity` already seen in the same lineage), which changes
    /// nothing more; otherwise whether the event's WAL lineage (`epoch`) differs
    /// from the one the session's earlier events carried.
    fn record(
        state: &mut HubState,
        session_ref: &str,
        epoch: &str,
        identity: String,
    ) -> Option<bool> {
        let now = Instant::now();
        state.counters.received += 1;
        if state
            .last_session_prune
            .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(60))
        {
            state.sessions.retain(|_, log| {
                log.last_event
                    .is_some_and(|at| now.duration_since(at) < SESSION_IDLE_FORGET)
            });
            state.last_session_prune = Some(now);
        }
        let log = state.sessions.entry(session_ref.to_owned()).or_default();
        let lineage_changed = log.epoch.as_ref().is_some_and(|known| known != epoch);
        if log.epoch.as_deref() != Some(epoch) {
            log.epoch = Some(epoch.to_owned());
            log.seen.clear();
        }
        if log.seen.contains(&identity) {
            state.counters.duplicates += 1;
            return None;
        }
        log.seen.push_back(identity);
        if log.seen.len() > SEEN_PER_SESSION {
            log.seen.pop_front();
        }
        log.last_event = Some(now);
        log.applied += 1;
        state.counters.applied += 1;
        state.last_applied = Some(Instant::now());
        if lineage_changed {
            state.counters.gaps += 1;
        }
        Some(lineage_changed)
    }

    /// Count an applied event that reached no waiter and no worker. Returns the
    /// session_ref to log the first time this happens in the process.
    fn note_unmatched(state: &mut HubState, no_waiter: bool, session_ref: &str) -> Option<String> {
        if !no_waiter || state.workers.contains_key(session_ref) {
            return None;
        }
        state.counters.unmatched += 1;
        (!std::mem::replace(&mut state.unmatched_logged, true)).then(|| session_ref.to_owned())
    }

    /// Sample live waiter keys only when an event missed all of them. An event
    /// for an unrelated session before any call starts must not consume the log.
    pub fn note_waiter_mismatch(state: &mut HubState, no_waiter: bool) -> Option<Vec<String>> {
        if !no_waiter || state.waiters.is_empty() || state.waiter_mismatch_logged {
            return None;
        }
        state.waiter_mismatch_logged = true;
        let mut keys = state.waiters.keys().cloned().collect::<Vec<_>>();
        keys.sort();
        keys.truncate(3);
        Some(keys)
    }

    fn log_waiter_mismatch(session_ref: &str, waiter_keys: Option<Vec<String>>) {
        if let Some(waiter_keys) = waiter_keys {
            eprintln!("[{PREFRONTAL_MODULE_ID}] broca run events: event session keys [{session_ref}] matched no registered waiter; waiter session keys {waiter_keys:?} (at most 3 of each; logged once per process)");
        }
    }

    /// Record one verified event and wake whoever waits on its session. Returns
    /// `false` for a duplicate, which changes nothing.
    pub fn apply(&self, notice: &RunEventNotice) -> bool {
        let now = Instant::now();
        let (cells, lineage_changed, wake_workers, unmatched_sample, waiter_keys) = {
            let mut state = self.lock();
            // Progress events of one run can share a WAL position; their id differs.
            let identity = if notice.kind == RunEventKind::Progress {
                notice.event_key.clone()
            } else {
                format!(
                    "{}\u{0}{}\u{0}{}",
                    notice.run_id,
                    notice.seq,
                    notice.kind.name()
                )
            };
            let Some(lineage_changed) =
                Self::record(&mut state, &notice.session_ref, &notice.epoch, identity)
            else {
                return false;
            };
            let mut wake_workers = false;
            let progress = notice.kind == RunEventKind::Progress;
            let mut gap = lineage_changed;
            if let Some(worker) = state.workers.get_mut(&notice.session_ref) {
                worker.seen_event = true;
                let missed_start = worker.run_id.as_deref() != Some(&notice.run_id)
                    && notice.kind != RunEventKind::Started;
                // A run started that core's state does not name: a send or interrupt
                // Broca answered `pending` that has since become a run, or a run someone
                // else started on the session. Only a status read teaches core the run
                // (it follows queued sends), and a quiet worker would otherwise wait for
                // that run to pause or end, or for the silence bound. One read is queued;
                // the worker queue holds a session once until the sweep takes it.
                let unknown_start = notice.kind == RunEventKind::Started
                    && worker.known_run.as_deref() != Some(&notice.run_id);
                gap |= missed_start;
                worker.run_id = Some(notice.run_id.clone());
                let status = lineage_changed
                    || missed_start
                    || unknown_start
                    || matches!(
                        notice.kind,
                        RunEventKind::Ended | RunEventKind::Paused | RunEventKind::SteerConsumed
                    );
                let session_id = worker.session_id.clone();
                if status {
                    worker.status_due = true;
                    state.worker_queue.insert(notice.session_ref.clone());
                    wake_workers = true;
                } else if progress || notice.kind == RunEventKind::Started {
                    state
                        .progress_queue
                        .insert((session_id, notice.run_id.clone()));
                    wake_workers = true;
                }
            }
            let log = state
                .sessions
                .get_mut(&notice.session_ref)
                .expect("event recorded");
            log.last_flow_event = (!gap).then_some(now);
            if !progress || gap {
                log.changes += 1;
            }
            let cells = Self::live_waiters(&mut state, Some(&notice.session_ref));
            let unmatched_sample =
                Self::note_unmatched(&mut state, cells.is_empty(), &notice.session_ref);
            let waiter_keys = Self::note_waiter_mismatch(&mut state, cells.is_empty());
            (
                cells,
                lineage_changed,
                wake_workers,
                unmatched_sample,
                waiter_keys,
            )
        };
        if notice.kind != RunEventKind::Progress || lineage_changed {
            self.views.invalidate(&notice.session_ref);
        }
        Self::log_waiter_mismatch(&notice.session_ref, waiter_keys);
        if let Some(session_ref) = unmatched_sample {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] broca run events: a {} event for session_ref {session_ref} (run {}) matched no waiting call and no worker (logged once; the health counter `unmatched` keeps counting)",
                notice.kind.name(),
                notice.run_id
            );
        }
        for cell in cells {
            cell.observe(notice, lineage_changed);
        }
        if wake_workers {
            self.workers_woken.notify_one();
        }
        true
    }

    /// Record one verified `run.skipped` marker: every waiter on its session reads
    /// the run state now, and the session's worker gets one status read. Returns
    /// `false` for a redelivered marker (a message id already among the session's
    /// recent identities), which changes nothing.
    pub fn apply_skipped(&self, notice: &SkippedNotice) -> bool {
        let (cells, wake_workers, unmatched_sample, waiter_keys) = {
            let mut state = self.lock();
            // The id names the marker's whole skipped range, so it is the identity.
            if Self::record(
                &mut state,
                &notice.session_ref,
                &notice.epoch,
                notice.event_key.clone(),
            )
            .is_none()
            {
                return false;
            }
            state.counters.skipped_markers += 1;
            let log = state
                .sessions
                .get_mut(&notice.session_ref)
                .expect("marker recorded");
            log.changes += 1;
            log.last_flow_event = None;
            let mut wake_workers = false;
            if let Some(worker) = state.workers.get_mut(&notice.session_ref) {
                worker.seen_event = false;
                worker.status_due = true;
                state.worker_queue.insert(notice.session_ref.clone());
                wake_workers = true;
            }
            let cells = Self::live_waiters(&mut state, Some(&notice.session_ref));
            let unmatched_sample =
                Self::note_unmatched(&mut state, cells.is_empty(), &notice.session_ref);
            let waiter_keys = Self::note_waiter_mismatch(&mut state, cells.is_empty());
            (cells, wake_workers, unmatched_sample, waiter_keys)
        };
        self.views.disconnect(Some(&notice.session_ref));
        Self::log_waiter_mismatch(&notice.session_ref, waiter_keys);
        if let Some(session_ref) = unmatched_sample {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] broca run events: a {SKIPPED_KIND} marker for session_ref {session_ref} matched no waiting call and no worker (logged once; the health counter `unmatched` keeps counting)"
            );
        }
        for cell in cells {
            cell.skipped();
        }
        if wake_workers {
            self.workers_woken.notify_one();
        }
        true
    }

    pub fn count_refused(&self, error: &str) {
        let mut state = self.lock();
        state.counters.refused += 1;
        state.reason = Some(format!("refused run event: {error}"));
    }

    pub fn count_ignored(&self) {
        self.lock().counters.ignored += 1;
    }

    /// The status sweep notes every Broca worker session it visits.
    pub fn note_worker(&self, session_ref: &str, session_id: &str, provider_id: &str) {
        let now = Instant::now();
        let mut state = self.lock();
        if state
            .last_worker_prune
            .is_none_or(|at| now.duration_since(at) > Duration::from_secs(60))
        {
            state
                .workers
                .retain(|_, worker| now.duration_since(worker.noted) < WORKER_IDLE_FORGET);
            state.last_worker_prune = Some(now);
        }
        let worker = state
            .workers
            .entry(session_ref.to_owned())
            .or_insert_with(|| WorkerEntry {
                session_id: session_id.to_owned(),
                provider_id: provider_id.to_owned(),
                noted: now,
                seen_event: false,
                run_id: None,
                known_run: None,
                status_due: true,
                last_status_read: None,
            });
        worker.session_id = session_id.to_owned();
        worker.provider_id = provider_id.to_owned();
        worker.noted = now;
    }

    /// Record the run core's state names for a noted worker session (`None` while it knows
    /// no run, such as when its only send was answered `pending`). The status sweep calls
    /// this right after [`Self::note_worker`] on every visit.
    pub fn note_worker_run(&self, session_ref: &str, known_run: Option<&str>) {
        if let Some(worker) = self.lock().workers.get_mut(session_ref) {
            worker.known_run = known_run.map(str::to_owned);
        }
    }

    /// A durable subscribe status is not a bus lifecycle notice. Queue a full status
    /// read without inventing a pause event or changing the transcript watermark.
    pub fn subscription_status_changed(&self, session_ref: &str) {
        let mut state = self.lock();
        if let Some(worker) = state.workers.get_mut(session_ref) {
            worker.status_due = true;
            state.worker_queue.insert(session_ref.to_owned());
            drop(state);
            self.workers_woken.notify_one();
        }
    }

    /// Whether the sweep should read this worker's `run.status` now. `quiet` is
    /// false when the worker holds work only a status read can release (an auth
    /// pause's held sends or its due re-send, an owner pause); such a worker keeps
    /// the sweep cadence.
    pub fn worker_status_due(&self, session_ref: &str, quiet: bool) -> bool {
        let now = Instant::now();
        let mut state = self.lock();
        let source = state.source;
        let last_event = state
            .sessions
            .get(session_ref)
            .and_then(|log| log.last_event);
        let Some(worker) = state.workers.get_mut(session_ref) else {
            return true;
        };
        let wake = std::mem::take(&mut worker.status_due);
        let due = match source {
            Source::Unconfigured => true,
            Source::Detached => {
                !quiet
                    || wake
                    || worker
                        .last_status_read
                        .is_none_or(|at| now.duration_since(at) >= DETACHED_POLL)
            }
            Source::Attached => {
                let since = last_event
                    .into_iter()
                    .chain(worker.last_status_read)
                    .max()
                    .unwrap_or(worker.noted);
                !quiet || wake || now.duration_since(since) >= WORKER_EVENT_SILENCE
            }
        };
        if due {
            worker.last_status_read = Some(now);
        }
        due
    }

    /// Whether the consumer is attached and has applied an event of any session
    /// within [`PUBLISHER_LIVE_WINDOW`].
    pub fn publisher_live(&self) -> bool {
        let state = self.lock();
        state.source == Source::Attached
            && state
                .last_applied
                .is_some_and(|at| at.elapsed() < PUBLISHER_LIVE_WINDOW)
    }

    /// Events applied so far for one session, or `None` when none has arrived since
    /// this process started (or since the session was forgotten).
    pub fn session_event_count(&self, session_ref: &str) -> Option<u64> {
        self.lock().sessions.get(session_ref).map(|log| log.applied)
    }

    /// Whether run events demonstrably serve this worker session right now: the
    /// consumer is attached, a recent intact run event of this session has arrived, and no event asked
    /// for a status read that has not happened yet. A periodic reader that only needs
    /// to notice what an event would report can then rely on the events.
    pub fn worker_event_served(&self, session_ref: &str) -> bool {
        let state = self.lock();
        state.source == Source::Attached
            && state
                .workers
                .get(session_ref)
                .is_some_and(|worker| worker.seen_event && !worker.status_due)
            && state
                .sessions
                .get(session_ref)
                .and_then(|log| log.last_flow_event)
                .is_some_and(|at| at.elapsed() < WORKER_EVENT_SILENCE)
    }

    /// A queued lifecycle or reconciliation read must not be hidden by a cache.
    pub fn worker_status_pending(&self, session_ref: &str) -> bool {
        self.lock()
            .workers
            .get(session_ref)
            .is_none_or(|worker| worker.status_due)
    }

    /// Lifecycle watermark for readers of transcript content. A progress heartbeat
    /// proves the publisher is alive, not that a tool result or model record changed.
    pub fn session_change_count(&self, session_ref: &str) -> u64 {
        self.lock()
            .sessions
            .get(session_ref)
            .map_or(0, |log| log.changes)
    }

    pub fn note_read(&self, caller: &str, method: &str) {
        let mut state = self.lock();
        let key = format!("{}/{caller}/{method}", state.source.label());
        *state.counters.read_calls.entry(key).or_default() += 1;
    }

    /// The counters as one log line, or `None` when nothing changed since `last`.
    pub fn counter_line(&self, last: &mut Option<Counters>) -> Option<String> {
        let mut state = self.lock();
        let c = state.counters.clone();
        if last.as_ref() == Some(&c) {
            return None;
        }
        *last = Some(c.clone());
        let waiters = Self::live_waiters(&mut state, None).len();
        Some(format!(
            "[{PREFRONTAL_MODULE_ID}] broca run events: received={} applied={} duplicates={} unmatched={} refused={} ignored={} gaps={} reconciles={} skipped_markers={} silent_fallback_calls={} attached_polls={} waiters={waiters} workers={} source={} read_calls={}",
            c.received, c.applied, c.duplicates, c.unmatched, c.refused, c.ignored, c.gaps,
            c.reconciles, c.skipped_markers, c.silent_fallback_calls, c.attached_polls, state.workers.len(),
            state.source.label(), serde_json::to_string(&c.read_calls).expect("read counters serialize")
        ))
    }

    /// Wait until an event asks for a worker status read or progress note.
    pub async fn workers_woken(&self) {
        self.workers_woken.notified().await
    }

    /// Worker sessions to poll now (`(session_id, provider_id)`), and progress
    /// notes (`(session_id, run_id)`).
    pub fn take_worker_wakes(&self) -> (Vec<(String, String)>, Vec<(String, String)>) {
        let mut state = self.lock();
        let queue = std::mem::take(&mut state.worker_queue);
        let polls = queue
            .iter()
            .filter_map(|key| state.workers.get(key))
            .map(|worker| (worker.session_id.clone(), worker.provider_id.clone()))
            .collect();
        let progress = std::mem::take(&mut state.progress_queue)
            .into_iter()
            .collect();
        (polls, progress)
    }

    pub fn health(&self) -> Value {
        let mut state = self.lock();
        let waiters = Self::live_waiters(&mut state, None).len();
        let c = &state.counters;
        json!({
            "source": state.source.label(),
            "attached": state.source == Source::Attached,
            "lag": state.lag,
            "ack_pending": state.ack_pending,
            "reason": state.reason,
            "received": c.received,
            "applied": c.applied,
            "unmatched": c.unmatched,
            "attached_polls": c.attached_polls,
            "publisher_live": state.source == Source::Attached
                && state.last_applied.is_some_and(|at| at.elapsed() < PUBLISHER_LIVE_WINDOW),
            "duplicates": c.duplicates,
            "refused": c.refused,
            "ignored": c.ignored,
            "gaps": c.gaps,
            "reconciles": c.reconciles,
            "skipped_markers": c.skipped_markers,
            "silent_fallback_calls": c.silent_fallback_calls,
            "waiters": waiters,
            "workers": state.workers.len(),
            "read_calls": c.read_calls,
        })
    }
}

impl<V: RunViewsPort + 'static> RunEventHub<V> {
    pub fn register(self: &Arc<Self>, session_ref: String) -> RunWaiter {
        let cell = Arc::new(WaiterCell {
            registered: Instant::now(),
            state: Mutex::new(WaiterState::default()),
            notify: Notify::new(),
        });
        self.lock()
            .waiters
            .entry(session_ref.clone())
            .or_default()
            .push(Arc::downgrade(&cell));
        RunWaiter {
            hub: self.clone(),
            session_ref,
            cell,
        }
    }

    /// Claim the single watch for `key` (a consult attempt waiting on its run, say).
    /// `None` while another holder of the same key is alive; dropping the claim
    /// releases it.
    pub fn claim_watch(self: &Arc<Self>, key: &str) -> Option<WatchClaim> {
        self.lock()
            .watches
            .insert(key.to_owned())
            .then(|| WatchClaim {
                hub: self.clone(),
                key: key.to_owned(),
            })
    }
}

impl RunWaiter {
    pub fn observed_run(&self) -> Option<String> {
        self.cell
            .state
            .lock()
            .expect("run waiter poisoned")
            .last_run
            .clone()
    }
    /// Name the run this waiter is for, once `session.send` returned it, so only
    /// that run's events can reveal a gap. `None` (a queued submission) treats every
    /// run of the session as its own.
    pub fn set_run(&self, run_id: Option<&str>) {
        let mut state = self.cell.state.lock().expect("run waiter poisoned");
        state.run_id = run_id.map(str::to_owned);
    }

    /// Follow a run that started before this waiter registered, as a caller that
    /// polled and found the run active does: its start is taken as seen, so the waiter
    /// wakes when the run ends or pauses (or on a gap or reconcile) and its later
    /// events ask for no read. Such a caller keeps its own backstop poll.
    pub fn follow_started_run(&self, run_id: &str) {
        let mut state = self.cell.state.lock().expect("run waiter poisoned");
        state.run_id = Some(run_id.to_owned());
        state.started_runs.insert(run_id.to_owned());
        state.seen_event = true;
    }

    /// Whether an event of `run_id` reached this waiter, which proves Broca started it.
    pub fn saw_run(&self, run_id: &str) -> bool {
        self.cell
            .state
            .lock()
            .expect("run waiter poisoned")
            .started_runs
            .contains(run_id)
    }

    /// Whether the caller should read right after `session.send` instead of waiting:
    /// true unless events are expected to report the run.
    pub fn check_immediately(&self) -> bool {
        self.hub
            .state
            .try_lock()
            .map_or(true, |state| state.source != Source::Attached)
    }

    /// Wait for the next reason to read the run's state.
    pub async fn wait(&self, deadline: Instant) -> WakeReason {
        self.wait_until(Some(deadline), WakeReason::Poll).await
    }

    /// Wait for an event or the next status poll without a total run budget.
    pub async fn wait_for_event(&self) -> WakeReason {
        self.wait_until(None, WakeReason::Poll).await
    }

    /// Wait without a run budget, distinguishing an attached timer tick from a
    /// detached fallback read. Callers with their own status deadline can use the
    /// attached tick only to check whether the watch is still needed.
    pub async fn wait_distinguishing_attached_poll(&self) -> WakeReason {
        self.wait_until(None, WakeReason::AttachedPoll).await
    }

    async fn wait_until(&self, deadline: Option<Instant>, attached_poll: WakeReason) -> WakeReason {
        let poll_reason = |source| match source {
            Source::Attached => attached_poll,
            _ => WakeReason::Poll,
        };
        let status_probe = Instant::now() + EVENT_STATUS_BACKSTOP;
        let mut poll_at: Option<(Instant, Source)> = None;
        let mut contended_at = None;
        loop {
            // Notifications are hints, not a reason to postpone a deadline or backstop.
            // Check time before touching locks and before consuming a ready notification.
            if deadline.is_some_and(|at| Instant::now() >= at) {
                return WakeReason::Deadline;
            }
            if let Some((_, scheduled_source)) = poll_at.filter(|(at, _)| Instant::now() >= *at) {
                if let Ok(mut state) = self.hub.state.try_lock() {
                    state.counters.attached_polls += u64::from(state.source == Source::Attached);
                    return poll_reason(state.source);
                }
                return poll_reason(scheduled_source);
            }
            let notified = self.cell.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // A synchronous mutex wait cannot be interrupted by Tokio's outer timeout.
            // Never park a runtime thread behind either event mutex.
            let snapshot = {
                let hub = self.hub.state.try_lock();
                let cell = self.cell.state.try_lock();
                match (hub, cell) {
                    (Ok(mut hub), Ok(mut state)) => {
                        let source = hub.source;
                        let publisher_live = source == Source::Attached
                            && hub
                                .last_applied
                                .is_some_and(|at| at.elapsed() < PUBLISHER_LIVE_WINDOW);
                        if let Some(reason) = state.wake.take() {
                            return reason;
                        }
                        let (delay, silent) = match source {
                            Source::Unconfigured => (LEGACY_POLL, false),
                            Source::Detached => (DETACHED_POLL, false),
                            Source::Attached if state.seen_event => (
                                status_probe.saturating_duration_since(Instant::now()),
                                false,
                            ),
                            // Other sessions' events are arriving, so this one's are late rather
                            // than missing: wait for them, with only a slow backstop poll.
                            Source::Attached if publisher_live => {
                                let since = self.cell.registered.elapsed();
                                let delay = if since < LIVE_SILENT_POLL {
                                    LIVE_SILENT_POLL - since
                                } else {
                                    LIVE_SILENT_POLL
                                };
                                (delay, false)
                            }
                            Source::Attached => {
                                let since = self.cell.registered.elapsed();
                                if since < SILENT_GRACE {
                                    (SILENT_GRACE - since, false)
                                } else {
                                    let first = !state.counted_silent;
                                    state.counted_silent = true;
                                    (SILENT_POLL, first)
                                }
                            }
                        };
                        let log_silent = silent && !hub.silent_logged;
                        if silent {
                            hub.counters.silent_fallback_calls += 1;
                            hub.silent_logged = true;
                        }
                        Some((source, delay, log_silent))
                    }
                    (Err(std::sync::TryLockError::Poisoned(_)), _) => {
                        panic!("broca run events poisoned")
                    }
                    (_, Err(std::sync::TryLockError::Poisoned(_))) => panic!("run waiter poisoned"),
                    _ => None,
                }
            };
            let Some((source, delay, log_silent)) = snapshot else {
                let since = *contended_at.get_or_insert_with(Instant::now);
                if since.elapsed() >= Duration::from_secs(1) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] run_events_lock_timeout session_ref={} elapsed_ms={}",
                        self.session_ref,
                        since.elapsed().as_millis()
                    );
                    return WakeReason::LockTimeout;
                }
                let next = Instant::now() + Duration::from_millis(10);
                tokio::time::sleep_until(deadline.map_or(next, |at| at.min(next))).await;
                continue;
            };
            contended_at = None;
            if log_silent {
                eprintln!("[{PREFRONTAL_MODULE_ID}] broca run events: no event arrived within {}s of a send; that call polls every {}s until its session's first event (logged once)", SILENT_GRACE.as_secs(), SILENT_POLL.as_secs());
            }
            let next = Instant::now() + delay;
            let until = deadline.map_or(next, |at| at.min(next));
            let until = poll_at.map_or(until, |(at, _)| at.min(until));
            poll_at = Some((until, source));
            tokio::select! {
                _ = &mut notified => {
                    tokio::task::yield_now().await;
                    continue;
                },
                _ = tokio::time::sleep_until(until) => {
                    if deadline.is_some_and(|at| until >= at) {
                        return WakeReason::Deadline;
                    }
                    if source == Source::Attached {
                        if let Ok(mut state) = self.hub.state.try_lock() {
                            state.counters.attached_polls += 1;
                        }
                    }
                    return poll_reason(source);
                }
            }
        }
    }
}

/// The claim [`RunEventHub::claim_watch`] hands out; dropping it releases the key.
pub struct WatchClaim {
    hub: Arc<RunEventHub>,
    key: String,
}

impl Drop for WatchClaim {
    fn drop(&mut self) {
        self.hub.lock().watches.remove(&self.key);
    }
}

impl Drop for RunWaiter {
    fn drop(&mut self) {
        // The registry holds weak cells and prunes them on its next visit. Cleanup
        // must not re-enter a stuck mutex after wait returned LockTimeout.
        let Ok(mut state) = self.hub.state.try_lock() else {
            return;
        };
        if let Some(cells) = state.waiters.get_mut(&self.session_ref) {
            cells.retain(|cell| {
                cell.upgrade()
                    .is_some_and(|cell| !Arc::ptr_eq(&cell, &self.cell))
            });
            if cells.is_empty() {
                state.waiters.remove(&self.session_ref);
            }
        }
    }
}

#[derive(Debug)]
pub enum ConsumeError {
    Bus(String),
}

impl std::fmt::Display for ConsumeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bus(error) => write!(f, "run event consumer: {error}"),
        }
    }
}

/// Take one delivery. A verified run event is recorded, and its waiters woken,
/// before the ack; a malformed one is terminated, never acknowledged as processed.
/// Returns whether a delivery was available.
pub async fn consume_one<C: StreamCursor, V: RunViewsPort + ?Sized>(
    cursor: &mut C,
    hub: &RunEventHub<V>,
    account: &AccountNames,
) -> Result<bool, ConsumeError> {
    consume_routed(
        &mut super::event_cursor::MetadataCursor(cursor),
        hub,
        None,
        None,
        account,
    )
    .await
}

/// Take one delivery from core's EVENT durable, which carries Broca's run
/// events and Basal's five flow-instance lifecycle events. With `templates`,
/// a Basal lifecycle event is queued for the template task and settled at
/// once, so it never holds up the Broca event behind it. Provider reads have a
/// ten-second bound before the loop can take the next Broca delivery.
pub async fn consume_routed<C: super::event_readers::EventCursor, V: RunViewsPort + ?Sized>(
    cursor: &mut C,
    hub: &RunEventHub<V>,
    templates: Option<&crate::flow_templates::TemplateTracker>,
    readers: Option<&super::event_readers::Readers>,
    account: &AccountNames,
) -> Result<bool, ConsumeError> {
    let bus = |error: cortexkit_bus_trait::BusError| ConsumeError::Bus(error.to_string());
    let Some(delivery) = cursor.next().await.map_err(bus)? else {
        return Ok(false);
    };
    if let Some(readers) = readers {
        if let Some(result) =
            super::event_readers::consume(cursor, &delivery, account, readers).await
        {
            result.map_err(bus)?;
            return Ok(true);
        }
    }
    if let Some(templates) = templates {
        if let Some(event) =
            crate::flow_templates::lifecycle_event(&delivery.message.subject, account)
        {
            templates
                .consume_delivery(cursor, &delivery, event)
                .await
                .map_err(bus)?;
            return Ok(true);
        }
    }
    if let Some(decoded) = run_activity::decode_turn(&delivery.message, account) {
        match decoded {
            Ok(activity) => {
                hub.report_run(activity, cursor.published_at_ms()).await;
                cursor.ack().await.map_err(bus)?;
            }
            Err(error) => {
                tracing::warn!(%error, "bus.turn_event.refused");
                cursor
                    .term(Some("malformed_turn_event"))
                    .await
                    .map_err(bus)?;
            }
        }
        return Ok(true);
    }
    match decode_notice(&delivery.message, account) {
        Ok(Some(event)) => {
            match &event {
                BrocaEvent::Run(notice) => hub.apply(notice),
                BrocaEvent::Skipped(notice) => hub.apply_skipped(notice),
            };
            if let Some(activity) = run_activity::of_broca(&event) {
                hub.report_run(activity, cursor.published_at_ms()).await;
            }
            cursor.ack().await.map_err(bus)?;
        }
        Ok(None) => {
            hub.count_ignored();
            cursor.ack().await.map_err(bus)?;
        }
        Err(error) => {
            tracing::warn!(%error, "bus.broca_run_event.refused");
            hub.count_refused(&error);
            cursor
                .term(Some("malformed_run_event"))
                .await
                .map_err(bus)?;
        }
    }
    Ok(true)
}

/// Consume until the cursor fails. An empty pull (the in-memory backend returns
/// at once) waits briefly before asking again.
pub async fn run<C: super::event_readers::EventCursor, V: RunViewsPort + 'static>(
    mut cursor: C,
    hub: Arc<RunEventHub<V>>,
    templates: Arc<crate::flow_templates::TemplateTracker>,
    readers: super::event_readers::Readers,
    account: AccountNames,
) -> String {
    // The counters, once a minute while they change, so the log shows whether events
    // arrive and whether they reach the calls waiting for them.
    let logger = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            let mut last = None;
            let mut tick = tokio::time::interval(COUNTER_LOG_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            tick.tick().await;
            loop {
                tick.tick().await;
                if let Some(line) = hub.counter_line(&mut last) {
                    eprintln!("{line}");
                }
            }
        })
    };
    struct AbortLogger(tokio::task::JoinHandle<()>);
    impl Drop for AbortLogger {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _logger = AbortLogger(logger);
    loop {
        match consume_routed(
            &mut cursor,
            &hub,
            Some(&templates),
            Some(&readers),
            &account,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => tokio::time::sleep(Duration::from_millis(250)).await,
            Err(error) => return error.to_string(),
        }
    }
}
