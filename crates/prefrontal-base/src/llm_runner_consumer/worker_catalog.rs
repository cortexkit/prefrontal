//! Worker prompts and stopped turns held while the runner's model catalog is withdrawn.
//!
//! Two records in the task's progress hold work:
//!
//! - A prompt that was not delivered stays in the slot-prompt queue, in its
//!   [`RefusedSend`] entry, with a [`HeldSend`] beside it.
//! - A turn that started and then stopped has a [`CatalogTurn`] under
//!   [`WORKER_CATALOG_TURN_KEY`]. Only a new continuation prompt follows it, never the
//!   words that started it.
//!
//! The executor here records what the runner answered about a send and checks each send
//! before it goes out. `task_lifecycle::worker_catalog_drive` checks trust and starts the
//! released sends. Without a catalog policy a recorded hold sends nothing.

use std::collections::BTreeMap;
use std::sync::Mutex;

use super::catalog_policy::{
    CatalogBlock, CatalogHold, CatalogHoldKind, CatalogHoldState, CatalogPolicy, CatalogProof,
    CatalogSend, CatalogSurface,
};
use super::refused_send::{
    read_slot_prompt, refused_send_is_live, BeforeSend, RefusedSend, SlotPrompt,
};
use super::send_confirmation::SendStanding;
use super::*;
use crate::effect_dispatch::DispatchError;
use prefrontal_core::effects::{store::EffectStore, types::IntentOutcome};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::WorkerCatalogRecords;

/// Where the store keeps [`CatalogTurn`] in the task's progress.
pub const WORKER_CATALOG_TURN_KEY: &str = "workerCatalogTurn";
const CODE: &str = cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN;
const CONTINUE_PREFIX: &str = "catalog-continue-";
const INPUT_SUCCESSOR: &str = "-catalog-input-";
const CONTINUATION_SUCCESSOR: &str = "-catalog-continuation-";

/// How long to wait before asking again about a send or a run whose outcome is open.
pub const CATALOG_REREAD_MS: i64 = 15_000;
/// How long a send waits that only an outside change can free: a policy, a text, an order.
const PARKED_MS: i64 = 60_000;
const CAS_ATTEMPTS: usize = 8;
/// Settled stops and refused runs kept to recognize a late observation of one.
const REMEMBERED_RUNS: usize = 32;

/// When each worker with a catalog record needs its next look, on the policy's clock.
pub type CatalogWaits = Arc<Mutex<BTreeMap<String, i64>>>;

/// What the executor needs to hold catalog sends.
#[derive(Clone)]
pub struct WorkerCatalog {
    pub policy: Arc<CatalogPolicy>,
    pub waits: CatalogWaits,
}

/// The hold of one send, kept with the request that goes out next.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HeldSend {
    pub hold: CatalogHold,
    /// The request of the first refused send. A successor never replaces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original: Option<RecordedSend>,
    /// The number of the latest successor ID. It only grows for one effect.
    #[serde(default)]
    pub ordinal: u32,
    /// An earlier call under the next request's send ID has no known outcome.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unresolved: bool,
    /// Runs the runner opened for sends it then refused. They executed nothing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused_runs: Vec<String>,
}

impl HeldSend {
    pub fn new(hold: CatalogHold) -> Self {
        Self {
            hold,
            original: None,
            ordinal: 0,
            unresolved: false,
            refused_runs: vec![],
        }
    }

    fn active_is(&self, send_id: &str) -> bool {
        self.hold
            .active_send()
            .is_some_and(|send| send.send_id == send_id)
    }
}

/// A turn that stopped before core could read its receipt or its full error.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnverifiedStop {
    pub run_id: String,
}

/// What core knows about this worker's stopped turns, for one session and task run.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct CatalogTurn {
    session: String,
    run_started_at: Option<i64>,
    /// The hold of the stopped turn's continuation. In the `episode` state it only
    /// remembers the backoff of the turn a released send started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<HeldSend>,
    /// The continuation's next request, once the runner refused one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<RefusedSend>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unverified: Option<UnverifiedStop>,
    /// Stopped runs that already had their one continuation, or lost their claim to it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settled: Vec<String>,
    /// Runs the runner opened for inbox messages it then refused. They executed nothing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused_runs: Vec<String>,
}

impl CatalogTurn {
    pub fn for_task(task: &ManagerTaskRecord) -> Self {
        read_turn(task).unwrap_or_else(|| Self {
            session: task.session_id.clone().unwrap_or_default(),
            run_started_at: task.started_at,
            ..Default::default()
        })
    }

    /// The stopped run whose continuation is still to be delivered.
    pub fn stopped_run(&self) -> Option<&str> {
        let held = self.held.as_ref()?;
        match held.hold.kind() {
            CatalogHoldKind::Continuation { stopped_run_id }
                if held.hold.state() != CatalogHoldState::Episode =>
            {
                Some(stopped_run_id)
            }
            _ => None,
        }
    }

    /// Whether other prompts to this worker wait for the stopped turn.
    pub fn blocks(&self) -> bool {
        self.unverified.is_some() || self.stopped_run().is_some()
    }

    pub fn settle(&mut self, run: &str) {
        if !self.settled.iter().any(|known| known == run) {
            remember_run(&mut self.settled, run);
        }
    }

    pub fn refuse_run(&mut self, run: &str) {
        if !self.refused_runs.iter().any(|known| known == run) {
            remember_run(&mut self.refused_runs, run);
        }
    }

    /// The withdrawal refused the continuation while no hold can be taken. The
    /// stopped run isn't settled, so the ordinary recovery takes it over.
    fn give_back(&mut self) {
        self.held = None;
        self.kept = None;
    }

    /// The stopped turn gets no further continuation.
    pub fn end_continuation(&mut self) {
        if let Some(run) = self.stopped_run().map(str::to_owned) {
            self.settle(&run);
        }
        self.give_back();
    }

    fn is_empty(&self) -> bool {
        self.held.is_none()
            && self.unverified.is_none()
            && self.settled.is_empty()
            && self.refused_runs.is_empty()
    }
}

fn remember_run(runs: &mut Vec<String>, run: &str) {
    runs.push(run.to_owned());
    let excess = runs.len().saturating_sub(REMEMBERED_RUNS);
    runs.drain(..excess);
}

pub fn read_turn(task: &ManagerTaskRecord) -> Option<CatalogTurn> {
    let raw = task.progress_json.as_deref()?;
    if !raw.contains(WORKER_CATALOG_TURN_KEY) {
        return None;
    }
    let mut progress: Value = serde_json::from_str(raw).ok()?;
    let mut turn: CatalogTurn = serde_json::from_value(progress[WORKER_CATALOG_TURN_KEY].take())
        .inspect_err(|error| {
            tracing::warn!(task_id = %task.background_task_id, %error,
                "a worker's catalog hold is unreadable");
        })
        .ok()?;
    // A launch has no start time until its brief is accepted.
    turn.run_started_at = turn.run_started_at.or(task.started_at);
    (task.session_id.as_deref() == Some(turn.session.as_str())
        && task.started_at == turn.run_started_at)
        .then_some(turn)
}

/// Whether a stopped turn's continuation comes before any other prompt to this worker.
pub fn turn_blocks(task: &ManagerTaskRecord) -> bool {
    refused_send_is_live(task) && read_turn(task).is_some_and(|turn| turn.blocks())
}

/// [`turn_blocks`] for a caller that holds only the task's ID.
pub fn stopped_turn_blocks(store: &AlfonsoCoreStore, task_id: &str) -> bool {
    store
        .get_task(task_id)
        .ok()
        .flatten()
        .is_some_and(|task| turn_blocks(&task))
}

/// When a blocking stopped turn is looked at next.
pub fn turn_due_at(task: &ManagerTaskRecord) -> Option<i64> {
    let turn = read_turn(task).filter(|turn| refused_send_is_live(task) && turn.blocks())?;
    Some(
        turn.held
            .as_ref()
            .and_then(|held| held.hold.next_check_at_ms())
            .unwrap_or_else(|| now_ms().saturating_add(CATALOG_REREAD_MS)),
    )
}

/// The prompts of this worker that a catalog hold keeps, in the order they were queued.
pub fn held_inputs(task: &ManagerTaskRecord) -> Vec<RefusedSend> {
    if !refused_send_is_live(task) {
        return vec![];
    }
    read_slot_prompt(task)
        .map(|queue| queue.refused_sends)
        .unwrap_or_default()
        .into_iter()
        .filter(|send| {
            send.catalog.is_some() && task.session_id.as_deref() == Some(send.session_id.as_str())
        })
        .collect()
}

pub fn input_is_held(task: &ManagerTaskRecord, effect_id: &str) -> bool {
    held_inputs(task)
        .iter()
        .any(|send| send.effect_id == effect_id)
}

/// Whether the launch brief waits for the catalog, under either of its effect IDs.
pub fn initial_prompt_is_held(task: &ManagerTaskRecord) -> bool {
    let initial = format!("initial-prompt-{}", task.background_task_id);
    held_inputs(task).iter().any(|send| {
        send.effect_id == initial || send.effect_id.strip_suffix("-replan") == Some(&initial)
    })
}

/// The prompt that continues the turn `run` stopped.
pub fn continuation_effect(task_id: &str, run: &str) -> String {
    format!("{CONTINUE_PREFIX}{task_id}-{run}")
}

pub fn is_continuation_effect(effect_id: &str) -> bool {
    effect_id.starts_with(CONTINUE_PREFIX)
}

/// The effect a successor send ID belongs to.
pub(super) fn effect_of(send_id: &str) -> Option<&str> {
    [INPUT_SUCCESSOR, CONTINUATION_SUCCESSOR]
        .into_iter()
        .find_map(|marker| {
            let (effect_id, ordinal) = send_id.rsplit_once(marker)?;
            ordinal.parse::<u32>().is_ok().then_some(effect_id)
        })
}

fn successor_ordinal(effect_id: &str, send_id: &str) -> Option<u32> {
    let rest = send_id.strip_prefix(effect_id)?;
    rest.strip_prefix(INPUT_SUCCESSOR)
        .or_else(|| rest.strip_prefix(CONTINUATION_SUCCESSOR))?
        .parse()
        .ok()
}

/// The request core sends next for `effect_id`, wherever it is kept.
pub(super) fn kept_send(task: &ManagerTaskRecord, effect_id: &str) -> Option<RefusedSend> {
    read_slot_prompt(task)
        .and_then(|queue| {
            queue
                .refused_sends
                .into_iter()
                .find(|send| send.effect_id == effect_id)
        })
        .or_else(|| {
            read_turn(task)?
                .kept
                .filter(|send| send.effect_id == effect_id)
        })
}

/// One effect's hold, with where it is kept.
struct Held {
    send: HeldSend,
    turn: bool,
    kept: Option<RefusedSend>,
}

impl Held {
    /// The send ID the next request goes out under, or went out under last. An answer
    /// about any other ID of this effect is about a send that is already settled.
    fn next_id<'a>(&'a self, effect_id: &'a str) -> &'a str {
        self.kept
            .as_ref()
            .map_or(effect_id, |kept| kept.recorded.send_id.as_str())
    }
}

fn find_held(task: &ManagerTaskRecord, effect_id: &str) -> Option<Held> {
    if let Some(turn) = read_turn(task) {
        if turn
            .stopped_run()
            .is_some_and(|run| continuation_effect(&task.background_task_id, run) == effect_id)
        {
            return Some(Held {
                kept: kept_send(task, effect_id),
                send: turn.held.expect("a stopped run has a hold"),
                turn: true,
            });
        }
    }
    let kept = read_slot_prompt(task)?
        .refused_sends
        .into_iter()
        .find(|send| send.effect_id == effect_id)?;
    Some(Held {
        send: kept.catalog.clone()?,
        turn: false,
        kept: Some(kept),
    })
}

/// Both records of one task, edited together and written in one compare-and-set.
pub struct CatalogRecords {
    pub turn: CatalogTurn,
    queue: Option<SlotPrompt>,
}

impl CatalogRecords {
    fn load(task: &ManagerTaskRecord) -> Self {
        Self {
            turn: CatalogTurn::for_task(task),
            queue: read_slot_prompt(task),
        }
    }

    pub fn held_mut(&mut self, task_id: &str, effect_id: &str) -> Option<&mut HeldSend> {
        if self
            .turn
            .stopped_run()
            .is_some_and(|run| continuation_effect(task_id, run) == effect_id)
        {
            return self.turn.held.as_mut();
        }
        self.input_mut(effect_id)?.catalog.as_mut()
    }

    pub fn input_mut(&mut self, effect_id: &str) -> Option<&mut RefusedSend> {
        self.queue
            .as_mut()?
            .refused_sends
            .iter_mut()
            .find(|send| send.effect_id == effect_id)
    }

    /// When the driver may next act on this effect's request.
    pub fn set_retry_at(&mut self, effect_id: &str, at: i64) {
        if let Some(kept) = self
            .turn
            .kept
            .as_mut()
            .filter(|kept| kept.effect_id == effect_id)
        {
            kept.retry_at = at;
        } else if let Some(input) = self.input_mut(effect_id) {
            input.retry_at = at;
        }
    }

    pub fn drop_input(&mut self, effect_id: &str) {
        if let Some(queue) = &mut self.queue {
            queue
                .refused_sends
                .retain(|send| send.effect_id != effect_id);
        }
    }

    /// End the hold of `effect_id` without another send. `code` is the refusal
    /// that ended it, if one did.
    fn end(&mut self, task_id: &str, effect_id: &str, code: Option<&str>) {
        if self
            .turn
            .stopped_run()
            .is_some_and(|run| continuation_effect(task_id, run) == effect_id)
        {
            if code == Some(CODE) {
                self.turn.give_back();
            } else {
                self.turn.end_continuation();
            }
        } else {
            self.drop_input(effect_id);
        }
    }

    /// The records as the store keeps them, for a task that now has `stored`.
    fn into_stored(
        self,
        stored: &WorkerCatalogRecords,
    ) -> Result<WorkerCatalogRecords, serde_json::Error> {
        let slot_prompt = match self.queue {
            // There is none, or this version cannot read it and leaves it alone.
            None => stored.slot_prompt.clone(),
            // A queue whose refused sends are gone was only their container.
            Some(queue) if queue.refused_sends.is_empty() && queue.text.is_empty() => None,
            Some(queue) => Some(serde_json::to_value(queue)?),
        };
        let stopped_turn = (!self.turn.is_empty())
            .then(|| serde_json::to_value(&self.turn))
            .transpose()?;
        Ok(WorkerCatalogRecords {
            slot_prompt,
            stopped_turn,
        })
    }
}

/// Change a live task's catalog records in one transaction. `edit` sees the stored
/// records each time it runs, and `None` leaves them alone.
pub fn edit_records<T>(
    store: &AlfonsoCoreStore,
    task_id: &str,
    now: i64,
    mut edit: impl FnMut(&ManagerTaskRecord, &mut CatalogRecords) -> Option<T>,
) -> Result<Option<T>, String> {
    for _ in 0..CAS_ATTEMPTS {
        let Some(task) = store.get_task(task_id).map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        let blocked = turn_blocks(&task);
        let mut records = CatalogRecords::load(&task);
        let Some(value) = edit(&task, &mut records) else {
            return Ok(None);
        };
        let unblocked = blocked && !records.turn.blocks();
        let stored = WorkerCatalogRecords::from_progress(task.progress_json.as_deref());
        let next = records.into_stored(&stored).map_err(|e| e.to_string())?;
        if next == stored {
            return Ok(Some(value));
        }
        if !store
            .update_worker_catalog_records(task_id, &stored, &next, now)
            .map_err(|e| e.to_string())?
        {
            continue;
        }
        if unblocked {
            // Messages for this worker waited for its continuation.
            store
                .background_pass_changed(prefrontal_core_store::background_pass::PassOwner::Inbox)
                .map_err(|e| e.to_string())?;
        }
        return Ok(Some(value));
    }
    Err(format!("could not record the catalog hold of {task_id}"))
}

fn deferred(retry_at: i64) -> DispatchOutcome {
    DispatchOutcome::Deferred { retry_at }
}

impl LlmRunnerEffectExecutor {
    pub fn with_worker_catalog(mut self, catalog: Option<WorkerCatalog>) -> Self {
        self.catalog = catalog;
        self
    }

    /// Whether a hold follows this effect's send, so no other follower may ask about it.
    pub(super) fn holds_catalog_send(&self, task_id: &str, effect_id: &str) -> bool {
        self.store
            .get_task(task_id)
            .ok()
            .flatten()
            .is_some_and(|task| find_held(&task, effect_id).is_some())
    }

    fn catalog_now(&self) -> i64 {
        self.catalog
            .as_ref()
            .map_or_else(now_ms, |catalog| catalog.policy.now_ms())
    }

    fn watch_catalog(&self, task_id: &str, at: i64) {
        if let Some(catalog) = &self.catalog {
            let mut waits = catalog.waits.lock().unwrap_or_else(|e| e.into_inner());
            let due = waits.entry(task_id.to_owned()).or_insert(at);
            *due = at.min(*due);
        }
    }

    /// Whether a run error is the withdrawal. It never shows that input was not delivered,
    /// so a send without a receipt stays open instead of ending as refused.
    pub(super) fn run_error_is_withdrawal(&self, error: &Value) -> bool {
        self.is_withdrawal(error["provider_code"].as_str())
    }

    /// Whether a typed runner code names the withdrawal. Always false without a policy.
    pub(super) fn is_withdrawal(&self, code: Option<&str>) -> bool {
        self.catalog
            .as_ref()
            .is_some_and(|catalog| catalog.policy.observes_run_code(code))
    }

    fn edit_catalog<T>(
        &self,
        task_id: &str,
        edit: impl FnMut(&ManagerTaskRecord, &mut CatalogRecords) -> Option<T>,
    ) -> Result<Option<T>, DispatchError> {
        edit_records(&self.store, task_id, now_ms(), edit).map_err(DispatchError::Store)
    }

    /// Decide whether a prompt may be prepared now. `Some` answers the dispatch without
    /// a send. A prompt whose earlier call has no known outcome is asked about first,
    /// with a read that never sends.
    pub(super) async fn check_catalog_hold(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
    ) -> Result<Option<DispatchOutcome>, DispatchError> {
        let now = self.catalog_now();
        let Some(held) = find_held(task, effect_id) else {
            if is_continuation_effect(effect_id) {
                // Its stopped turn was continued, replaced or cancelled.
                return Ok(Some(admission_refusal::obsolete_worker_message()));
            }
            // An undelivered steer of the stopped turn must not open the next turn.
            let waits =
                turn_blocks(task) && parse_run_state(task).pending_steers.contains_key(effect_id);
            return Ok(waits.then(|| deferred(now.saturating_add(PARKED_MS))));
        };
        let Some(catalog) = &self.catalog else {
            return Ok(Some(deferred(now_ms().saturating_add(PARKED_MS))));
        };
        if !refused_send_is_live(task) {
            return Ok(Some(DispatchOutcome::OutcomeUnknown));
        }
        let hold = &held.send.hold;
        if hold.state() != CatalogHoldState::Released {
            let at = hold
                .next_check_at_ms()
                .unwrap_or_else(|| now.saturating_add(PARKED_MS));
            return Ok(Some(deferred(at)));
        }
        if !catalog.policy.can_dispatch(hold, CatalogSurface::Worker) {
            return Ok(Some(deferred(now.saturating_add(PARKED_MS))));
        }
        let next_id = held.next_id(effect_id);
        let mut state = parse_run_state(task);
        if held.send.active_is(next_id) || held.send.unresolved {
            if let Some(recorded) = state.send_by_id(next_id).cloned() {
                let standing = self
                    .read_send_standing(task, session, effect_id, &recorded, &mut state)
                    .await?;
                match standing {
                    SendStanding::Settled(outcome) => return Ok(Some(outcome)),
                    // The call never arrived, and no earlier answer placed it.
                    SendStanding::NoRecord if !accepted(&held.send, &state, next_id) => {}
                    SendStanding::Pending(LlmRunnerSendResponse::Pending {
                        submission_id: Some(submission),
                        ..
                    }) => {
                        state
                            .send_submissions
                            .insert(next_id.to_owned(), submission);
                        self.update_run_state(&task.background_task_id, state)?;
                        return Ok(Some(deferred(now.saturating_add(CATALOG_REREAD_MS))));
                    }
                    _ => return Ok(Some(deferred(now.saturating_add(CATALOG_REREAD_MS)))),
                }
            }
        }
        if let Some(kept) = &held.kept {
            if kept.retry_at > now {
                return Ok(Some(deferred(kept.retry_at)));
            }
        }
        let waits_its_turn = if held.turn {
            started_after_stop(task, &state)
        } else {
            turn_blocks(task)
                || held_inputs(task)
                    .iter()
                    .take_while(|send| send.effect_id != effect_id)
                    .any(|send| {
                        send.catalog
                            .as_ref()
                            .is_some_and(|earlier| earlier.hold.active_send().is_none())
                    })
        };
        Ok(waits_its_turn.then(|| deferred(now.saturating_add(CATALOG_REREAD_MS))))
    }

    /// Give the released hold to this request before the call. False means the hold
    /// changed since it was checked, so nothing is sent.
    pub(super) fn bind_catalog_send(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        send_id: &str,
    ) -> Result<bool, DispatchError> {
        if find_held(task, effect_id).is_none() {
            return Ok(!is_continuation_effect(effect_id));
        }
        let bound = self.edit_catalog(&task.background_task_id, |task, records| {
            if !refused_send_is_live(task) || task.session_id.as_deref() != Some(session) {
                return None;
            }
            let held = records.held_mut(&task.background_task_id, effect_id)?;
            if held.active_is(send_id) {
                return Some(());
            }
            // The kept request got a new ID only after its earlier send was refused.
            if let Some(ended) = held.hold.active_send().cloned() {
                held.hold.abandon_unsent_claim(&ended);
            }
            held.hold
                .bind_release_send(CatalogSend {
                    session_id: session.to_owned(),
                    send_id: send_id.to_owned(),
                    submission_id: None,
                    run_id: None,
                })
                .then_some(())
        })?;
        Ok(bound.is_some())
    }

    /// The error of the send call itself. `Some` means the catalog holds the send now.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn hold_direct_refusal(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        earlier_call_open: bool,
        recorded: &RecordedSend,
        body: &subc_protocol::ErrorBody,
        state: &mut LlmRunnerRunState,
        before: Option<&BeforeSend>,
    ) -> Result<Option<DispatchOutcome>, DispatchError> {
        let Some(catalog) = &self.catalog else {
            return Ok(None);
        };
        let sent = CatalogSend {
            session_id: session.to_owned(),
            send_id: recorded.send_id.clone(),
            submission_id: None,
            run_id: None,
        };
        let Some(block) = catalog.policy.direct_session_send_error(&sent, body) else {
            // Another refusal has its own handling. A final one ends the hold there; a
            // retryable one keeps this release for the same request.
            return Ok(None);
        };
        let refusal = json!({"code":body.code,"message":body.message,"detail":body.detail});
        let next = self.record_refusal(
            task,
            session,
            effect_id,
            block,
            recorded,
            recorded.clone(),
            None,
            earlier_call_open,
            refusal,
        )?;
        let wire = recorded.send_id.as_str();
        state
            .queued_send_ids
            .retain(|id| id != effect_id && id != wire);
        if let Some(before) = before {
            before.clone().restore(state);
        }
        self.update_run_state(&task.background_task_id, state.clone())?;
        Ok(Some(next.map_or(DispatchOutcome::OutcomeUnknown, deferred)))
    }

    /// Store a proven refusal with the request that follows it. Returns the next trust
    /// check, or `None` when the task no longer takes this prompt.
    #[allow(clippy::too_many_arguments)]
    fn record_refusal(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        block: CatalogBlock,
        refused: &RecordedSend,
        next: RecordedSend,
        ordinal: Option<u32>,
        earlier_call_open: bool,
        refusal: Value,
    ) -> Result<Option<i64>, DispatchError> {
        let task_id = &task.background_task_id;
        let now = self.catalog_now();
        let new_id = format!("{effect_id}:{}:catalog", refused.send_id);
        let due = self.edit_catalog(task_id, |task, records| {
            if !refused_send_is_live(task) || task.session_id.as_deref() != Some(session) {
                return None;
            }
            let previous = records.input_mut(effect_id).cloned().or_else(|| {
                records
                    .turn
                    .kept
                    .clone()
                    .filter(|kept| kept.effect_id == effect_id)
            });
            let current = records
                .held_mut(&task.background_task_id, effect_id)
                .cloned();
            let in_turn = is_continuation_effect(effect_id);
            if in_turn && current.is_none() {
                return None;
            }
            let mut held = match current {
                Some(mut held) => {
                    let queued = matches!(block.proof(), CatalogProof::Queued { .. });
                    if held.hold.state() == CatalogHoldState::Waiting {
                        // The original of a refused repeat, or a second reading of one
                        // refusal. The check it already scheduled stands.
                        let known = held.hold.block().send().send_id == refused.send_id;
                        let spent =
                            matches!(held.hold.block().proof(), CatalogProof::Queued { .. });
                        if !known || spent || !queued {
                            return Some(held.hold.next_check_at_ms().unwrap_or(now));
                        }
                    } else {
                        let next_id = previous
                            .as_ref()
                            .map_or(effect_id, |kept| kept.recorded.send_id.as_str());
                        if held.hold.active_send().is_none() && refused.send_id == next_id {
                            held.hold.bind_release_send(block.send().clone());
                        }
                        if !held.hold.reblock(block.clone(), new_id.clone(), now) {
                            return Some(now.saturating_add(CATALOG_REREAD_MS));
                        }
                    }
                    held
                }
                None => HeldSend::new(CatalogHold::new(new_id.clone(), block.clone(), now)),
            };
            held.original.get_or_insert_with(|| refused.clone());
            held.unresolved = earlier_call_open;
            if let Some(ordinal) = ordinal {
                held.ordinal = ordinal;
            }
            if let Some(run) = &block.send().run_id {
                if !held.refused_runs.contains(run) {
                    remember_run(&mut held.refused_runs, run);
                }
            }
            let due = held.hold.next_check_at_ms().unwrap_or(now);
            let entry = RefusedSend {
                effect_id: effect_id.to_owned(),
                session_id: session.to_owned(),
                recorded: next.clone(),
                first_refused_at: previous.as_ref().map_or(now, |send| send.first_refused_at),
                retry_at: due,
                attempts: previous
                    .as_ref()
                    .map_or(0, |send| send.attempts.saturating_add(1)),
                refusal: refusal.clone(),
                release_retry_scheduled: false,
                catalog: (!in_turn).then(|| held.clone()),
            };
            if in_turn {
                records.drop_input(effect_id);
                records.turn.kept = Some(entry);
                records.turn.held = Some(held);
            } else if let Some(existing) = records.input_mut(effect_id) {
                *existing = entry;
            } else {
                records
                    .queue
                    .get_or_insert_with(|| SlotPrompt {
                        text: String::new(),
                        effect_id: effect_id.to_owned(),
                        queued_at: now,
                        run_started_at: task.started_at,
                        refused_sends: vec![],
                        refusal_notified: false,
                    })
                    .refused_sends
                    .push(entry);
            }
            Some(due)
        })?;
        if let Some(due) = due {
            self.watch_catalog(task_id, due);
        }
        Ok(due)
    }

    /// Apply the runner's answer about `recorded` to its hold. `Some` means the answer was
    /// a catalog refusal, or one that proves nothing yet; anything else is left to the
    /// ordinary handling after the hold took its part of it.
    pub(super) fn settle_catalog_reply(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        state: &mut LlmRunnerRunState,
        reply: &LlmRunnerSendReply,
    ) -> Result<Option<DispatchOutcome>, DispatchError> {
        let Some(catalog) = &self.catalog else {
            return Ok(None);
        };
        let task_id = &task.background_task_id;
        let sent = CatalogSend {
            session_id: session.to_owned(),
            send_id: recorded.send_id.clone(),
            submission_id: state.send_submissions.get(&recorded.send_id).cloned(),
            run_id: None,
        };
        let reread = || deferred(self.catalog_now().saturating_add(CATALOG_REREAD_MS));
        if matches!(&reply.response, LlmRunnerSendResponse::NotDelivered { reason }
            if reason == CODE && catalog.policy.takes_holds())
        {
            let Some(block) = catalog.policy.queued_refusal(&sent, &sent, reply) else {
                return Ok(Some(reread()));
            };
            return self
                .hold_queued_refusal(task, session, effect_id, recorded, block, state)
                .map(Some);
        }
        let current = self
            .store
            .get_task(task_id)
            .map_err(|error| DispatchError::Store(error.to_string()))?;
        let Some(held) = current.as_ref().and_then(|task| find_held(task, effect_id)) else {
            return Ok(None);
        };
        if sent.send_id != held.next_id(effect_id)
            || !catalog.policy.status_matches(&sent, &sent, reply)
        {
            return Ok(Some(reread()));
        }
        if held.send.hold.state() != CatalogHoldState::Released
            && !(held.send.unresolved && held.send.hold.block().send().send_id == sent.send_id)
        {
            return Ok(None);
        }
        enum End {
            Turn(String),
            Open,
            Over,
        }
        let end = match (&reply.response, reply.delivered) {
            (_, Some(LlmRunnerDeliveredAs::Turn)) => match &reply.correlation.delivered_ref {
                Some(run) if !run.is_empty() => End::Turn(run.clone()),
                _ => End::Over,
            },
            (_, Some(LlmRunnerDeliveredAs::Step)) => End::Over,
            (
                LlmRunnerSendResponse::Pending { .. }
                | LlmRunnerSendResponse::Active { .. }
                | LlmRunnerSendResponse::Paused { .. },
                None,
            ) => End::Open,
            (LlmRunnerSendResponse::Finished { reason, .. }, None) if reason == "error" => {
                return Ok(None)
            }
            _ => End::Over,
        };
        let now = self.catalog_now();
        self.edit_catalog(task_id, |task, records| {
            let task_id = &task.background_task_id;
            let held = records.held_mut(task_id, effect_id)?;
            if held.hold.state() == CatalogHoldState::Released && held.hold.active_send().is_none()
            {
                held.hold.bind_release_send(sent.clone());
            }
            match &end {
                End::Open => {
                    held.unresolved = false;
                    records.set_retry_at(effect_id, now.saturating_add(CATALOG_REREAD_MS));
                }
                End::Turn(run) => {
                    let landed = held.hold.record_delivered_turn(&sent, reply)
                        || held.hold.record_delayed_original_turn(&sent, reply);
                    let episode = landed.then(|| HeldSend::new(held.hold.clone()));
                    records.end(task_id, effect_id, None);
                    if let Some(episode) = episode {
                        // This turn is newer than any the record still followed.
                        if !records.turn.blocks() {
                            records.turn.held = Some(episode);
                        }
                    }
                    tracing::info!(task_id, run, "a held worker prompt started its turn");
                }
                End::Over => {
                    let refusal = match &reply.response {
                        LlmRunnerSendResponse::NotDelivered { reason } => Some(reason.as_str()),
                        _ => None,
                    };
                    records.end(task_id, effect_id, refusal);
                }
            }
            Some(())
        })?;
        self.watch_catalog(task_id, now);
        if matches!(end, End::Open) {
            return Ok(None);
        }
        if matches!(reply.response, LlmRunnerSendResponse::Unknown) {
            state.unknown_send_ids.insert(effect_id.to_owned());
            state.unknown_send_ids.insert(recorded.send_id.clone());
            self.update_run_state(task_id, state.clone())?;
        }
        if let (true, LlmRunnerSendResponse::NotDelivered { reason }) = (held.turn, &reply.response)
        {
            // Another final refusal ended the continuation. Rearming it, as an ordinary
            // prompt is, could fold its text into a later one.
            state.forget_queued_send(&recorded.send_id);
            state.forget_queued_send(effect_id);
            self.update_run_state(task_id, state.clone())?;
            return Ok(Some(DispatchOutcome::Terminal {
                error_code: Some(reason.clone()),
                error_json: None,
            }));
        }
        Ok(None)
    }

    /// Follow `before` again after the runner refused the run that came next. The stop of
    /// `before` may not have been read yet.
    pub(crate) async fn step_back_from_refused_run(
        &self,
        task_id: &str,
        session: &str,
        refused: &str,
        before: &str,
    ) -> Result<(), String> {
        let lock = self.run_state_lock(task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let mut state = parse_run_state(&task);
        if state.latest_run_id.as_deref() != Some(refused) {
            return Ok(());
        }
        state.latest_run_id = Some(before.to_owned());
        state.active_run_id.take_if(|run| run == refused);
        self.update_run_state(task_id, state)
            .map_err(|error| error.to_string())
    }

    /// The runner spent this send ID without delivering it. Keep the request that goes
    /// out next under a new ID, then forget the spent send in the run state.
    fn hold_queued_refusal(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        block: CatalogBlock,
        state: &mut LlmRunnerRunState,
    ) -> Result<DispatchOutcome, DispatchError> {
        let continuation = is_continuation_effect(effect_id);
        let ordinal = state
            .send_requests
            .keys()
            .filter_map(|id| successor_ordinal(effect_id, id))
            .chain(find_held(task, effect_id).map(|held| held.send.ordinal))
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let marker = if continuation {
            CONTINUATION_SUCCESSOR
        } else {
            INPUT_SUCCESSOR
        };
        let mut next = recorded.clone();
        if SendDelivery::of_request(&recorded.request) == SendDelivery::Steer {
            // The turn it was to join is over, so it opens the next one.
            let payload = self
                .store
                .get_intent(effect_id)
                .map_err(|error| DispatchError::Store(error.to_string()))?
                .and_then(|intent| serde_json::from_str(&intent.payload_json).ok())
                .unwrap_or_else(|| recorded.request.as_ref().clone());
            next.request = prepare_steer_next_turn_request(
                task,
                self.work_item_title_for_task(task).as_deref(),
                session,
                &recorded.send_id,
                payload,
                &recorded.request,
                state,
            )
            .map_err(|error| DispatchError::Executor(error.to_string()))?
            .into();
        }
        next.send_id = format!("{effect_id}{marker}{ordinal}");
        Arc::make_mut(&mut next.request)["send_id"] = json!(next.send_id);
        let run = block.send().run_id.clone();
        let reason = json!({"code": CODE, "message": CODE, "send_id": recorded.send_id});
        let due = self.record_refusal(
            task,
            session,
            effect_id,
            block,
            recorded,
            next,
            Some(ordinal),
            false,
            reason,
        )?;
        state.pause_first_send_for_vault_retry(&recorded.send_id, now_ms());
        for id in [recorded.send_id.as_str(), effect_id] {
            state.forget_queued_send(id);
            state.unknown_send_ids.remove(id);
        }
        state.pending_steers.remove(effect_id);
        state.pending_answer_ids.retain(|id| id != effect_id);
        if let Some(run) = &run {
            // A late event of this run must find the send that owned it.
            state.run_sends.insert(run.clone(), recorded.clone());
            if state.active_run_id.as_ref() == Some(run) {
                state.active_run_id = None;
            }
            if state.latest_run_id.as_ref() == Some(run) {
                // It never executed. Core goes on following the turn before it, whose own
                // stop may not have been read yet.
                let current = self
                    .store
                    .get_task(&task.background_task_id)
                    .map_err(|error| DispatchError::Store(error.to_string()))?;
                if let Some(before) = current
                    .as_ref()
                    .and_then(|task| run_before_refused(task, state, run))
                {
                    state.latest_run_id = Some(before);
                }
            }
        }
        self.update_run_state(&task.background_task_id, state.clone())?;
        let Some(due) = due else {
            return Ok(DispatchOutcome::OutcomeUnknown);
        };
        // A steer's intent can be waiting on the run it was to join.
        self.store
            .resolve_reconciled_intent(effect_id, &IntentOutcome::OutcomeUnknown, now_ms())
            .map_err(|error| DispatchError::Store(error.to_string()))?;
        self.store
            .reschedule_reconcile(effect_id, due)
            .map_err(|error| DispatchError::Store(error.to_string()))?;
        Ok(deferred(due))
    }

    /// Drop what is left of a hold after the runner refused its send for another, final
    /// reason. That refusal's own handling decides about the prompt.
    pub(super) fn end_catalog_hold(
        &self,
        task_id: &str,
        effect_id: &str,
        code: Option<&str>,
    ) -> Result<(), DispatchError> {
        self.edit_catalog(task_id, |task, records| {
            records.held_mut(&task.background_task_id, effect_id)?;
            records.end(&task.background_task_id, effect_id, code);
            Some(())
        })
        .map(|_| ())
    }

    /// Read one recorded send's status and settle what it proves. Never sends.
    pub(crate) async fn read_catalog_send(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
    ) -> Result<Option<LlmRunnerSendFollow>, String> {
        let lock = self.run_state_lock(task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let mut state = parse_run_state(&task);
        let Some(recorded) = state.send_by_id(send_id).cloned() else {
            return Ok(None);
        };
        let root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
        let scope = recorded
            .scope
            .clone()
            .or_else(|| state.session_send_scope.clone());
        // A failed read says nothing, like a runner that cannot be asked.
        let Ok(Some(follow)) = self
            .consumer
            .read_send_status_once(&root, session, scope.as_ref(), send_id)
            .await
        else {
            return Ok(None);
        };
        if let LlmRunnerSendFollow::Reply(reply) = &follow {
            let effect_id = state.effect_for_admission(send_id).to_owned();
            self.settle_catalog_reply(&task, session, &effect_id, &recorded, &mut state, reply)
                .map_err(|error| error.to_string())?;
        }
        Ok(Some(follow))
    }
}

/// Whether the runner is known to have taken this send, so it may not go out again.
fn accepted(held: &HeldSend, state: &LlmRunnerRunState, send_id: &str) -> bool {
    state.send_submissions.contains_key(send_id)
        || state.run_sends.values().any(|send| send.send_id == send_id)
        || held
            .hold
            .active_send()
            .is_some_and(|send| send.submission_id.is_some() || send.run_id.is_some())
}

/// The runs that started after the turn whose continuation waits, oldest first. Runs of
/// sends the runner refused are left out: they executed nothing.
pub fn runs_after_stop(task: &ManagerTaskRecord, state: &LlmRunnerRunState) -> Vec<String> {
    let Some(turn) = read_turn(task) else {
        return vec![];
    };
    let Some(stopped) = turn.stopped_run().map(str::to_owned) else {
        return vec![];
    };
    let inputs = held_inputs(task);
    let refused = |run: &String| {
        turn.refused_runs.contains(run)
            || turn.held.iter().any(|held| held.refused_runs.contains(run))
            || inputs
                .iter()
                .filter_map(|send| send.catalog.as_ref())
                .any(|held| held.refused_runs.contains(run))
    };
    let started = &state.control_started_runs;
    let after = started
        .iter()
        .position(|run| *run == stopped)
        .map_or(&[][..], |at| &started[at + 1..]);
    let mut runs: Vec<String> = Vec::new();
    for run in after
        .iter()
        .chain(state.latest_run_id.as_ref())
        .chain(state.active_run_id.as_ref())
    {
        if *run != stopped && !refused(run) && !runs.contains(run) {
            runs.push(run.clone());
        }
    }
    runs
}

/// The turn this worker was on before the runner opened and refused `refused`.
pub fn run_before_refused(
    task: &ManagerTaskRecord,
    state: &LlmRunnerRunState,
    refused: &str,
) -> Option<String> {
    if let Some(stopped) = read_turn(task).and_then(|turn| turn.stopped_run().map(str::to_owned)) {
        return Some(stopped);
    }
    let inputs = held_inputs(task);
    let inbox = read_turn(task)
        .map(|turn| turn.refused_runs)
        .unwrap_or_default();
    let executed = |run: &&String| {
        run.as_str() != refused
            && !inbox.contains(run)
            && !inputs
                .iter()
                .filter_map(|send| send.catalog.as_ref())
                .any(|held| held.refused_runs.contains(run))
    };
    state
        .control_started_runs
        .iter()
        .rev()
        .find(executed)
        .or_else(|| {
            // Without start events, only a single other recorded run is certain.
            let mut others = state.run_sends.keys().filter(executed);
            others.next().filter(|_| others.next().is_none())
        })
        .cloned()
}

fn started_after_stop(task: &ManagerTaskRecord, state: &LlmRunnerRunState) -> bool {
    !runs_after_stop(task, state).is_empty()
}
