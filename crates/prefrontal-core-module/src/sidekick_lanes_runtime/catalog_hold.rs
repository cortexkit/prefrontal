//! Turns of a detached request held while the runner's model catalog is withdrawn.
//!
//! The hold lives in the turn's journal entry, so it survives a restart. A held turn
//! ends its reader without an answer: the engine lets the other readers finish, then
//! suspends the request, and [`super::held_lanes`] starts it again once the catalog is
//! trusted. A request with a waiting caller never gets a hold.

use std::collections::{BTreeSet, HashSet};

use serde::{Deserialize, Serialize};

use super::*;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogBlock, CatalogHold, CatalogHoldKind, CatalogHoldState, CatalogPolicy, CatalogProof,
    CatalogSend, CatalogSurface,
};
use crate::llm_runner_consumer::{
    AdmissionSend, LlmRunnerConsumerError, LlmRunnerDeliveredAs, LlmRunnerSendFollow,
};

/// What the journal keeps for a turn the withdrawn catalog refused or stopped.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct CatalogTurn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<CatalogHold>,
    /// The number of the latest successor send ID. It only grows for one turn.
    #[serde(default)]
    pub ordinal: u32,
    /// The requests sent after the turn's first one, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub successors: Vec<Successor>,
    /// The run of the turn's first request. `Turn::run_id` follows the latest request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_run_id: Option<String>,
    /// The runner answered the latest send ID with something other than a withdrawal, so
    /// the next request needs an ID of its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub send_id_spent: bool,
    /// The runner cannot say whether the latest request was delivered. Nothing may send
    /// this turn's words again, on this route or another.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outcome_unknown: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Successor {
    pub admission: AdmissionSend,
    pub sent_at_ms: i64,
}

impl CatalogTurn {
    /// Whether another session may not take over this turn. The words that started a
    /// stopped turn are never sent again, so only its own session can continue it.
    fn keeps_slot(&self) -> bool {
        self.outcome_unknown
            || self.hold.as_ref().is_some_and(|hold| {
                hold.state() != CatalogHoldState::Episode
                    && matches!(hold.kind(), CatalogHoldKind::Continuation { .. })
            })
    }
}

impl lane_resume::Turn {
    pub(super) fn hold(&self) -> Option<&CatalogHold> {
        self.catalog.as_ref()?.hold.as_ref()
    }

    /// The hold of an unfinished turn that waits for the catalog or for its one release.
    pub(super) fn pending_hold(&self) -> Option<&CatalogHold> {
        self.hold()
            .filter(|hold| self.reply.is_none() && hold.state() != CatalogHoldState::Episode)
    }

    fn successor(&self) -> Option<&Successor> {
        self.catalog.as_ref()?.successors.last()
    }

    /// The request that goes out next, or went out last.
    pub(super) fn latest_request(&self) -> Option<&AdmissionSend> {
        self.successor()
            .map(|send| &send.admission)
            .or(self.admission.as_ref())
    }

    pub(super) fn latest_send_id(&self) -> &str {
        self.successor().map_or(&self.send_id, |send| {
            send.admission.recorded.send_id.as_str()
        })
    }

    pub(super) fn latest_sent_at(&self) -> i64 {
        self.successor()
            .map_or(self.sent_at_ms, |send| send.sent_at_ms)
    }

    /// Record new content for the latest request, which the runner refused before it
    /// accepted anything. The send ID stays the same.
    pub(super) fn replace_request(&mut self, admission: AdmissionSend) {
        match self
            .catalog
            .as_mut()
            .and_then(|catalog| catalog.successors.last_mut())
        {
            Some(successor) => successor.admission = admission,
            None => self.admission = Some(admission),
        }
    }
}

/// The readers of one engine run that ended because their turn is held.
#[derive(Default)]
pub(super) struct HeldReaders {
    tasks: tokio::sync::watch::Sender<BTreeSet<usize>>,
    /// Their routes. A held turn keeps its route, so it reports no outcome yet.
    decisions: Mutex<HashSet<String>>,
    /// Slots whose turn no other session may take over, by label, with the error that
    /// ends the slot if its own session cannot go on.
    closed_slots: Mutex<HashMap<String, StageError>>,
}

impl HeldReaders {
    pub(super) fn from_recovery(recovery: &Result<lane_resume::Recovery, String>) -> Self {
        let closed = recovery
            .iter()
            .flat_map(|recovery| &recovery.journals)
            .filter(|(_, journal)| {
                journal
                    .turns
                    .last()
                    .and_then(|turn| turn.catalog.as_ref())
                    .is_some_and(|catalog| catalog.keeps_slot())
            })
            .map(|(_, journal)| {
                let error = match journal.turns.last().and_then(|turn| turn.reply.clone()) {
                    Some(Err(error)) => error,
                    _ => unknown_outcome(),
                };
                (journal.slot.clone(), error)
            })
            .collect();
        Self {
            closed_slots: Mutex::new(closed),
            ..Default::default()
        }
    }

    pub(super) fn any(&self) -> bool {
        !self.tasks.borrow().is_empty()
    }

    fn hold(&self, task: usize, decision: Option<&str>) {
        self.decisions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(decision.map(str::to_owned));
        self.tasks.send_modify(|tasks| {
            tasks.insert(task);
        });
    }

    pub(super) fn keeps_route(&self, decision: &str) -> bool {
        self.decisions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(decision)
    }

    fn set_closed(&self, slot: Slot, closed: bool) {
        let mut slots = self.closed_slots.lock().unwrap_or_else(|e| e.into_inner());
        if closed {
            slots.insert(slot.label(), unknown_outcome());
        } else {
            slots.remove(&slot.label());
        }
    }

    /// Remember why a closed slot's own session could not go on.
    pub(super) fn note_failure(&self, slot: Slot, error: &StageError) {
        if let Some(reason) = self
            .closed_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&slot.label())
        {
            *reason = error.clone();
        }
    }

    /// Why no new session or route may take this slot over, if none may.
    pub(super) fn closed_slot(&self, slot: Slot) -> Option<StageError> {
        let mut error = self
            .closed_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&slot.label())
            .cloned()?;
        if error.runner_interruption() {
            // The lane reopens a session after an interruption. This slot must stop.
            error.code = "turn_not_resent".into();
        }
        error.transient = None;
        Some(error)
    }

    async fn until_held(&self, task: usize) {
        // The sender lives as long as `self`, so the wait only ends when the task is held.
        let _ = self
            .tasks
            .subscribe()
            .wait_for(|tasks| tasks.contains(&task))
            .await;
    }
}

impl Shared {
    /// The policy, while this request runs in the background. A waiting caller gets the
    /// runner's answer at once, as it would without the policy.
    fn catalog_policy(&self) -> Option<Arc<CatalogPolicy>> {
        let policy = self.manager.catalog_policy.clone()?;
        (self.module.is_none()
            && self
                .manager
                .sidekick_inflight
                .entries
                .lock()
                .expect("sidekick inflight poisoned")
                .get(&self.request_id)
                .is_some_and(|entry| entry.detached))
        .then_some(policy)
    }

    /// A released turn stays held while its agent sleeps or moves. An unreadable answer
    /// counts as away; the next pass asks again.
    fn owner_is_away(&self) -> bool {
        self.manager
            .held_sidekick_owner_is_away(&self.request_id, Some(&self.caller_session))
            .unwrap_or(true)
    }

    fn hold_reader(&self, task: usize, decision: Option<&str>) {
        self.manager
            .sidekick_tools
            .held_requests
            .note(&self.request_id);
        self.held.hold(task, decision);
    }
}

impl BrocaLanesBackend {
    /// Run one reader until it answers or its turn is held. `None` means held: nothing
    /// about the task is recorded, and the request runs it again later.
    pub(super) async fn read_task_unless_held(
        &self,
        context: TaskContext,
    ) -> Option<(TaskResult, bool)> {
        let task = context.position;
        if self.task_waits_for_catalog(task) {
            self.shared.hold_reader(task, None);
            return None;
        }
        tokio::select! {
            biased;
            () = self.shared.held.until_held(task) => None,
            result = self.read_task(context) => Some(result),
        }
    }

    /// Whether the task's journal holds a turn this run may not send yet. Checked before
    /// the task opens anything, so a long wait needs neither its runner nor its scope.
    fn task_waits_for_catalog(&self, task: usize) -> bool {
        let shared = &self.shared;
        let Ok(recovery) = &shared.recovery else {
            return false;
        };
        let prefix = format!("task {task} ");
        let mut holds = recovery
            .journals
            .iter()
            .filter(|(_, journal)| journal.slot.starts_with(&prefix))
            .flat_map(|(_, journal)| &journal.turns)
            .filter_map(lane_resume::Turn::pending_hold)
            .peekable();
        if holds.peek().is_none() {
            return false;
        }
        if !matches!(
            shared
                .manager
                .store
                .sidekick_lane_answer(&shared.request_id, task as u32),
            Ok(None)
        ) {
            return false;
        }
        let policy = shared.catalog_policy();
        holds.any(|hold| !may_open(policy.as_deref(), hold)) || shared.owner_is_away()
    }

    /// A session whose turn was released but which could not be opened. The turn keeps
    /// waiting when the runner should come back; the next pass opens it again.
    pub(super) async fn held_session_not_opened(
        &self,
        slot: Slot,
        attempt: usize,
        error: &StageError,
    ) {
        let shared = &self.shared;
        let held = shared.recovery.as_ref().is_ok_and(|recovery| {
            recovery.journals.iter().any(|(_, journal)| {
                journal.slot == slot.label()
                    && journal.attempt == attempt
                    && journal
                        .turns
                        .iter()
                        .any(|turn| turn.pending_hold().is_some())
            })
        });
        if held && error.runner_interruption() && !is_cancelled(&shared.cancellation) {
            shared.hold_reader(slot.task, None);
            std::future::pending::<()>().await;
        }
    }
}

fn may_open(policy: Option<&CatalogPolicy>, hold: &CatalogHold) -> bool {
    let Some(policy) = policy else {
        return false;
    };
    hold.state() == CatalogHoldState::Released
        && (hold.active_send().is_some() || policy.can_dispatch(hold, CatalogSurface::Lane))
}

/// A reader that ended without an answer because its turn is held. The engine drops the
/// combined result it lands in.
pub(super) fn held_result() -> TaskResult {
    TaskResult {
        text: String::new(),
        answered: false,
        timed_out: false,
        report: Default::default(),
    }
}

/// How a turn that may have a hold starts.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TurnStart {
    /// As recorded: a new turn is sent, a saved one is followed.
    Usual,
    /// A released turn's recorded request goes out now.
    SendReleased,
    /// A released request may already have gone out. Ask before sending it.
    AskFirst,
    /// The turn already has its submission.
    Answered,
}

/// What a read of the latest send settled.
pub(super) enum CatalogRead {
    /// Ask again later. Nothing may be sent meanwhile.
    Unresolved,
    /// The runner has no record of the request, so the same one may be sent again.
    Repeat,
    Response(LlmRunnerSendResponse),
}

/// What an ended run means for its turn.
pub(super) enum CatalogStop {
    /// The withdrawn catalog did not stop it.
    Other,
    Answered(Result<String, StageError>),
    Unresolved,
}

/// What one session remembers about its current turn, beyond the journal.
#[derive(Default)]
pub(super) struct SessionHold {
    /// The turn is held, so this session ends without a reply.
    pub(super) deferred: bool,
    /// A reply named the withdrawal, but the send's own status is not read yet.
    refusal_unread: bool,
}

impl BrocaSession {
    /// End this session without a reply. The caller of [`LaneSession::send`] never sees
    /// the error: the reader is dropped first.
    pub(super) fn defer(&mut self) -> StageError {
        self.catalog.deferred = true;
        if let Some(scope) = &self.scope {
            scope.keep_for_held_turn();
        }
        StageError {
            detail: None,
            code: "catalog_held".into(),
            message: "the turn waits for the runner's model catalog".into(),
            transient: None,
        }
    }

    /// Hand the held turn to the engine and wait to be dropped.
    pub(super) async fn end_held(&self) -> Result<String, StageError> {
        self.shared
            .hold_reader(self.slot.task, self.decision_id.as_deref());
        std::future::pending().await
    }

    /// Decide how the turn at `index` starts, and record the request a release sends.
    pub(super) async fn start_catalog_turn(
        &mut self,
        index: usize,
    ) -> Result<TurnStart, StageError> {
        self.catalog.refusal_unread = false;
        let Some(turn) = self.journal.turns.get(index) else {
            return Ok(TurnStart::Usual);
        };
        let Some(hold) = turn.pending_hold().cloned() else {
            return Ok(TurnStart::Usual);
        };
        if self.has_submitted() {
            return Ok(TurnStart::Answered);
        }
        let policy = self.shared.catalog_policy();
        if !may_open(policy.as_deref(), &hold) || self.shared.owner_is_away() {
            return Err(self.defer());
        }
        if hold.active_send().is_some() {
            return Ok(TurnStart::AskFirst);
        }
        let policy = policy.expect("an open hold has a policy");
        self.record_released_request(index, &policy, &hold).await?;
        Ok(TurnStart::SendReleased)
    }

    /// Record what a released turn sends next, and bind the release to it, before
    /// anything goes out.
    async fn record_released_request(
        &mut self,
        index: usize,
        policy: &CatalogPolicy,
        hold: &CatalogHold,
    ) -> Result<(), StageError> {
        let turn = &self.journal.turns[index];
        let catalog = turn.catalog.as_ref().expect("a hold is in this record");
        let latest = turn
            .latest_request()
            .cloned()
            .ok_or_else(|| lane_resume::store_error("a held turn has no recorded request"))?;
        let continues = matches!(hold.kind(), CatalogHoldKind::Continuation { .. });
        let stopped = matches!(hold.block().proof(), CatalogProof::StartedTurn { .. });
        let needs_id = hold.block().proof().spends_send_id() || catalog.send_id_spent;
        let ordinal = catalog.ordinal + 1;
        let send_id = format!(
            "{}-catalog-{}-{ordinal}",
            turn.send_id,
            if continues { "continuation" } else { "input" }
        );
        let successor = if stopped {
            let text = policy
                .continuation_text(CatalogSurface::Lane)
                .expect("a released continuation has its text");
            match self.continuation_request(text, &send_id).await {
                Ok(request) => Some(request),
                Err(error) if error.runner_interruption() => return Err(self.defer()),
                Err(error) => return Err(error),
            }
        } else {
            needs_id.then(|| {
                let mut next = latest.clone();
                next.recorded.send_id = send_id.clone();
                Arc::make_mut(&mut next.recorded.request)["send_id"] = json!(send_id);
                next
            })
        };
        let run_id = successor.as_ref().map(|next| {
            crate::llm_runner_consumer::deterministic_run_id_for_send(
                self.scope.as_ref().map(|_| self.root.as_path()),
                &self.session_id,
                &next.recorded.send_id,
            )
        });
        let turn = &mut self.journal.turns[index];
        let catalog = turn.catalog.as_mut().expect("a hold is in this record");
        if let Some(admission) = successor {
            catalog.ordinal = ordinal;
            catalog.send_id_spent = false;
            catalog
                .first_run_id
                .get_or_insert_with(|| turn.run_id.clone());
            catalog.successors.push(Successor {
                admission,
                sent_at_ms: now_ms(),
            });
            turn.run_id = run_id.expect("a new request has a run ID");
        }
        let send = self.latest_send(index);
        let hold = self.hold_mut(index).expect("a hold is in this record");
        if !hold.bind_release_send(send) {
            return Err(lane_resume::store_error(
                "a released turn could not be bound to its request",
            ));
        }
        self.save_journal(false)
    }

    async fn continuation_request(
        &self,
        text: &str,
        send_id: &str,
    ) -> Result<AdmissionSend, StageError> {
        let scope = self.scope.as_ref().map(|scope| scope.selector.clone());
        self.consumer
            .prepare_short_admission_send_in(
                &self.root,
                &self.session_id,
                send_id,
                self.payload(text.to_owned(), false),
                None,
                crate::short_model_calls::SIDEKICK_READER,
                scope.as_ref(),
                None,
            )
            .await
            .map_err(|error| {
                checked_runner_error(
                    &self.consumer,
                    error.is_daemon_refusal(),
                    consumer_stage_error("send_failed", error),
                )
            })
    }

    /// Whether the latest request continues a stopped turn rather than carrying the
    /// turn's own words.
    pub(super) fn sends_continuation(&self, index: usize) -> bool {
        self.journal.turns[index]
            .pending_hold()
            .is_some_and(|hold| matches!(hold.kind(), CatalogHoldKind::Continuation { .. }))
    }

    fn hold_mut(&mut self, index: usize) -> Option<&mut CatalogHold> {
        self.journal
            .turns
            .get_mut(index)?
            .catalog
            .as_mut()?
            .hold
            .as_mut()
    }

    fn latest_send(&self, index: usize) -> CatalogSend {
        CatalogSend {
            session_id: self.session_id.clone(),
            send_id: self.journal.turns[index].latest_send_id().to_owned(),
            submission_id: None,
            // The recorded run ID can be core's own guess, which proves nothing.
            run_id: None,
        }
    }

    /// Hold the turn, or return a released one to waiting. `block` has to be about the
    /// turn's latest send. False when an existing hold isn't waiting for that answer.
    fn hold_turn(
        &mut self,
        index: usize,
        policy: &CatalogPolicy,
        block: CatalogBlock,
    ) -> Result<bool, StageError> {
        let now = policy.now_ms();
        let id = format!("lane-hold-{}", mint_uuid_like());
        let catalog = self.journal.turns[index]
            .catalog
            .get_or_insert_with(Default::default);
        match &mut catalog.hold {
            Some(hold) => {
                if !hold.reblock(block, id, now) {
                    return Ok(false);
                }
            }
            hold => *hold = Some(CatalogHold::new(id, block, now)),
        }
        let closed = catalog.keeps_slot();
        self.shared.held.set_closed(self.slot, closed);
        self.save_journal(false)?;
        Ok(true)
    }

    /// Handle an error from the call that sent this turn's latest request. `Some` ends the
    /// session with the turn held.
    pub(super) fn hold_failed_send(
        &mut self,
        index: usize,
        error: &LlmRunnerConsumerError,
    ) -> Result<Option<StageError>, StageError> {
        let Some(policy) = self.shared.catalog_policy() else {
            return Ok(None);
        };
        if let Some(block) = policy.direct_send_refusal(&self.latest_send(index), error) {
            return Ok(self.hold_turn(index, &policy, block)?.then(|| self.defer()));
        }
        // The daemon could not reach the runner. The released request stays bound, so the
        // next pass asks about it before it goes out again.
        let released = self.journal.turns[index].pending_hold().is_some();
        Ok((released
            && error.is_daemon_refusal()
            && self.consumer.recovery_for(error) != Some(RunnerRecovery::Gone))
        .then(|| self.defer()))
    }

    /// Whether a queued send's `not_delivered` names the withdrawn catalog. The send's own
    /// status then has to prove it before anything is held.
    pub(super) fn note_catalog_refusal(&mut self, reason: &str) -> bool {
        self.catalog.refusal_unread = self
            .shared
            .catalog_policy()
            .is_some_and(|policy| policy.observes_run_code(Some(reason)));
        self.catalog.refusal_unread
    }

    /// Whether the latest send must be followed by its status alone, never by sending it.
    pub(super) fn catalog_send_open(&self, index: usize) -> bool {
        self.catalog.refusal_unread || self.journal.turns[index].pending_hold().is_some()
    }

    async fn latest_send_status(
        &mut self,
        index: usize,
    ) -> Result<Option<LlmRunnerSendFollow>, StageError> {
        let turn = &self.journal.turns[index];
        let scope = turn
            .latest_request()
            .and_then(|send| send.recorded.scope.clone());
        let read = self
            .shared
            .wait(
                "catalog_status_timeout",
                &self.session_id,
                TURN_POLL_TIMEOUT,
                self.consumer.read_send_status_once(
                    &self.root,
                    &self.session_id,
                    scope.as_ref(),
                    turn.latest_send_id(),
                ),
            )
            .await;
        match read {
            Ok(Ok(follow)) => Ok(follow),
            Ok(Err(error)) if error.is_final_send_unknown() => Err(self.outcome_unknown(index)?),
            Ok(Err(error)) => {
                tracing::debug!(session = %self.session_id, %error, "held sidekick send status unreadable");
                Ok(None)
            }
            Err(_) => Ok(None),
        }
    }

    /// Read where the latest send went and record what that proves.
    pub(super) async fn read_catalog_send(
        &mut self,
        index: usize,
    ) -> Result<CatalogRead, StageError> {
        let Some(policy) = self.shared.catalog_policy() else {
            return Ok(CatalogRead::Unresolved);
        };
        let reply = match self.latest_send_status(index).await? {
            Some(LlmRunnerSendFollow::Reply(reply)) => reply,
            // Only a released request may go out again; a refusal read elsewhere is about
            // a send the runner did have.
            Some(LlmRunnerSendFollow::UnknownSend)
                if self.journal.turns[index].pending_hold().is_some() =>
            {
                return Ok(CatalogRead::Repeat)
            }
            _ => return Ok(CatalogRead::Unresolved),
        };
        let sent = self.latest_send(index);
        if !policy.status_matches(&sent, &sent, &reply) {
            return Ok(CatalogRead::Unresolved);
        }
        if let Some(block) = policy
            .queued_refusal(&sent, &sent, &reply)
            .filter(|_| policy.takes_holds())
        {
            return if self.hold_turn(index, &policy, block)? {
                Err(self.defer())
            } else {
                Ok(CatalogRead::Unresolved)
            };
        }
        match &reply.response {
            LlmRunnerSendResponse::Pending { .. } => return Ok(CatalogRead::Unresolved),
            LlmRunnerSendResponse::Unknown => return Err(self.outcome_unknown(index)?),
            _ => {}
        }
        self.catalog.refusal_unread = false;
        if self
            .hold_mut(index)
            .is_some_and(|hold| hold.record_delivered_turn(&sent, &reply))
        {
            self.shared.held.set_closed(self.slot, false);
            self.save_journal(false)?;
        }
        Ok(CatalogRead::Response(reply.response))
    }

    /// Handle the answer to a released request that was sent again under its own ID.
    pub(super) fn repeated_catalog_send(
        &mut self,
        index: usize,
        sent: Result<LlmRunnerSendResponse, LlmRunnerConsumerError>,
    ) -> Result<CatalogRead, StageError> {
        match sent {
            // The next status read has the receipt this answer lacks.
            Ok(_) | Err(LlmRunnerConsumerError::Unavailable(_)) => Ok(CatalogRead::Unresolved),
            Err(error) if error.is_final_send_unknown() => Err(self.outcome_unknown(index)?),
            Err(error) => match self.hold_failed_send(index, &error)? {
                Some(held) => Err(held),
                None => Err(session_send::direct_admission_refusal(&error)
                    .unwrap_or_else(|| consumer_stage_error(&refusal_code(&error), error))),
            },
        }
    }

    /// Follow the run a status read named.
    pub(super) fn follow_catalog_response(
        &mut self,
        index: usize,
        response: LlmRunnerSendResponse,
        active_run: &mut Option<String>,
        finished: &mut (Option<String>, Option<String>),
    ) -> Result<(), StageError> {
        match response {
            LlmRunnerSendResponse::Finished { run_id, reason } => {
                self.record_run(index, &run_id)?;
                *finished = (Some(run_id), Some(reason));
            }
            LlmRunnerSendResponse::Active { run_id }
            | LlmRunnerSendResponse::Paused { run_id, .. } => {
                self.record_run(index, &run_id)?;
                *active_run = Some(run_id);
            }
            LlmRunnerSendResponse::NotDelivered { reason } => return Err(not_delivered(reason)),
            LlmRunnerSendResponse::DeliveredStepWithoutRun => {
                turn_answer(&[])?;
            }
            LlmRunnerSendResponse::Pending { .. } | LlmRunnerSendResponse::Unknown => {}
        }
        Ok(())
    }

    /// The runner cannot say where the latest request went. Remember that for this slot, so
    /// no other session sends the turn's words again.
    pub(super) fn outcome_unknown(&mut self, index: usize) -> Result<StageError, StageError> {
        self.journal.turns[index]
            .catalog
            .get_or_insert_with(Default::default)
            .outcome_unknown = true;
        self.shared.held.set_closed(self.slot, true);
        self.save_journal(false)?;
        Ok(unknown_outcome())
    }

    /// [`Self::outcome_unknown`] for a turn the catalog policy already follows. Any other
    /// turn keeps its usual handling.
    pub(super) fn note_unknown_outcome(&mut self, index: usize) -> Result<(), StageError> {
        if self.journal.turns[index].catalog.is_some() {
            self.outcome_unknown(index)?;
        }
        Ok(())
    }

    /// Classify a run that ended, before any quota, account or retry handling reads it.
    pub(super) async fn stopped_by_catalog(
        &mut self,
        index: usize,
        run: &str,
        status: &LlmRunnerStatusSnapshot,
    ) -> Result<CatalogStop, StageError> {
        let code = status
            .error
            .as_ref()
            .and_then(|error| error["provider_code"].as_str());
        let Some(policy) = self
            .shared
            .catalog_policy()
            .filter(|policy| policy.observes_run_code(code))
            .filter(|_| run_state_has_ended(status.state))
        else {
            return Ok(CatalogStop::Other);
        };
        // The answer came in before the closing step failed.
        let submitted = if self.has_submitted() {
            Some(Ok(String::new()))
        } else {
            self.submit_contract
                .as_ref()
                .and_then(|_| reported_tool_submit(status.structured_output.as_ref()))
                .map(|reply| self.save_submit_reply(reply))
        };
        if let Some(reply) = submitted {
            self.report_stopped_run(run, status, RouteOutcome::Completed);
            return Ok(CatalogStop::Answered(reply));
        }
        let full = self
            .shared
            .wait(
                "catalog_status_timeout",
                &self.session_id,
                TURN_POLL_TIMEOUT,
                policy.read_full_run_status(
                    &self.consumer,
                    &self.root,
                    &self.session_id,
                    None,
                    run,
                ),
            )
            .await;
        let Ok(Ok(Some(full))) = full else {
            return Ok(CatalogStop::Unresolved);
        };
        if full.withdrawal_cause().is_none() {
            return Ok(CatalogStop::Other);
        }
        let Some(LlmRunnerSendFollow::Reply(reply)) = self.latest_send_status(index).await? else {
            return Ok(CatalogStop::Unresolved);
        };
        let sent = CatalogSend {
            run_id: Some(run.to_owned()),
            ..self.latest_send(index)
        };
        let block = policy
            .queued_refusal(&sent, &sent, &reply)
            .or_else(|| policy.stopped_turn(&sent, &sent, &reply, &full));
        if let Some(block) = block {
            if matches!(block.proof(), CatalogProof::StartedTurn { .. }) {
                self.report_stopped_run(run, status, RouteOutcome::Interrupted);
            }
            return if self.hold_turn(index, &policy, block)? {
                Err(self.defer())
            } else {
                Ok(CatalogStop::Unresolved)
            };
        }
        if policy.status_matches(&sent, &sent, &reply) {
            if reply.response == LlmRunnerSendResponse::Unknown {
                return Err(self.outcome_unknown(index)?);
            }
            if reply.delivered == Some(LlmRunnerDeliveredAs::Step) {
                // The words joined a turn another send started. They were delivered, so
                // this turn neither continues it nor sends them again.
                self.shared.held.set_closed(self.slot, true);
                return Ok(CatalogStop::Other);
            }
        }
        Ok(CatalogStop::Unresolved)
    }

    /// Report a stopped run's own usage. Its turn goes on in another run, which reports
    /// for itself.
    fn report_stopped_run(
        &self,
        run: &str,
        status: &LlmRunnerStatusSnapshot,
        outcome: RouteOutcome,
    ) {
        let Some(decision) = self.decision_id.as_deref() else {
            return;
        };
        let counters = status
            .usage
            .as_ref()
            .and_then(|usage| crate::llm_runner_consumer::broca_usage_from_value(Some(usage)));
        if let Err(error) = crate::routing_report::enqueue_outcome(
            &self.shared.manager.store,
            decision,
            run,
            &self.session_id,
            outcome,
            None,
            counters.as_ref(),
            now_ms(),
            true,
        ) {
            tracing::warn!(session = %self.session_id, run, %error, "a stopped sidekick run was not reported");
        }
    }

    /// Keep a released turn whose request was refused for a reason the lane waits out, such
    /// as a full run cap. Forgetting it, as an ordinary turn is, would lose the hold and
    /// let the next send use the turn's first words again. False for an ordinary turn.
    pub(super) fn keep_refused_release(&mut self, index: usize) -> Result<bool, StageError> {
        let Some(active) = self
            .journal
            .turns
            .get(index)
            .and_then(lane_resume::Turn::pending_hold)
            .and_then(CatalogHold::active_send)
            .cloned()
        else {
            return Ok(false);
        };
        let hold = self.hold_mut(index).expect("the hold was just read");
        hold.abandon_unsent_claim(&active);
        self.journal.turns[index]
            .catalog
            .as_mut()
            .expect("the hold was just read")
            .send_id_spent = true;
        self.save_journal(false)?;
        Ok(true)
    }
}

pub(super) fn unknown_outcome() -> StageError {
    StageError {
        detail: None,
        code: "outcome_unknown".into(),
        message: "The runner cannot confirm delivery; no resend will be made".into(),
        transient: None,
    }
}

pub(super) fn not_delivered(reason: String) -> StageError {
    StageError {
        detail: None,
        code: if reason == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED {
            reason.clone()
        } else {
            "send_not_delivered".into()
        },
        message: reason,
        transient: None,
    }
}

/// The code a refused send ends its turn with. The runner's outer code names the refusal.
/// A nested routing code stands in for it only under an account-wait code, where it names
/// which account condition the lane moves away from; it never renames a final refusal such
/// as `open_failed`.
pub(super) fn refusal_code(error: &LlmRunnerConsumerError) -> String {
    match error {
        LlmRunnerConsumerError::Module { code, detail, .. } => {
            if crate::llm_runner_consumer::refusal_rule::account_wait_code(code) {
                detail
                    .as_ref()
                    .and_then(|detail| detail.get("routing_code"))
                    .and_then(Value::as_str)
                    .unwrap_or(code)
                    .to_string()
            } else {
                code.clone()
            }
        }
        _ => "send_failed".into(),
    }
}
