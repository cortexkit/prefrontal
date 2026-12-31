//! Refused worker sends share the durable slot-prompt queue with capacity waits.

use super::*;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome};

fn deferred_admission(code: &str) -> bool {
    code == refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE || SpendingWait::from_code(code).is_some()
}

#[derive(Clone, Serialize, Deserialize)]
pub struct RefusedSend {
    pub effect_id: String,
    pub session_id: String,
    pub recorded: RecordedSend,
    pub first_refused_at: i64,
    pub retry_at: i64,
    pub attempts: u32,
    pub refusal: Value,
    #[serde(default)]
    pub release_retry_scheduled: bool,
    /// Set while the send waits for the runner's model catalog. The hold, not `retry_at`,
    /// then decides when it goes out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<worker_catalog::HeldSend>,
}

impl RefusedSend {
    /// Whether the released send is with the runner, so only its receipt ends the hold.
    fn follows_catalog_send(&self) -> bool {
        self.catalog
            .as_ref()
            .is_some_and(|held| held.hold.active_send().is_some())
    }

    pub fn not_due(&self, now: i64, account_recheck_due: bool) -> bool {
        now < self.retry_at
            && (!account_recheck_due
                || (self.release_retry_scheduled
                    && self.refusal["code"] == super::session_retention::SESSION_RELEASED))
    }
}

/// Retry history of a replacement send, kept from before it goes out until its effect settles.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdmissionRetry {
    effect_id: String,
    first_refused_at: i64,
    attempts: u32,
    release_retry_scheduled: bool,
}

impl AdmissionRetry {
    pub(super) fn attempts(&self) -> u32 {
        self.attempts
    }

    pub(super) fn belongs_to(&self, effect_id: &str) -> bool {
        self.effect_id == effect_id
    }

    /// The history of the attempt that follows `previous`, first refused at `now` if there
    /// is no earlier history.
    fn after(previous: Option<&Self>, effect_id: &str, now: i64) -> Self {
        Self {
            effect_id: effect_id.to_owned(),
            first_refused_at: previous.map_or(now, |retry| retry.first_refused_at),
            attempts: previous.map_or(0, |retry| retry.attempts.saturating_add(1)),
            release_retry_scheduled: previous.is_some_and(|retry| retry.release_retry_scheduled),
        }
    }
}

impl From<&RefusedSend> for AdmissionRetry {
    fn from(send: &RefusedSend) -> Self {
        Self {
            effect_id: send.effect_id.clone(),
            first_refused_at: send.first_refused_at,
            attempts: send.attempts,
            release_retry_scheduled: send.release_retry_scheduled,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct SlotPrompt {
    pub text: String,
    pub effect_id: String,
    pub queued_at: i64,
    pub run_started_at: Option<i64>,
    #[serde(default)]
    pub refused_sends: Vec<RefusedSend>,
    #[serde(default)]
    pub refusal_notified: bool,
}

pub fn read_slot_prompt(task: &ManagerTaskRecord) -> Option<SlotPrompt> {
    let progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    serde_json::from_value(progress.get("slot_prompt")?.clone()).ok()
}

pub fn refused_send_is_live(task: &ManagerTaskRecord) -> bool {
    task.finalized_at.is_none()
        && matches!(task.task_state.as_deref(), Some("starting" | "running"))
}

/// Whether core keeps a refused `session.send` in the refused-send queue and resends the
/// identical request later.
///
/// Broca writes nothing for a refused send. The refusal's code alone decides
/// ([`refusal_rule::retryable_refusal_code`]): a code the runner contract lists as
/// retryable (`transient`, `fetch_unavailable`, ...) or as a wait for an account
/// or routing capacity. `detail.class` and any
/// nested code never grant or withhold that permission; they only shape the timing
/// ([`account_wait`], [`retry_delay`]).
pub fn retryable_send_refusal(body: &subc_protocol::ErrorBody) -> bool {
    super::refusal_rule::retryable_refusal_code(&body.code)
}

pub(super) struct AdmissionError {
    pub error: Value,
    pub started: bool,
}

impl AdmissionError {
    pub fn from_status(snapshot: LlmRunnerStatusSnapshot) -> Option<Self> {
        let error = snapshot.error.filter(|error| !error.is_null())?;
        Some(Self {
            error,
            started: snapshot.step.is_some()
                || super::refusal_rule::usage_has_run_steps(snapshot.usage.as_ref()),
        })
    }

    pub fn can_hold(&self) -> bool {
        !self.started
            || (SpendingWait::from_run_error(&self.error).is_none()
                && self.error["provider_code"]
                    .as_str()
                    .or_else(|| self.error["code"].as_str())
                    != Some(refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE))
    }
}

pub(super) fn can_retry_send_refusal(
    body: &subc_protocol::ErrorBody,
    previous: Option<&RefusedSend>,
) -> bool {
    retryable_send_refusal(body) && !release_retry_exhausted(body, previous)
}

pub(super) fn terminal_send_refusal(
    body: &subc_protocol::ErrorBody,
    previous: Option<&RefusedSend>,
) -> bool {
    release_retry_exhausted(body, previous)
        || super::is_permanent_send_refusal(&super::mapped_module_error(
            super::OP_SESSION_SEND,
            body.clone(),
        ))
}

fn release_retry_exhausted(
    body: &subc_protocol::ErrorBody,
    previous: Option<&RefusedSend>,
) -> bool {
    body.code == super::session_retention::SESSION_RELEASED
        && previous.is_some_and(|send| send.release_retry_scheduled)
}

/// The account or capacity wait a retained refusal holds, or `None` if the refusal
/// uses the generic [`retry_delay`] backoff.
pub fn account_wait(
    body: &subc_protocol::ErrorBody,
    now: i64,
    attempts: i64,
) -> Option<crate::routing_wait::RoutingWait> {
    crate::routing_wait::refusal_account_wait(&body.code, body.detail.as_ref(), now, attempts)
}

pub fn waiting_account(
    task: &ManagerTaskRecord,
    admitted_at: Option<i64>,
) -> Option<(String, i64, i64)> {
    let queue = read_slot_prompt(task)?;
    let state = parse_run_state(task);
    queue
        .refused_sends
        .iter()
        .filter_map(|send| {
            let observed_at = state
                .last_send_refusal
                .as_ref()
                .filter(|refusal| refusal.send_id == send.recorded.send_id)
                .map_or(send.first_refused_at, |refusal| refusal.at);
            // A run admitted after this refusal proves an account took the work.
            if admitted_at.is_some_and(|at| at > observed_at) {
                return None;
            }
            let wait = crate::routing_wait::refusal_account_wait(
                send.refusal["code"].as_str()?,
                send.refusal.get("detail"),
                send.first_refused_at,
                0,
            )?;
            Some((wait.reason, send.first_refused_at, send.retry_at))
        })
        .min_by_key(|(_, since, _)| *since)
}

/// When the first prompt goes out again after the runner's admission wait expired.
pub fn first_send_outage_retry(task: &ManagerTaskRecord) -> Option<(i64, String)> {
    let initial = format!("initial-prompt-{}", task.background_task_id);
    let replan = format!("{initial}-replan");
    read_slot_prompt(task)?
        .refused_sends
        .iter()
        .find(|send| {
            (send.effect_id == initial || send.effect_id == replan)
                && (send.refusal["code"] == refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE
                    || send.refusal["code"]
                        .as_str()
                        .and_then(SpendingWait::from_code)
                        .is_some())
                && send.recorded.request["plan"].is_object()
        })
        .and_then(|send| Some((send.retry_at, send.refusal["code"].as_str()?.to_owned())))
}

pub fn vault_replacement_kept_for_run(task: &ManagerTaskRecord, run: &str) -> bool {
    read_slot_prompt(task).is_some_and(|queue| {
        queue.refused_sends.iter().any(|send| {
            (send.refusal["code"] == refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE
                || send.refusal["code"]
                    .as_str()
                    .and_then(SpendingWait::from_code)
                    .is_some())
                && send.recorded.send_id == refused_continuation::send_id(&send.effect_id, run)
        })
    })
}

fn retry_delay(body: &subc_protocol::ErrorBody, attempts: u32) -> i64 {
    let hint = body
        .detail
        .as_ref()
        .and_then(crate::routing_wait::runner_retry_after_ms);
    hint.unwrap_or_else(|| 1_000_i64 << attempts.min(8))
        .clamp(1_000, 5 * 60_000)
}

/// A refused send wrote nothing in Broca. Retain its frozen request before returning
/// to the caller, so restart recovery never needs to reconstruct a prompt or its scope.
pub(super) fn retain_refused_send(
    store: &AlfonsoCoreStore,
    task_id: &str,
    session_id: &str,
    effect_id: &str,
    recorded: RecordedSend,
    body: &subc_protocol::ErrorBody,
    now: i64,
    previous_admission: Option<&AdmissionRetry>,
) -> Result<Option<i64>, crate::effect_dispatch::DispatchError> {
    use crate::effect_dispatch::DispatchError;
    for _ in 0..8 {
        let task = store
            .get_task(task_id)
            .map_err(|e| DispatchError::Store(e.to_string()))?
            .ok_or_else(|| DispatchError::Store(format!("task disappeared: {task_id}")))?;
        if !refused_send_is_live(&task) || task.session_id.as_deref() != Some(session_id) {
            return Ok(None);
        }
        let mut queue = read_slot_prompt(&task).unwrap_or_else(|| SlotPrompt {
            text: String::new(),
            effect_id: effect_id.into(),
            queued_at: now,
            run_started_at: task.started_at,
            refused_sends: vec![],
            refusal_notified: false,
        });
        let previous = queue
            .refused_sends
            .iter()
            .position(|send| send.effect_id == effect_id)
            .map(|index| queue.refused_sends.remove(index));
        if deferred_admission(&body.code) {
            if let Some(previous) = previous.as_ref().filter(|send| {
                send.recorded.send_id == recorded.send_id && send.refusal["code"] == body.code
            }) {
                return Ok(Some(previous.retry_at));
            }
        }
        let history = previous.as_ref().map(AdmissionRetry::from);
        let catalog = previous.and_then(|send| send.catalog);
        let previous = history.as_ref().or(previous_admission);
        let attempts = previous.map_or(0, |send| send.attempts.saturating_add(1));
        let wait = account_wait(body, now, i64::from(attempts));
        let release_at =
            super::refusal_rule::session_release_deadline(&body.code, body.detail.as_ref());
        let retry_at = release_at
            .or(wait.as_ref().map(|wait| wait.retry_at))
            .unwrap_or_else(|| now.saturating_add(retry_delay(body, attempts)));
        queue.refused_sends.push(RefusedSend {
            effect_id: effect_id.into(),
            session_id: session_id.into(),
            recorded: recorded.clone(),
            first_refused_at: previous.map_or(now, |send| send.first_refused_at),
            retry_at,
            attempts,
            refusal: json!({"code":body.code,"message":body.message,"detail":body.detail}),
            release_retry_scheduled: release_at.is_some()
                || previous.is_some_and(|send| send.release_retry_scheduled),
            catalog: catalog.clone(),
        });
        let raw = serde_json::to_string(&queue).map_err(|e| DispatchError::Store(e.to_string()))?;
        match store
            .update_slot_prompt(task_id, Some(&raw), task.row_version, now)
            .map_err(|e| DispatchError::Store(e.to_string()))?
        {
            TaskCasOutcome::Applied { .. } => {
                let mut reconcile_at = retry_at;
                if let Some(wait) = wait {
                    if wait.reason != crate::routing_wait::CONCURRENCY_FULL
                        && body
                            .detail
                            .as_ref()
                            .and_then(crate::routing_wait::ordered_admission_reset)
                            .is_none()
                    {
                        reconcile_at = wait.next_recheck_at(now);
                    }
                    use prefrontal_core::effects::store::EffectStore;
                    if let Some(intent) = store
                        .get_intent(effect_id)
                        .map_err(|e| DispatchError::Store(e.to_string()))?
                    {
                        store
                            .defer_routing_effect(
                                effect_id,
                                intent.intent_epoch,
                                &wait.reason,
                                &wait.error_json(),
                                reconcile_at,
                            )
                            .map_err(|e| DispatchError::Store(e.to_string()))?;
                    }
                }
                return Ok(Some(reconcile_at));
            }
            TaskCasOutcome::Lost => continue,
        }
    }
    Err(DispatchError::Store(format!(
        "could not retain refused send {effect_id}"
    )))
}

pub fn remove_refused_send(
    store: &AlfonsoCoreStore,
    task_id: &str,
    effect_id: &str,
    now: i64,
) -> Result<(), String> {
    for _ in 0..8 {
        let Some(task) = store.get_task(task_id).map_err(|e| e.to_string())? else {
            return Ok(());
        };
        let Some(mut queue) = read_slot_prompt(&task) else {
            return Ok(());
        };
        queue
            .refused_sends
            .retain(|send| send.effect_id != effect_id || send.follows_catalog_send());
        let raw = (!queue.refused_sends.is_empty())
            .then(|| serde_json::to_string(&queue))
            .transpose()
            .map_err(|e| e.to_string())?;
        match store
            .update_slot_prompt(task_id, raw.as_deref(), task.row_version, now)
            .map_err(|e| e.to_string())?
        {
            TaskCasOutcome::Applied { .. } => return Ok(()),
            TaskCasOutcome::Lost => continue,
        }
    }
    Err(format!("could not consume refused send {effect_id}"))
}

/// The run state before a send was prepared, for a refusal that wrote nothing.
#[derive(Clone)]
pub(super) struct BeforeSend {
    pub last_send: Option<RecordedSend>,
    pub session_scope: Option<RecordedScope>,
    pub plan: Option<crate::fetch_plan::admission::PlanRecord>,
}

impl BeforeSend {
    pub fn restore(self, state: &mut LlmRunnerRunState) {
        state.last_send = self.last_send;
        state.session_send_scope = self.session_scope;
        state.plan = self.plan;
    }
}

impl super::LlmRunnerRunState {
    pub fn record_admission_retry(&mut self, retry: &RefusedSend, now: i64) {
        if retry.refusal["code"] == refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE
            || retry.refusal["code"]
                .as_str()
                .and_then(SpendingWait::from_code)
                .is_some()
            || retry.catalog.is_some()
        {
            self.resume_first_send_vault_retry(&retry.recorded.send_id, now);
        }
        self.admission_retry_effects
            .insert(retry.recorded.send_id.clone(), retry.into());
    }

    pub(super) fn effect_for_admission<'a>(&'a self, send_id: &'a str) -> &'a str {
        self.admission_retry_effects
            .get(send_id)
            .map(|retry| retry.effect_id.as_str())
            .or_else(|| {
                self.pending_steers.iter().find_map(|(id, pending)| {
                    (pending.request["send_id"] == send_id).then_some(id.as_str())
                })
            })
            .or_else(|| super::refused_continuation::effect_of(send_id))
            .unwrap_or(send_id)
    }
}

impl super::LlmRunnerEffectExecutor {
    /// Keep a send the runner refused in its own call, when it can go out again later.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn keep_refused_send(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        retry: Option<&RefusedSend>,
        earlier_call_open: bool,
        body: &subc_protocol::ErrorBody,
        state: &mut LlmRunnerRunState,
        before: BeforeSend,
    ) -> Result<Option<DispatchOutcome>, crate::effect_dispatch::DispatchError> {
        let recorded = state.last_send.clone().expect("prepared refused send");
        if let Some(outcome) = self.hold_direct_refusal(
            task,
            session,
            effect_id,
            earlier_call_open,
            &recorded,
            body,
            state,
            Some(&before),
        )? {
            return Ok(Some(outcome));
        }
        if !can_retry_send_refusal(body, retry) {
            return Ok(None);
        }
        let wire_send_id = recorded.send_id.clone();
        retain_refused_send(
            &self.store,
            &task.background_task_id,
            session,
            effect_id,
            recorded,
            body,
            self.account_retry_now_ms(),
            None,
        )?;
        state
            .queued_send_ids
            .retain(|id| id != effect_id && *id != wire_send_id);
        before.restore(state);
        self.update_run_state(&task.background_task_id, state.clone())?;
        Ok(Some(DispatchOutcome::OutcomeUnknown))
    }

    /// A run error names an allocation, not which queued send to replace. Only
    /// the send's own status can authorize a replacement; an inconclusive read
    /// leaves it queued for the periodic send-status check.
    pub async fn follow_queued_sends_after_vault_error(&self, session: &str) -> Result<(), String> {
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        if self
            .store
            .is_task_paused(&task.background_task_id)
            .map_err(|error| error.to_string())?
        {
            return Ok(());
        }
        let mut state = parse_run_state(&task);
        for send_id in state.queued_send_ids.clone() {
            let Some(send) = state.send_by_id(&send_id).cloned() else {
                continue;
            };
            let root = send
                .project_root
                .clone()
                .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
            let scope = send.scope.as_ref().or(state.session_send_scope.as_ref());
            if let Ok(Some(LlmRunnerSendFollow::Reply(reply))) = self
                .consumer
                .read_send_status_once(&root, session, scope, &send_id)
                .await
            {
                let effect_id = state.effect_for_admission(&send_id).to_owned();
                let outcome = self
                    .settle_held_non_delivery(&task, session, &effect_id, &send, &mut state, &reply)
                    .map_err(|error| error.to_string())?;
                self.persist_queued_spending_decline(&effect_id, outcome.as_ref())
                    .map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }

    /// Settle an answer that puts the send on hold: the credential vault or the runner's
    /// model catalog was unavailable, and nothing was delivered.
    pub(super) fn settle_held_non_delivery(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        state: &mut LlmRunnerRunState,
        reply: &LlmRunnerSendReply,
    ) -> Result<Option<DispatchOutcome>, crate::effect_dispatch::DispatchError> {
        if let Some(outcome) = self.settle_worker_spend_evidence(
            task,
            effect_id,
            recorded,
            reply.unreceipted_run_id.as_deref(),
            state,
            super::spend_limit::SpendLimitEvidence::from_receipt(reply),
        )? {
            return Ok(Some(outcome));
        }
        if let Some(outcome) =
            self.settle_catalog_reply(task, session, effect_id, recorded, state, reply)?
        {
            return Ok(Some(outcome));
        }
        let Some(retry_at) = self.hold_vault_non_delivery(
            task,
            session,
            effect_id,
            recorded,
            state,
            reply,
            self.account_retry_now_ms(),
        )?
        else {
            return Ok(None);
        };
        self.update_run_state(&task.background_task_id, state.clone())?;
        Ok(Some(DispatchOutcome::Deferred { retry_at }))
    }

    pub(super) fn rearm_direct_non_delivery(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        send: &RecordedSend,
        payload: Value,
        state: &mut LlmRunnerRunState,
    ) -> Result<DispatchOutcome, crate::effect_dispatch::DispatchError> {
        let request = prepare_steer_next_turn_request(
            task,
            self.work_item_title_for_task(task).as_deref(),
            session,
            &send.send_id,
            payload,
            &send.request,
            state,
        )
        .map_err(|error| crate::effect_dispatch::DispatchError::Executor(error.to_string()))?;
        state.rearm_not_delivered(effect_id, send, request);
        self.update_run_state(&task.background_task_id, state.clone())?;
        Ok(DispatchOutcome::OutcomeUnknown)
    }

    pub(super) fn rearm_queued_non_delivery(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        send: &RecordedSend,
        state: &mut LlmRunnerRunState,
    ) -> Result<(), String> {
        use prefrontal_core::effects::{types::IntentOutcome, EffectStore};
        let payload = self
            .store
            .get_intent(effect_id)
            .map_err(|error| error.to_string())?
            .and_then(|intent| serde_json::from_str(&intent.payload_json).ok())
            .unwrap_or_else(|| send.request.as_ref().clone());
        let request = prepare_steer_next_turn_request(
            task,
            self.work_item_title_for_task(task).as_deref(),
            session,
            &send.send_id,
            payload,
            &send.request,
            state,
        )
        .map_err(|error| error.to_string())?;
        state.rearm_not_delivered(effect_id, send, request);
        self.store
            .resolve_reconciled_intent(effect_id, &IntentOutcome::OutcomeUnknown, now_ms())
            .map_err(|error| error.to_string())?;
        self.store
            .reschedule_reconcile(effect_id, now_ms())
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub fn hold_vault_non_delivery(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        state: &mut LlmRunnerRunState,
        reply: &LlmRunnerSendReply,
        now: i64,
    ) -> Result<Option<i64>, crate::effect_dispatch::DispatchError> {
        let (code, run) = if let Some(run) = reply.vault_expired_run() {
            (refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE, run)
        } else if let Some(wait) = reply.spending_wait_not_delivered() {
            // The replacement's id is derived from the run that never started. A runner
            // that allocated no run leaves only the refused send's own id to derive from.
            (
                wait.code(),
                reply
                    .unreceipted_run_id
                    .as_deref()
                    .filter(|id| !id.is_empty())
                    .unwrap_or(&recorded.send_id),
            )
        } else {
            return Ok(None);
        };
        self.hold_ordered_admission(
            task,
            session,
            effect_id,
            run,
            recorded,
            state,
            &json!({"provider_code":code, "class":code, "message":code}),
            now,
        )
    }

    pub(super) async fn settle_failed_admission(
        &self,
        task: &ManagerTaskRecord,
        root: &Path,
        session: &str,
        effect_id: &str,
        send_id: &str,
        run_id: &str,
        state: &mut super::LlmRunnerRunState,
        scope: Option<&super::RecordedScope>,
    ) -> Result<DispatchOutcome, crate::effect_dispatch::DispatchError> {
        let Some(admission) = crate::bus::broca_run_events::read_as(
            "failed_admission",
            self.consumer.send_run_error(root, session, run_id, scope),
        )
        .await
        .map_err(|error| crate::effect_dispatch::DispatchError::Executor(error.to_string()))?
        else {
            return Ok(DispatchOutcome::OutcomeUnknown);
        };
        let can_hold = admission.can_hold();
        let error = admission.error;
        if let Some(send) = state.send_by_id(send_id).cloned() {
            if let Some(outcome) = self.settle_worker_spend_evidence(
                task,
                effect_id,
                &send,
                Some(run_id),
                state,
                super::spend_limit::SpendLimitEvidence::from_run_end(
                    super::LlmRunnerLineageRunState::Error,
                    Some(&error),
                ),
            )? {
                return Ok(outcome);
            }
        }
        let spending_changed = refusal_rule::spending_placement_run_error(&error);
        if self.run_error_is_withdrawal(&error) {
            return Ok(DispatchOutcome::Deferred {
                retry_at: now_ms().saturating_add(worker_catalog::CATALOG_REREAD_MS),
            });
        }
        if let Some(recorded) = state.send_by_id(send_id).cloned().filter(|_| can_hold) {
            if let Some(retry_at) = self.hold_ordered_admission(
                task,
                session,
                effect_id,
                run_id,
                &recorded,
                state,
                &error,
                self.account_retry_now_ms(),
            )? {
                self.update_run_state(&task.background_task_id, state.clone())?;
                return Ok(DispatchOutcome::Deferred { retry_at });
            }
        }
        state.unknown_send_ids.remove(send_id);
        state.unknown_send_ids.remove(effect_id);
        state.record_failed_admission_run(send_id, run_id.to_owned());
        state.pending_steers.remove(effect_id);
        state.pending_answer_ids.retain(|id| id != effect_id);
        super::record_send_refusal(
            state,
            send_id,
            if spending_changed {
                refusal_rule::SPENDING_PLACEMENT_CHANGED.to_owned()
            } else {
                error.to_string()
            },
        );
        self.update_run_state(&task.background_task_id, state.clone())?;
        self.end_catalog_hold(
            &task.background_task_id,
            effect_id,
            error["provider_code"].as_str(),
        )?;
        remove_refused_send(&self.store, &task.background_task_id, effect_id, now_ms())
            .map_err(crate::effect_dispatch::DispatchError::Executor)?;
        if spending_changed {
            tracing::warn!(%error, "queued worker send stopped before spending approval could be reused");
            return Ok(DispatchOutcome::Terminal {
                error_code: Some(refusal_rule::SPENDING_PLACEMENT_CHANGED.to_owned()),
                error_json: None,
            });
        }
        Ok(DispatchOutcome::Terminal {
            error_code: Some(
                error["provider_code"]
                    .as_str()
                    .unwrap_or("llm_runner_error")
                    .to_owned(),
            ),
            error_json: Some(error.to_string()),
        })
    }

    pub(super) fn settle_worker_spend_evidence(
        &self,
        task: &ManagerTaskRecord,
        effect_id: &str,
        send: &RecordedSend,
        run_id: Option<&str>,
        state: &mut LlmRunnerRunState,
        evidence: super::spend_limit::SpendLimitEvidence,
    ) -> Result<Option<DispatchOutcome>, crate::effect_dispatch::DispatchError> {
        use super::spend_limit::{
            worker_send_refuses_at_limit, SpendLimitEvidence, SpendRestriction, WorkerSpendRefusal,
            SPEND_LIMIT_DECLINED,
        };
        let restriction = match evidence {
            SpendLimitEvidence::MaySwitch(detail) => {
                Some(SpendRestriction::new(&detail.limit, now_ms().max(0) as u64))
            }
            SpendLimitEvidence::CannotSwitch(_) => None,
            SpendLimitEvidence::Declined { .. } => {
                // Do not leave a decline in the queue that can prepare another send.
                state.forget_queued_send(&send.send_id);
                state.forget_queued_send(effect_id);
                state.pending_answer_ids.retain(|id| id != effect_id);
                state.pending_steers.remove(effect_id);
                state.unknown_send_ids.remove(effect_id);
                state.unknown_send_ids.remove(&send.send_id);
                state.worker_spend_refusal = None;
                if let Some(run) = run_id {
                    state.record_failed_admission_run(&send.send_id, run.to_owned());
                }
                super::record_send_refusal(state, &send.send_id, SPEND_LIMIT_DECLINED.into());
                self.update_run_state(&task.background_task_id, state.clone())?;
                self.end_catalog_hold(
                    &task.background_task_id,
                    effect_id,
                    Some(SPEND_LIMIT_DECLINED),
                )?;
                self.drop_kept_send(task, effect_id)?;
                return Ok(Some(DispatchOutcome::Terminal {
                    error_code: Some(SPEND_LIMIT_DECLINED.into()),
                    error_json: Some(
                        json!({"message": super::spend_limit::DECLINED_REQUEST}).to_string(),
                    ),
                }));
            }
            SpendLimitEvidence::NoLimit => return Ok(None),
        };
        if !worker_send_refuses_at_limit(send) {
            return Ok(None);
        }
        state
            .queued_send_ids
            .retain(|id| id != effect_id && id != &send.send_id);
        state.pending_answer_ids.retain(|id| id != effect_id);
        state.pending_steers.remove(effect_id);
        state.unknown_send_ids.remove(effect_id);
        state.unknown_send_ids.remove(&send.send_id);
        if let Some(run) = run_id {
            state.record_failed_admission_run(&send.send_id, run.to_owned());
        }
        state.worker_spend_refusal = Some(WorkerSpendRefusal {
            effect_id: effect_id.into(),
            send_id: send.send_id.clone(),
            run_id: run_id.map(str::to_owned),
            restriction,
        });
        self.update_run_state(&task.background_task_id, state.clone())?;
        Ok(Some(DispatchOutcome::OutcomeUnknown))
    }

    pub(super) fn persist_queued_spending_decline(
        &self,
        effect_id: &str,
        outcome: Option<&DispatchOutcome>,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        use prefrontal_core::effects::{types::IntentOutcome, EffectStore};
        if let Some(DispatchOutcome::Terminal {
            error_code,
            error_json,
        }) = outcome
        {
            if error_code.as_deref() == Some(super::spend_limit::SPEND_LIMIT_DECLINED) {
                self.store
                    .resolve_reconciled_intent(
                        effect_id,
                        &IntentOutcome::Terminal {
                            error_code: error_code.clone(),
                            error_json: error_json.clone(),
                        },
                        now_ms(),
                    )
                    .map_err(|error| {
                        crate::effect_dispatch::DispatchError::Store(error.to_string())
                    })?;
            }
        }
        Ok(())
    }

    pub fn hold_ordered_admission(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        failed_run: &str,
        recorded: &RecordedSend,
        state: &mut super::LlmRunnerRunState,
        error: &Value,
        now: i64,
    ) -> Result<Option<i64>, crate::effect_dispatch::DispatchError> {
        use prefrontal_core::effects::{EffectStatus, EffectStore};
        let Some(body) = super::refusal_rule::admission_run_refusal(error) else {
            return Ok(None);
        };
        if deferred_admission(&body.code)
            && (state.active_run_id.as_deref() == Some(failed_run)
                || state.run_sends.contains_key(failed_run))
        {
            return Ok(None);
        }
        let previous = read_slot_prompt(task).and_then(|queue| {
            queue
                .refused_sends
                .into_iter()
                .find(|send| send.effect_id == effect_id)
        });
        let previous_admission = state.admission_retry_effects.get(&recorded.send_id);
        if !can_retry_send_refusal(&body, previous.as_ref())
            || (body.code == super::session_retention::SESSION_RELEASED
                && previous_admission.is_some_and(|retry| retry.release_retry_scheduled))
        {
            return Ok(None);
        }
        if !self
            .store
            .get_intent(effect_id)
            .map_err(|error| crate::effect_dispatch::DispatchError::Store(error.to_string()))?
            .is_some_and(|intent| {
                matches!(
                    intent.status,
                    EffectStatus::SentPending | EffectStatus::OutcomeUnknown
                )
            })
        {
            return Ok(None);
        }
        let continuation = super::refused_continuation::send_id(effect_id, failed_run);
        if state.send_by_id(&continuation).is_some() {
            // This is the refusal that already sent the prompt out again. Keeping the send a
            // second time would restart the wait and repeat a prompt that may have landed.
            if !state.admission_retry_effects.contains_key(&continuation) {
                let retry = AdmissionRetry::after(
                    state.admission_retry_effects.get(&recorded.send_id),
                    effect_id,
                    now,
                );
                state.admission_retry_effects.insert(continuation, retry);
            }
            state.forget_queued_send(&recorded.send_id);
            return Ok(Some(now.saturating_add(1_000)));
        }
        let mut replay = recorded.clone();
        // The ordered submission already has a terminal receipt. A new wire
        // id is required, but the original durable effect still owns delivery.
        replay.send_id = continuation;
        Arc::make_mut(&mut replay.request)["send_id"] = json!(replay.send_id);
        let Some(retry_at) = retain_refused_send(
            &self.store,
            &task.background_task_id,
            session,
            effect_id,
            replay,
            &body,
            now,
            previous_admission,
        )?
        else {
            return Ok(None);
        };
        if deferred_admission(&body.code) {
            state.pause_first_send_for_vault_retry(&recorded.send_id, now);
        }
        state.forget_queued_send(&recorded.send_id);
        state.forget_queued_send(effect_id);
        state.unknown_send_ids.remove(&recorded.send_id);
        state.unknown_send_ids.remove(effect_id);
        state.pending_steers.remove(effect_id);
        state.pending_answer_ids.retain(|id| id != effect_id);
        Ok(Some(retry_at))
    }
}
