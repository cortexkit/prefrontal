use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::heap_future::heap_future;
use crate::inbox::ask_classification::is_consult_owned_clarification_ask;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::routing_cooldown::RouteCooldownUpdate;
use crate::system_reminder::system_reminder;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry_wait;
use crate::task_lifecycle::broca_resume::broca_interrupt_resume_state;
use crate::task_lifecycle::broca_resume::BROCA_ACTIVE_RUN_KEY;
use crate::task_lifecycle::broca_resume::BROCA_INTERRUPT_RESUME_KEY;
use crate::task_lifecycle::broca_resume::BROCA_REPEAT_WINDOW_MS;
use crate::task_lifecycle::work_delivery_items::split_ask_round_suffix;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_delivery_items::PromptGuard;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_launch_items::repeated_call_last_error;
use crate::task_lifecycle::work_launch_items::ASK_DELIVERY_PASS_LIMIT;
use crate::task_lifecycle::work_launch_items::ASK_OWNER_REVIVAL_GRACE_MS;
use crate::task_lifecycle::work_launch_items::CIRCUIT_BREAKER_TERMINAL_REASON;
use crate::task_lifecycle::work_ports::WorkCx;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::SessionGoneConfirm;
use crate::task_lifecycle::work_recovery_items::retryable_session_error_exhausted_message;
use crate::task_lifecycle::work_recovery_items::session_error_auto_resume_backoff_ms;
use crate::task_lifecycle::work_recovery_items::session_error_auto_resume_state;
use crate::task_lifecycle::work_recovery_items::worker_tool_progress_since;
use crate::task_lifecycle::work_recovery_items::write_session_error_auto_resume_state;
use crate::task_lifecycle::work_recovery_items::BrocaSessionErrorOutcome;
use crate::task_lifecycle::work_recovery_items::ProgressEdit;
use crate::task_lifecycle::work_recovery_items::RetryableResumeWrite;
use crate::task_lifecycle::work_recovery_items::RetryableSessionErrorClass;
use crate::task_lifecycle::work_recovery_items::CAPACITY_ROUTE_COOLDOWN_MS;
use crate::task_lifecycle::work_recovery_items::MAX_PARENT_AWAIT_MS;
use crate::task_lifecycle::work_recovery_items::MAX_PARENT_RENUDGE_ATTEMPTS;
use crate::task_lifecycle::work_recovery_items::PARENT_AWAIT_AFTER_HOLD_MS;
use crate::task_lifecycle::work_recovery_items::PROGRESS_CAS_ATTEMPTS;
use crate::task_lifecycle::work_recovery_items::RESPONSE_DEADLINE_CONTINUATION_PROMPT;
use crate::task_lifecycle::work_recovery_items::RESPONSE_DEADLINE_RESUME_NOTICE;
use crate::task_lifecycle::work_recovery_items::STREAM_CUT_AUTO_RESUME_MAX;
use crate::task_lifecycle::work_recovery_items::STREAM_CUT_CONTINUATION_PROMPT;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::broca_digest_state;
use crate::task_lifecycle::work_session_items::substrate_wait_for_task;
use crate::task_lifecycle::work_session_items::substrate_wait_notice_effect_id;
use crate::task_lifecycle::work_session_items::substrate_wait_notice_text;
use crate::task_lifecycle::work_session_items::write_progress_key;
use crate::task_lifecycle::work_session_items::write_substrate_wait_resumed_state;
use crate::task_lifecycle::work_session_items::write_substrate_wait_state;
use crate::task_lifecycle::work_session_items::BrocaNoticeUrgency;
use crate::task_lifecycle::work_session_items::SubstrateWaitState;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::worker_liveness::service_items::PendingToolIdleArm;
use crate::worker_liveness::service_items::SESSION_ERROR_CONTINUATION_PROMPT;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::ask::types::AskRecipientKind;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::RecordOutcome;
use prefrontal_core::effects::types::EffectIntent;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core::effects::types::IntentOutcome;
use prefrontal_core::effects::types::RecordIntentInput;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::session_status::{CanonicalStatus, WaitingOn};
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::session_notice::permission_gate::PermissionReminderGate;

impl WorkService {
    /// Check actual progress at most once a minute while there is a counted budget
    /// to forgive. Status activity alone would forgive a provider that never did work.
    pub async fn observe_broca_resume_progress(
        &self,
        task: &ManagerTaskRecord,
        status: CanonicalStatus,
        now: i64,
    ) {
        if !runs_on_llm_runner(task) || !status.is_active() {
            return;
        }
        let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
        if resume.count == 0
            || resume
                .last_progress_probe_at
                .is_some_and(|at| now.saturating_sub(at) < 60_000)
        {
            return;
        }
        let messages = tokio::time::timeout(
            Duration::from_secs(2),
            Box::pin(self.liveness_transcript_as(task, "resume_progress")),
        )
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
        resume.observe_progress(&messages, now);
        let _ = self.persist_progress_key(
            &task.background_task_id,
            BROCA_INTERRUPT_RESUME_KEY,
            Some(resume.to_value()),
            now,
        );
    }

    /// Read-modify-write a task row whose writers race on `row_version` (progress_json
    /// bookkeeping above all). Each attempt re-reads the row and asks `edit` what to do with
    /// that fresh copy, so a lost compare-and-set is retried against the concurrent writer's
    /// result instead of overwriting it. Returns `edit`'s value once a write lands or `edit`
    /// declines to write; `None` when the task is missing, the store errors, or every
    /// attempt lost to a concurrent writer.
    pub fn update_progress_with_retry<T>(
        &self,
        task_id: &str,
        now: i64,
        mut edit: impl FnMut(&ManagerTaskRecord) -> ProgressEdit<T>,
    ) -> Option<T> {
        for _ in 0..PROGRESS_CAS_ATTEMPTS {
            // The shared worker reading is revalidated against the store on every call, so
            // each attempt still sees the latest row without re-hydrating an unchanged one.
            let task = self.worker_reads.by_id(&self.ctx.store, task_id).ok()??;
            let (update, value) = match edit(&task.task) {
                ProgressEdit::Done(value) => return Some(value),
                ProgressEdit::Write(update, value) => (update, value),
            };
            match self
                .ctx
                .store
                .update_task_state(task_id, &update, task.row_version, now)
            {
                Ok(TaskCasOutcome::Applied { .. }) => return Some(value),
                Ok(TaskCasOutcome::Lost) => continue,
                Err(_) => return None,
            }
        }
        None
    }

    /// Edit only progress on a running task. A lost CAS retries the edit against
    /// the new document so bookkeeping for other writers is preserved.
    pub fn edit_running_task_progress(
        &self,
        task_id: &str,
        only_with_key: Option<&str>,
        now: i64,
        mut edit: impl FnMut(&mut serde_json::Map<String, Value>) -> bool,
    ) {
        for _ in 0..PROGRESS_CAS_ATTEMPTS {
            let Ok(Some((progress, version))) = self
                .ctx
                .store
                .running_task_progress_version(task_id, only_with_key)
            else {
                return;
            };
            let mut progress = progress
                .and_then(|raw| serde_json::from_str(&raw).ok())
                .unwrap_or_default();
            if !edit(&mut progress) {
                return;
            }
            let update = TaskStateUpdate {
                progress_json: Some(Value::Object(progress).to_string()),
                ..Default::default()
            };
            if !matches!(
                self.ctx
                    .store
                    .update_task_state(task_id, &update, version, now),
                Ok(TaskCasOutcome::Lost)
            ) {
                return;
            }
        }
    }

    /// Compare-and-set one top-level key of a still-running task's progress_json (None removes
    /// it). Returns whether the value is already current or the write landed.
    pub fn persist_progress_key(
        &self,
        task_id: &str,
        key: &str,
        value: Option<Value>,
        now: i64,
    ) -> bool {
        if key == BROCA_ACTIVE_RUN_KEY {
            return self
                .ctx
                .store
                .persist_task_active_run(task_id, value.as_ref(), now)
                .unwrap_or(false);
        }
        self.update_progress_with_retry(task_id, now, |task| {
            if task.task_state.as_deref() != Some("running") {
                return ProgressEdit::Done(false);
            }
            let progress = write_progress_key(task.progress_json.as_deref(), key, value.clone());
            if task.progress_json.as_deref() == Some(progress.as_str()) {
                return ProgressEdit::Done(true);
            }
            ProgressEdit::progress(progress, true)
        })
        .unwrap_or(false)
    }

    /// Store or clear (None) the held launch of a task core has not launched yet:
    /// the progress key `masonAccountLaunchWait` that queue recovery reads back
    /// after a restart and that the queue re-selects at its retry time.
    /// [`Self::persist_progress_key`] writes running rows only, so a pending
    /// launch needs this writer. Any other row is refused and returns false.
    pub fn persist_launch_hold(&self, task_id: &str, value: Option<Value>, now: i64) -> bool {
        self.update_progress_with_retry(task_id, now, |task| {
            let unlaunched = task.task_state.as_deref() == Some("pending")
                && task.session_id.is_none()
                && task.started_at.is_none()
                && task.finalized_at.is_none();
            if !unlaunched {
                return ProgressEdit::Done(false);
            }
            let progress = write_progress_key(
                task.progress_json.as_deref(),
                "masonAccountLaunchWait",
                value.clone(),
            );
            if task.progress_json.as_deref() == Some(progress.as_str()) {
                return ProgressEdit::Done(true);
            }
            ProgressEdit::progress(progress, true)
        })
        .unwrap_or(false)
    }

    /// Dispatch held messages after a status read says the run is no longer paused.
    /// Reuse each message's effect id so an earlier refusal is replaced by its delivery
    /// outcome in the ledger rather than creating a second delivery intent.
    pub async fn flush_held_broca_sends(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        status: CanonicalStatus,
        now: i64,
    ) -> bool {
        if self.worker_is_paused(&task.background_task_id) {
            return false;
        }
        let Ok(Some(fresh)) = self
            .worker_reads
            .by_id(&self.ctx.store, &task.background_task_id)
        else {
            return false;
        };
        if fresh.task_state.as_deref() != Some("running") {
            return false;
        }
        let held = fresh.state.held_sends.clone();
        if held.is_empty() {
            return false;
        }
        let session = fresh.session_id.as_deref().unwrap_or_default();
        if self
            .observe_substrate_wait(ports, &fresh, session, status, None, now)
            .await
        {
            return true;
        }
        for message in held {
            let provider = fresh.owner_provider_id.clone().unwrap_or_default();
            let ask_revision = message.payload.get("ask_revision").and_then(Value::as_i64);
            let ask_id = message
                .payload
                .get("ask_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let input = EffectDispatchInput {
                effect_id: message.effect_id.clone(),
                task_id: Some(fresh.background_task_id.clone()),
                effect_type: "prompt_session".into(),
                target_session: fresh.session_id.clone(),
                owner_provider: provider.clone(),
                transport: Some("in_process".into()),
                payload: message.payload,
                reconcile_deadline: None,
            };
            #[cfg(any(test, feature = "test-support"))]
            let scripted = self.dispatch_outcome_override.lock().unwrap().clone();
            #[cfg(any(test, feature = "test-support"))]
            let result = match scripted {
                Some(outcome) => self.dispatch_scripted_effect(input, outcome).await,
                None => ports.dispatch_effect(&provider, input).await,
            };
            #[cfg(not(any(test, feature = "test-support")))]
            let result = ports.dispatch_effect(&provider, input).await;
            if matches!(&result, Ok(outcome @ DispatchOutcome::Result { .. }) if !crate::effect_dispatch::answer_delivery_pending(outcome))
            {
                self.mark_held_ask_answer_delivered(
                    &message.effect_id,
                    ask_id.as_deref(),
                    ask_revision,
                    now_ms(),
                );
                if crate::test_mode::active() {
                    if let Ok(Some(task)) = self.ctx.store.get_task(&fresh.background_task_id) {
                        let mut state = parse_llm_runner_run_state(&task);
                        state
                            .held_sends
                            .retain(|held| held.effect_id != message.effect_id);
                        let _ = self.ctx.store.set_task_substrate_run_json(
                            &task.background_task_id,
                            serde_json::to_string(&state).ok().as_deref(),
                            now_ms(),
                        );
                    }
                }
            } else {
                // Stop dispatching further messages on another pause or an ambiguous send.
                // The executor records the refusal or retains the send id for reconciliation.
                break;
            }
        }
        true
    }

    /// Re-send the worker's recorded Broca send (same send id, same request bytes), which is
    /// the only call that resumes a run Broca paused. Returns the send id that was re-sent.
    pub async fn resend_paused_substrate_send(
        &self,
        _ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Result<String, String> {
        let state = parse_llm_runner_run_state(task);
        let run_id = state
            .current_run_id()
            .ok_or("the task has no current Broca run")?;
        let root = task_project_root(&self.ctx.project_root, task);
        let recorded = state.send_for_run(&root, session_id, run_id).cloned()
            .ok_or_else(|| format!("the exact admitting send for {run_id} is not recorded; cannot safely resume it"))?;
        #[cfg(any(test, feature = "test-support"))]
        if let Some(log) = _ports
            .llm_runner_resend_log()
            .lock()
            .expect("llm runner resend log poisoned")
            .as_mut()
        {
            log.push(recorded.clone());
            return Ok(recorded.send_id);
        }
        let consumer = Box::pin(self.llm_runner_consumer_for_session(session_id))
            .await
            .map_err(|error| error.message)?;
        self.llm_runner_effect_executor(consumer)
            .resend_recorded_send(session_id, &recorded)
            .await?;
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] re-sent auth-paused Broca send {} for task {} to resume its run",
            recorded.send_id, task.background_task_id
        );
        Ok(recorded.send_id)
    }

    /// Edit an auth wait without overwriting a concurrent change to its resend clock.
    pub(super) fn edit_auth_resend(
        &self,
        id: &str,
        expected: &SubstrateWaitState,
        now: i64,
        edit: impl Fn(&mut SubstrateWaitState),
    ) -> bool {
        self.update_progress_with_retry(id, now, |task| {
            let Some(mut current) = substrate_wait_for_task(task) else {
                return ProgressEdit::Done(false);
            };
            if task.task_state.as_deref() != Some("running")
                || current.on != expected.on
                || current.run_id != expected.run_id
                || current.since != expected.since
                || current.resend_attempts != expected.resend_attempts
                || current.last_resend_at != expected.last_resend_at
                || current.owner_resend_at != expected.owner_resend_at
            {
                return ProgressEdit::Done(false);
            }
            edit(&mut current);
            ProgressEdit::progress(
                write_substrate_wait_state(task.progress_json.as_deref(), Some(&current)),
                true,
            )
        })
        .unwrap_or(false)
    }

    /// Restore the queue position of a held prompt without counting a paused worker as running.
    pub fn restore_queued_auth_resend(&self, task: &ManagerTaskRecord) -> bool {
        let Some(at) = substrate_wait_for_task(task)
            .filter(|wait| wait.on == WaitingOn::AuthRequired)
            .and_then(|wait| wait.owner_resend_at)
        else {
            return false;
        };
        {
            let mut clock = self.queue_clock.lock().expect("queue clock poisoned");
            *clock = (*clock).max(at);
        }
        self.queued.lock().expect("queued poisoned").insert(
            task.background_task_id.clone(),
            QueuedTask::for_auth_resend(task, at),
        );
        true
    }

    /// Retry the paused run's send on behalf of its parent session, in arrival order with launches.
    pub(super) fn promote_auth_resend(
        self: &Arc<Self>,
        ports: &Arc<dyn WorkPorts>,
        id: &str,
        queued: &QueuedTask,
    ) -> bool {
        if !self
            .slot_guards
            .lock()
            .expect("slot_guards poisoned")
            .contains_key(id)
            && !self.place_in_reach(id, queued)
        {
            return false;
        }
        if !self
            .prompts_in_flight
            .lock()
            .expect("prompts_in_flight poisoned")
            .insert(id.to_owned())
        {
            return false;
        }
        let guard = PromptGuard {
            set: Arc::clone(&self.prompts_in_flight),
            task_id: id.to_owned(),
        };
        let forget = || {
            let mut queue = self.queued.lock().expect("queued poisoned");
            if queue.get(id) == Some(queued) {
                queue.remove(id);
            }
        };
        let Ok(task) = self.ctx.store.get_task(id) else {
            return false;
        };
        let Some(task) = task.filter(|task| task.task_state.as_deref() == Some("running")) else {
            forget();
            return false;
        };
        let Some(wait) = substrate_wait_for_task(&task).filter(|wait| {
            wait.on == WaitingOn::AuthRequired && wait.owner_resend_at == Some(queued.queued_at)
        }) else {
            forget();
            return false;
        };
        let now = now_ms();
        if self.worker_is_paused(id) {
            if self.edit_auth_resend(id, &wait, now, |wait| wait.owner_resend_at = None) {
                forget();
            }
            return false;
        }
        if !self.reserve_revival_slot(id, queued) {
            return false;
        }
        if !self.edit_auth_resend(id, &wait, now, |wait| {
            wait.owner_resend_at = None;
            wait.last_resend_at = Some(now);
        }) {
            return false;
        }
        forget();
        let rt = Arc::clone(self);
        let ports = Arc::clone(ports);
        tokio::spawn(async move {
            let _guard = guard;
            let session_id = task.session_id.as_deref().unwrap_or_default();
            if let Err(error) = rt
                .resend_paused_substrate_send(ports.as_ref(), &task, session_id)
                .await
            {
                let task_id = &task.background_task_id;
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: owner-prompted resend of the auth-paused Broca send for task {task_id} failed: {error}");
            }
        });
        true
    }

    /// Compare-and-set the `substrateWait` record (None removes it) on a still-running task,
    /// dropping any remembered earlier wait.
    pub fn persist_substrate_wait(
        &self,
        task_id: &str,
        state: Option<&SubstrateWaitState>,
        now: i64,
    ) -> bool {
        self.persist_substrate_wait_records(task_id, state, None, now)
    }

    /// Compare-and-set both wait records on a still-running task: the current wait
    /// (`substrateWait`) and the auth wait remembered after the run last left it.
    pub fn persist_substrate_wait_records(
        &self,
        task_id: &str,
        state: Option<&SubstrateWaitState>,
        resumed: Option<(&SubstrateWaitState, i64)>,
        now: i64,
    ) -> bool {
        self.update_progress_with_retry(task_id, now, |task| {
            if task.task_state.as_deref() != Some("running") {
                return ProgressEdit::Done(false);
            }
            let progress = write_substrate_wait_resumed_state(
                Some(&write_substrate_wait_state(
                    task.progress_json.as_deref(),
                    state,
                )),
                resumed,
            );
            if task.progress_json.as_deref() == Some(progress.as_str()) {
                ProgressEdit::Done(true)
            } else {
                ProgressEdit::progress(progress, true)
            }
        })
        .unwrap_or(false)
    }

    /// File one parent notice that a child is parked until a person acts. Once
    /// the inbox accounts for it, the source stops retrying and leaves delivery
    /// to the scheduler.
    pub async fn send_substrate_wait_notice(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        state: &SubstrateWaitState,
    ) -> bool {
        let Some(parent_session_id) = task
            .parent_session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            return true;
        };
        let parent_provider = task
            .parent_provider_id
            .as_deref()
            .or(task.owner_provider_id.as_deref())
            .unwrap_or("");
        if parent_provider.is_empty() {
            return false;
        }
        let (target_is_subagent, transport) =
            match ports.classify_prompt_target(parent_session_id, Some(task)) {
                Ok(target) => target,
                Err(error) => {
                    ports.log_prompt_target_classification_skip(
                        "substrate wait notice",
                        parent_session_id,
                        &error,
                    );
                    return false;
                }
            };
        let text = system_reminder(&substrate_wait_notice_text(&task.background_task_id, state));
        let mut payload = json!({
            "target_session_id": parent_session_id,
            "no_reply": false,
            "source_task_id": task.background_task_id,
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "substrate_wait": state.on.as_str(),
            "substrate_wait_source": {"on":state.on.as_str(),"runId":state.run_id,"since":state.since},
            "worker_run": task.started_at.unwrap_or(task.time_created),
            "parts": [{ "type": "text", "text": text }],
        });
        if let Some(agent) = task.parent_agent.as_deref() {
            payload["agent"] = json!(agent);
        }
        crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "launch_refusal_notice",
            &substrate_wait_notice_effect_id(&task.background_task_id, state),
            Some(&task.background_task_id),
            parent_session_id,
            &payload,
            now_ms(),
        )
    }

    /// Confirm whether a session that vanished or reported a crash is truly terminal. OpenCode hosts
    /// expose a session-existence probe; Broca sessions are confirmed by re-reading the engine's
    /// authoritative run status once.
    pub async fn confirm_session_gone(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
    ) -> SessionGoneConfirm {
        if is_substrate_owner(provider_id).is_some() {
            let task = match self.ctx.store.get_task_by_session(session_id) {
                Ok(Some(task)) => task,
                Ok(None) => return SessionGoneConfirm::Gone,
                Err(_) => return SessionGoneConfirm::Unconfirmed,
            };
            return match Box::pin(self.llm_runner_status_for_task(ports, &task, session_id)).await {
                Ok(Some(CanonicalStatus::Terminal { .. })) => SessionGoneConfirm::Gone,
                Ok(Some(_)) => SessionGoneConfirm::StillExists,
                Ok(None) => SessionGoneConfirm::Gone,
                Err(_) => SessionGoneConfirm::Unconfirmed,
            };
        }
        SessionGoneConfirm::Unconfirmed
    }

    /// Reset a session's consecutive-missed-poll counter (it reappeared / still exists).
    pub fn reset_missed_polls(&self, session_id: &str) {
        if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
            c.absent_sweeps = 0;
        }
    }

    pub async fn revive_dead_owner_parent_answers(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        now: i64,
    ) {
        let asks = match self.ctx.store.next_parent_revival_page(now) {
            Ok(asks) => asks,
            Err(e) => {
                eprintln!("[ask] list_answered_parent_revival_candidates failed: {e}");
                return;
            }
        };
        for ask in asks {
            let Some(task_id) = ask.task_id.as_deref() else {
                continue;
            };
            // Consult-owned asks (owner-loop escalations, spec clarifies) are
            // consumed by the durable consult drive: their task_id is a consult
            // id, not a background task, so a revival prompt is guaranteed
            // not_found - and claiming it would blind the drive to an answer that
            // may already have delivered. Leave these asks for the consult drive.
            if is_consult_owned_clarification_ask(&ask) {
                continue;
            }
            if ask
                .owner_instance_id
                .as_deref()
                .is_some_and(|owner| self.ask_owner_provider_is_live(owner, now))
            {
                continue;
            }

            self.recover_parent_answer_unit(ports.clone(), &ask, task_id)
                .await;
        }
    }

    pub fn mark_held_ask_answer_delivered(
        &self,
        effect_id: &str,
        ask_id: Option<&str>,
        revision: Option<i64>,
        at: i64,
    ) {
        if let Some(suffix) = effect_id.strip_prefix("ask-answer-") {
            let request_id = ask_id.unwrap_or_else(|| {
                if revision.is_some() {
                    split_ask_round_suffix(suffix).0
                } else {
                    suffix
                }
            });
            let result = self
                .ctx
                .store
                .mark_consumed_at_revision(request_id, at, revision)
                .and_then(|_| match self.ctx.store.get(request_id) {
                    Ok(Some(ask)) if ask.canceled_at.is_some() => self
                        .ctx
                        .store
                        .mark_operator_dismissal_delivered_at_revision(request_id, at, revision),
                    Ok(_) => self
                        .ctx
                        .store
                        .mark_answer_delivered_at_revision(request_id, at, revision),
                    Err(error) => Err(error),
                });
            if let Err(error) = result {
                eprintln!("[ask] mark held answer delivered failed for {request_id}: {error}");
            }
        }
    }

    pub fn ask_owner_provider_is_live(&self, provider_id: &str, now: i64) -> bool {
        if is_substrate_owner(provider_id).is_some() {
            return true;
        }
        match self.ctx.store.ask_owner_boot_grace_active(provider_id, now) {
            Ok(true) => return true,
            Ok(false) => {}
            Err(error) => {
                eprintln!("[ask] boot grace lookup failed for {provider_id}: {error}");
                return true;
            }
        }
        match AskStore::owner_lease_expires_at(self.ctx.store.as_ref(), provider_id) {
            Ok(Some(expires_at)) => expires_at.saturating_add(ASK_OWNER_REVIVAL_GRACE_MS) > now,
            Ok(None) => false,
            Err(e) => {
                eprintln!("[ask] owner lease lookup failed for {provider_id}: {e}");
                true
            }
        }
    }

    /// Record an idempotent session abort, dispatch a newly armed intent, and return the durable
    /// disposition. Callers can defer their follow-up prompt until the returned intent has settled.
    pub async fn record_and_dispatch_session_abort(
        &self,
        ports: &dyn WorkPorts,
        effect_id: String,
        task_id: &str,
        session_id: &str,
        provider_id: &str,
        run_id: Option<&str>,
    ) -> Result<EffectIntent, String> {
        let mut payload = json!({ "target_session_id": session_id });
        if let Some(run_id) = run_id {
            payload["run_id"] = json!(run_id);
        }
        let spec = self
            .finalization_intent(
                effect_id.clone(),
                "abort_session",
                session_id,
                provider_id,
                "in_process",
                payload.to_string(),
            )
            .await
            .map_err(|error| error.message)?;
        let recorded = self
            .ctx
            .store
            .record_intent(
                &RecordIntentInput {
                    effect_id: spec.effect_id,
                    task_id: Some(task_id.to_string()),
                    effect_type: spec.effect_type,
                    target_session: spec.target_session,
                    owner_provider: spec.owner_provider,
                    intent_epoch: spec.intent_epoch,
                    transport: spec.transport,
                    payload_json: spec.payload_json,
                    reconcile_deadline: spec.reconcile_deadline,
                },
                now_ms(),
            )
            .map_err(|error| format!("abort intent record failed: {error}"))?;
        if let RecordOutcome::Armed(intent) = recorded {
            #[cfg(any(test, feature = "test-support"))]
            let scripted_outcome = {
                self.dispatch_outcome_override
                    .lock()
                    .expect("dispatch outcome override poisoned")
                    .clone()
            };
            #[cfg(any(test, feature = "test-support"))]
            if let Some(outcome) = scripted_outcome {
                let outcome = match outcome {
                    DispatchOutcome::Result { result_json } => {
                        IntentOutcome::Completed { result_json }
                    }
                    DispatchOutcome::OutcomeUnknown => IntentOutcome::OutcomeUnknown,
                    DispatchOutcome::Deferred { .. } => {
                        unreachable!("abort sends do not wait for steering discovery")
                    }
                    DispatchOutcome::WaitingOnRun { run_id } => {
                        IntentOutcome::WaitingOnRun { run_id }
                    }
                    DispatchOutcome::NotSent
                    | DispatchOutcome::RunnerNotSent
                    | DispatchOutcome::SteerTransportNotSent => IntentOutcome::NotSent,
                    DispatchOutcome::Terminal {
                        error_code,
                        error_json,
                    } => IntentOutcome::Terminal {
                        error_code,
                        error_json,
                    },
                };
                let _ = self.ctx.store.settle_intent(
                    &intent.effect_id,
                    intent.intent_epoch,
                    &outcome,
                    now_ms(),
                );
            } else {
                ports.dispatch_recorded_intent_by_owner(&intent).await;
            }
            #[cfg(not(any(test, feature = "test-support")))]
            ports.dispatch_recorded_intent_by_owner(&intent).await;
        }
        self.ctx
            .store
            .get_intent(&effect_id)
            .map_err(|error| format!("abort intent read failed: {error}"))?
            .ok_or_else(|| "abort intent was missing after eager dispatch".to_string())
    }

    /// Recover the durable answer unit without taking delivery or consumption
    /// ownership away from a live tool result or a legacy receipt.
    pub async fn recover_parent_answer_unit(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        ask: &AskRequest,
        task_id: &str,
    ) {
        if self.worker_is_paused(task_id) {
            return;
        }
        let Some(_gate) = ports.try_lock_broca_ask_delivery(&ask.request_id) else {
            return;
        };
        if let Err(error) = self
            .ctx
            .store
            .inbox_arm_ask_message(&ask.request_id, now_ms())
        {
            eprintln!(
                "[ask] recover parent answer {} failed: {error}",
                ask.request_id
            );
        }
    }

    pub async fn deliver_answered_llm_runner_parent_asks(&self, cx: &WorkCx<'_>, now: i64) {
        let ports = cx.ports;
        if let Err(error) = self.ctx.store.inbox_retire_undeliverable_ask_answers(now) {
            eprintln!("[ask] retire undeliverable parent answers failed: {error}");
            return;
        }
        // Only Pi and Broca asks are delivered here. Reading every answered parent
        // ask let older OpenCode rows, which this pass skips and never marks
        // delivered, fill the page, so a newer Pi answer was never reached.
        let asks = match AskStore::list_answered_substrate_parent_asks(
            self.ctx.store.as_ref(),
            ASK_DELIVERY_PASS_LIMIT,
        ) {
            Ok(asks) => asks,
            Err(e) => {
                eprintln!("[ask] list answered parent asks failed: {e}");
                return;
            }
        };
        let task_ids: Vec<String> = asks.iter().filter_map(|ask| ask.task_id.clone()).collect();
        let task_cache: HashMap<String, ManagerTaskRecord> = self
            .ctx
            .store
            .live_task_projections_by_ids(&task_ids)
            .unwrap_or_default()
            .into_iter()
            .map(|task| (task.background_task_id.clone(), task))
            .collect();
        for ask in asks {
            if ask.recipient_kind != AskRecipientKind::ParentSession {
                continue;
            }
            if self
                .ctx
                .store
                .is_held_worker_ask(&ask.request_id)
                .unwrap_or(true)
            {
                continue;
            }
            let Ok(Some((ask, _))) = ports.ask_delivery_snapshot(&ask) else {
                continue;
            };
            if ask.answered_at.is_none() || ask.canceled_at.is_some() {
                continue;
            }
            let Some(task_id) = ask.task_id.as_deref() else {
                continue;
            };
            // A paused worker holds its answer until resume: nothing is armed.
            if self.worker_is_paused(task_id) {
                continue;
            }
            let Some(task) = task_cache.get(task_id).cloned() else {
                continue;
            };
            if !runs_on_llm_runner(&task) {
                continue;
            }
            // A mason that never confirmed a loaded plan cannot take a send, so
            // its answer is not armed for delivery.
            if let Some(reason) = crate::llm_runner_consumer::mason_plan_wake_refusal(
                &task,
                self.ctx
                    .store
                    .work_item_for_execution(&task.background_task_id)
                    .ok()
                    .flatten()
                    .as_deref(),
            ) {
                eprintln!("[ask] parent answer {} refused: {reason}", ask.request_id);
                continue;
            }
            // A live ask call owns first delivery until it times out or is
            // cancelled. Re-read under the shared gate: the page above may have
            // been fetched before a tool reply consumed the answer.
            let Some(_delivery_guard) = ports.try_lock_broca_ask_delivery(&ask.request_id) else {
                continue;
            };
            if !matches!(AskStore::get(self.ctx.store.as_ref(), &ask.request_id), Ok(Some(current))
                if current.consumed_at.is_none() && current.canceled_at.is_none())
            {
                continue;
            }
            // The inbox delivers the armed answer to the worker's run; only the
            // landing consumes it.
            if let Err(error) = self.ctx.store.inbox_arm_ask_message(&ask.request_id, now) {
                eprintln!(
                    "[ask] record parent answer {} failed: {error}",
                    ask.request_id
                );
            }
        }
    }

    /// Ask clocks advance only outside the target head's DND intervals, and the
    /// response deadline only while the computer is awake. A held reminder
    /// can be replaced and doesn't count as another delivered attempt.
    pub async fn run_parent_renudge(&self, ports: &dyn WorkPorts, now: i64) {
        // The page leaves out paused workers and moves on over every other question that can't
        // move yet, so none of them keeps a later one from its reminder or deadline.
        let asks = match self
            .ctx
            .store
            .next_parent_reminder_page(ASK_DELIVERY_PASS_LIMIT)
        {
            Ok(asks) => asks,
            Err(error) => {
                eprintln!("[ask] parent reminder page failed: {error}");
                return;
            }
        };
        let asleep = self.awake.sleeps(now);
        for ask in asks {
            if ask
                .task_id
                .as_deref()
                .is_some_and(|id| self.worker_is_paused(id))
            {
                continue;
            }
            if !is_consult_owned_clarification_ask(&ask) {
                if let Some(task_id) = ask.task_id.as_deref() {
                    match self.ctx.store.task_state(task_id) {
                        Ok(Some(Some(state))) if state.starts_with("detached") => continue,
                        Ok(Some(Some(state))) if is_terminal_state_token(&state) => {
                            let _ = AskStore::mark_canceled_for_task(
                                self.ctx.store.as_ref(),
                                task_id,
                                now,
                            );
                            continue;
                        }
                        Ok(None) => {
                            let _ = AskStore::mark_canceled_for_task(
                                self.ctx.store.as_ref(),
                                task_id,
                                now,
                            );
                            continue;
                        }
                        Err(_) => continue,
                        _ => {}
                    }
                }
            }
            let Ok(clock) = self
                .ctx
                .store
                .inbox_ask_clock(&ask.request_id, now, &asleep)
            else {
                continue;
            };
            // The deadline and reminder-attempt caps run only after the parent was
            // first shown the question, on the clock without DND and sleep. Consult-owned
            // clarification asks have their own cap/assumption lifecycle in the
            // durable spec drive, so this sweep may remind their parent but never
            // cancels them.
            if !is_consult_owned_clarification_ask(&ask)
                && ask.purpose != AskPurpose::ToolPermission
                && !self
                    .ctx
                    .store
                    .is_held_worker_ask(&ask.request_id)
                    .unwrap_or(true)
            {
                let over = clock
                    .delivered_age_ms
                    .is_some_and(|age| age >= MAX_PARENT_AWAIT_MS)
                    || (clock.delivered_age_ms.is_some()
                        && ask.renudge_attempts.unwrap_or(0) >= MAX_PARENT_RENUDGE_ATTEMPTS);
                if over && !self.parent_could_not_work_lately(&ask, now) {
                    self.cancel_pending_parent_ask_and_wake(ports, &ask, now)
                        .await;
                    continue;
                }
            }
            match ports.permission_ask_reminder_gate(&ask) {
                PermissionReminderGate::Moot => continue,
                PermissionReminderGate::Remind => {}
            }
            if !clock.due || clock.held {
                continue;
            }
            if let Err(error) = self
                .ctx
                .store
                .inbox_record_ask_wake(&ask.request_id, now, true)
            {
                eprintln!("[ask] record reminder {} failed: {error}", ask.request_id);
            }
        }
    }

    /// Whether the parent can't work now, or could again only for less than an hour. A wait for
    /// an account, a hold on its deliveries or an outage can last longer than the whole
    /// deadline, and the worker would then go on without an answer that nobody could give.
    fn parent_could_not_work_lately(&self, ask: &AskRequest, now: i64) -> bool {
        match self.ctx.store.ask_parent_held_until(&ask.request_id, now) {
            Ok(held) => held.is_some_and(|until| {
                self.awake.awake_between(until, now) < PARENT_AWAIT_AFTER_HOLD_MS
            }),
            Err(error) => {
                eprintln!(
                    "[ask] holds of the parent of {} unread: {error}",
                    ask.request_id
                );
                true
            }
        }
    }

    pub async fn cancel_pending_parent_ask_and_wake(
        &self,
        ports: &dyn WorkPorts,
        ask: &AskRequest,
        now: i64,
    ) {
        if let Err(error) = ports.classify_prompt_target(&ask.asker_session_id, None) {
            ports.log_prompt_target_classification_skip(
                "parent ask cancellation",
                &ask.asker_session_id,
                &error,
            );
            return;
        }
        let _canceled = match ask.task_id.as_deref() {
            Some(task_id) => {
                AskStore::mark_pending_canceled_for_task(self.ctx.store.as_ref(), task_id, now)
                    .unwrap_or_default()
            }
            None => AskStore::mark_pending_canceled_by_request_id(
                self.ctx.store.as_ref(),
                &ask.request_id,
                now,
            )
            .ok()
            .flatten()
            .into_iter()
            .collect(),
        };
        // A worker learns about the cancellation through its held ask call, which
        // observes it directly, so nothing is sent into its session here.
    }

    /// Returns whether THIS call terminalized. Every terminal routed here is a FAILURE outcome
    /// (the parent-notify carries the failure reason); this is the invariant the drain and
    /// cascade callers rely on, enforced by each caller passing a failure reason (not a struct flag).
    /// Every terminal drain (circuit breaker, session error, stall, crash, zombie, or deleted
    /// cascade) goes through `finalize_terminal` like completion. A failed child durably aborts
    /// its runner and wakes its parent with the failure reason, so the parent does not block
    /// forever. Only an applied terminal CAS releases the slot and clears candidacy; a lost
    /// CAS, an illegal transition from completing, or a store error owns neither cleanup.
    pub async fn terminalize_session(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
    ) -> bool {
        self.terminalize_session_failure(
            ports,
            session_id,
            event,
            terminal_reason,
            last_error,
            None,
        )
        .await
    }

    pub(super) async fn terminalize_session_failure(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        run_failure: Option<Box<super::run_failure::RunFailure>>,
    ) -> bool {
        if self.worker_session_is_paused(session_id) {
            return false;
        }
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        if (event == TaskTransitionEvent::SessionMissing || terminal_reason == "session_deleted")
            && Box::pin(self.try_complete_declared_runner_gone(ports, &task, session_id)).await
        {
            return true;
        }
        let earlier = (terminal_reason == "session_error")
            .then(|| self.earlier_refusal(&task))
            .flatten();
        let (terminal_reason, last_error) = match &earlier {
            Some(refusal) => match self.record_policy_refusal(&task, refusal) {
                Ok(()) => (
                    prefrontal_core::manager::provider_policy::PROVIDER_POLICY_REFUSAL,
                    Some(format!(
                        "provider_policy_refusal: provider {}: {} in run (an earlier one). The worker went on and then ended with: {}",
                        refusal.provider,
                        refusal.provider_code,
                        last_error.as_deref().unwrap_or("an error without a message")
                    )),
                ),
                Err(error) => {
                    tracing::warn!(%error, "could not record an earlier provider refusal");
                    (terminal_reason, last_error)
                }
            },
            None => (terminal_reason, last_error),
        };
        // Recovery handlers call this from many sites in one poll frame each. Building the
        // terminal transition through heap_future keeps this future, and so each of their
        // stack slots for it, small.
        heap_future(|| {
            self.finalize_runner_failure(
                ports,
                &task,
                event,
                terminal_reason,
                last_error,
                false,
                run_failure.as_deref(),
            )
        })
        .await
        .unwrap_or(false)
    }

    /// Stop every worker that is stuck on one tool call. It ends with an error, so its
    /// parent can bring it back with a follow-up prompt, and the last error names the
    /// call it repeated.
    pub async fn drain_tripped_breakers(&self, ports: &dyn WorkPorts) {
        let stuck: Vec<(String, String)> = {
            let map = crate::session_lock!(self.candidacy, Candidacy);
            map.iter()
                .filter_map(|(s, c)| Some((s.clone(), c.repeated_calls.stuck()?.to_owned())))
                .collect()
        };
        for (session_id, repetition) in stuck {
            // A repetition counted in an earlier run of a revived task says nothing about the current
            // run: reseed the candidacy for this run instead of stopping the new worker.
            if let Ok(Some(task)) = self.ctx.store.get_task_by_session(&session_id) {
                if self.reseed_candidacy_from_earlier_run(&session_id, &task) {
                    continue;
                }
            }
            // The abort is now DURABLE inside finalize_terminal (an abort_session intent +
            // eager dispatch), so this only ends the task: the stuck worker is
            // aborted by the shared core (and the reconciler if the eager dispatch is lost).
            let _ = self
                .terminalize_session(
                    ports,
                    &session_id,
                    TaskTransitionEvent::CircuitBreakerTrip,
                    CIRCUIT_BREAKER_TERMINAL_REASON,
                    Some(repeated_call_last_error(&repetition)),
                )
                .await;
        }
    }

    /// Terminalize any session that recorded a terminal error from a `session_error`
    /// event (Running --SessionError--> Error). Drains pending_error. Capacity and
    /// allowlisted transport failures may auto-resume instead of terminalizing (bounded).
    pub async fn drain_pending_errors(&self, ports: &dyn WorkPorts) {
        let errored: Vec<(String, String)> = {
            let map = crate::session_lock!(self.candidacy, Candidacy);
            map.iter()
                .filter_map(|(sid, c)| c.pending_error.clone().map(|e| (sid.clone(), e)))
                .collect()
        };
        let now = now_ms();
        for (session_id, error) in errored {
            self.handle_session_error_terminal(ports, &session_id, Some(error), true, now)
                .await;
        }
    }

    /// Classify a `session_error` and either auto-resume a retryable delivery failure or
    /// terminalize it. `new_occurrence` is true for a live pending_error drain (a fresh host
    /// event) and false for a transcript re-scan that may already have been handled.
    pub async fn handle_session_error_terminal(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        error: Option<String>,
        new_occurrence: bool,
        now: i64,
    ) -> bool {
        // OpenCode's asynchronous prompt endpoint acknowledges receipt before constructing
        // the user message. Nonfatal plugin-load failures can leave the requested agent
        // undefined when that construction runs. Within two minutes of dispatching the
        // initial prompt, name the construction failure and suggest checking plugin loading;
        // UnknownError alone proves neither a missing agent nor a core restart.
        let rejected_user_message = error.as_deref().is_some_and(|text| {
            text.starts_with("UnknownError:") && text.contains("SessionPrompt.createUserMessage")
        });
        let fresh_initial_prompt = rejected_user_message
            && self
                .ctx
                .store
                .get_task_by_session(session_id)
                .ok()
                .flatten()
                .and_then(|task| {
                    self.ctx
                        .store
                        .get_intent(&format!("initial-prompt-{}", task.background_task_id))
                        .ok()
                        .flatten()
                })
                .is_some_and(|intent| {
                    now >= intent.created_at && now - intent.created_at <= 120_000
                });
        let error = if fresh_initial_prompt {
            Some("host rejected user-message construction shortly after the initial prompt; the worker host's plugin may have failed to load, see 'failed to load plugin' in the OpenCode log".to_string())
        } else {
            error
        };
        // A Broca worker's session error is only the stream's summary of a run that ended;
        // the run's own status names the provider error behind it.
        let (error, class, response_deadline, run_failure) = match self
            .broca_session_error(ports, session_id, error, now)
            .await
        {
            BrocaSessionErrorOutcome::Handled { terminal } => return terminal,
            BrocaSessionErrorOutcome::Continue {
                error,
                class,
                response_deadline,
                run_failure,
            } => (error, class, response_deadline, run_failure),
        };
        let error_text = error.clone().unwrap_or_default();
        let Some(class) = class else {
            // A launch-time getModel failure is a route refusal, not a dead
            // task. The host's advertised model list can include a route whose
            // per-directory provider lookup is interrupted, so a table check
            // before launch would still admit it. Exclude the route, tell
            // routing the decision failed, and prompt the next candidate.
            if new_occurrence
                && self
                    .refuse_unresolved_model_route(ports, session_id, &error_text, now)
                    .await
            {
                return false;
            }
            return self
                .terminalize_session_failure(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    "session_error",
                    error,
                    run_failure,
                )
                .await;
        };

        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        self.resume_retryable_run_error(
            ports,
            &task,
            session_id,
            error,
            class,
            response_deadline,
            run_failure,
            new_occurrence,
            now,
        )
        .await
    }

    pub async fn resume_retryable_session_error(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        error: Option<String>,
        class: RetryableSessionErrorClass,
        response_deadline: bool,
        new_occurrence: bool,
        now: i64,
    ) -> bool {
        self.resume_retryable_run_error(
            ports,
            task,
            session_id,
            error,
            class,
            response_deadline,
            None,
            new_occurrence,
            now,
        )
        .await
    }

    /// Apply the durable budget and progress fence after either a host error or a Broca
    /// status poll has classified the failure. Keeping classification outside this helper
    /// lets a poll reuse its snapshot and avoids nesting the full error-decoding path.
    pub(super) async fn resume_retryable_run_error(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        error: Option<String>,
        class: RetryableSessionErrorClass,
        response_deadline: bool,
        run_failure: Option<Box<super::run_failure::RunFailure>>,
        new_occurrence: bool,
        now: i64,
    ) -> bool {
        if self.worker_is_paused(&task.background_task_id) || self.runner_outage_for_task(task) {
            return false;
        }
        let error_text = error.clone().unwrap_or_default();
        let mut state = session_error_auto_resume_state(task.progress_json.as_deref());
        let same_handled = state.handled_error.as_deref() == Some(error_text.as_str());
        // Transcript re-scans of the same assistant error, and live events that arrive while
        // this episode is still waiting out backoff, are not a new worker death.
        if same_handled && (!new_occurrence || state.resume_at.is_some()) {
            return false;
        }

        // A response_deadline cut is an HTTPS transport limit (ChatGPT ends the response at
        // about 900 s however the model is configured), so it spends the ordinary per-run
        // stream-cut budget and passes the same no-progress fence as any other cut. The resume
        // repeats the task's own model and variant; nothing here changes either.
        if class == RetryableSessionErrorClass::StreamCut {
            state.scope_stream_cuts_to_run(task.started_at.unwrap_or(task.time_created));
            if let Some(resumed_at) = state.stream_cut_resumed_at {
                // An unreadable transcript cannot show whether the worker produced anything
                // since the last resume, so it does not count as a stall; the per-run cap still
                // limits how often such a worker is resumed.
                let progressed = match Box::pin(
                    self.liveness_transcript_as(task, "stream_cut_progress"),
                )
                .await
                {
                    Some(messages) => {
                        worker_tool_progress_since(&messages, resumed_at)
                            || self.stream_cut_commit_progress(task, &state).await
                    }
                    None => true,
                };
                if self.runner_outage_for_task(task) {
                    return false;
                }
                if !progressed {
                    return self
                        .terminalize_session_failure(
                            ports,
                            session_id,
                            TaskTransitionEvent::SessionError,
                            "session_error",
                            Some(format!(
                                "stream_cut_no_progress: the provider cut the response stream again right after an automatic resume, with no worker progress (new tool result or commit) in between; not resuming again (last: {error_text})"
                            )),
                            run_failure,
                        )
                        .await;
                }
            }
        }

        let session_exists = self.retryable_session_still_exists(ports, task).await;
        if self.runner_outage_for_task(task) {
            return false;
        }
        let exhausted = state.auto_resumes_for(class) >= class.max_auto_resumes();
        if !session_exists || exhausted {
            if class == RetryableSessionErrorClass::Capacity {
                self.record_capacity_route_cooldown(task, &error_text, now)
                    .await;
            }
            let last_error = if exhausted {
                Some(retryable_session_error_exhausted_message(
                    class,
                    &error_text,
                ))
            } else {
                error
            };
            return self
                .terminalize_session_failure(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    "session_error",
                    last_error,
                    run_failure,
                )
                .await;
        }

        // `task` was read before the awaited transcript and session probes above, so another
        // writer may have moved the row since: a second drain of this same error, or any other
        // progress bookkeeping. Re-derive the retry state from each fresh read, so the schedule
        // counts against the current counters and a drain that lost the race to schedule this
        // same error stands down instead of counting it again.
        let written = self.update_progress_with_retry(&task.background_task_id, now, |fresh| {
            let mut state = session_error_auto_resume_state(fresh.progress_json.as_deref());
            if state.handled_error.as_deref() == Some(error_text.as_str())
                && (!new_occurrence || state.resume_at.is_some())
            {
                return ProgressEdit::Done(RetryableResumeWrite::AlreadyHandled);
            }
            if class == RetryableSessionErrorClass::StreamCut {
                state.scope_stream_cuts_to_run(fresh.started_at.unwrap_or(fresh.time_created));
            }
            if state.auto_resumes_for(class) >= class.max_auto_resumes() {
                return ProgressEdit::Done(RetryableResumeWrite::Exhausted);
            }
            let auto_resumes = state.increment_auto_resumes(class);
            state.resume_at = Some(
                now + session_error_auto_resume_backoff_ms(
                    class,
                    &task.background_task_id,
                    &error_text,
                    auto_resumes,
                ),
            );
            state.handled_error = Some(error_text.clone());
            state.handled_at = Some(now);
            state.pending_runner_failure = run_failure
                .as_ref()
                .filter(|failure| failure.matches(fresh))
                .and_then(|failure| failure.for_scheduled_resume());
            state.scheduled_class = Some(class);
            state.response_deadline = response_deadline;
            state.landed_at = None;
            let progress =
                write_session_error_auto_resume_state(fresh.progress_json.as_deref(), &state);
            ProgressEdit::Write(
                TaskStateUpdate {
                    last_error: error.clone(),
                    progress_json: Some(progress),
                    ..Default::default()
                },
                RetryableResumeWrite::Scheduled,
            )
        });
        match written {
            // The route's capacity failure is counted only once this drain owns the episode.
            // A drain whose schedule did not land leaves the error pending, and the drain that
            // eventually schedules it records the cooldown then, so the route is never charged
            // twice for one error.
            Some(RetryableResumeWrite::Scheduled) => {
                if class == RetryableSessionErrorClass::Capacity {
                    self.record_capacity_route_cooldown(task, &error_text, now)
                        .await;
                }
            }
            Some(RetryableResumeWrite::AlreadyHandled) => {}
            Some(RetryableResumeWrite::Exhausted) => {
                if class == RetryableSessionErrorClass::Capacity {
                    self.record_capacity_route_cooldown(task, &error_text, now)
                        .await;
                }
                return self
                    .terminalize_session_failure(
                        ports,
                        session_id,
                        TaskTransitionEvent::SessionError,
                        "session_error",
                        Some(retryable_session_error_exhausted_message(class, &error_text)),
                        run_failure,
                    )
                    .await;
            }
            None => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not record the auto-resume schedule for task {}; leaving its session error pending for the next drain",
                task.background_task_id
            ),
        }
        // Leave pending_error set until the continuation nudge actually delivers. While it is
        // set the completion gate cannot snapshot this failed turn as success, and later drains
        // skip the episode because resume_at is still in the future.
        false
    }

    pub async fn record_capacity_route_cooldown(
        &self,
        task: &ManagerTaskRecord,
        error_text: &str,
        now: i64,
    ) {
        if self.runner_reports_admissions_for_task(task) {
            return;
        }
        let Some(route) = route_identity_for_task(task) else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: capacity error for task {} had no route metadata; dropping cooldown",
                task.background_task_id
            );
            return;
        };
        let update = RouteCooldownUpdate {
            route_key: route.route_key,
            capacity_key: route.capacity_key,
            cooldown_until: Some((now + CAPACITY_ROUTE_COOLDOWN_MS) as f64),
            credential_id: None,
            quota_exhausted_until: None,
            wall_class: None,
            provider_wide: false,
            increment_quota_error: false,
            increment_failure: true,
            last_error: Some(format!("provider_capacity: {error_text}")),
        };
        if let Err(error) =
            crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task)
                .record_cooldown(update)
                .await
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: dropped capacity route cooldown write: {error}"
            );
        }
    }

    /// Gone means the host no longer has the session, so a continuation nudge cannot land.
    /// Unconfirmed is treated as still present: the error just arrived from that session.
    pub async fn retryable_session_still_exists(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> bool {
        let Some(session_id) = task.session_id.as_deref().filter(|s| !s.is_empty()) else {
            return false;
        };
        let Some(provider_id) = task.owner_provider_id.as_deref() else {
            return false;
        };
        let directory = task_session_directory(task);
        !matches!(
            self.revival_session_status(ports, task, session_id, provider_id, directory.as_deref())
                .await,
            HostStatusProbe::Gone
        )
    }

    pub fn record_session_error_resume_landed(
        &self,
        task_id: &str,
        class: RetryableSessionErrorClass,
        now: i64,
        head: Option<String>,
    ) -> bool {
        // The prompt has already been delivered. Retry a concurrent metadata CAS so the resume
        // timestamp survives; the liveness pass uses it to detect a resumed worker with no output.
        self.update_progress_with_retry(task_id, now, |task| {
            let mut state = session_error_auto_resume_state(task.progress_json.as_deref());
            state.resume_at = None;
            state.pending_runner_failure = None;
            state.scheduled_class = None;
            match class {
                RetryableSessionErrorClass::TransportTransient => state.landed_at = Some(now),
                RetryableSessionErrorClass::StreamCut => {
                    state.stream_cut_resumed_at = Some(now);
                    state.stream_cut_resumed_head = head.clone();
                }
                RetryableSessionErrorClass::Capacity => {}
            }
            let progress =
                write_session_error_auto_resume_state(task.progress_json.as_deref(), &state);
            ProgressEdit::progress(progress, ())
        })
        .is_some()
    }

    /// Fire due continuation nudges for retryable session errors. The counters live in
    /// progress_json so a restart still honors each class's bound; this sweep only delivers
    /// an already-scheduled resume.
    pub async fn drain_session_error_auto_resumes(&self, ports: &dyn WorkPorts, now: i64) {
        let Ok(tasks) = Box::pin(
            self.recovery_task_read("task_lifecycle.session_error_auto_resumes", move |store| {
                store.session_error_resume_tasks(now)
            }),
        )
        .await
        else {
            return;
        };
        for task in tasks {
            if self.worker_is_paused(&task.background_task_id) || self.runner_outage_for_task(&task)
            {
                continue;
            }
            if broca_provider_retry_wait(&task).is_some() {
                heap_future(|| self.drive_broca_provider_retry(ports, &task, now)).await;
                continue;
            }
            let state = session_error_auto_resume_state(task.progress_json.as_deref());
            let Some(resume_at) = state.resume_at else {
                continue;
            };
            if resume_at > now {
                continue;
            }
            let Some(class) = state.scheduled_class else {
                continue;
            };
            let Some(session_id) = task.session_id.as_deref().filter(|s| !s.is_empty()) else {
                continue;
            };
            let Some(provider_id) = task.owner_provider_id.as_deref() else {
                continue;
            };
            if let Some(messages) =
                heap_future(|| Box::pin(self.liveness_transcript_as(&task, "error_resume_drain")))
                    .await
            {
                if self.pending_tool_suppresses_arm(
                    session_id,
                    provider_id,
                    &messages,
                    PendingToolIdleArm::RevivalContinuation,
                    now,
                ) {
                    continue;
                }
            }
            if !heap_future(|| self.retryable_session_still_exists(ports, &task)).await {
                let error = task.last_error.clone().unwrap_or_else(|| match class {
                    RetryableSessionErrorClass::Capacity => {
                        "the model was at capacity and the session disappeared before auto-resume"
                            .to_string()
                    }
                    RetryableSessionErrorClass::TransportTransient => {
                        "the transport failed and the session disappeared before auto-resume"
                            .to_string()
                    }
                    RetryableSessionErrorClass::StreamCut => {
                        "OpenAI cut the response stream and the session disappeared before auto-resume"
                            .to_string()
                    }
                });
                let run_failure = state.pending_runner_failure.as_ref().and_then(|pending| {
                    super::run_failure::RunFailure::from_scheduled_resume(&task, pending)
                });
                self.terminalize_session_failure(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    "session_error",
                    Some(error),
                    run_failure,
                )
                .await;
                continue;
            }
            if self.prompt_intent_pending_or_unreadable(session_id) {
                continue;
            }
            // Every worker prompt carries the task's recorded model and reasoning variant
            // through the shared payload builder; only the wording differs per class.
            let text = if state.response_deadline {
                RESPONSE_DEADLINE_CONTINUATION_PROMPT
            } else if class == RetryableSessionErrorClass::StreamCut {
                STREAM_CUT_CONTINUATION_PROMPT
            } else {
                SESSION_ERROR_CONTINUATION_PROMPT
            };
            // Capture before sending: a fast worker can commit as soon as the prompt lands.
            let head = if class == RetryableSessionErrorClass::StreamCut {
                self.stream_cut_worktree_head(&task).await
            } else {
                None
            };
            // Prompt dispatch has its own large state machine. Keep it heap-backed
            // when a continuation is nested inside the management or background drain.
            if !heap_future(|| {
                Box::pin(self.send_worker_prompt(
                    ports,
                    session_id,
                    provider_id,
                    text,
                    class.prompt_reason(),
                ))
            })
            .await
            {
                continue;
            }
            if !self.record_session_error_resume_landed(&task.background_task_id, class, now, head)
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: delivered session-error resume for {} without durable landed timestamp; retaining the pending error for retry",
                    task.background_task_id
                );
                continue;
            }
            self.clear_pending_session_error(session_id);
            if class == RetryableSessionErrorClass::StreamCut {
                heap_future(|| {
                    self.note_stream_cut_resume_to_parent(
                        ports,
                        &task,
                        state.stream_cut_auto_resumes,
                    )
                })
                .await;
            }
        }
    }

    /// Stream-cut recovery shares the local-history/no-routine-wake policy with
    /// interrupted runs. Only the last resume or three cuts in thirty minutes warn.
    pub async fn note_stream_cut_resume_to_parent(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        resume_number: i64,
    ) {
        let task_id = task.background_task_id.as_str();
        let run_anchor = task.started_at.unwrap_or(task.time_created);
        let what =
            if session_error_auto_resume_state(task.progress_json.as_deref()).response_deadline {
                format!("worker {task_id}: {RESPONSE_DEADLINE_RESUME_NOTICE}")
            } else {
                let cut = if runs_on_llm_runner(task) {
                    "a provider"
                } else {
                    "an OpenAI"
                };
                format!("worker {task_id} resumed automatically after {cut} stream cut")
            };
        let text = format!("{what} (automatic resume {resume_number} of at most {STREAM_CUT_AUTO_RESUME_MAX} this run).");
        let now = now_ms();
        self.push_broca_digest(
            task_id,
            &format!("stream-cut-{run_anchor}-{resume_number}"),
            &text,
            now,
        );
        let fresh = self.ctx.store.get_task(task_id).ok().flatten();
        let digest = broca_digest_state(
            fresh
                .as_ref()
                .and_then(|task| task.progress_json.as_deref()),
        );
        let recent = digest
            .pending
            .iter()
            .filter(|(key, _, at)| {
                key.starts_with("stream-cut-") && *at <= now && now - *at < BROCA_REPEAT_WINDOW_MS
            })
            .count();
        if resume_number < STREAM_CUT_AUTO_RESUME_MAX && recent != 3 {
            return;
        }
        let effect_id = format!("stream-cut-resume-notice-{task_id}-{run_anchor}-{resume_number}");
        if !self
            .send_broca_parent_notice(
                ports,
                task,
                effect_id,
                &format!("{text} Attention: the worker used its LAST stream-cut resume or had three cuts in thirty minutes. Investigate before the next cut ends the task."),
                BrocaNoticeUrgency::Wake,
                "openai_stream_cut_resume",
            )
            .await
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not tell the parent of {task_id} about its stream-cut resume"
            );
        }
    }
}
