use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::LlmRunnerCancelOutcome;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::build_parent_answer_delivery_text;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_delivery_items::PromptGuard;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::OwnedWorkCx;
use crate::task_lifecycle::work_ports::WorkCx;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::AwaitingCheck;
use crate::task_lifecycle::work_prompt_items::CompletionFreshness;
use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_service::WorkService;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::worker_liveness::service_items::latest_run_declaration_block;
use crate::worker_liveness::service_items::worker_nudge_payload;
use crate::worker_pause::pause_refusal;
use crate::worker_pause::resume_refused_message;
use crate::worker_pause::retired_messages_text;
use crate::worker_pause::retired_pause_message;
use crate::worker_pause::with_answered_ask;
use crate::worker_pause::OWNER_RESUME_TEXT;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::ask::types::PersistAnswerResult;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::TaskHold;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

impl WorkService {
    /// Long account outages use the pause ledger and its reminders. The retained
    /// send remains the continuation: resuming must not add a second prompt.
    pub async fn reconcile_mason_account_pause(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) {
        // The caller's reading already holds the decoded run; share it with every check
        // below rather than decoding the whole run document again for each.
        let state = self.worker_reads.run_state(task);
        if let Some((mut progress, effects)) =
            crate::routing_wait::mason_obsolete_account_progress(&self.ctx.store, task, &state)
        {
            let Ok(pause) = self.ctx.store.get_task_pause(&task.background_task_id) else {
                return;
            };
            let pause = pause.filter(|pause| {
                pause.resumed_at.is_none()
                    && progress["masonAccountPauseAt"].as_i64() == Some(pause.paused_at)
            });
            let pause = if pause.is_some() {
                if crate::routing_wait::mason_account_pause_obsolete(&self.ctx.store, task) {
                    // Keep the proof until the hold can end in the retirement
                    // transaction; a full slot pool must not strand the pause.
                    if !self.reserve_project_for_revival(task) {
                        return;
                    }
                    pause
                } else {
                    if crate::routing_wait::mason_task_wait_for(&self.ctx.store, task, &state)
                        .is_none()
                    {
                        return;
                    }
                    None
                }
            } else {
                None
            };
            if pause.is_some() {
                progress
                    .as_object_mut()
                    .unwrap()
                    .remove("masonAccountPauseAt");
                progress
                    .as_object_mut()
                    .unwrap()
                    .remove("masonAccountPauseCause");
            }
            if self
                .ctx
                .store
                .retire_obsolete_task_account_wait(
                    &task.background_task_id,
                    pause.as_ref().map(|pause| pause.paused_at),
                    task.row_version,
                    &progress.to_string(),
                    &effects,
                    now,
                )
                .ok()
                != Some(true)
                && pause.is_some()
            {
                self.release_slot(&task.background_task_id);
            }
            return;
        }
        if self.queue_quota_model_move(task, now) {
            return;
        }
        let id = &task.background_task_id;
        let progress: Value =
            serde_json::from_str(task.progress_json.as_deref().unwrap_or("{}")).unwrap_or_default();
        let Some((reason, since, retry_at)) =
            crate::routing_wait::mason_task_wait_for(&self.ctx.store, task, &state)
        else {
            // A later run may disprove the evidence behind an already recorded
            // automatic pause. Release that hold without reviving its old sends.
            if let Ok(Some(pause)) = self.ctx.store.get_task_pause(id) {
                if pause.resumed_at.is_none()
                    && progress["masonAccountPauseAt"].as_i64() == Some(pause.paused_at)
                    && crate::routing_wait::mason_account_pause_obsolete(&self.ctx.store, task)
                    && self.reserve_project_for_revival(task)
                {
                    let mut progress = progress.clone();
                    progress
                        .as_object_mut()
                        .unwrap()
                        .remove("masonAccountPauseAt");
                    progress
                        .as_object_mut()
                        .unwrap()
                        .remove("masonAccountPauseCause");
                    if self
                        .ctx
                        .store
                        .retire_obsolete_task_account_wait(
                            id,
                            Some(pause.paused_at),
                            task.row_version,
                            &progress.to_string(),
                            &[],
                            now,
                        )
                        .ok()
                        != Some(true)
                    {
                        self.release_slot(id);
                    }
                }
            }
            return;
        };
        if let Ok(Some(pause)) = self.ctx.store.get_task_pause(id) {
            if pause.resumed_at.is_none() {
                if progress["masonAccountPauseAt"].as_i64() != Some(pause.paused_at)
                    || now
                        < retry_at.min(
                            pause
                                .paused_at
                                .saturating_add(crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS),
                        )
                {
                    return;
                }
                if !self.reserve_project_for_revival(task) {
                    return;
                }
                // Reopen through the ledger and make the durable admission due
                // together, so stale refusal evidence cannot immediately re-pause it.
                let reopened = crate::routing_wait::mason_account_reprobe_progress(task, now)
                    .is_some_and(|mut progress| {
                        // Older automatic pauses did not persist their cause separately.
                        if let Some(cause) = pause
                            .reason
                            .strip_prefix("Paused automatically: no model account can take it (")
                            .and_then(|reason| reason.split_once(").").map(|(cause, _)| cause))
                        {
                            let fields = progress.as_object_mut().unwrap();
                            fields
                                .entry("masonAccountPauseCause")
                                .or_insert_with(|| json!(cause));
                        }
                        self.ctx
                            .store
                            .reprobe_task_account_pause(
                                id,
                                pause.paused_at,
                                task.row_version,
                                &progress.to_string(),
                                now,
                            )
                            .ok()
                            == Some(true)
                    });
                if reopened {
                    self.remember_refused_slot_prompt(id);
                    if let Ok(Some(fresh)) = self.ctx.store.get_task(id) {
                        if progress.get("masonAccountLaunchWait").is_some() {
                            self.queued
                                .lock()
                                .expect("queued poisoned")
                                .insert(id.clone(), QueuedTask::from_record(&fresh, now));
                        }
                    }
                } else {
                    self.release_slot(id);
                }
                return;
            }
        }
        if retry_at <= now
            || (retry_at.saturating_sub(now) <= 30 * 60_000
                && now.saturating_sub(since) < 30 * 60_000)
        {
            return;
        }
        // A refused send can coexist with a live run. Never release that run's
        // reservation merely because a different send could not get an account.
        let status = tokio::time::timeout(
            Duration::from_secs(2),
            heap_future(|| self.prompt_revival_session_status(ports, task)),
        )
        .await;
        if !status.is_ok_and(|status| matches!(status.probe, HostStatusProbe::Idle)) {
            return;
        }
        let Some(head) = task.parent_session_id.as_deref() else {
            return;
        };
        let retry = prefrontal_core_store::local_time::local_time(retry_at, now);
        let cause = reason.clone();
        let reason = format!(
            "Paused automatically: no model account can take it ({reason}). Prefrontal asks routing again every 15 minutes, and at {retry} at the latest, and resumes it in the same session as soon as an account is free."
        );
        if self
            .ctx
            .store
            .record_task_account_pause(id, head, &reason, &cause, now)
            .ok()
            != Some(true)
        {
            return;
        }
        if self
            .ctx
            .store
            .record_paused_slot_release(id, false, now)
            .ok()
            == Some(true)
        {
            self.release_slot(id);
        }
    }

    #[cfg(feature = "test-support")]
    pub fn confirm_worker_safe_stop_for_test(&self) {
        use crate::worker_pause::SafeStopProbe;

        *self.pause_safe_stop_probe.lock().unwrap() = Some(Arc::new(SafeStopProbe {
            person_stopped: Default::default(),
            entered: Default::default(),
            release: Default::default(),
            block: false,
            unknown: false,
        }));
    }

    pub fn worker_is_paused(&self, id: &str) -> bool {
        self.ctx.store.is_task_paused(id).unwrap_or(true)
    }

    /// Whether core opened the worker's hold itself, to wait for a model account, and
    /// will end it by itself. Nobody has stopped such a worker yet.
    fn worker_hold_is_automatic(&self, id: &str) -> Result<bool, ManagerOpError> {
        self.ctx
            .store
            .task_hold(id)
            .map(|hold| matches!(hold, Some(TaskHold::Automatic { .. })))
            .map_err(|error| ManagerOpError::store(error.to_string()))
    }

    pub fn worker_session_is_paused(&self, session: &str) -> bool {
        self.ctx
            .store
            .is_task_session_paused(session)
            .unwrap_or(true)
    }

    fn pause_task(
        &self,
        params: &Value,
        admitted: bool,
    ) -> Result<ManagerTaskRecord, ManagerOpError> {
        let id = req_str(params, "backgroundTaskId")?;
        // Route calls have already checked the actor's agent ID. In-process
        // callers still use their existing parent-session contract.
        let caller = (!admitted)
            .then(|| req_str(params, "callerSessionID"))
            .transpose()?;
        let task = self
            .ctx
            .store
            .get_task(&id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("No worker {id}"),
            })?;
        if caller
            .as_deref()
            .is_some_and(|caller| task.parent_session_id.as_deref() != Some(caller))
        {
            return Err(ManagerOpError {
                code: "not_owner",
                message: format!("Only the owning head may pause or resume {id}"),
            });
        }
        if task.parent_session_id.as_deref().is_none_or(str::is_empty) {
            return Err(ManagerOpError::invalid(format!(
                "worker {id} has no launching head session to report the pause to, so it can't be paused; cancel it instead"
            )));
        }
        if !runs_on_llm_runner(&task) || task.agent.as_deref() != Some("mason") {
            return Err(ManagerOpError { code: "pause_unsupported_harness", message: "Owner pause supports Broca-run masons only; OpenCode and Pi workers cannot stop at a safe point".into() });
        }
        if task.finalized_at.is_some() {
            return Err(pause_refusal(&task, "finalized"));
        }
        Ok(task)
    }

    pub async fn request_worker_safe_stop(
        &self,
        task: &ManagerTaskRecord,
        run: &str,
        person_stopped: bool,
    ) -> Result<(), ManagerOpError> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(outcome) = self.probe_pause_safe_stop(person_stopped).await {
            return outcome.map(|_| ());
        }
        let session = task
            .session_id
            .as_deref()
            .ok_or_else(|| ManagerOpError::invalid("Worker has no session"))?;
        let root = parse_worktree(task)
            .map(|worktree| PathBuf::from(worktree.path))
            .or_else(|| task.parent_directory.as_ref().map(PathBuf::from))
            .unwrap_or_else(|| self.ctx.project_root.clone());
        self.request_pause_safe_stop(&root, session, run, person_stopped)
            .await
            .map(|_| ())
    }

    pub async fn request_pause_safe_stop(
        &self,
        root: &Path,
        session: &str,
        run: &str,
        person_stopped: bool,
    ) -> Result<LlmRunnerCancelOutcome, ManagerOpError> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(outcome) = self.probe_pause_safe_stop(person_stopped).await {
            return outcome;
        }
        let outcome = self
            .llm_runner_consumer_for_session(session)
            .await?
            .request_safe_stop(root, session, run, person_stopped)
            .await
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if outcome.is_miss() {
            return Err(ManagerOpError::executor(
                "Broca did not confirm that the pause stopped its run",
            ));
        }
        Ok(outcome)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn probe_pause_safe_stop(
        &self,
        person_stopped: bool,
    ) -> Option<Result<LlmRunnerCancelOutcome, ManagerOpError>> {
        let probe = self.pause_safe_stop_probe.lock().unwrap().clone()?;
        probe
            .person_stopped
            .store(person_stopped, std::sync::atomic::Ordering::Release);
        probe.entered.notify_one();
        if probe.block {
            probe.release.notified().await;
        }
        Some(if probe.unknown {
            Err(ManagerOpError::executor("cancel reply lost"))
        } else {
            Ok(LlmRunnerCancelOutcome::Stopped)
        })
    }

    pub async fn pause_worker_op(
        &self,
        cx: WorkCx<'_>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.pause_worker(cx, params, None, false).await
    }

    pub async fn pause_campaign_worker(
        &self,
        cx: WorkCx<'_>,
        params: Value,
        campaign_id: &str,
    ) -> Result<Value, ManagerOpError> {
        self.pause_worker(cx, params, Some(campaign_id), false)
            .await
    }

    pub(crate) async fn pause_worker_operator(
        &self,
        cx: WorkCx<'_>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.pause_worker(cx, params, None, true).await
    }

    async fn pause_worker(
        &self,
        cx: WorkCx<'_>,
        params: Value,
        campaign_id: Option<&str>,
        operator: bool,
    ) -> Result<Value, ManagerOpError> {
        let ports = cx.ports;
        let task = self.pause_task(&params, operator)?;
        let id = &task.background_task_id;
        let Some(_worktree_guard) = ports.claim_named_worktree_op_slot(id, "owner pause") else {
            return Err(ManagerOpError {
                code: "worktree_busy",
                message: "Worktree operation is in progress; retry pause after it settles".into(),
            });
        };
        if !self.prompts_in_flight.lock().unwrap().insert(id.clone()) {
            return Err(ManagerOpError {
                code: "busy",
                message: "A prompt or worker control is in progress; retry pause after admission"
                    .into(),
            });
        }
        let _prompt_guard = PromptGuard {
            set: Arc::clone(&self.prompts_in_flight),
            task_id: id.clone(),
        };
        // The owning Fonso may recheck an uncertain stop. An app repeat must not send
        // another stop or replace the actor of an existing hold. An automatic hold has no
        // actor: it becomes the user's below.
        if operator && self.worker_is_paused(id) && !self.worker_hold_is_automatic(id)? {
            return Ok(json!({"paused":true}));
        }
        if !matches!(
            task.task_state.as_deref().unwrap_or(&task.status_snapshot),
            "running" | "completed"
        ) {
            return Err(pause_refusal(&task, "pause_task_not_live"));
        }
        let head = task
            .parent_session_id
            .clone()
            .expect("pause target has a parent");
        let reason = opt_str(&params, "reason").unwrap_or_else(|| "owner hold".into());
        // The person paused this worker in the app, or stopped everything its Fonso does.
        let person_stopped = operator || params["personStopped"] == true;
        let state = parse_llm_runner_run_state(&task);
        let mut run = state.status_run_id();
        // Set when the worker's last run has already ended but its task is still live: it
        // is idle, usually waiting on its own open ask. Such a hold has no run to stop.
        let mut idle = false;
        if task.task_state.as_deref() == Some("running") && run.is_none() {
            return Err(ManagerOpError {
                code: "pause_run_unknown",
                message: "No admitted run is recorded yet; retry after launch admission".into(),
            });
        }
        if task.task_state.as_deref() == Some("running") {
            if let Some(session) = task.session_id.as_deref() {
                if let Some((fresh, snapshot)) = self
                    .llm_runner_probe_missed_terminal(ports, &task, session, now_ms(), true)
                    .await?
                {
                    self.worker_liveness_apply_broca_terminal(
                        ports,
                        &fresh,
                        &snapshot,
                        now_ms(),
                        false,
                    )
                    .await;
                    // Settling the ended run can deliver or fail the task, or leave it running,
                    // for example because the worker made no declaration and is idle waiting
                    // on its own ask. Only a task that is still running can be held.
                    let settled = self
                        .ctx
                        .store
                        .get_task(id)
                        .map_err(|error| ManagerOpError::store(error.to_string()))?
                        .unwrap_or(fresh);
                    if settled.task_state.as_deref() != Some("running")
                        || settled.finalized_at.is_some()
                    {
                        return Err(pause_refusal(&settled, "pause_run_already_finished"));
                    }
                    idle = true;
                    run = None;
                }
            }
        }
        let inbox_handoff = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &crate::llm_runner_consumer::inbox_handoff_lock_key(id),
        )
        .await;
        let _inbox_handoff_guard = inbox_handoff.lock().await;
        let run_lock =
            crate::llm_runner_consumer::task_run_state_lock(&self.llm_runner_task_locks, id).await;
        let changed = {
            let _guard = run_lock.lock().await;
            let fresh = self.ctx.store
                .get_task(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .ok_or_else(|| {
                    ManagerOpError::invalid("The worker's record was removed while it was being paused, so nothing was paused.")
                })?;
            let live = parse_llm_runner_run_state(&fresh);
            if live.active_run_id.as_deref().is_some_and(|active| {
                Some(active) != run
                    && live
                        .control_started_runs
                        .iter()
                        .any(|started| started == active)
            }) {
                return Err(ManagerOpError { code:"pause_run_changed",
                    message:"The worker started a new run before the pause took effect, so it is running, not paused. Pause it again to stop that run.".into() });
            }
            let now = now_ms();
            if operator {
                self.ctx
                    .store
                    .record_operator_task_pause(id, &head, &reason, run, now, campaign_id)
            } else {
                match campaign_id {
                    Some(campaign_id) => self.ctx.store.record_campaign_task_pause(
                        id,
                        &head,
                        &reason,
                        run,
                        now,
                        campaign_id,
                    ),
                    None => self
                        .ctx
                        .store
                        .record_task_pause(id, &head, &reason, run, now),
                }
            }
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        };
        // An automatic hold that is still open here would end by itself, so it is no pause.
        if !changed && (!self.worker_is_paused(id) || self.worker_hold_is_automatic(id)?) {
            return Err(self.pause_lost_refusal(&task, "pause_task_not_live"));
        }
        let queued = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some_and(|fresh| {
                let state = parse_llm_runner_run_state(&fresh);
                !state.queued_send_ids.is_empty() || !state.inbox_queued_sends.is_empty()
            });
        if let Some(session) = task.session_id.as_deref().filter(|_| queued) {
            match self.llm_runner_consumer_for_session(session).await {
                Ok(consumer) => {
                    if let Err(error) = self
                        .llm_runner_effect_executor(consumer)
                        .retract_owner_paused_sends(session)
                        .await
                    {
                        tracing::warn!(%error, session, "could not retract queued work before owner stop");
                    }
                }
                Err(error) => tracing::warn!(message=%error.message, session,
                    "runner unavailable for optional queue retraction before owner stop"),
            }
        }
        let stop_error = if !idle
            && task.task_state.as_deref() == Some("running")
            && !self.owner_pause_stop_confirmed(&task)
        {
            self.request_worker_safe_stop(&task, run.unwrap(), person_stopped)
                .await
                .err()
                .map(|error| error.message)
        } else {
            None
        };
        let fresh = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .unwrap_or(task);
        let pause = self
            .ctx
            .store
            .get_task_pause(&fresh.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let paused = pause
            .as_ref()
            .is_some_and(|pause| pause.resumed_at.is_none());
        if !paused {
            return Err(self.pause_lost_refusal(&fresh, "pause_run_already_finished"));
        }
        if stop_error.is_none() {
            let _run_guard = run_lock.lock().await;
            if !self.worker_is_paused(&fresh.background_task_id) {
                return Err(self.pause_lost_refusal(&fresh, "pause_run_already_finished"));
            }
            self.ctx
                .store
                .record_paused_slot_release(&fresh.background_task_id, false, now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            self.release_slot(&fresh.background_task_id);
        }
        let mut rendered = self
            .worker_pause_annotation(&fresh.background_task_id)
            .unwrap_or_else(|| {
                "Worker completed before the pause landed; its delivery remains reviewable.".into()
            });
        if paused && stop_error.is_some() {
            rendered.push_str("; stop outcome unknown, hold retained. Resume rechecks the stop before continuing.");
        }
        let waiting_ask =
            AskStore::get_active_for_task(self.ctx.store.as_ref(), &fresh.background_task_id)
                .ok()
                .flatten()
                .map(|ask| ask.request_id);
        if idle {
            match waiting_ask.as_deref() {
                Some(ask) => rendered.push_str(&format!(
                    "; its run had already ended and it is waiting on ask {ask}. The ask stays open; an answer given now is queued and delivered with resume."
                )),
                None => rendered.push_str("; its run had already ended, so there was nothing to stop."),
            }
        }
        Ok(
            json!({"ok":true,"backgroundTaskId":fresh.background_task_id,"paused":paused,
            "pause":pause,"idle":idle,"waitingOnAsk":waiting_ask,
            "stopOutcomeUnknown":stop_error.is_some(),"stopError":stop_error,
            "rendered_text":rendered}),
        )
    }

    /// The refusal for a pause that did not take effect. It says the run completed
    /// before the hold took effect when that is why, and otherwise names the state
    /// the worker is in.
    pub fn pause_lost_refusal(
        &self,
        task: &ManagerTaskRecord,
        code: &'static str,
    ) -> ManagerOpError {
        let id = &task.background_task_id;
        let current = self
            .ctx
            .store
            .get_task(id)
            .ok()
            .flatten()
            .unwrap_or_else(|| task.clone());
        let completed_first = self
            .ctx
            .store
            .task_pause_events(id)
            .ok()
            .and_then(|events| events.last().cloned())
            .is_some_and(|event| event["kind"] == "completed_before_pause");
        if completed_first {
            return ManagerOpError {
                code,
                message: format!("Worker {id}'s run completed before the pause took hold, so there is nothing left to hold; review its delivery with work(action=\"show\")"),
            };
        }
        pause_refusal(&current, code)
    }

    /// Only a pause stopping a live run can lose to that run's accepted delivery.
    /// An idle worker's earlier completed run cannot end a later owner hold.
    pub fn owner_pause_has_run_to_settle(&self, id: &str) -> bool {
        self.ctx
            .store
            .get_task_pause(id)
            .ok()
            .flatten()
            .is_some_and(|pause| pause.resumed_at.is_none() && pause.stop_run_id.is_some())
    }

    pub async fn try_complete_owner_paused_run(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session: &str,
        now: i64,
    ) {
        if !self.owner_pause_has_run_to_settle(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session),
                AwaitingCheck::NotAwaiting
            )
        {
            return;
        }
        if let Ok(Some((fresh, snapshot))) = self
            .llm_runner_probe_missed_terminal(ports, task, session, now, true)
            .await
        {
            heap_future(|| {
                self.worker_liveness_apply_broca_terminal(ports, &fresh, &snapshot, now, false)
            })
            .await;
        }
    }

    pub async fn release_owner_paused_outcome(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Result<Vec<Value>, ManagerOpError> {
        if task.task_state.as_deref() == Some("completed") {
            let lock = crate::llm_runner_consumer::task_run_state_lock(
                &self.llm_runner_task_locks,
                &task.background_task_id,
            )
            .await;
            let _guard = lock.lock().await;
            let (state, retired) = self.prepare_completed_pause_messages(task)?;
            self.ctx
                .store
                .set_task_substrate_run_json(
                    &task.background_task_id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now,
                )
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            return Ok(retired);
        }
        let Some(session) = task.session_id.as_deref() else {
            return Ok(vec![]);
        };
        if !self.owner_pause_has_run_to_settle(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session),
                AwaitingCheck::NotAwaiting
            )
        {
            return Ok(vec![]);
        }
        let Ok(Some((fresh, snapshot))) = self
            .llm_runner_probe_missed_terminal(ports, task, session, now, true)
            .await
        else {
            return Ok(vec![]);
        };
        if snapshot.state != Some(LlmRunnerLineageRunState::Completed) {
            return Ok(vec![]);
        }
        // A per-run terminal is not enough: the session may already host a newer run.
        let Some(fresh) = self.broca_terminal_recovery_task(&fresh, &snapshot).await else {
            return Ok(vec![]);
        };
        let Some(messages) = self.unconditional_completion_sweep_transcript(&fresh).await else {
            return Ok(vec![]);
        };
        if latest_run_declaration_block(&fresh, &messages).is_none()
            || !matches!(
                self.check_finalization_contract(ports, session, &messages)
                    .await,
                ContractCheck::Satisfied | ContractCheck::NotApplicable
            )
        {
            return Ok(vec![]);
        }
        let state = parse_llm_runner_run_state(&fresh);
        if state.status_run_id() != snapshot.run_id.as_deref() || state.active_run_id.is_some() {
            return Err(ManagerOpError {
                code: "conflict",
                message:
                    "The worker started a new run while its finished result was being released, so nothing was released. Check it with work show."
                        .into(),
            });
        }
        let pause = self
            .ctx
            .store
            .get_task_pause(&fresh.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .unwrap();
        let result = self
            .run_completion_path(
                ports,
                session,
                fresh.owner_provider_id.as_deref().unwrap_or_default(),
                &messages,
                CompletionFreshness::OwnerPausedTerminal {
                    row_version: fresh.row_version,
                    substrate_run_hash: CompletionFreshness::broca_run_hash(&fresh),
                    paused_at: pause.paused_at,
                },
            )
            .await;
        let latest = self
            .ctx
            .store
            .get_task(&fresh.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .unwrap();
        let retired = parse_llm_runner_run_state(&latest)
            .owner_pause_retirement
            .and_then(|report| report["messages"].as_array().cloned())
            .unwrap_or_default();
        if !matches!(result, Ok(true)) {
            if !retired.is_empty() {
                let why = match &result {
                    Err(error) => error.message.clone(),
                    Ok(_) => "the completion was not recorded yet".to_owned(),
                };
                return Err(ManagerOpError { code:"completion_pending", message:format!(
                    "The worker had already finished, but core has not recorded its result yet ({why}). Resume again in a moment.{}",
                    retired_messages_text(&retired)) });
            }
            return Err(ManagerOpError { code:"conflict",
                message:"The worker's finished result changed while it was being released, so it was not released. Check it with work show.".into() });
        }
        Ok(retired)
    }

    pub fn prepare_completed_pause_messages(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<(LlmRunnerRunState, Vec<Value>), ManagerOpError> {
        let id = &task.background_task_id;
        let fresh = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "The worker's record was removed while its finished result was being released.",
                )
            })?;
        if fresh.row_version != task.row_version {
            return Err(ManagerOpError {
                code: "conflict",
                message:
                    "The worker's state changed before its finished result could be released. Resume it again."
                        .into(),
            });
        }
        let mut state = parse_llm_runner_run_state(&fresh);
        let pause = self.ctx.store
            .get_task_pause(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| ManagerOpError::invalid("The worker's pause ended while its finished result was being released. Check it with work show."))?;
        if let Some(report) = state
            .owner_pause_retirement
            .as_ref()
            .filter(|report| report["pausedAt"] == pause.paused_at)
        {
            let messages = report["messages"].as_array().cloned().unwrap_or_default();
            return Ok((state, messages));
        }
        if !state.queued_send_ids.is_empty() || !state.inbox_queued_sends.is_empty() {
            return Err(ManagerOpError { code:"pending_delivery",
                message:"Broca still holds a message core sent this worker, so its finished result can't be released yet. Resume again once that message is delivered or withdrawn.".into() });
        }
        let mut retired = std::collections::BTreeMap::new();
        for (send_id, pending) in &state.pending_steers {
            let text = pending.request["prompt"].as_str().unwrap_or_default();
            retired.insert(
                send_id.clone(),
                retired_pause_message(
                    Some(send_id),
                    text,
                    !pending.replaying
                        || state.unknown_send_ids.contains(send_id)
                        || pending.request["send_id"]
                            .as_str()
                            .is_some_and(|wire| state.unknown_send_ids.contains(wire)),
                ),
            );
        }
        for held in &state.held_sends {
            let text = held.payload["prompt"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    held.payload["parts"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|part| part["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("\n")
                });
            retired.entry(held.effect_id.clone()).or_insert_with(|| {
                retired_pause_message(
                    Some(&held.effect_id),
                    &text,
                    state.unknown_send_ids.contains(&held.effect_id),
                )
            });
        }
        for send_id in &state.queued_send_ids {
            let send = state.send_requests.get(send_id).or_else(|| {
                state
                    .last_send
                    .as_ref()
                    .filter(|send| &send.send_id == send_id)
            });
            let text = send
                .and_then(|send| send.request["prompt"].as_str())
                .unwrap_or(send_id);
            let original = state
                .pending_steers
                .iter()
                .find(|(_, pending)| pending.request["send_id"] == *send_id)
                .map(|(id, _)| id)
                .unwrap_or(send_id);
            retired
                .entry(original.clone())
                .or_insert_with(|| retired_pause_message(Some(original), text, true));
        }
        for (original, carrier) in &state.folded_sends {
            if retired.contains_key(carrier) && !state.completed_steers.contains(original) {
                let text = state
                    .send_requests
                    .get(original)
                    .and_then(|send| send.request["prompt"].as_str())
                    .unwrap_or(original);
                retired
                    .entry(original.clone())
                    .or_insert_with(|| retired_pause_message(Some(original), text, true));
            }
        }
        for (key, text) in self
            .ctx
            .store
            .paused_task_message_records(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            retired.insert(key.clone(), retired_pause_message(Some(&key), &text, false));
        }
        for ask_id in self
            .ctx
            .store
            .paused_task_answer_ids(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            if let Some(ask) = AskStore::get(self.ctx.store.as_ref(), &ask_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                retired.insert(format!("parent-answer-{ask_id}"), json!({"sendId":format!("parent-answer-{ask_id}"),"kind":"parent_answer",
                    "label":ask.answer.unwrap_or_default().chars().take(120).collect::<String>(),"delivery":"not_delivered"}));
            }
        }
        // Task completion supersedes its open send intents. Clear the separate
        // run-state queue too, so a later explicit follow-up cannot revive them.
        // Retirement remains distinct from delivery proof and unknown outcomes.
        state.retired_sends.extend(retired.keys().cloned());
        state
            .retired_sends
            .extend(state.queued_send_ids.iter().cloned());
        state.retired_sends.extend(
            state
                .pending_steers
                .values()
                .filter_map(|pending| pending.request["send_id"].as_str().map(str::to_owned)),
        );
        state.pending_steers.clear();
        state.held_sends.clear();
        state.queued_send_ids.clear();
        state.queued_submission_ids.clear();
        state.send_submissions.clear();
        state.pending_answer_ids.clear();
        let retired = retired.into_values().collect::<Vec<_>>();
        state.owner_pause_retirement = Some(json!({"pausedAt":pause.paused_at,"messages":retired}));
        Ok((state, retired))
    }

    pub fn worker_pause_annotation(&self, id: &str) -> Option<String> {
        self.ctx
            .store
            .get_task_pause(id)
            .ok()
            .flatten()
            .filter(|pause| pause.resumed_at.is_none())
            .map(|pause| pause.annotation())
    }

    pub fn repair_owner_pause_run_start(
        &self,
        task: &ManagerTaskRecord,
        state: &LlmRunnerRunState,
        event: &crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
        now: i64,
    ) {
        if !event.run_start || event.run_id.as_deref() != state.active_run_id.as_deref() {
            return;
        }
        let Ok(Some(pause)) = self.ctx.store.get_task_pause(&task.background_task_id) else {
            return;
        };
        if event.run_id.as_deref() == pause.stop_run_id.as_deref() {
            return;
        }
        if pause.resumed_at.is_none() {
            let resumed = event
                .run_started
                .as_ref()
                .and_then(|started| started.send_id.as_deref())
                .is_some_and(|send| pause.resume_send_id.as_deref() == Some(send));
            let result = if resumed {
                self.ctx
                    .store
                    .complete_task_resume(&task.background_task_id, now)
            } else {
                self.ctx
                    .store
                    .end_task_pause(&task.background_task_id, "run_started", now)
            };
            if let Err(error) = result {
                tracing::error!(%error, "could not reconcile owner hold with live run");
                return;
            }
        }
        self.acquire_slot_for_recovery(&task.background_task_id);
    }

    pub async fn resume_worker_op(
        &self,
        cx: OwnedWorkCx,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.resume_worker(cx, params, false, false).await
    }

    pub async fn resume_worker_admitted(
        &self,
        cx: OwnedWorkCx,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.resume_worker(cx, params, true, false).await
    }

    pub(crate) async fn resume_worker_operator(
        &self,
        cx: OwnedWorkCx,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.resume_worker(cx, params, true, true).await
    }

    async fn resume_worker(
        &self,
        cx: OwnedWorkCx,
        params: Value,
        admitted: bool,
        operator: bool,
    ) -> Result<Value, ManagerOpError> {
        let owned_ports = cx.ports;
        let ports = owned_ports.as_ref();
        let task = self.pause_task(&params, admitted)?;
        let id = &task.background_task_id;
        let _worktree_guard = if operator {
            Some(
                ports
                    .claim_named_worktree_op_slot(id, "operator resume")
                    .ok_or_else(|| ManagerOpError {
                        code: "worktree_busy",
                        message: String::new(),
                    })?,
            )
        } else {
            None
        };
        if operator {
            let campaign = self
                .ctx
                .store
                .worker_control_campaign(id)
                .map_err(ManagerOpError::store)?;
            if campaign
                .as_deref()
                .map(|id| self.ctx.store.is_consult_paused(id))
                .transpose()
                .map_err(ManagerOpError::store)?
                .unwrap_or(false)
            {
                return Err(ManagerOpError {
                    code: "campaign_worker",
                    message: String::new(),
                });
            }
        }
        let mut pause = self
            .ctx
            .store
            .get_task_pause(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .filter(|pause| {
                pause.resumed_at.is_none()
                    || (matches!(task.task_state.as_deref(), Some("completed" | "completing"))
                        && parse_llm_runner_run_state(&task)
                            .owner_pause_retirement
                            .as_ref()
                            .is_some_and(|report| report["pausedAt"] == pause.paused_at))
            })
            .ok_or_else(|| ManagerOpError {
                code: "task_not_paused",
                message: format!("Worker {id} is not paused"),
            })?;
        if !self.prompts_in_flight.lock().unwrap().insert(id.clone()) {
            return Err(ManagerOpError {
                code: "busy",
                message: format!("A prompt or resume is already in progress for {id}"),
            });
        }
        let _guard = PromptGuard {
            set: Arc::clone(&self.prompts_in_flight),
            task_id: id.clone(),
        };
        if task.task_state.as_deref() == Some("completing") {
            let retired = parse_llm_runner_run_state(&task)
                .owner_pause_retirement
                .map(|report| report["messages"].clone())
                .unwrap_or(json!([]));
            return Ok(
                json!({"ok":false,"state":"completing","retiredWorkerMessages":retired,
                "rendered_text":format!("The worker had already finished, and core is recording its result now. It arrives as a normal completion.{}",
                    retired_messages_text(retired.as_array().map(Vec::as_slice).unwrap_or_default()))}),
            );
        }
        let resume_steer = opt_str(&params, "prompt").filter(|text| !text.trim().is_empty());
        let new_owner_prompt = match (pause.resume_prompt.as_deref(), resume_steer.as_deref()) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(stored), Some(prompt)) => {
                stored
                    .rsplit_once("\n\nOwner resume steer:\n")
                    .map(|(_, steer)| steer)
                    != Some(prompt)
                    && self
                        .resume_turn_answer_with_text(&pause, prompt.trim())?
                        .is_none()
            }
        };
        // A worker can finish while its owner hold suppresses normal polling.
        // Release an accepted delivery before preparing any continuation text.
        let retired = self
            .release_owner_paused_outcome(ports, &task, now_ms())
            .await?;
        let task = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "The worker's record was removed during resume, so nothing was resumed.",
                )
            })?;
        if task.task_state.as_deref() == Some("completed") {
            self.ctx.store
                .end_task_pause(id, "completed_on_resume", now_ms())
                .map_err(|error| ManagerOpError::store(format!(
                    "The worker had already finished, but core could not end its pause: {error}. Resume again to release its result."
                )))?;
            let retired_text = retired_messages_text(&retired);
            if new_owner_prompt {
                // An explicit new instruction is a follow-up, not a replay of
                // the frozen continuation. Keep the finished delivery first.
                drop(_guard);
                let follow_up = owned_ports.clone().prompt_op(json!({
                    "backgroundTaskId":id, "parentSessionId":task.parent_session_id,
                    "prompt":resume_steer, "instructionSupplied":true,
                    "idempotencyKey":opt_str(&params, "idempotencyKey")
                        .unwrap_or_else(|| format!("owner-resume-follow-up-{id}-{}", pause.paused_at))
                })).await?;
                let started = follow_up["ok"] != false && follow_up["action"] != "refused";
                let rendered = if started {
                    format!("The worker had already finished, so core released its result and started your prompt as a follow-up.{retired_text}")
                } else {
                    let why = follow_up["rendered_text"]
                        .as_str()
                        .or_else(|| follow_up["message"].as_str())
                        .unwrap_or("the follow-up was refused");
                    format!("The worker had already finished, so core released its result. Your prompt did not start: {why}{retired_text}")
                };
                return Ok(json!({"ok":true,"backgroundTaskId":id,"paused":false,
                    "releasedOutcome":true,"followUpStarted":started,"followUp":follow_up,
                    "retiredWorkerMessages":retired,
                    "rendered_text":rendered}));
            }
            return Ok(
                json!({"ok":true,"backgroundTaskId":id,"paused":false,"state":"completed",
                "releasedOutcome":true,"followUpStarted":false,
                "retiredWorkerMessages":retired,
                "rendered_text":format!("The worker had already finished, so core released its result without another turn.{retired_text}")}),
            );
        }
        // A lost stop reply is not proof that the old run ended. Reissue the
        // idempotent run-targeted stop before admitting the continuation.
        if let Some(run) = pause
            .stop_run_id
            .as_deref()
            .filter(|_| task.task_state.as_deref() == Some("running"))
        {
            if let Err(error) = self.request_worker_safe_stop(&task, run, false).await {
                return Err(ManagerOpError {
                    code: "pause_stop_unconfirmed",
                    message: format!(
                        "Worker stays paused: {}. Retry resume to confirm its stop.",
                        error.message
                    ),
                });
            }
        }
        // A confirmed stop releases the stopped run's reservation. A lost reply
        // keeps it until this retry proves that run ended.
        if self.queued_owner_resume(&task).is_none() {
            self.ctx
                .store
                .record_paused_slot_release(id, false, now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            self.release_slot(id);
        }
        pause = self
            .ctx
            .store
            .get_task_pause(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .filter(|fresh| fresh.resumed_at.is_none() && fresh.paused_at == pause.paused_at)
            .ok_or_else(|| ManagerOpError {
                code: "task_not_paused",
                message: "The run completed before resume; review its delivery".into(),
            })?;
        // The worker's open question the resume prompt answered, if any.
        let mut answered_ask: Option<String> = None;
        if let (Some(stored), Some(prompt)) =
            (pause.resume_prompt.as_deref(), resume_steer.as_deref())
        {
            // A retry repeats the original prompt. That prompt is either the turn's closing
            // steer or, when it answered the worker's open question, one of the answers the
            // turn carries.
            let repeats_steer = stored
                .rsplit_once("\n\nOwner resume steer:\n")
                .map(|(_, steer)| steer)
                == Some(prompt);
            if !repeats_steer {
                answered_ask = self.resume_turn_answer_with_text(&pause, prompt.trim())?;
            }
            if !repeats_steer && answered_ask.is_none() {
                return Err(ManagerOpError { code: "resume_prompt_frozen", message: "A previous resume already prepared its turn. Retry with its original prompt, then send new rulings with work(prompt) after resume.".into() });
            }
        }
        if pause.resume_prompt.is_none() {
            let send_id = format!("owner-resume-{id}-{}", pause.paused_at);
            self.ctx
                .store
                .begin_task_resume(id, &send_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            let mut text = if operator {
                OPERATOR_RESUME_TEXT.into()
            } else if pause.operator_paused {
                OWNER_RESUME_OF_OPERATOR_PAUSE_TEXT.into()
            } else {
                OWNER_RESUME_TEXT.to_string()
            };
            for steer in self
                .ctx
                .store
                .paused_task_messages(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                text.push_str("\n\nOwner steer queued while paused:\n");
                text.push_str(&steer);
            }
            if let Some(prompt) = resume_steer.as_deref() {
                answered_ask = self.answer_own_open_ask_with_resume_prompt(
                    &task,
                    task.parent_session_id
                        .as_deref()
                        .expect("resume target has a parent"),
                    prompt.trim(),
                )?;
            }
            let asks = self
                .ctx
                .store
                .paused_task_answer_ids(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            // Set when the resume prompt is the text of an answer this turn already carries,
            // whether the resume just answered the open question with it or the owner gave
            // the same answer during the pause. The worker then reads it once, as the answer.
            let mut prompt_is_answer = false;
            for ask_id in &asks {
                let ask = AskStore::get(self.ctx.store.as_ref(), ask_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                    .ok_or_else(|| ManagerOpError::store("Queued parent answer disappeared"))?;
                prompt_is_answer |= resume_steer
                    .as_deref()
                    .is_some_and(|prompt| ask.answer.as_deref() == Some(prompt.trim()));
                text.push_str("\n\n");
                text.push_str(&build_parent_answer_delivery_text(&ask));
            }
            if let Some(prompt) = resume_steer.as_deref().filter(|_| !prompt_is_answer) {
                text.push_str("\n\nOwner resume steer:\n");
                text.push_str(prompt);
            }
            self.ctx
                .store
                .prepare_task_resume(id, &text, &send_id, &serde_json::to_string(&asks).unwrap())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            pause = self
                .ctx
                .store
                .get_task_pause(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .unwrap();
        }
        if let Some(previous) = pause.resume_send_id.as_deref().filter(|previous| {
            self.ctx
                .store
                .get_intent(previous)
                .ok()
                .flatten()
                .is_some_and(|intent| intent.status == EffectStatus::Terminal)
        }) {
            // Only a proven refusal can get a new identity. Ambiguous or admitted
            // sends retain their journaled bytes so a retry cannot duplicate input.
            let attempt = previous
                .rsplit_once("-attempt-")
                .and_then(|(_, attempt)| attempt.parse::<u64>().ok())
                .unwrap_or(1)
                .checked_add(1)
                .ok_or_else(|| {
                    ManagerOpError::store(
                        "This pause's resume attempts can't be numbered any further.",
                    )
                })?;
            let send_id = format!("owner-resume-{id}-{}-attempt-{attempt}", pause.paused_at);
            let lock =
                crate::llm_runner_consumer::task_run_state_lock(&self.llm_runner_task_locks, id)
                    .await;
            let _run_guard = lock.lock().await;
            let fresh = self
                .ctx
                .store
                .get_task(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .ok_or_else(|| {
                    ManagerOpError::invalid(
                        "The worker's record was removed during resume, so nothing was resumed.",
                    )
                })?;
            let mut state = parse_llm_runner_run_state(&fresh);
            state.renew_refused_resume_carrier(previous, &send_id);
            if self
                .ctx
                .store
                .renew_refused_task_resume_with_run(
                    id,
                    previous,
                    &send_id,
                    &serde_json::to_string(&state).unwrap(),
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                pause.resume_send_id = Some(send_id);
            }
        }
        if operator {
            self.ctx
                .store
                .record_operator_resume_requested(id, now_ms())
        } else {
            self.ctx
                .store
                .record_paused_slot_release(id, true, now_ms())
        }
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let task = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| ManagerOpError::invalid("Worker disappeared during resume"))?;
        let queued = self
            .queued_owner_resume(&task)
            .ok_or_else(|| ManagerOpError::invalid("Worker pause ended during resume"))?;
        let has_slot = self
            .slot_guards
            .lock()
            .expect("slot_guards poisoned")
            .contains_key(id);
        if !has_slot {
            let slot = self
                .ensure_queued_project_settings(&queued)
                .await
                .ok()
                .and_then(|()| self.try_task_slot(id, &queued).ok());
            if let Some(slot) = slot {
                if let Some(slot) = slot {
                    self.slot_guards
                        .lock()
                        .expect("slot_guards poisoned")
                        .insert(id.clone(), slot);
                }
            } else {
                self.queued
                    .lock()
                    .expect("queued poisoned")
                    .insert(id.clone(), queued);
                return Ok(with_answered_ask(
                    json!({"ok":true,"backgroundTaskId":id,"paused":true,"state":"queued",
                    "rendered_text":format!("{id}: resume is waiting for a free worker slot in this project. It continues by itself.")}),
                    answered_ask.as_deref(),
                ));
            }
        }
        self.queued.lock().expect("queued poisoned").remove(id);
        let task = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| ManagerOpError::invalid("Worker disappeared during resume"))?;
        // Dispatch also reads the stored actor when a queued worker gets a slot.
        if operator {
            pause.operator_resuming = true;
        }
        let goes_on_by_itself = pause.operator_resuming;
        let result = self.dispatch_owner_resume(ports, &task, pause).await;
        if result.is_err() {
            self.release_slot(id);
        }
        if goes_on_by_itself {
            self.requeue_owner_resume(&task, None);
        }
        result.map(|reply| with_answered_ask(reply, answered_ask.as_deref()))
    }

    /// Answers the paused worker's own open question with the owner's resume prompt, as
    /// work(action="prompt") answers a pending question, and returns that question's id.
    /// The answer is stored on the ask (answered, with the prompt as its text, answered by
    /// the owner), which retires the parent's pending reminders about it; the resume turn
    /// then carries it as the answer, and finishing the resume marks it delivered.
    ///
    /// Only an unambiguous case is answered: the worker has exactly one open question of
    /// its own, addressed to this owner, that takes a prose answer. A permission ask is
    /// decided through its own acc_-prefixed permission id, never by prompt text, and a
    /// form needs answers keyed by question id, so for those, or when several questions
    /// are open, the prompt stays a plain steer.
    pub fn answer_own_open_ask_with_resume_prompt(
        &self,
        task: &ManagerTaskRecord,
        caller: &str,
        text: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(session) = task.session_id.as_deref() else {
            return Ok(None);
        };
        let own: Vec<AskRequest> = AskStore::list_pending_parent_asks_for_task(
            self.ctx.store.as_ref(),
            &task.background_task_id,
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?
        .into_iter()
        .filter(|ask| ask.asker_session_id == session)
        .collect();
        let [ask] = own.as_slice() else {
            return Ok(None);
        };
        if ask.purpose != AskPurpose::General || ask.parent_session_id.as_deref() != Some(caller) {
            return Ok(None);
        }
        if self
            .ctx
            .store
            .get_ask_form(&ask.request_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(None);
        }
        match self
            .ctx
            .store
            .persist_answer_by(&ask.request_id, text, now_ms(), Some(caller))
        {
            Ok(PersistAnswerResult::Ok { .. }) => Ok(Some(ask.request_id.clone())),
            // The question changed, closed or was answered differently in the meantime:
            // the prompt is then delivered as an ordinary steer.
            Ok(_) => Ok(None),
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] resume prompt for {} did not answer ask {}: {error}",
                    task.background_task_id, ask.request_id
                );
                Ok(None)
            }
        }
    }

    /// The question whose answer, carried by the prepared resume turn, has the text
    /// `prompt`, if there is one.
    pub fn resume_turn_answer_with_text(
        &self,
        pause: &prefrontal_core_store::TaskPause,
        prompt: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        let asks: Vec<String> =
            serde_json::from_str(&pause.resume_ask_ids_json).unwrap_or_default();
        for ask_id in asks {
            let answer = AskStore::get(self.ctx.store.as_ref(), &ask_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .and_then(|ask| ask.answer);
            if answer.as_deref() == Some(prompt) {
                return Ok(Some(ask_id));
            }
        }
        Ok(None)
    }

    pub fn queued_owner_resume(&self, task: &ManagerTaskRecord) -> Option<QueuedTask> {
        let progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
        let at = progress["ownerResumeQueuedAt"].as_i64()?;
        let pause = self
            .ctx
            .store
            .get_task_pause(&task.background_task_id)
            .ok()
            .flatten()
            .filter(|pause| pause.resumed_at.is_none() && pause.resume_prompt.is_some())?;
        // A terminal refusal ends the attempt, not the owner hold. Only a new
        // owner resume call may renew its identity and request another dispatch.
        if self
            .ctx
            .store
            .get_intent(pause.resume_send_id.as_deref()?)
            .ok()?
            .is_some_and(|intent| intent.status == EffectStatus::Terminal)
        {
            return None;
        }
        let mut queued = QueuedTask::from_record(task, at);
        queued.queued_at = at;
        queued.resume = true;
        Some(queued)
    }

    /// Queue a resume again after a try that didn't get through. It keeps its send id, so
    /// another try can't give the worker a second message. Nothing is queued once the resume
    /// got through or was refused.
    pub(crate) fn requeue_owner_resume(&self, task: &ManagerTaskRecord, tries: Option<(u32, i64)>) {
        if let Some(mut queued) = self.queued_owner_resume(task) {
            let tries = tries.map_or(1, |(tries, _)| tries.saturating_add(1));
            queued.resume_tries = Some((tries, now_ms()));
            self.queued
                .lock()
                .expect("queued poisoned")
                .insert(task.background_task_id.clone(), queued);
        }
    }

    /// Whether a queued resume may be tried now. The pause after a try leaves out the time that
    /// the computer slept, because a runner needs a moment after a wake-up, too.
    pub(crate) fn owner_resume_due(&self, queued: &QueuedTask) -> bool {
        queued.resume_tries.is_none_or(|(tries, at)| {
            let pause = match tries {
                ..=1 => 30_000,
                2 => 60_000,
                3 => 120_000,
                _ => 300_000,
            };
            // A clock that was set back must not hold the resume.
            !(0..pause).contains(&self.awake.awake_between(at, now_ms()))
        })
    }

    /// Try a resume again whose earlier send got no clear answer. Its journal entry is still
    /// open, and an ordinary dispatch would only read it. Returns whether the earlier send
    /// started no run.
    async fn retry_open_owner_resume(
        &self,
        ports: &dyn WorkPorts,
        session: &str,
        send_id: &str,
    ) -> bool {
        let Ok(Some(intent)) = self.ctx.store.get_intent(send_id) else {
            return false;
        };
        if !matches!(
            intent.status,
            EffectStatus::SentPending | EffectStatus::OutcomeUnknown
        ) {
            return false;
        }
        let started_no_run = match self.llm_runner_consumer_for_session(session).await {
            Ok(consumer) => self
                .llm_runner_effect_executor(consumer)
                .resume_started_no_run(session, send_id)
                .await
                .unwrap_or(false),
            Err(_) => false,
        };
        // The person was told that the resume goes on by itself, so the tries have no limit.
        let backoff = ReconcileBackoff {
            max_attempts: i64::MAX,
            ..ReconcileBackoff::default()
        };
        ports
            .reconcile_substrate_intent(&intent, now_ms(), &backoff)
            .await;
        started_no_run
    }

    pub fn owner_pause_stop_confirmed(&self, task: &ManagerTaskRecord) -> bool {
        let Ok(Some(pause)) = self.ctx.store.get_task_pause(&task.background_task_id) else {
            return false;
        };
        if pause.stop_run_id.is_none() {
            return true;
        }
        let progress: Value = task
            .progress_json
            .as_deref()
            .and_then(|p| serde_json::from_str(p).ok())
            .unwrap_or_default();
        progress["ownerPauseStoppedAt"].as_i64() == Some(pause.paused_at)
    }

    pub async fn retire_refused_owner_resume(
        &self,
        id: &str,
        send_id: &str,
    ) -> Result<(), ManagerOpError> {
        let lock =
            crate::llm_runner_consumer::task_run_state_lock(&self.llm_runner_task_locks, id).await;
        let _guard = lock.lock().await;
        let task = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "The worker's record was removed while a refused resume was being cleared.",
                )
            })?;
        let mut state = parse_llm_runner_run_state(&task);
        let before = serde_json::to_string(&state).unwrap();
        state.retire_refused_resume_attempt(send_id);
        let after = serde_json::to_string(&state).unwrap();
        if before != after {
            self.ctx
                .store
                .set_task_substrate_run_json(id, Some(&after), now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
        }
        self.queued.lock().expect("queued poisoned").remove(id);
        Ok(())
    }

    pub async fn dispatch_owner_resume(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        pause: prefrontal_core_store::TaskPause,
    ) -> Result<Value, ManagerOpError> {
        let id = &task.background_task_id;
        let retired = self
            .release_owner_paused_outcome(ports, task, now_ms())
            .await?;
        let fresh = self
            .ctx
            .store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "The worker's record was removed during resume, so nothing was resumed.",
                )
            })?;
        if fresh.task_state.as_deref() == Some("completed") {
            self.ctx
                .store
                .end_task_pause(id, "completed_on_resume", now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            return Ok(
                json!({"ok":true,"backgroundTaskId":id,"paused":false,"state":"completed",
                "releasedOutcome":true,"followUpStarted":false,"retiredWorkerMessages":retired,
                "rendered_text":format!("The worker had already finished, so core released its result without another turn.{}", retired_messages_text(&retired))}),
            );
        }
        let task = &fresh;
        if let Some(intent) = self
            .ctx
            .store
            .get_intent(pause.resume_send_id.as_deref().unwrap())
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .filter(|intent| intent.status == EffectStatus::Terminal)
        {
            self.retire_refused_owner_resume(id, pause.resume_send_id.as_deref().unwrap())
                .await?;
            return Err(ManagerOpError {
                code: "resume_refused",
                message: resume_refused_message(&intent),
            });
        }
        let session = task
            .session_id
            .as_deref()
            .ok_or_else(|| ManagerOpError::invalid("Worker has no session"))?;
        let provider = task
            .owner_provider_id
            .as_deref()
            .ok_or_else(|| ManagerOpError::invalid("Worker has no owner"))?;
        // The resume turn is owner input when it carries owner text (queued steers, answers or
        // a resume steer), not when it only tells the worker to continue.
        let bare = matches!(
            pause.resume_prompt.as_deref(),
            Some(OWNER_RESUME_TEXT | OPERATOR_RESUME_TEXT | OWNER_RESUME_OF_OPERATOR_PAUSE_TEXT)
        );
        let resume_input =
            (!bare).then_some(prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt);
        if task.task_state.as_deref() == Some("completed") {
            let spec = self
                .worker_prompt_intent_spec(
                    &task,
                    session,
                    provider,
                    pause.resume_prompt.as_deref().unwrap(),
                    "owner-resume",
                    pause.resume_send_id.as_deref(),
                    resume_input,
                )
                .await
                .map_err(|error| ManagerOpError {
                    code: "stored_worker_model_invalid",
                    message: error.to_string(),
                })?;
            match self
                .ctx
                .store
                .claim_follow_up(id, task.row_version, &spec, now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                TaskCasOutcome::Applied { .. } => {}
                TaskCasOutcome::Lost => {
                    return Err(ManagerOpError {
                        code: "conflict",
                        message: "The delivery changed or was settled during resume".into(),
                    })
                }
            }
        }
        let mut payload =
            worker_nudge_payload(&task, session, pause.resume_prompt.as_deref().unwrap()).map_err(
                |error| ManagerOpError {
                    code: "stored_worker_model_invalid",
                    message: error.to_string(),
                },
            )?;
        // The stopped run may no longer be the session's current run after a restart.
        // Let the send executor join live work without changing its routing decision.
        // When no run remains, the executor starts a new run with the task's settings.
        crate::llm_runner_consumer::request_steer(&mut payload);
        payload[crate::message_marks::OWNER_WORDS] = serde_json::Value::Bool(true);
        crate::message_marks::worker_words(&self.ctx.store, &task, &mut payload);
        if let Some(input) = resume_input {
            crate::llm_runner_consumer::mark_send_input(&task, &mut payload, input);
        }
        let resume_id = pause.resume_send_id.as_deref().unwrap();
        let earlier_started_no_run = pause.operator_resuming
            && self
                .retry_open_owner_resume(ports, session, resume_id)
                .await;
        let input = EffectDispatchInput {
            effect_id: resume_id.to_owned(),
            task_id: Some(id.clone()),
            effect_type: "prompt_session".into(),
            target_session: Some(session.into()),
            owner_provider: provider.into(),
            transport: Some("in_process".into()),
            payload,
            reconcile_deadline: None,
        };
        #[cfg(any(test, feature = "test-support"))]
        let scripted = self.dispatch_outcome_override.lock().unwrap().clone();
        // A lost send reply may still mean the worker received the prompt. Its
        // recorded send ID lets recovery check delivery without another continue turn.
        #[cfg(any(test, feature = "test-support"))]
        let (delivered, unconfirmed) = if let Some(outcome) = scripted {
            let unconfirmed = matches!(outcome, DispatchOutcome::OutcomeUnknown);
            (
                self.dispatch_scripted_worker_prompt(input, outcome).await,
                unconfirmed,
            )
        } else {
            resume_admission(ports.dispatch_effect_explicit(provider, input).await?)
        };
        #[cfg(not(any(test, feature = "test-support")))]
        let (delivered, unconfirmed) =
            resume_admission(ports.dispatch_effect_explicit(provider, input).await?);
        if delivered && unconfirmed && pause.operator_resuming {
            // A run-start event or a later try can confirm this stored send. It may have
            // started a run, which needs the place, unless the record or the runner says no.
            let state = self
                .ctx
                .store
                .get_task(id)
                .ok()
                .flatten()
                .map(|task| parse_llm_runner_run_state(&task));
            if state.is_some_and(|state| {
                state.send_is_not_out(resume_id)
                    || (earlier_started_no_run && state.admission_refused(resume_id))
            }) {
                self.release_slot(id);
            }
            return Ok(json!({"ok":true,"backgroundTaskId":id,"paused":true,"state":"queued"}));
        }
        if !delivered {
            if let Some(intent) = self
                .ctx
                .store
                .get_intent(pause.resume_send_id.as_deref().unwrap())
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .filter(|intent| intent.status == EffectStatus::Terminal)
            {
                self.retire_refused_owner_resume(id, pause.resume_send_id.as_deref().unwrap())
                    .await?;
                return Err(ManagerOpError {
                    code: "resume_refused",
                    message: resume_refused_message(&intent),
                });
            }
            return Err(ManagerOpError { code: "resume_not_accepted", message: "Runner did not confirm the continuation; worker stays paused. Retry resume with the same prompt.".into() });
        }
        let now = now_ms();
        self.ctx
            .store
            .complete_task_resume(id, now)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if let Ok(Some(fresh)) = self.ctx.store.get_task(id) {
            self.seed_liveness_probe_population_from(ports, &[fresh], now);
        }
        if let Some(candidate) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session) {
            candidate.pending_error = None;
            candidate.soft_gate_since = None;
            candidate.soft_gate_reason = None;
            candidate.contract_nudge_attempts = 0;
            candidate.contract_last_nudge_ms = None;
            candidate.contract_nudge_text = None;
            candidate.contract_refusal = None;
            candidate.reset_stall_nudges();
            candidate.last_activity_ms = now;
        }
        let state = self
            .ctx
            .store
            .get_task(id)
            .ok()
            .flatten()
            .map(|task| parse_llm_runner_run_state(&task))
            .unwrap_or_default();
        let carrier = state
            .folded_sends
            .get(resume_id)
            .map(String::as_str)
            .unwrap_or(resume_id);
        let folded = state
            .folded_sends
            .iter()
            .filter(|(original, into)| {
                into.as_str() == carrier && state.steer_order.contains(original)
            })
            .count();
        let awaiting = state
            .pending_steers
            .keys()
            .filter(|id| !state.folded_sends.contains_key(*id))
            .count();
        // Most resumes carry no cut steers; say nothing about them then.
        let detail = if awaiting > 0 {
            format!(" {awaiting} earlier steers still await delivery evidence; continuation held for ordered folding.")
        } else if folded > 0 {
            format!(" {folded} earlier undelivered steers folded into the continuation.")
        } else {
            String::new()
        };
        Ok(
            json!({"ok":true,"backgroundTaskId":id,"sessionId":session,"paused":false,
                "earlierUndeliveredSteersFolded":folded,"earlierSteersAwaitingOutcome":awaiting,
                "rendered_text":format!("{id}: resumed in {session}.{detail}")}),
        )
    }

    /// Keep an intent an open owner pause blocks out of this reconcile pass, after
    /// settling a paused prompt that the worker's run record already shows delivered
    /// (see `settle_paused_prompt_from_run_record`). Returns `None` when no pause holds
    /// the intent, else how many intents this call settled (0 or 1).
    pub fn settle_or_hold_paused_intent(&self, intent: &EffectIntent, now: i64) -> Option<usize> {
        if !self.pause_blocks_intent(intent) {
            return None;
        }
        match crate::llm_runner_consumer::settle_paused_prompt_from_run_record(
            &self.ctx.store,
            intent,
            now,
        ) {
            Ok(settled) => Some(usize::from(settled)),
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] paused prompt {} not settled from its run record: {error}",
                    intent.effect_id
                );
                Some(0)
            }
        }
    }

    pub fn pause_blocks_intent(&self, intent: &EffectIntent) -> bool {
        prefrontal_core_store::PAUSE_BLOCKED_EFFECT_TYPES.contains(&intent.effect_type.as_str())
            && (intent
                .task_id
                .as_deref()
                .is_some_and(|id| self.worker_is_paused(id))
                || (intent.effect_type == "prompt_session"
                    && intent
                        .target_session
                        .as_deref()
                        .is_some_and(|session| self.worker_session_is_paused(session))))
    }

    pub fn queue_paused_prompt(
        &self,
        id: &str,
        params: &Value,
        text: &str,
        key: Option<&str>,
    ) -> Result<Option<Value>, ManagerOpError> {
        let Some(pause) = self
            .ctx
            .store
            .get_task_pause(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .filter(|pause| pause.resumed_at.is_none())
        else {
            return Ok(None);
        };
        let caller =
            opt_str(params, "callerSessionID").or_else(|| opt_str(params, "parentSessionId"));
        if params["permissionNotice"] != true && caller.as_deref() != Some(&pause.paused_by) {
            return Err(ManagerOpError {
                code: "not_owner",
                message: "Only the owning head may steer its paused worker".into(),
            });
        }
        if pause.resume_send_id.is_some() {
            return Err(ManagerOpError {
                code: "busy",
                message: "A resume turn is already prepared; retry this steer after resume settles"
                    .into(),
            });
        }
        let key = key
            .map(str::to_string)
            .unwrap_or_else(|| format!("paused-steer-{id}-{}", now_ms()));
        let inserted = self
            .ctx
            .store
            .queue_paused_task_message(id, &key, text, now_ms())
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if !inserted
            && self
                .ctx
                .store
                .get_task_pause(id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .is_some_and(|pause| pause.resume_send_id.is_some())
        {
            return Err(ManagerOpError {
                code: "busy",
                message: "Resume prepared before this steer could be queued; retry it after resume"
                    .into(),
            });
        }
        Ok(Some(
            json!({"ok":true,"action":"queued","state":"paused","delivery":"queued_until_resume"}),
        ))
    }

    /// Retry stops for persisted owner holds in case the previous reply was lost.
    /// Startup must never resume a held task or create a new continue turn.
    pub async fn run_paused_stop_recovery(&self) {
        let Ok(ids) = self.ctx.store.paused_task_ids() else {
            return;
        };
        for id in ids {
            let Ok(Some(task)) = self.ctx.store.get_task(&id) else {
                continue;
            };
            if task.task_state.as_deref() != Some("running") {
                continue;
            }
            let Ok(Some(pause)) = self.ctx.store.get_task_pause(&id) else {
                continue;
            };
            if let Some(send_id) = pause.resume_send_id.as_deref().filter(|send_id| {
                self.ctx
                    .store
                    .get_intent(send_id)
                    .ok()
                    .flatten()
                    .is_some_and(|intent| intent.status == EffectStatus::Terminal)
            }) {
                let _ = self.retire_refused_owner_resume(&id, send_id).await;
            }
            let state = parse_llm_runner_run_state(&task);
            if let Some(session) = task.session_id.as_deref().filter(|_| {
                !state.queued_send_ids.is_empty() || !state.inbox_queued_sends.is_empty()
            }) {
                if let Ok(consumer) = self.llm_runner_consumer_for_session(session).await {
                    let handoff = crate::llm_runner_consumer::task_run_state_lock(
                        &self.llm_runner_task_locks,
                        &crate::llm_runner_consumer::inbox_handoff_lock_key(&id),
                    )
                    .await;
                    let _guard = handoff.lock().await;
                    if let Err(error) = self
                        .llm_runner_effect_executor(consumer)
                        .retract_owner_paused_sends(session)
                        .await
                    {
                        tracing::warn!(%error, session, "paused worker's queued sends could not be withdrawn from the runner yet; the next pause check retries");
                    }
                }
            }
            if let Some(run) = pause.stop_run_id.as_deref() {
                if self.owner_pause_stop_confirmed(&task) {
                    continue;
                }
                if let Err(error) = self.request_worker_safe_stop(&task, run, false).await {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] paused worker {id} stop remains unconfirmed: {}",
                        error.message
                    );
                    continue;
                }
            }
            if self
                .ctx
                .store
                .record_paused_slot_release(&id, false, now_ms())
                .unwrap_or(false)
            {
                self.release_slot(&id);
            }
        }
    }
}

fn resume_admission(outcome: DispatchOutcome) -> (bool, bool) {
    let unknown = matches!(outcome, DispatchOutcome::OutcomeUnknown);
    (
        unknown
            || matches!(
                outcome,
                DispatchOutcome::Result { .. } | DispatchOutcome::WaitingOnRun { .. }
            ),
        unknown,
    )
}

const OPERATOR_RESUME_TEXT: &str = "The user paused this task and has now resumed it. Continue in this same session and worktree; do not restart the task.";
const OWNER_RESUME_OF_OPERATOR_PAUSE_TEXT: &str = "The user had paused this task, and the owning head resumed it. Continue in this same session and worktree; do not restart the task.";
