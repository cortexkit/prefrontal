use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::effect_dispatch::EffectExecutor;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::llm_runner_consumer::service_items::selected_model_json;
use crate::llm_runner_consumer::service_items::zombie_reselect_input;
use crate::op_error::ManagerOpError;
use crate::routing_wire::RouteOutcome;
use crate::system_reminder::system_reminder;
use crate::task_lifecycle::broca_resume::broca_interrupt_resume_state;
use crate::task_lifecycle::broca_resume::BrocaResumeCause;
use crate::task_lifecycle::broca_resume::BROCA_INTERRUPT_RESUME_KEY;
use crate::task_lifecycle::work_delivery_items::build_worker_steer_payload;
use crate::task_lifecycle::work_delivery_items::campaign_prompt_refusal;
use crate::task_lifecycle::work_delivery_items::parent_context_from_params;
use crate::task_lifecycle::work_delivery_items::parent_wake_provider_for_task;
use crate::task_lifecycle::work_delivery_items::prompt_err;
use crate::task_lifecycle::work_delivery_items::prompt_status_unconfirmed;
use crate::task_lifecycle::work_delivery_items::remaining_reply_budget;
use crate::task_lifecycle::work_delivery_items::reply_deadline;
use crate::task_lifecycle::work_delivery_items::slot_prompt;
use crate::task_lifecycle::work_delivery_items::startup_steer_queue_reply;
use crate::task_lifecycle::work_delivery_items::startup_steer_records;
use crate::task_lifecycle::work_delivery_items::startup_steer_records_from;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_delivery_items::PromptGuard;
use crate::task_lifecycle::work_delivery_items::PromptSessionStatus;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_delivery_items::SlotPrompt;
use crate::task_lifecycle::work_delivery_items::StartGuard;
use crate::task_lifecycle::work_launch_items::is_revival_account_refusal;
use crate::task_lifecycle::work_launch_items::revival_prompt_account_wait_reply;
use crate::task_lifecycle::work_launch_items::RunPromptLanding;
use crate::task_lifecycle::work_launch_items::CIRCUIT_BREAKER_TERMINAL_REASON;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::terminal_effect_message;
use crate::task_lifecycle::work_prompt_items::PromptDeliveryDisposition;
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use crate::task_lifecycle::work_prompt_items::PARENT_ANSWER_REPLY_BUDGET_MS;
use crate::task_lifecycle::work_prompt_items::PROMPT_REPLY_BUDGET_MS;
use crate::task_lifecycle::work_recovery_items::is_unresolved_model_session_error;
use crate::task_lifecycle::work_recovery_items::model_resolution_reselect_attempts;
use crate::task_lifecycle::work_recovery_items::notice_failure_detail;
use crate::task_lifecycle::work_recovery_items::unresolved_model_route_can_reselect;
use crate::task_lifecycle::work_recovery_items::worker_progressed_since;
use crate::task_lifecycle::work_recovery_items::LaunchRouteRefusal;
use crate::task_lifecycle::work_recovery_items::MODEL_RESOLUTION_RESELECT_MAX;
use crate::task_lifecycle::work_recovery_items::ROUTE_SWITCHES_KEY;
use crate::task_lifecycle::work_recovery_items::UNRESOLVED_MODEL_CONTINUATION_PROMPT;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::substrate_wait_credential_label;
use crate::task_lifecycle::work_session_items::substrate_wait_for_task;
use crate::task_lifecycle::work_session_items::write_progress_key;
use crate::task_lifecycle::work_session_items::BrocaContextRevival;
use crate::task_lifecycle::work_session_items::AUTH_RESEND_MIN_GAP_MS;
use crate::task_lifecycle::work_session_items::BROCA_OWNER_FRESH_SESSION_KIND;
use crate::task_lifecycle::work_session_items::SUBSTRATE_AUTH_QUICK_RESENDS;
use crate::work_run_state::broca_context_overflow_stop;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::route_decision_id_for_task;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::BrocaContextOverflowStop;
use crate::work_run_state::BROCA_CONTEXT_REVIVAL_KEY;
use crate::worker_liveness::service_items::AssistantCheckpoint;
use crate::worker_run_limits::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
use crate::worktree::task_checkout::{launch_files, parse_worktree};
use crate::worktree_runtime::service_items::WorktreeOpGuard;
use crate::worktree_runtime::worktree_readiness_error;
use crate::worktree_runtime::WorktreeReadinessMode::ExistingWorker;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::types::IntentOutcome;
use prefrontal_core::effects::types::RecordIntentInput;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::provider_policy::{ProviderPolicyRefusal, PROVIDER_POLICY_REFUSAL};
use prefrontal_core::manager::session_status::WaitingOn;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::task_record::FinalizationIntentSpec;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::ResumeHost;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::time::Instant;

/// A queued startup steer waits for the runner however long the outage lasts; it is
/// dropped only when the daemon reports the runner gone (see `drain_startup_steers`),
/// so the reply names no deadline.
fn outage_steer_pending(session: Option<&str>) -> Value {
    json!({"ok":true,"action":"steered","state":"delivery_pending","sessionId":session,"note":"The worker's runner is restarting. Prefrontal saved the message and delivers it when the runner is back, however long that takes. Don't send it again. If the runner is removed for good, the message is dropped."})
}

fn admit_steer_refusal_warning(task_id: &str) -> Option<u64> {
    static THROTTLE: OnceLock<crate::log_throttle::Throttle> = OnceLock::new();
    THROTTLE
        .get_or_init(|| crate::log_throttle::Throttle::new(Duration::from_secs(60)))
        .admit_at("work_prompt_steer_refused", task_id, Instant::now())
}

fn with_prompt_send_receipt(mut reply: Value, result_json: Option<&str>) -> Value {
    let result = result_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    if let Some(receipt) = result
        .as_ref()
        .and_then(|result| result.get("prompt_receipt"))
    {
        for field in ["delivery", "runId", "deliveryRef"] {
            if !receipt[field].is_null() {
                reply[field] = receipt[field].clone();
            }
        }
    }
    reply
}

fn pending_prompt_delivery(task: &ManagerTaskRecord, effect_id: &str) -> &'static str {
    let run = parse_llm_runner_run_state(task);
    // A pending receipt can also mean the runner is waiting to hand the send
    // over to the host. Name the next turn only for an acknowledged queue request.
    if run.send_submissions.contains_key(effect_id)
        && run.send_by_id(effect_id).is_some_and(|send| {
            crate::llm_runner_consumer::SendDelivery::of_request(&send.request)
                == crate::llm_runner_consumer::SendDelivery::Queue
        })
    {
        "queued_next_turn"
    } else {
        "pending"
    }
}

impl WorkService {
    /// manager.prompt: the background_prompt state router. Routes by the task's CANONICAL
    /// task_state (NOT session-presence or public status, which would steer a finalizing task) over
    /// every state it can have: STEER a running task / RESUME a detached one / REQUEUE a
    /// detached-pending / FOLLOW-UP a terminal one. A per-task `prompts_in_flight` RAII guard rejects
    /// a concurrent second prompt. The running-claim + prompt-intent are written in ONE store tx
    /// (claim_resume / claim_follow_up) so a crash cannot leave a running task with no prompt.
    pub async fn task_lifecycle_prompt_op(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.task_lifecycle_prompt(ports, params).await
    }

    async fn task_lifecycle_prompt(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let mut reply = self.route_task_prompt(Arc::clone(&ports), params).await?;
        // The runner hands an accepted message over only once the calls it holds
        // for that run have ended, so the answer names them.
        if reply["delivery"] == "accepted_into_run" {
            if let Some(calls) = reply["runId"]
                .as_str()
                .and_then(|run| self.held_calls_of_run(ports.as_ref(), &task_id, run, now_ms()))
            {
                reply["heldCalls"] = calls;
            }
        }
        Ok(reply)
    }

    /// The tool calls the runner holds for `run_id`, oldest first, from the status
    /// core remembers. None when core remembers no current status of that run, or
    /// the run holds no call. This never asks the runner.
    pub(crate) fn held_calls_of_run(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        run_id: &str,
        now: i64,
    ) -> Option<Value> {
        let task = self.ctx.store.get_task(task_id).ok().flatten()?;
        let status = ports.cached_broca_status(
            &task,
            &self.worker_reads.run_state(&task),
            task.session_id.as_deref()?,
            now,
        )?;
        if status.run_id.as_deref() != Some(run_id) || !status.runner_wait_at(now) {
            return None;
        }
        let mut calls: Vec<_> = status.held_calls.iter().collect();
        calls.sort_by_key(|call| (call.held_at_ms, call.call_key.as_str()));
        (!calls.is_empty()).then(|| {
            calls
                .into_iter()
                .map(|call| json!({"tool":call.tool, "reason":call.reason, "heldAtMs":call.held_at_ms}))
                .collect()
        })
    }

    async fn route_task_prompt(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        if task_id.starts_with("acc_") {
            return ports.answer_tool_permission(None, params).await;
        }
        if task_id.starts_with("ct_") {
            return campaign_prompt_refusal(self.ctx.store.as_ref(), &task_id);
        }
        let mut prompt_text = req_str(&params, "prompt")?;
        let mut brief_warnings = Vec::new();
        let instruction_supplied = params
            .get("instructionSupplied")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        // Optional caller-supplied STABLE idempotency key. When present it becomes the prompt effect_id
        // (instead of the default now_ms()-stamped id), so a caller that RETRIES the same logical
        // delivery (e.g. the ask coordinator re-driving a parent answer after a markConsumed failure)
        // coalesces on the durable effect_dedup rather than double-delivering to the worker.
        let idempotency_key = opt_str(&params, "idempotencyKey")
            .or_else(|| opt_str(&params, "sendId"))
            .or_else(|| opt_str(&params, "send_id"))
            .or_else(|| opt_str(&params, "callId"))
            .or_else(|| opt_str(&params, "call_id"));

        if let Some(reply) =
            self.queue_paused_prompt(&task_id, &params, &prompt_text, idempotency_key.as_deref())?
        {
            return Ok(reply);
        }

        // Per-task in-flight guard (RAII): reject a concurrent second prompt before any slot/dispatch.
        if !self
            .prompts_in_flight
            .lock()
            .expect("prompts_in_flight poisoned")
            .insert(task_id.clone())
        {
            return Ok(prompt_err(
                "busy",
                &format!("A prompt is already in progress for {task_id}"),
            ));
        }
        let guard = PromptGuard {
            set: Arc::clone(&self.prompts_in_flight),
            task_id: task_id.clone(),
        };

        // The wire default is the launch budget so a host caller's own request
        // timeout never fires first. Module-internal callers that are not on a
        // request clock (the parent-answer revival pass) pass a longer budget:
        // a `starting` receipt tells them nothing durable happened yet.
        let reply_budget_ms = params
            .get("replyBudgetMs")
            .and_then(Value::as_u64)
            .unwrap_or(PROMPT_REPLY_BUDGET_MS);
        let prompt_deadline = reply_deadline(reply_budget_ms);

        let mut task = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("Background task not found: {task_id}"),
            })?;

        if let Some(refusal) = WorkService::never_created_worktree_refusal(&task) {
            return Ok(refusal);
        }

        // Permission results are core-authored system notices, not new owner-written instructions.
        if params["permissionNotice"] != true {
            if let Some(worktree) = task
                .worktree_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<crate::worktree::TaskWorktree>(raw).ok())
            {
                let root = if std::path::Path::new(&worktree.path).is_dir() {
                    std::path::PathBuf::from(&worktree.path)
                } else {
                    std::path::PathBuf::from(&worktree.repo_root)
                };
                let base = worktree.base_sha;
                let brief = prompt_text.clone();
                #[cfg(any(test, feature = "test-support"))]
                if crate::test_mode::active() {
                    assert!(
                        !self.ctx.store.writer_is_held_for_test(),
                        "prompt git/file validation scheduled inside the store writer"
                    );
                }
                #[cfg(any(test, feature = "test-support"))]
                let validation_store = Arc::clone(&self.ctx.store);
                let validation = tokio::task::spawn_blocking(move || {
                    #[cfg(any(test, feature = "test-support"))]
                    if crate::test_mode::active() {
                        assert!(
                            !validation_store.writer_is_held_for_test(),
                            "prompt git/file validation ran inside the store writer"
                        );
                    }
                    crate::task_lifecycle::brief_validation::validate(&root, &base, &brief)
                })
                .await
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
                match validation {
                    Ok(paths) => {
                        prompt_text
                            .push_str(&crate::task_lifecycle::brief_validation::warning(&paths));
                        brief_warnings = paths;
                    }
                    Err(refusal) => return Ok(refusal.value()),
                }
            }
        }

        // A prompt sent before the parent received a question remains an ordinary
        // instruction. It may reach the live worker but must not resolve the ask
        // or revive a finished task while that question is still open.
        if task.finalized_at.is_some() {
            return Ok(
                json!({ "ok": false, "code": "finalized", "error": format!("Task is finalized and cannot be prompted: {task_id}") }),
            );
        }
        if params["permissionNotice"] == true
            && !matches!(
                task.task_state.as_deref().unwrap_or(&task.status_snapshot),
                "running" | "starting" | "detached_running" | "detached_pending"
            )
        {
            return Ok(prompt_err(
                "session_not_live",
                "Permission results never revive a finished task",
            ));
        }
        match AskStore::get_active_for_task(self.ctx.store.as_ref(), &task_id) {
            // A terminal run's held call cannot receive an answer. Only the
            // ordinary follow-up claim may supersede it and revive the task.
            Ok(Some(ask))
                if params["steerOnly"] == true
                    && task.can_follow_up()
                    && self
                        .ctx
                        .store
                        .is_held_worker_ask(&ask.request_id)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?
                    && self
                        .ctx
                        .store
                        .task_has_ended_held_worker_ask(&task_id)
                        .map_err(|e| ManagerOpError::store(e.to_string()))? => {}
            Ok(Some(_))
                if params["steerOnly"] == true
                    && matches!(
                        task.task_state.as_deref().unwrap_or(&task.status_snapshot),
                        "running" | "starting" | "detached_running"
                    ) => {}
            Ok(Some(_)) => {
                return Ok(
                    json!({ "ok": false, "code": "awaiting_answer", "error": "Task is awaiting your ANSWER: send it as the answer, not a prompt" }),
                )
            }
            Ok(None) => {}
            Err(e) => return Err(ManagerOpError::store(e.to_string())), // fail closed: don't prompt over a possibly-blocked task
        }

        if let Some(reply) = self.never_started_steer_refusal(&task, &params)? {
            return Ok(reply);
        }
        let state = task
            .task_state
            .clone()
            .unwrap_or_else(|| task.status_snapshot.clone());
        // A circuit-breaker stop is a worker behaviour the parent can correct, so it follows up
        // like a failure. Rows the breaker stopped before it failed tasks are still `cancelled`
        // with that reason; treat them as failed here (the follow-up claim accepts them too).
        let mut state = if state == "cancelled"
            && task.terminal_reason.as_deref() == Some(CIRCUIT_BREAKER_TERMINAL_REASON)
        {
            "error".to_string()
        } else {
            state
        };
        let mut has_session = task.session_id.as_deref().is_some_and(|s| !s.is_empty());
        if state == "detached_pending" && !has_session && instruction_supplied {
            return Ok(prompt_err(
                "requeue_drops_instruction",
                "This task has no session; a requeue restarts it from its original launch brief and cannot carry new text. Call work(prompt) again with no text to requeue as-is, or cancel and relaunch with the new brief.",
            ));
        }
        if runs_on_llm_runner(&task)
            && task.can_follow_up()
            && opt_str(&params, "agent")
                .as_deref()
                .is_some_and(|agent| task.agent.as_deref() != Some(agent))
        {
            return Ok(prompt_err(
                "agent_switch_unsupported",
                "llm-runner substrate tasks do not support follow-up prompts that switch agents",
            ));
        }

        // IDEMPOTENCY REPLAY GUARD: when a stable key is supplied, its effect_id is a durable record of
        // an EARLIER delivery of THIS logical prompt. A retry must NOT enter a state-changing branch
        // (steer/resume/follow-up all mutate the task + would let dedup return the OLD result while the
        // branch had already flipped the task back to running and cleared its terminal result: the
        // exact bug: state mutated, no new prompt sent). So decide by the EXISTING intent's status
        // BEFORE any branch, and only fall through to a real retry for retired/absent intents.
        if let Some(key) = idempotency_key.as_deref() {
            match self.ctx.store.get_intent(key) {
                Ok(Some(intent)) => match intent.status {
                    EffectStatus::WaitingOnRun => {
                        return Ok(
                            json!({"ok":true, "action":"steered", "state":state, "sessionId":task.session_id, "delivery":"accepted_into_run", "runId":intent.waiting_run_id()}),
                        );
                    }
                    // Report what the original send proved without re-entering a
                    // delivery branch or mutating the task.
                    EffectStatus::Completed
                    | EffectStatus::SentPending
                    | EffectStatus::OutcomeUnknown => {
                        return Ok(with_prompt_send_receipt(
                            json!({ "ok": true, "action": "already_delivered", "state": state, "sessionId": task.session_id,
                                "delivery": pending_prompt_delivery(&task, key) }),
                            intent.result_json.as_deref(),
                        ));
                    }
                    // The prior delivery was terminalized (target gone); do not resurrect it.
                    EffectStatus::Terminal => {
                        return Ok(prompt_err(
                            "terminal",
                            "The parent-answer delivery was terminalized (target missing)",
                        ));
                    }
                    // Retired (never sent / superseded): fall through to a real retry below.
                    EffectStatus::NotSent | EffectStatus::Superseded => {}
                },
                Ok(None) => {} // no prior intent → first delivery, proceed normally
                Err(e) => return Err(ManagerOpError::store(e.to_string())), // fail closed
            }
        }

        // The worker's chat still holds the refused input, so any prompt would send it to
        // the same provider again.
        if state == "error" && task.terminal_reason.as_deref() == Some(PROVIDER_POLICY_REFUSAL) {
            return Ok(prompt_err(
                "provider_refused_input",
                &self.refused_input_advice(&task)?,
            ));
        }

        if slot_prompt(&task).is_some() {
            let key = idempotency_key
                .clone()
                .unwrap_or_else(|| format!("slot-steer-{task_id}-{}", now_ms()));
            if slot_prompt(&task).is_some_and(|prompt| prompt.effect_id != key) {
                self.queue_startup_steer(&task_id, &key, &prompt_text, now_ms())?;
            }
            return Ok(self.slot_prompt_queue_reply(&task));
        }

        // A task is `starting` after launch admission but before its first prompt lands. Persist
        // this steer against that execution instead of rejecting it or sending it ahead of the
        // launch brief. The queue uses the call's stable send/idempotency key so retries coalesce.
        if state == "starting" {
            let effect_id = idempotency_key
                .clone()
                .unwrap_or_else(|| format!("startup-steer-{task_id}-{}", now_ms()));
            match self.queue_startup_steer(&task_id, &effect_id, &prompt_text, now_ms())? {
                Some(record) => {
                    let mut reply = startup_steer_queue_reply(&task, &record);
                    if !brief_warnings.is_empty() {
                        reply["warnings"] = json!(brief_warnings);
                    }
                    return Ok(reply);
                }
                None => {
                    // The first prompt may have completed between our initial read and this CAS.
                    // Route against the fresh state rather than asking the caller to poll/retry.
                    task = self
                        .ctx
                        .store
                        .get_task(&task_id)
                        .map_err(|error| ManagerOpError::store(error.to_string()))?
                        .ok_or_else(|| {
                            ManagerOpError::store(format!(
                                "Task disappeared during startup prompt: {task_id}"
                            ))
                        })?;
                    state = task
                        .task_state
                        .clone()
                        .unwrap_or_else(|| task.status_snapshot.clone());
                    has_session = task.session_id.as_deref().is_some_and(|s| !s.is_empty());
                }
            }
        }

        if let Some(reply) = self.never_started_steer_refusal(&task, &params)? {
            return Ok(reply);
        }
        // A session core declared overflowed cannot take a message: anything appended to it
        // overflows again at once. A stopped worker continues in a fresh session through the
        // follow-up below; any other state (a stop still being recorded) is refused by name.
        if has_session && !task.can_follow_up() && broca_context_overflow_stop(&task).is_some() {
            return Ok(prompt_err("context_overflow_session", &format!(
                "Task {task_id}'s session overflowed the model context and cannot take a message; core is stopping the worker. Once work show reports it stopped, work prompt opens a fresh session with the saved handoff and your prompt."
            )));
        }
        if let Some(reason) = crate::llm_runner_consumer::mason_plan_wake_refusal(
            &task,
            self.ctx
                .store
                .work_item_for_execution(&task_id)
                .ok()
                .flatten()
                .as_deref(),
        )
        // A prompt to a mason stopped for context overflow opens a fresh session with a
        // freshly composed plan; the overflowed session's plan baseline does not matter.
        .filter(|_| !(task.can_follow_up() && broca_context_overflow_stop(&task).is_some()))
        {
            // A queued Mason has no plan yet because it has not started, not because its
            // plan failed; say that instead of pointing the caller at a plan failure.
            if state == "pending" && task.started_at.is_none() && !has_session {
                let item = self
                    .ctx
                    .store
                    .work_item_for_execution(&task_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?;
                let retry = item.map(|id| format!("work(action=\"run\", id=\"{id}\", prompt=...) replaces it and carries its earlier addenda forward"))
                    .unwrap_or_else(|| "cancel it and launch again with the full brief".into());
                return Ok(prompt_err("execution_not_started", &format!(
                    "Execution {task_id} is queued and has not started, so it cannot take a prompt yet; to change its brief before it starts, {retry}."
                )));
            }
            if crate::llm_runner_consumer::first_send_probe::first_send_unconfirmed(&task) {
                // The probe can still confirm the first send. Ask the owner to prompt again
                // after the worker starts, not to replace the execution.
                return Ok(prompt_err(
                    "execution_not_started",
                    &format!(
                        "Execution {task_id} is still starting: its runner hasn't confirmed its first message yet. Leave it running, and prompt again once work show reports it running."
                    ),
                ));
            }
            return Ok(prompt_err(
                crate::fetch_plan::admission::PLAN_UNAVAILABLE,
                &reason,
            ));
        }

        let mut task = task;

        if state == "running"
            && has_session
            && startup_steer_records(&task)
                .iter()
                .any(|record| record["state"].as_str() == Some("queued"))
        {
            self.drain_startup_steers(ports.as_ref(), &task_id).await;
            task = self
                .ctx
                .store
                .get_task(&task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .unwrap_or(task);
        }

        // Keep new text separate from the paused run's original send: only that original
        // send can resume it. The held text is dispatched after a fresh unpaused status poll.
        if state == "running" && has_session && runs_on_llm_runner(&task) {
            // A previous pause may have ended or been replaced by another wait. Refresh it
            // before deciding whether to hold new text.
            if self.has_substrate_wait(&task) {
                let session = task.session_id.as_deref().unwrap_or_default();
                if let Some((status, snapshot)) =
                    Box::pin(self.llm_runner_status_snapshot_for_task_as(
                        ports.as_ref(),
                        &task,
                        session,
                        "pause_refresh",
                    ))
                    .await?
                {
                    let fresh = self
                        .ctx
                        .store
                        .get_task(&task_id)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?
                        .unwrap_or_else(|| task.clone());
                    if snapshot.matches_current_run(&parse_llm_runner_run_state(&fresh))
                        && self
                            .observe_substrate_wait(
                                ports.as_ref(),
                                &fresh,
                                session,
                                status,
                                Some(&snapshot),
                                now_ms(),
                            )
                            .await
                    {
                        return Ok(prompt_err(
                            "terminal",
                            "The paused task reached its recovery bound",
                        ));
                    }
                    task = self
                        .ctx
                        .store
                        .get_task(&task_id)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?
                        .unwrap_or(task);
                }
            }
            if let Some(wait) =
                substrate_wait_for_task(&task).filter(|wait| wait.on == WaitingOn::AuthRequired)
            {
                let session_id = task.session_id.clone().unwrap_or_default();
                let effect_id = idempotency_key
                    .clone()
                    .unwrap_or_else(|| format!("held-{task_id}-{}", now_ms()));
                let mut payload = build_worker_steer_payload(&task, &session_id, &prompt_text)
                    .map_err(|error| ManagerOpError {
                        code: "stored_worker_model_invalid",
                        message: error.to_string(),
                    })?;
                if params["permissionNotice"] != true {
                    crate::llm_runner_consumer::mark_send_input_from(
                        &self.ctx.store,
                        &task,
                        &mut payload,
                        prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt,
                    );
                }
                if crate::test_mode::active() {
                    let mut run_state = parse_llm_runner_run_state(&task);
                    crate::llm_runner_consumer::hold_worker_send(
                        &mut run_state,
                        &effect_id,
                        payload,
                    );
                    self.ctx
                        .store
                        .set_task_substrate_run_json(
                            &task_id,
                            Some(
                                &serde_json::to_string(&run_state)
                                    .map_err(|e| ManagerOpError::store(e.to_string()))?,
                            ),
                            now_ms(),
                        )
                        .map_err(|e| ManagerOpError::store(e.to_string()))?;
                } else {
                    let consumer =
                        Box::pin(self.llm_runner_consumer_for_session(&session_id)).await?;
                    self.llm_runner_effect_executor(consumer)
                        .hold_new_message(&session_id, &effect_id, payload)
                        .await
                        .map_err(ManagerOpError::executor)?;
                }
                let resend = if wait.resend_attempts >= SUBSTRATE_AUTH_QUICK_RESENDS {
                    // After the quick resends the next one can be half an hour away, and Broca
                    // resumes the run only when the send that started it arrives again. An
                    // owner's prompt is the signal that the credential may be fixed now, so
                    // resend once here, at most once a minute so a looping prompt can't hammer
                    // the provider.
                    let now = now_ms();
                    let recent = wait
                        .last_resend_at
                        .is_some_and(|at| now.saturating_sub(at) < AUTH_RESEND_MIN_GAP_MS);
                    let arrival = if wait.owner_resend_at.is_none() && !recent {
                        self.next_queue_arrival(now)
                    } else {
                        now
                    };
                    let queued = QueuedTask::for_auth_resend(&task, arrival);
                    let wait_for_place = || {
                        prompt_err(
                            "queued_slot",
                            "The worker is signed in again, but every worker place of this project is taken. It goes on with your message as soon as one is free.",
                        )
                    };
                    if wait.owner_resend_at.is_some() {
                        return Ok(wait_for_place());
                    } else if recent {
                        "core re-sent the paused send less than a minute ago; re-login is needed if it stays paused".to_string()
                    } else if !self.reserve_revival_slot(&task_id, &queued) {
                        if self.edit_auth_resend(&task_id, &wait, now, |wait| {
                            wait.owner_resend_at = Some(arrival);
                        }) {
                            self.queued
                                .lock()
                                .expect("queued poisoned")
                                .insert(task_id, queued);
                            return Ok(wait_for_place());
                        }
                        "core couldn't record a resend just now; re-login is needed if it stays paused".to_string()
                    } else {
                        // Recorded before the send, as the automatic resends are, so a
                        // restart can't turn one prompt into a burst.
                        if !self.edit_auth_resend(&task_id, &wait, now, |wait| {
                            wait.last_resend_at = Some(now);
                        }) {
                            "core couldn't record a resend just now; re-login is needed if it stays paused".to_string()
                        } else {
                            match self.resend_paused_substrate_send(ports.as_ref(), &task, &session_id).await {
                                Ok(_) => "core re-sent the paused send now; the run resumes if the credential works again".to_string(),
                                Err(error) => {
                                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: owner-prompted resend of the auth-paused Broca send for task {task_id} failed: {error}");
                                    "core's resend just now failed; re-login is needed".to_string()
                                }
                            }
                        }
                    }
                } else {
                    "its admitting send is retried only when the backoff is due".to_string()
                };
                return Ok(prompt_err(
                    "paused_auth_required",
                    &format!(
                        "Task {task_id} is paused. Core resends on a backoff; this usually clears by itself; re-authenticate if it persists: {}. {resend}. Your text was NOT delivered; it is held until a status poll confirms the pause cleared. Do not send it again.",
                        substrate_wait_credential_label(&wait)
                    ),
                ));
            }
        }

        // Probe live session status before choosing steer or revival. A terminal task row
        // does not prove its session stopped, and an old active run row does not prove it is running.
        // A session core stopped for context overflow is never probed or steered: the
        // follow-up below opens a fresh session instead.
        let prompt_status = if has_session
            && !(task.can_follow_up() && broca_context_overflow_stop(&task).is_some())
            && (state == "running"
                || task.can_follow_up()
                || matches!(state.as_str(), "detached_running" | "detached_pending"))
        {
            Some(
                tokio::time::timeout(
                    remaining_reply_budget(prompt_deadline),
                    self.prompt_session_status(ports.as_ref(), &task),
                )
                .await
                .unwrap_or_else(|_| PromptSessionStatus::from_probe(HostStatusProbe::Unconfirmed)),
            )
        } else {
            None
        };
        if state != "running"
            && prompt_status
                .as_ref()
                .is_some_and(|status| status.probe == HostStatusProbe::Active)
        {
            let mut reply = self
                .prompt_steer(
                    ports.clone(),
                    &task,
                    &prompt_text,
                    idempotency_key.as_deref(),
                    &params,
                    prompt_deadline,
                    guard,
                )
                .await?;
            if !brief_warnings.is_empty() {
                reply["warnings"] = json!(brief_warnings);
            }
            return Ok(reply);
        }
        match (state.as_str(), has_session) {
            ("running", true) => {
                self.prompt_steer(
                    ports.clone(),
                    &task,
                    &prompt_text,
                    idempotency_key.as_deref(),
                    &params,
                    prompt_deadline,
                    guard,
                )
                .await
            }
            ("running", false) => Ok(prompt_err(
                "invalid_state",
                "A running task has no session to steer",
            )),
            ("detached_running", true) | ("detached_pending", true) => {
                self.prompt_resume_bound(
                    ports.clone(),
                    &task,
                    &prompt_text,
                    idempotency_key.as_deref(),
                    prompt_deadline,
                    guard,
                    false,
                    Some(parent_context_from_params(&params)),
                )
                .await
            }
            ("detached_pending", false) => self.prompt_requeue(ports.clone(), &task).await,
            ("detached_running", false) => Ok(prompt_err(
                "session_missing",
                "A detached-running task lost its session; cannot resume safely",
            )),
            (_, true) if task.can_follow_up() => {
                self.prompt_follow_up(
                    ports.clone(),
                    &task,
                    &prompt_text,
                    idempotency_key.as_deref(),
                    prompt_deadline,
                    guard,
                    parent_context_from_params(&params),
                )
                .await
            }
            ("completed", false) | ("error", false) => Ok(prompt_err(
                "session_missing",
                "A terminal task has no session to follow up",
            )),
            ("pending", _) => Ok(prompt_err(
                "pending_no_session",
                "Task is pending a slot and is not yet promptable",
            )),
            ("starting", _) => Ok(prompt_err("busy", "Task is mid-start; retry shortly")),
            ("completing", _) => Ok(prompt_err("busy", "Task is mid-finalize; retry shortly")),
            ("cancelled", _) | ("interrupt", _) => Ok(prompt_err(
                "terminal",
                &format!("Task is terminal ({state}) and cannot be prompted"),
            )),
            _ => Ok(prompt_err(
                "invalid_state",
                &format!("Unpromptable state: {state}"),
            )),
        }
        .map(|mut reply| {
            // Preflight or dispatch can outlive this receipt and refuse later;
            // detached continuations refresh context after their actual result.
            if reply["action"] != "follow_up"
                && reply["action"] != "steered"
                && !(reply["action"] == "resumed" && reply["state"] == "delivering")
            {
                self.refresh_accepted_prompt_parent(
                    &task_id,
                    &parent_context_from_params(&params),
                    &reply,
                );
            }
            if !brief_warnings.is_empty() {
                reply["warnings"] = json!(brief_warnings);
            }
            reply
        })
    }

    fn refused_input_advice(&self, task: &ManagerTaskRecord) -> Result<String, ManagerOpError> {
        let store = self.ctx.store.as_ref();
        let item = store
            .work_item_for_execution(&task.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let pin = match item.as_deref() {
            Some(item) => store
                .get_item(item)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .and_then(|item| item.model_pin),
            None => None,
        };
        let next = ProviderPolicyRefusal::from_task(task)
            .zip(item.as_deref())
            .map_or_else(
                || "Launch it again on a different provider.".to_owned(),
                |(refusal, item)| {
                    let refused = crate::llm_runner_consumer::refused_send_input(task);
                    refusal.retry_advice(item, refused, pin.as_deref())
                },
            );
        Ok(format!("Nothing was sent. The provider refused this worker's input on policy, and the worker's chat still contains that input, so a prompt would send it to the same provider again. {next}"))
    }

    pub async fn dispatch_slot_prompt(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: ManagerTaskRecord,
        _start_guard: StartGuard,
    ) {
        let id = task.background_task_id.clone();
        let queued_task = QueuedTask::from_record(&task, now_ms());
        let Some(prompt) = slot_prompt(&task) else {
            self.release_slot(&id);
            let _ = self.ctx.store.clear_slot_prompt(&id, None, now_ms());
            return;
        };
        if !self
            .prompts_in_flight
            .lock()
            .expect("prompts_in_flight poisoned")
            .insert(id.clone())
        {
            self.release_slot(&id);
            self.queued
                .lock()
                .expect("queued poisoned")
                .insert(id, QueuedTask::from_record(&task, prompt.queued_at));
            return;
        }
        let guard = PromptGuard {
            set: Arc::clone(&self.prompts_in_flight),
            task_id: id.clone(),
        };
        let result = async {
            if slot_prompt(&task).is_none() {
                return Ok(prompt_err(
                    "invalid_state",
                    "Queued prompt was cancelled or settled",
                ));
            }
            let deadline = reply_deadline(PARENT_ANSWER_REPLY_BUDGET_MS);
            if task.can_follow_up() {
                let worktree_guard = ports
                    .wait_for_worktree_op(&id, deadline)
                    .await
                    .map_err(ManagerOpError::invalid)?;
                let _guard = guard;
                self.run_prompt_follow_up(
                    ports.clone(),
                    task,
                    prompt.text.clone(),
                    Some(prompt.effect_id.clone()),
                    worktree_guard,
                    true,
                )
                .await
            } else {
                self.prompt_resume_bound(
                    ports.clone(),
                    &task,
                    &prompt.text,
                    Some(&prompt.effect_id),
                    deadline,
                    guard,
                    true,
                    None,
                )
                .await
            }
        }
        .await;
        let current = self.ctx.store.get_task(&id);
        match current {
            Ok(Some(task))
                if slot_prompt(&task).is_some_and(|prompt| !prompt.refused_sends.is_empty()) =>
            {
                self.remember_refused_slot_prompt(&id);
            }
            Ok(Some(task)) if slot_prompt(&task).is_some() => {
                self.release_slot(&id);
                let invalid = result.as_ref().is_ok_and(|reply| {
                    matches!(
                        reply["code"].as_str(),
                        Some("session_missing" | "finalized" | "invalid_state" | "terminal")
                    )
                });
                if invalid
                    && slot_prompt(&task)
                        .is_some_and(|current| current.effect_id == prompt.effect_id)
                {
                    let detail = result.as_ref().map(Value::to_string).unwrap_or_default();
                    self.notify_slot_prompt_refusal(ports.as_ref(), &task, &prompt, &detail)
                        .await;
                    let _ =
                        self.ctx
                            .store
                            .clear_slot_prompt(&id, Some(&prompt.effect_id), now_ms());
                } else {
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(id, QueuedTask::from_record(&task, prompt.queued_at));
                }
            }
            Ok(Some(task)) if task.task_state.as_deref() == Some("running") => {}
            Ok(_) => self.release_slot(&id),
            Err(_) if result.as_ref().is_ok_and(|reply| reply["ok"] == true) => {
                // A successful revival already owns a durable running claim. A failed
                // confirmation read must not free its slot under the live worker.
            }
            Err(_) => {
                self.release_slot(&id);
                // The task's slot_prompt payload is still durable; retry the task
                // read through the shared launch queue on the next scheduler tick.
                self.queued
                    .lock()
                    .expect("queued poisoned")
                    .insert(id, queued_task);
            }
        }
    }

    pub async fn notify_slot_prompt_refusal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        prompt: &SlotPrompt,
        detail: &str,
    ) {
        let id = &task.background_task_id;
        let message = format!("Queued prompt for {id} was not sent: {detail}");

        let (Some(parent), Some(_)) = (
            task.parent_session_id.clone(),
            parent_wake_provider_for_task(task),
        ) else {
            return;
        };
        let Ok(_) = ports.classify_prompt_target(&parent, Some(task)) else {
            return;
        };
        crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "launch_refusal_notice",
            &format!("slot-prompt-refused-{}", prompt.effect_id),
            Some(id),
            &parent,
            &json!({"parts":[{"type":"text","text":message}]}),
            now_ms(),
        );
    }

    /// The slot queue owns refused sends, not the ordinary ambiguous-delivery deadline.
    /// A refusal starts no run, so keep the same request until admission or owner cancellation.
    pub async fn reconcile_refused_slot_send(
        &self,
        ports: &dyn WorkPorts,
        intent: &EffectIntent,
        now: i64,
    ) -> bool {
        // The caller may hold a due-intent snapshot from before account-pause
        // reconciliation retired it. Never dispatch that obsolete snapshot.
        if self
            .ctx
            .store
            .get_intent(&intent.effect_id)
            .ok()
            .flatten()
            .is_some_and(|current| matches!(current.status, EffectStatus::Superseded))
        {
            return true;
        }
        let Some(id) = intent.task_id.as_deref() else {
            return false;
        };
        let task = match self.ctx.store.get_task(id) {
            Ok(Some(task)) => task,
            Err(_) => return true,
            Ok(None) => return false,
        };
        if self.queue_quota_model_move(&task, now) {
            return true;
        }
        let Some(prompt) = slot_prompt(&task) else {
            return false;
        };
        let Some(send) = prompt
            .refused_sends
            .iter()
            .find(|send| send.effect_id == intent.effect_id)
            .cloned()
        else {
            return false;
        };
        Box::pin(self.reconcile_mason_account_pause(ports, &task, now)).await;
        // Only the resume itself may reach a paused worker.
        let is_resume = || {
            let pause = self.ctx.store.get_task_pause(id).ok().flatten();
            pause.is_some_and(|pause| {
                pause.operator_resuming
                    && pause.resume_send_id.as_deref() == Some(intent.effect_id.as_str())
            })
        };
        if self.worker_is_paused(id) && !is_resume() {
            return true;
        }
        // A catalog hold runs on the policy's clock, and its wait needs no notice.
        let now = match (&send.catalog, self.catalog_policy.get()) {
            (None, _) => now,
            (Some(held), Some(policy))
                if held.hold.state()
                    == crate::llm_runner_consumer::catalog_policy::CatalogHoldState::Released =>
            {
                policy.now_ms()
            }
            (Some(_), _) => return true,
        };
        self.notice_refused_slot_send(ports, &task, &prompt, now);
        let account_recheck_due =
            crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
                .is_some_and(|wait| wait.recheck_due(intent.next_reconcile_at, now));
        if send.not_due(now, account_recheck_due) {
            return true;
        }
        let Ok(consumer) =
            Box::pin(self.llm_runner_consumer_for_placement(&task.worker_placement())).await
        else {
            return true;
        };
        let Ok(mut payload) = serde_json::from_str::<Value>(&intent.payload_json) else {
            return true;
        };
        payload["refused_send_retry"] = json!(true);
        let outcome = Box::pin(self.llm_runner_effect_executor(consumer).execute_effect(
            &intent.effect_id,
            &intent.effect_type,
            payload,
            intent.transport.as_deref(),
        ))
        .await;
        if let Ok((outcome, _)) = outcome {
            if let prefrontal_core::effects::ReconcileProbe::Resolved(outcome) =
                crate::redrive_probe::map_redrive_outcome(outcome)
            {
                // The refusal may have left the intent `sent_pending` or `outcome_unknown`.
                if let Err(error) = crate::reconcile_driver::settle_open_intent(
                    self.ctx.store.as_ref(),
                    &intent.effect_id,
                    outcome,
                    now,
                ) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] could not settle resent prompt {}: {error}",
                        intent.effect_id
                    );
                }
            }
        }
        // A transport outage must back off too. A fresh typed refusal has already
        // persisted its own later horizon and must not have that hint shortened.
        for _ in 0..8 {
            let Ok(Some(task)) = self.ctx.store.get_task(id) else {
                break;
            };
            let Some(mut prompt) = slot_prompt(&task) else {
                break;
            };
            let Some(send) = prompt
                .refused_sends
                .iter_mut()
                .find(|send| send.effect_id == intent.effect_id)
            else {
                break;
            };
            if send.retry_at > now {
                break;
            }
            send.attempts = send.attempts.saturating_add(1);
            send.retry_at = now.saturating_add((1_000_i64 << send.attempts.min(8)).min(5 * 60_000));
            let raw = serde_json::to_string(&prompt).expect("slot prompt serialization");
            if !matches!(
                self.ctx
                    .store
                    .update_slot_prompt(id, Some(&raw), task.row_version, now),
                Ok(TaskCasOutcome::Lost)
            ) {
                break;
            }
        }
        self.remember_refused_slot_prompt(id);
        if let Ok(Some(task)) = self.ctx.store.get_task(id) {
            self.queue_quota_model_move(&task, now);
        }
        true
    }

    pub fn notice_refused_slot_send(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        prompt: &SlotPrompt,
        now: i64,
    ) {
        let Some(send) = prompt
            .refused_sends
            .iter()
            .filter(|send| send.catalog.is_none())
            .min_by_key(|send| send.first_refused_at)
        else {
            return;
        };
        if prompt.refusal_notified
            || now.saturating_sub(send.first_refused_at) < crate::routing_wait::MAX_ROUTING_WAIT_MS
        {
            return;
        }
        let (Some(parent), Some(_)) = (
            task.parent_session_id.clone(),
            parent_wake_provider_for_task(task),
        ) else {
            return;
        };
        let Ok(_) = ports.classify_prompt_target(&parent, Some(task)) else {
            return;
        };
        let detail = &send.refusal["detail"];
        let mut message = format!("The runner has refused send {} for worker {} for 30 minutes or more ({}: {}). Core keeps resending the same request with backoff, and the worker has not received it yet.",
            send.recorded.send_id, task.background_task_id, send.refusal["code"].as_str().unwrap_or("unknown"),
            send.refusal["message"].as_str().unwrap_or("no message"));
        // Only account-routing refusals name a routing code and decision; other transient
        // refusals (routing_unavailable, open_failed) carry neither, so print only what is there.
        if let Some(code) = detail["routing_code"].as_str() {
            message.push_str(&format!(" Routing code: {code}."));
        }
        if let Some(decision) = detail["decision_id"].as_str() {
            message.push_str(&format!(" Routing decision: {decision}."));
        }
        if !crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "launch_refusal_notice",
            &format!("slot-prompt-retrying-{}", prompt.effect_id),
            Some(&task.background_task_id),
            &parent,
            &json!({"parts":[{"type":"text","text":message}]}),
            now,
        ) {
            return;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn startup_steer_progress_reads_for_test(&self) -> usize {
        self.startup_steer_progress_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Send startup steers sequentially through the same `prompt_session` effect route as a
    /// running-task steer. The durable IDs make a retry after a crash an effect-dedup replay.
    pub async fn drain_startup_steers(&self, ports: &dyn WorkPorts, task_id: &str) {
        #[cfg(any(test, feature = "test-support"))]
        self.startup_steer_progress_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Ok(Some(eligibility)) = self.ctx.store.task_progress(task_id) else {
            return;
        };
        if eligibility.task_state.as_deref() != Some("running")
            || eligibility.session_id.as_deref().is_none_or(str::is_empty)
            || !startup_steer_records_from(eligibility.progress_json.as_deref())
                .iter()
                .any(|record| record["state"].as_str() == Some("queued"))
        {
            return;
        }
        // Revalidate against the full current task before building any durable effect.
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return;
        };
        if task.task_state.as_deref() != Some("running") {
            return;
        }
        let Some(session_id) = task
            .session_id
            .clone()
            .filter(|session| !session.is_empty())
        else {
            return;
        };
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();
        let queued = startup_steer_records(&task)
            .into_iter()
            .filter(|record| record["state"].as_str() == Some("queued"))
            .collect::<Vec<_>>();
        for record in queued {
            let Some(effect_id) = record["effectId"].as_str().map(str::to_string) else {
                continue;
            };
            let Some(text) = record["text"].as_str() else {
                continue;
            };
            let outage_for_task = || {
                runs_on_llm_runner(&task)
                    .then(|| self.runner_outage_for(&task.worker_placement().module))
                    .flatten()
            };
            if record["boundSession"]
                .as_str()
                .is_some_and(|bound| bound != session_id)
            {
                let _ = self.update_startup_steer(
                    task_id,
                    &effect_id,
                    "dropped",
                    Some("target_session_missing"),
                    None,
                );
                continue;
            }
            if outage_for_task().is_some_and(|outage| outage.is_gone()) {
                let _ = self.update_startup_steer(
                    task_id,
                    &effect_id,
                    "dropped",
                    Some(super::runner_wait::OUTAGE_FAILURE),
                    None,
                );
                continue;
            }
            let baseline = Box::pin(self.revival_generation_baseline(&task)).await;
            let mut payload = if record["payload"].is_object() {
                record["payload"].clone()
            } else {
                match build_worker_steer_payload(&task, &session_id, text) {
                    Ok(mut payload) => {
                        // Startup steers are owner prompts queued before the worker's first turn.
                        crate::llm_runner_consumer::mark_send_input_from(
                            &self.ctx.store,
                            &task,
                            &mut payload,
                            prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt,
                        );
                        payload
                    }
                    Err(error) => {
                        let reason = error.to_string();
                        if let Err(update_error) = self.update_startup_steer(
                            task_id,
                            &effect_id,
                            "dropped",
                            Some(&reason),
                            None,
                        ) {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] could not record refused startup steer for {task_id}/{effect_id}: {}", update_error.message);
                        }
                        continue;
                    }
                }
            };
            payload["runner_outage_steer"] = json!(true);
            let input = EffectDispatchInput {
                effect_id: effect_id.clone(),
                task_id: Some(task_id.to_string()),
                effect_type: "prompt_session".to_string(),
                target_session: Some(session_id.clone()),
                owner_provider: provider_id.clone(),
                transport: Some("in_process".to_string()),
                payload,
                reconcile_deadline: None,
            };
            self.arm_revival_generation_check(task_id, effect_id.clone(), baseline, now_ms());
            let result = {
                #[cfg(any(test, feature = "test-support"))]
                {
                    let scripted = self
                        .dispatch_outcome_override
                        .lock()
                        .expect("dispatch outcome override poisoned")
                        .clone();
                    if let Some(outcome) = scripted {
                        self.dispatch_scripted_effect(input, outcome).await
                    } else {
                        ports.dispatch_effect(&provider_id, input).await
                    }
                }
                #[cfg(not(any(test, feature = "test-support")))]
                {
                    ports.dispatch_effect(&provider_id, input).await
                }
            };
            let (state, reason, run_id) = match result {
                Ok(DispatchOutcome::RunnerNotSent) => {
                    if let Some(outage) = outage_for_task() {
                        self.project_daemon_outage(&task, outage, now_ms());
                        if outage.is_gone() {
                            let _ = self.update_startup_steer(task_id, &effect_id, "dropped", Some(super::runner_wait::OUTAGE_FAILURE), None);
                        }
                    }
                    break; // Preserve order while the runner is not accepting calls.
                }
                Ok(DispatchOutcome::Result { .. }) => ("delivered", None, None),
                Ok(DispatchOutcome::WaitingOnRun { run_id }) => ("accepted_into_run", None, Some(run_id)),
                Ok(DispatchOutcome::OutcomeUnknown) => ("delivery_pending", Some("delivery outcome is unknown; durable reconciliation will retry".to_string()), None),
                Ok(DispatchOutcome::Deferred { .. }) => ("delivery_pending", Some("waiting for runner capability discovery; durable reconciliation will retry".to_string()), None),
                Ok(DispatchOutcome::Terminal { error_code, error_json }) => {
                    ("dropped", Some(error_json.map(|raw| terminal_effect_message(Some(&raw))).unwrap_or_else(|| error_code.unwrap_or_else(|| "worker rejected the queued steer".into()))), None)
                }
                Ok(DispatchOutcome::NotSent | DispatchOutcome::SteerTransportNotSent) => ("dropped", Some("worker did not accept the queued steer".into()), None),
                Err(error) => ("dropped", Some(error.message), None),
            };
            if matches!(
                state,
                "delivered" | "accepted_into_run" | "delivery_pending"
            ) {
                self.note_session_active(ports, &session_id);
            }
            if matches!(state, "delivered" | "accepted_into_run")
                && crate::task_lifecycle::runner_wait::for_task(&task)
                    .is_some_and(|wait| wait.daemon_refusal)
                && outage_for_task().is_none()
            {
                self.runner_session_readable(&session_id, now_ms());
            }
            if let Err(error) = self.update_startup_steer(
                task_id,
                &effect_id,
                state,
                reason.as_deref(),
                run_id.as_deref(),
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] could not record startup steer outcome for {task_id}/{effect_id}: {}", error.message);
            }
        }
    }

    /// [A] STEER a running task in place: NO slot acquire (a running task already owns its slot).
    pub async fn prompt_steer(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: &ManagerTaskRecord,
        text: &str,
        idempotency_key: Option<&str>,
        params: &Value,
        deadline: Instant,
        guard: PromptGuard,
    ) -> Result<Value, ManagerOpError> {
        let sender = crate::call_keepalive::work_sender();
        let mut pulse = crate::call_keepalive::Checkpoints::new(sender.as_deref());
        let cancelled = |_| ManagerOpError {
            code: "turn_stopped",
            message: "The prompt was cancelled. A message already stored stays.".into(),
        };
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "prompt worktree/git preflight ran inside the store writer"
            );
        }
        let task_id = &task.background_task_id;
        let session_id = task.session_id.clone().unwrap_or_default();
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();
        // This branch only steers a bound running session. Rehydration belongs
        // to resume/relaunch: refreshing metadata here can refuse a message to
        // a worker which is already executing in its prepared checkout.
        let live_prepared = parse_worktree(task).filter(|wt| {
            !wt.pending_create
                && !wt.hydration_pending
                && std::path::Path::new(&wt.path).join(".git").exists()
        });
        let with_notice;
        let text = if let Some(worktree) = live_prepared {
            crate::execution_binding::recheck_local(&worktree)?;
            // The dependencies are the running worker's own affair, but it can't know that its
            // checkout was replaced.
            match launch_files::missing_files_notice(&worktree) {
                Some(notice) => {
                    with_notice = format!("{}\n\n{text}", system_reminder(&notice));
                    with_notice.as_str()
                }
                None => text,
            }
        } else if pulse
            .supervise(ports.ensure_worktree_ready(task, ExistingWorker))
            .await
            .map_err(cancelled)?
        {
            with_notice = self.with_dependency_notice(task_id, text);
            &with_notice
        } else {
            return Ok(prompt_err(
                "worktree_not_ready",
                "Worktree is not ready; retry shortly",
            ));
        };
        let baseline = pulse
            .supervise(Box::pin(self.revival_generation_baseline(task)))
            .await
            .map_err(cancelled)?;
        let permission_wait = AskStore::get_active_for_task(self.ctx.store.as_ref(), task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .filter(|ask| runs_on_llm_runner(task) && ask.purpose == AskPurpose::ToolPermission);
        // An open permission card does not mean the run stopped. Request an
        // in-run instruction; the executor checks session status and starts a
        // new turn only when idle. Neither path answers the permission decision.
        let mut payload = build_worker_steer_payload(task, &session_id, text).map_err(|error| {
            ManagerOpError {
                code: "stored_worker_model_invalid",
                message: error.to_string(),
            }
        })?;
        if let Some(ask) = permission_wait {
            payload["tool_permission_steer_id"] = json!(ask.request_id);
        }
        // A permission result is a core-written notice, not owner text the worker was given.
        if params["permissionNotice"] != true {
            crate::llm_runner_consumer::mark_send_input_from(
                &self.ctx.store,
                task,
                &mut payload,
                prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt,
            );
        }
        let effect_id = idempotency_key
            .map(str::to_string)
            .unwrap_or_else(|| format!("steer-{task_id}-{}", now_ms()));
        if let Some(existing) = startup_steer_records(task)
            .into_iter()
            .find(|entry| entry["effectId"] == effect_id)
        {
            if existing["state"] == "queued" {
                return Ok(outage_steer_pending(task.session_id.as_deref()));
            }
            if existing["reason"] == super::runner_wait::OUTAGE_FAILURE {
                return Ok(prompt_err(
                    "runner_unavailable",
                    super::runner_wait::OUTAGE_FAILURE,
                ));
            }
        }
        payload["runner_outage_steer"] = json!(true);
        let input = EffectDispatchInput {
            effect_id: effect_id.clone(),
            task_id: Some(task_id.clone()),
            effect_type: "prompt_session".to_string(),
            target_session: Some(session_id.clone()),
            owner_provider: provider_id.clone(),
            transport: Some("in_process".to_string()),
            payload,
            reconcile_deadline: None,
        };
        self.arm_revival_generation_check(task_id, effect_id.clone(), baseline.clone(), now_ms());
        let rt = Arc::clone(self);
        let rt_ports = ports.clone();
        let dispatch_provider = provider_id.clone();
        let watch_task = task_id.clone();
        let parent_context = parent_context_from_params(params);
        let context_task_id = task_id.clone();
        let steer_text = text.to_owned();
        let steer_payload = input.payload.clone();
        let steer_session = session_id.clone();
        let steer_effect = effect_id.clone();
        let steer_task = task.clone();
        let (fence, mut cancel_dispatch) = if crate::call_keepalive::is_tool_work() {
            let (fence, cancel) =
                crate::effect_dispatch::call_commit::CommitFence::new(effect_id.clone());
            (Some(fence), Some(cancel))
        } else {
            (None, None)
        };
        let dispatch = async move {
            let result = async {
                #[cfg(any(test, feature = "test-support"))]
                rt.prompt_dispatches
                    .lock()
                    .unwrap()
                    .push(input.effect_id.clone());
                #[cfg(any(test, feature = "test-support"))]
                {
                    let scripted_outcome = {
                        rt.dispatch_outcome_override
                            .lock()
                            .expect("dispatch outcome override poisoned")
                            .clone()
                    };
                    if let Some(outcome) = scripted_outcome {
                        return rt.dispatch_scripted_effect(input, outcome).await;
                    }
                }
                #[cfg(any(test, feature = "test-support"))]
                if crate::test_mode::active() {
                    assert!(
                        !rt.ctx.store.writer_is_held_for_test(),
                        "prompt runner dispatch ran inside the store writer"
                    );
                }
                rt_ports.dispatch_effect(&dispatch_provider, input).await
            }
            .await;
            if matches!(&result, Ok(DispatchOutcome::RunnerNotSent)) {
                let now = now_ms();
                let Some(_) = crate::effect_dispatch::call_commit::record(&steer_effect, || {
                    rt.queue_steer(
                        &context_task_id,
                        &steer_effect,
                        &steer_text,
                        Some((&steer_session, &steer_payload)),
                        now,
                    )
                })
                .map_err(|_| cancelled(crate::call_keepalive::RequestEnded))??
                else {
                    return Ok(DispatchOutcome::NotSent);
                };
                if let Some(outage) = rt.runner_outage_for(&steer_task.worker_placement().module) {
                    rt.project_daemon_outage(&steer_task, outage, now);
                    if outage.is_gone() {
                        rt.update_startup_steer(
                            &context_task_id,
                            &steer_effect,
                            "dropped",
                            Some(super::runner_wait::OUTAGE_FAILURE),
                            None,
                        )?;
                    }
                }
            }
            if matches!(
                &result,
                Ok(DispatchOutcome::WaitingOnRun { .. }
                    | DispatchOutcome::Result { .. }
                    | DispatchOutcome::OutcomeUnknown)
            ) {
                rt.refresh_accepted_prompt_parent(
                    &context_task_id,
                    &parent_context,
                    &json!({"ok":true}),
                );
                rt.launch_files_told(&context_task_id);
            }
            result
        };
        let mut handle = tokio::spawn(async move {
            match fence {
                Some(fence) => fence
                    .dispatch(dispatch)
                    .await
                    .map_err(|_| cancelled(crate::call_keepalive::RequestEnded))?,
                None => dispatch.await,
            }
        });
        let dispatch_result = match tokio::time::timeout(
            remaining_reply_budget(deadline),
            &mut handle,
        )
        .await
        {
            Ok(joined) => joined.map_err(|join| {
                ManagerOpError::invalid(format!("prompt steer dispatch panicked: {join}"))
            })?,
            Err(_) => {
                if let Some(cancel) = &mut cancel_dispatch {
                    cancel.hand_off();
                }
                tokio::spawn(async move {
                    let _guard = guard;
                    match handle.await {
                            Ok(Ok(_)) => {}
                            Ok(Err(e)) => eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] detached steer prompt for {watch_task} failed: {}",
                                e.message
                            ),
                            Err(join) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] detached steer prompt for {watch_task} panicked: {join}"
                        ),
                        }
                });
                return Ok(json!({
                    "ok": true,
                    "action": "steered",
                    "state": "delivering",
                    "sessionId": task.session_id,
                    "note": "prompt delivery continuing in background (reply budget reached)"
                }));
            }
        };
        match dispatch_result {
            Ok(DispatchOutcome::RunnerNotSent) => {
                let current = self
                    .ctx
                    .store
                    .get_task(task_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?;
                if current.as_ref().is_some_and(|task| {
                    startup_steer_records(task).iter().any(|entry| {
                        entry["effectId"] == effect_id
                            && entry["reason"] == super::runner_wait::OUTAGE_FAILURE
                    })
                }) {
                    Ok(prompt_err(
                        "runner_unavailable",
                        super::runner_wait::OUTAGE_FAILURE,
                    ))
                } else {
                    Ok(outage_steer_pending(task.session_id.as_deref()))
                }
            }
            Ok(DispatchOutcome::WaitingOnRun { run_id }) => {
                self.note_session_active(ports.as_ref(), &session_id);
                Ok(
                    json!({"ok":true, "action":"steered", "state":"running", "sessionId":task.session_id, "generationCheck":"armed", "delivery":"accepted_into_run", "runId":run_id}),
                )
            }
            Ok(DispatchOutcome::Result { result_json }) => {
                self.note_session_active(ports.as_ref(), &session_id);
                Ok(with_prompt_send_receipt(
                    json!({
                        "ok": true,
                        "action": "steered",
                        "state": "running",
                        "sessionId": task.session_id,
                        "generationCheck": "armed",
                        "delivery": "pending",
                    }),
                    Some(&result_json),
                ))
            }
            Ok(DispatchOutcome::OutcomeUnknown) => {
                self.note_session_active(ports.as_ref(), &session_id);
                let delivery = self
                    .ctx
                    .store
                    .get_task(task_id)
                    .ok()
                    .flatten()
                    .map_or("pending", |current| {
                        pending_prompt_delivery(&current, &effect_id)
                    });
                Ok(json!({
                    "ok": true,
                    "action": "steered",
                    "state": "running",
                    "sessionId": task.session_id,
                    "generationCheck": "armed",
                    "delivery": delivery,
                }))
            }
            Ok(DispatchOutcome::Terminal { .. }) => Ok(prompt_err(
                "session_rejected",
                "The worker session rejected the prompt",
            )),
            Ok(DispatchOutcome::Deferred { retry_at }) => {
                if let Some(held_back) = admit_steer_refusal_warning(task_id) {
                    tracing::warn!(
                        task_id,
                        held_back,
                        retry_at_ms = retry_at,
                        "steer dispatch deferred"
                    );
                }
                // A deferred effect stays a live intent that the reconcile loop sends
                // again at `retry_at` (the effect dispatcher reschedules it rather than
                // retiring it), so this steer is pending, not refused. Telling the head to
                // resend would get the instruction to the worker twice.
                Ok(json!({
                    "ok": true,
                    "action": "steered",
                    "state": "delivery_pending",
                    "sessionId": task.session_id,
                    "retryAtMs": retry_at,
                    "note": "The worker's runner can't take the message yet. Prefrontal keeps it and delivers it on its own. Don't send it again.",
                }))
            }
            Ok(outcome @ (DispatchOutcome::NotSent | DispatchOutcome::SteerTransportNotSent)) => {
                if let Some(held_back) = admit_steer_refusal_warning(task_id) {
                    tracing::warn!(
                        task_id,
                        held_back,
                        "steer dispatch did not reach the runner"
                    );
                }
                if outcome == DispatchOutcome::SteerTransportNotSent {
                    return Ok(prompt_err(
                        "runner_unavailable",
                        "The prompt wasn't delivered: the worker's runner couldn't be reached, for example during its restart. The worker keeps running. Send the prompt again in a minute.",
                    ));
                }
                Ok(prompt_err(
                    "not_sent",
                    "The prompt wasn't delivered: it did not reach the runner. Retry.",
                ))
            }
            Err(error) => {
                let message: String = error.message.chars().take(300).collect();
                if let Some(held_back) = admit_steer_refusal_warning(task_id) {
                    tracing::warn!(task_id, held_back, cause_code = error.code, cause_message = %message, "steer dispatch failed");
                }
                let mut reply = prompt_err(
                    "not_sent",
                    &format!(
                        "The prompt wasn't delivered: the runner answered {}: {message}. Retry once; if it fails the same way, the runner can't take messages for this worker now.",
                        error.code
                    ),
                );
                reply["cause"] = json!({"code": error.code, "message": message});
                Ok(reply)
            }
        }
    }

    /// The message as the worker gets it when the dependencies of its checkout couldn't be
    /// installed, or files are missing since the checkout was made again: after a notice.
    fn with_dependency_notice(&self, task_id: &str, text: &str) -> String {
        match self.dependency_notice(task_id) {
            Some(notice) => format!("{notice}\n\n{text}"),
            None => text.to_owned(),
        }
    }

    fn dependency_notice(&self, task_id: &str) -> Option<String> {
        let task = self.ctx.store.get_task(task_id).ok().flatten()?;
        let worktree = parse_worktree(&task)?;
        let dependencies = crate::worktree::node_hydration_failure(&worktree)
            .map(|error| crate::worktree::node_hydration_failure_notice(&worktree, error));
        let notices: Vec<_> = dependencies
            .into_iter()
            .chain(launch_files::missing_files_notice(&worktree))
            .collect();
        (!notices.is_empty()).then(|| system_reminder(&notices.join("\n\n")))
    }

    /// RESUME a detached task with a live bound session: acquire a slot, validate the host
    /// session is alive + idle, then CAS detached→running AND insert the prompt intent in one tx.
    pub async fn prompt_resume_bound(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: &ManagerTaskRecord,
        text: &str,
        idempotency_key: Option<&str>,
        deadline: Instant,
        guard: PromptGuard,
        reserved_slot: bool,
        parent_context: Option<prefrontal_core::manager::store::ParentContextUpdate>,
    ) -> Result<Value, ManagerOpError> {
        let task_id = &task.background_task_id;
        let session_id = task.session_id.clone().unwrap_or_default();
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();

        if let Some(reason) = crate::llm_runner_consumer::mason_plan_wake_refusal(
            task,
            self.ctx
                .store
                .work_item_for_execution(&task.background_task_id)
                .ok()
                .flatten()
                .as_deref(),
        ) {
            return Ok(prompt_err(
                crate::fetch_plan::admission::PLAN_UNAVAILABLE,
                &reason,
            ));
        }
        if !reserved_slot && !self.reserve_project_for_revival(task) {
            return self.queue_slot_prompt(task, text, idempotency_key);
        }
        // From here, every non-Applied exit MUST release the slot.
        let worktree_guard = match ports.wait_for_worktree_op(task_id, deadline).await {
            Ok(guard) => guard,
            Err(reason) => {
                self.release_slot(task_id);
                return Ok(prompt_err(
                    "worktree_not_ready",
                    &format!("Worktree is not ready: {reason}"),
                ));
            }
        };
        if let Some(reason) = ports
            .ensure_worktree_ready_detail_held(task, &worktree_guard, ExistingWorker)
            .await
        {
            self.release_slot(task_id);
            let error = worktree_readiness_error(reason);
            return Ok(prompt_err(error.code, &error.message));
        }
        let text = &self.with_dependency_notice(task_id, text);
        // Recheck under the worktree guard: a run may have started since the router's probe.
        let status = self
            .prompt_revival_session_status(ports.as_ref(), task)
            .await;
        match status.probe {
            HostStatusProbe::Active => {
                self.release_slot(task_id);
                return Ok(status.active_refusal(task));
            }
            HostStatusProbe::Gone => {
                self.release_slot(task_id);
                return Ok(prompt_err(
                    "session_missing",
                    "The worker session no longer exists",
                ));
            }
            HostStatusProbe::Idle => {}
            HostStatusProbe::Unconfirmed => {
                self.release_slot(task_id);
                return Ok(prompt_status_unconfirmed(task));
            }
        }
        let baseline = Box::pin(self.revival_generation_baseline(task)).await;
        let spec = match self
            .worker_prompt_intent_spec(
                task,
                &session_id,
                &provider_id,
                text,
                "resume",
                idempotency_key,
                Some(prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt),
            )
            .await
        {
            Ok(spec) => spec,
            Err(error) => {
                self.release_slot(task_id);
                return Err(ManagerOpError {
                    code: "stored_worker_model_invalid",
                    message: error.to_string(),
                });
            }
        };
        let claimed = self
            .ctx
            .store
            .claim_resume(task_id, task.row_version, &spec, now_ms());
        drop(worktree_guard);
        match claimed {
            Ok(TaskCasOutcome::Applied { row_version }) => {
                self.remember_claimed_revival(task_id);
                let disposition = self
                    .eager_dispatch_prompt_intent_with_budget(
                        ports.clone(),
                        spec.effect_id.clone(),
                        provider_id.clone(),
                        task_id.clone(),
                        json!({
                            "ok": true,
                            "action": "resumed",
                            "state": "delivering",
                            "sessionId": session_id.clone(),
                            "note": "prompt delivery continuing in background (reply budget reached)"
                        }),
                        deadline,
                        guard,
                        parent_context,
                    )
                    .await;
                self.prompt_revival_reply(
                    ports.as_ref(),
                    task_id,
                    &session_id,
                    "resumed",
                    row_version,
                    spec.effect_id,
                    baseline,
                    disposition,
                )
                .await
            }
            Ok(TaskCasOutcome::Lost) => {
                self.release_slot(task_id);
                Ok(prompt_err(
                    "conflict",
                    "The task changed concurrently; re-read and retry",
                ))
            }
            Err(e) => {
                self.release_slot(task_id);
                Err(ManagerOpError::store(e.to_string()))
            }
        }
    }

    /// REQUEUE a detached-pending task with no session: ExplicitResume{Requeue} → pending, then
    /// index it for the promote pass (which runs the normal create+prompt).
    pub async fn prompt_requeue(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: &ManagerTaskRecord,
    ) -> Result<Value, ManagerOpError> {
        let task_id = &task.background_task_id;
        match self
            .transition_task(
                ports.as_ref(),
                task_id,
                TaskTransitionEvent::ExplicitResume {
                    host: ResumeHost::Requeue,
                },
                |_u| {},
            )
            .await
        {
            Ok(TransitionResult::Applied) => {
                self.queued
                    .lock()
                    .expect("queued poisoned")
                    .insert(task_id.clone(), QueuedTask::from_record(task, now_ms()));
                Ok(
                    json!({ "ok": true, "action": "requeued", "state": "pending", "sessionId": Value::Null, "instructionDelivered": false }),
                )
            }
            Ok(TransitionResult::Lost) => Ok(prompt_err(
                "conflict",
                "The task changed concurrently; retry",
            )),
            Ok(TransitionResult::Illegal { observed_state }) => Ok(prompt_err(
                "invalid_state",
                &format!("Cannot requeue from {observed_state}"),
            )),
            Err(e) => Err(e),
        }
    }

    /// [C] FOLLOW-UP a terminal task. The full status/baseline preflight, atomic claim, and eager
    /// dispatch share one spawned lifetime. If the reply budget expires, that lifetime keeps both
    /// prompt serialization and slot ownership until it reaches the same result it would have
    /// produced synchronously.
    pub async fn prompt_follow_up(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: &ManagerTaskRecord,
        text: &str,
        idempotency_key: Option<&str>,
        deadline: Instant,
        guard: PromptGuard,
        parent_context: prefrontal_core::manager::store::ParentContextUpdate,
    ) -> Result<Value, ManagerOpError> {
        if !self.delivery_capture_done(&task.background_task_id).await? {
            return Ok(prompt_err(
                "delivery_capture_pending",
                super::capture_wait::PENDING,
            ));
        }
        // Wait before spawning the continuation: a busy worktree must return a refusal,
        // not a receipt claiming that a background revival will eventually succeed.
        let worktree_guard = match ports
            .wait_for_worktree_op(&task.background_task_id, deadline)
            .await
        {
            Ok(guard) => guard,
            Err(reason) => {
                return Ok(prompt_err(
                    "worktree_not_ready",
                    &format!("Worktree is not ready: {reason}"),
                ))
            }
        };
        let task = task.clone();
        let task_id = task.background_task_id.clone();
        let failure_task = task.clone();
        let caller = parent_context.parent_session_id.clone();
        let retry_call = format!(
            "work(action=\"prompt\", id={}, prompt={})",
            json!(self
                .ctx
                .store
                .work_item_for_execution(&task_id)
                .ok()
                .flatten()
                .unwrap_or_else(|| task_id.clone())),
            json!(text)
        );
        static NEXT_ATTEMPT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let attempt = format!(
            "follow-up-{task_id}-{}-{}",
            now_ms(),
            NEXT_ATTEMPT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let text = text.to_string();
        let idempotency_key = idempotency_key.map(str::to_string);
        let rt = Arc::clone(self);
        let rt_ports = ports.clone();
        let continuation_task_id = task_id.clone();
        let mut handle = tokio::spawn(async move {
            let _guard = guard;
            let reply = rt
                .run_prompt_follow_up(
                    rt_ports.clone(),
                    task,
                    text,
                    idempotency_key,
                    worktree_guard,
                    false,
                )
                .await;
            if let Ok(reply) = &reply {
                rt.refresh_accepted_prompt_parent(&continuation_task_id, &parent_context, reply);
            }
            (reply, _guard)
        });

        match tokio::time::timeout(remaining_reply_budget(deadline), &mut handle).await {
            Ok(joined) => {
                joined
                    .map_err(|join| {
                        ManagerOpError::invalid(format!(
                            "follow-up prompt pipeline panicked: {join}"
                        ))
                    })?
                    .0
            }
            Err(_) => {
                let watch_task = task_id.clone();
                let rt = Arc::clone(self);
                tokio::spawn(async move {
                    let (result, _guard) = match handle.await {
                        Ok((result, guard)) => (result, Some(guard)),
                        Err(join) => (
                            Err(ManagerOpError::invalid(format!(
                                "follow-up prompt pipeline panicked: {join}"
                            ))),
                            None,
                        ),
                    };
                    let reason = match result {
                        Ok(reply) if reply["ok"] == true => None,
                        Ok(reply) => Some(
                            reply["error"]
                                .as_str()
                                .unwrap_or("follow-up preflight refused")
                                .to_string(),
                        ),
                        Err(error) => Some(error.message),
                    };
                    if let Some(reason) = reason {
                        rt.record_detached_follow_up_failure(
                            &failure_task,
                            caller.as_deref(),
                            &attempt,
                            &reason,
                            &retry_call,
                        );
                        eprintln!("[{PREFRONTAL_MODULE_ID}] detached follow-up preflight for {watch_task} failed: {reason}");
                    }
                });
                Ok(json!({
                    "ok": true,
                    "action": "follow_up",
                    "state": "starting",
                    "note": "follow-up preflight continuing in background (reply budget reached); a failure will arrive as a notice; re-read the task for its eventual state"
                }))
            }
        }
    }

    async fn refresh_follow_up_tier(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> Result<ManagerTaskRecord, ManagerOpError> {
        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_millis(crate::routing_wait::MAX_ROUTING_WAIT_MS as u64);
        match self
            .refresh_mason_service_tier(
                ports,
                task,
                super::work_service_launch::TierRefresh::FollowUp(deadline),
            )
            .await
        {
            Ok(Some(task)) => Ok(task),
            result => {
                self.release_slot(&task.background_task_id);
                Err(result.err().unwrap_or_else(|| {
                    ManagerOpError::executor("service_tier_refresh_deferred: the worker's speed tier couldn't be refreshed yet, so this message wasn't sent. Send it again shortly.")
                }))
            }
        }
    }

    pub async fn run_prompt_follow_up(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: ManagerTaskRecord,
        text: String,
        idempotency_key: Option<String>,
        worktree_guard: WorktreeOpGuard,
        reserved_slot: bool,
    ) -> Result<Value, ManagerOpError> {
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "follow-up routing preflight ran inside the store writer"
            );
        }
        let overflow_stop = broca_context_overflow_stop(&task);
        if let Some(reason) = crate::llm_runner_consumer::mason_plan_wake_refusal(
            &task,
            self.ctx
                .store
                .work_item_for_execution(&task.background_task_id)
                .ok()
                .flatten()
                .as_deref(),
        )
        .filter(|_| overflow_stop.is_none())
        {
            return Ok(prompt_err(
                crate::fetch_plan::admission::PLAN_UNAVAILABLE,
                &reason,
            ));
        }
        // A parent nudge of a launch that died in getModel must not repeat the
        // route the host already failed to resolve. zombie_start already
        // reselects; an unresolved-model session_error uses the same exclusion.
        let task = if !reserved_slot
            && (task.terminal_reason.as_deref() == Some("zombie_start")
                || unresolved_model_route_can_reselect(&task))
        {
            self.reselect_zombie_follow_up_route(&task).await?
        } else {
            task
        };
        let task_id = &task.background_task_id;
        let session_id = task.session_id.clone().unwrap_or_default();
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();

        if !reserved_slot && !self.reserve_project_for_revival(&task) {
            return self.queue_slot_prompt(&task, &text, idempotency_key.as_deref());
        }
        if let Some(stop) = overflow_stop {
            return self
                .run_context_overflow_fresh_session_follow_up(
                    ports.clone(),
                    task,
                    stop,
                    text,
                    idempotency_key,
                    worktree_guard,
                )
                .await;
        }
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            tokio::time::sleep(WorkService::take_prompt_preflight_read_delay_for_test(
                task_id, false,
            ))
            .await;
        }
        let status = self.prompt_follow_up_status(ports.as_ref(), &task).await;
        match status.probe {
            HostStatusProbe::Active => {
                self.release_slot(task_id);
                return Ok(status.active_refusal(&task));
            }
            HostStatusProbe::Gone => {
                self.release_slot(task_id);
                return Ok(prompt_err(
                    "session_missing",
                    "The worker session no longer exists",
                ));
            }
            HostStatusProbe::Idle => {}
            HostStatusProbe::Unconfirmed => {
                self.release_slot(task_id);
                let mut reply = prompt_status_unconfirmed(&task);
                if let Some(error) = status.read_error {
                    reply["error"] = json!(format!(
                        "{}; {}",
                        error.reason,
                        reply["error"].as_str().unwrap_or_default()
                    ));
                }
                return Ok(reply);
            }
        }
        let task = self.refresh_follow_up_tier(ports.as_ref(), &task).await?;
        let task_id = &task.background_task_id;
        // The worktree-op guard is held from readiness through the running claim.
        // The terminal cache purge takes the same guard and its store CAS only
        // checks that the task is still terminal; when readiness released the
        // guard before the claim, a purge could claim in the gap, the revival
        // could still succeed (the purge bumps worktree_version, not row_version),
        // and the purge then deleted `target/` under a running worker.
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "follow-up git/file preflight ran inside the store writer"
            );
        }
        if let Some(reason) = ports
            .ensure_worktree_ready_detail_held(&task, &worktree_guard, ExistingWorker)
            .await
        {
            self.release_slot(task_id);
            let error = worktree_readiness_error(reason);
            return Ok(prompt_err(error.code, &error.message));
        }
        let text = self.with_dependency_notice(task_id, &text);
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            tokio::time::sleep(WorkService::take_prompt_preflight_read_delay_for_test(
                task_id, true,
            ))
            .await;
        }
        #[cfg(any(test, feature = "test-support"))]
        self.wait_for_prompt_preflight_baseline_read_gate_for_test(task_id)
            .await;
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "follow-up runner read/rendering ran inside the store writer"
            );
        }
        let baseline = Box::pin(self.revival_generation_baseline(&task)).await;
        let spec = match self
            .worker_prompt_intent_spec(
                &task,
                &session_id,
                &provider_id,
                &text,
                "follow-up",
                idempotency_key.as_deref(),
                Some(prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt),
            )
            .await
        {
            Ok(spec) => spec,
            Err(error) => {
                self.release_slot(task_id);
                return Err(ManagerOpError {
                    code: "stored_worker_model_invalid",
                    message: error.to_string(),
                });
            }
        };
        let claimed = match idempotency_key
            .as_deref()
            .and_then(|key| key.strip_prefix("campaign-infrastructure-resume-"))
        {
            Some(dispatch) => self.ctx.store.claim_campaign_infrastructure_resume(
                task_id,
                task.row_version,
                &spec,
                now_ms(),
                dispatch.rsplit_once('@').map_or(dispatch, |(id, _)| id),
            ),
            None => self
                .ctx
                .store
                .claim_follow_up(task_id, task.row_version, &spec, now_ms()),
        };
        // Running is durable now; a purge that claims after this loses on its
        // terminal predicate, so the exclusion can end.
        drop(worktree_guard);
        match claimed {
            Ok(TaskCasOutcome::Applied { row_version }) => {
                self.remember_claimed_revival(task_id);
                self.eager_dispatch_intent(ports.as_ref(), &spec.effect_id, &provider_id)
                    .await;
                self.drain_startup_steers(ports.as_ref(), task_id).await;
                let disposition = self.prompt_delivery_disposition(&spec.effect_id);
                self.prompt_revival_reply(
                    ports.as_ref(),
                    task_id,
                    &session_id,
                    "follow_up",
                    row_version,
                    spec.effect_id,
                    baseline,
                    disposition,
                )
                .await
            }
            Ok(TaskCasOutcome::Lost) => {
                self.release_slot(task_id);
                Ok(prompt_err(
                    "conflict",
                    "The task changed concurrently (finalized or already revived); retry",
                ))
            }
            Err(e) => {
                self.release_slot(task_id);
                Err(ManagerOpError::store(e.to_string()))
            }
        }
    }

    /// An owner prompt to a mason core stopped because its Broca session overflowed the model
    /// context. That session cannot take another message: a prompt appended to it overflows
    /// again at once. Open a fresh session for the same task, worktree, branch, model and
    /// plan instead, as the automatic revival does, carrying the handoff core saved when it
    /// stopped the worker, with the owner's prompt after it. The revival and the fresh
    /// session's first send are journaled in one transaction, so a crash cannot route the
    /// prompt to the overflowed session, and the status poll finishes an interrupted delivery.
    /// The fresh session starts with no overflow on record: a later overflow in it gets the
    /// usual one automatic revival before core stops the worker again.
    pub async fn run_context_overflow_fresh_session_follow_up(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task: ManagerTaskRecord,
        stop: BrocaContextOverflowStop,
        text: String,
        idempotency_key: Option<String>,
        worktree_guard: WorktreeOpGuard,
    ) -> Result<Value, ManagerOpError> {
        let task_id = task.background_task_id.clone();
        let old_session = task.session_id.clone().unwrap_or_default();
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();
        if stop.unpreserved_worktree {
            // Core could not save the worker's changes, so the checkout is pinned for the owner
            // to recover them by hand. Once nothing is left uncommitted or untracked there, a
            // fresh session starts from what the owner kept; until then it would start
            // without the changes core could not save.
            let worktree = parse_worktree(&task);
            let path = stop
                .worktree_path
                .clone()
                .or_else(|| worktree.as_ref().map(|worktree| worktree.path.clone()))
                .unwrap_or_else(|| "(recorded worktree path unavailable)".into());
            let status_path = path.clone();
            let probe = worktree.clone();
            let status = tokio::task::spawn_blocking(move || {
                let probe = probe.filter(|wt| wt.path == status_path)?;
                probe.recorded_dirty_status(&probe.branch)
            })
            .await
            .ok()
            .flatten();
            // An unreadable status counts as dirty: core cannot show the changes were kept.
            if status.is_none_or(|status| !status.trim().is_empty()) {
                self.release_slot(&task_id);
                let branch = worktree
                    .map(|worktree| worktree.branch)
                    .unwrap_or_else(|| "(recorded branch unavailable)".into());
                return Ok(prompt_err("context_overflow_worktree_unpreserved", &format!(
                    "Task {task_id} ran out of context and core could not save its changes, so the prompt was not sent: a fresh session would start without them. The worktree is kept at {path}. Commit the changes to branch {branch} there, or move them out, until `git status` there is clean. Then send the prompt again: core continues in a fresh session with the saved handoff and your prompt."
                )));
            }
        }
        if let Some(reason) = ports
            .ensure_worktree_ready_detail_held(&task, &worktree_guard, ExistingWorker)
            .await
        {
            self.release_slot(&task_id);
            let error = worktree_readiness_error(reason);
            return Ok(prompt_err(error.code, &error.message));
        }
        let task = self.refresh_follow_up_tier(ports.as_ref(), &task).await?;
        let run_state = parse_llm_runner_run_state(&task);
        let new_session = format!("{task_id}-context-fresh-{}", stop.run_id);
        let mut payload = match self
            .broca_fresh_session_first_send(&task, &run_state, &new_session)
            .await
        {
            Ok(Some(payload)) => payload,
            Ok(None) => {
                self.release_slot(&task_id);
                return Ok(prompt_err(crate::fetch_plan::admission::PLAN_UNAVAILABLE, &format!(
                    "plan_unavailable: core could not compose or recover a fetch plan for a fresh session of task {task_id}, so the prompt was not sent. The previous session {old_session} overflowed the model context and cannot take it."
                )));
            }
            Err(error) => {
                self.release_slot(&task_id);
                return Err(ManagerOpError {
                    code: "stored_worker_model_invalid",
                    message: error.to_string(),
                });
            }
        };
        let mut handoff = system_reminder(&format!(
            "{}\n\nCore stopped the previous worker after its session overflowed. Your owner has now asked you to continue in this fresh session; their prompt follows this handoff.",
            stop.handoff
        ));
        if let Some(notice) = self.dependency_notice(&task_id) {
            handoff = format!("{handoff}\n\n{notice}");
        }
        let message = format!("{handoff}\n\n{text}");
        // Keep the owner's words separate from the generated handoff in the durable
        // payload, so another fresh session does not mistake it for an owner instruction.
        // Broca joins text parts with a newline; the trailing newline preserves the send.
        payload["parts"] = json!([{ "type": "text", "text": format!("{handoff}\n") },
            { "type": "text", "text": text }]);
        crate::llm_runner_consumer::mark_send_input_from(
            &self.ctx.store,
            &task,
            &mut payload,
            prefrontal_core::manager::provider_policy::SendInput::OwnerPrompt,
        );
        // Plan composition can update progress; claim against the row as it is now.
        let current = match self.ctx.store.get_task(&task_id) {
            Ok(Some(current))
                if current.can_follow_up()
                    && current.session_id.as_deref() == Some(old_session.as_str()) =>
            {
                current
            }
            Ok(_) => {
                self.release_slot(&task_id);
                return Ok(prompt_err(
                    "conflict",
                    "The task changed concurrently (finalized or already revived); retry",
                ));
            }
            Err(error) => {
                self.release_slot(&task_id);
                return Err(ManagerOpError::store(error.to_string()));
            }
        };
        let now = now_ms();
        let effect_id = idempotency_key.unwrap_or_else(|| {
            format!(
                "broca-context-overflow-owner-prompt-{task_id}-{}",
                stop.run_id
            )
        });
        let mut resume = broca_interrupt_resume_state(current.progress_json.as_deref());
        resume.last_context_overflow_run_id = None;
        let revival = BrocaContextRevival {
            run_id: stop.run_id.clone(), old_session: old_session.clone(), new_session: new_session.clone(),
            effect_id: effect_id.clone(), handoff: message,
            cause: BrocaResumeCause { kind: BROCA_OWNER_FRESH_SESSION_KIND.into(), provider: Some("broca".into()),
                evidence: format!("owner prompt after core stopped the worker for context overflow (run {}); fresh session {old_session} -> {new_session}", stop.run_id),
                interruption_reason: Some("context_overflow".into()), provider_health: None },
            delivery_pending: true,
            unreadable_ignored_skipped: Vec::new(),
        };
        let progress = write_progress_key(
            current.progress_json.as_deref(),
            BROCA_INTERRUPT_RESUME_KEY,
            Some(resume.to_value()),
        );
        let progress = write_progress_key(
            Some(&progress),
            BROCA_CONTEXT_REVIVAL_KEY,
            Some(serde_json::to_value(&revival).expect("revival serializes")),
        );
        // The fresh session's first send goes under the worker's live scope, and Broca
        // freezes that one for the session; nothing of the old session's run carries over.
        let fresh_state = crate::llm_runner_consumer::LlmRunnerRunState {
            scoped_sends: true,
            ..Default::default()
        };
        let fresh_state = serde_json::to_string(&fresh_state)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let spec = FinalizationIntentSpec {
            effect_id: effect_id.clone(),
            effect_type: "prompt_session".into(),
            target_session: Some(new_session.clone()),
            owner_provider: provider_id.clone(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: payload.to_string(),
            next_reconcile_at: now,
            reconcile_deadline: Some(now + INITIAL_PROMPT_RECONCILE_DEADLINE_MS),
        };
        let claimed = self.ctx.store.claim_follow_up_in_fresh_session(
            &task_id,
            current.row_version,
            &prefrontal_core_store::FreshSessionFollowUp {
                session_id: &new_session,
                substrate_run_json: &fresh_state,
                progress_json: &progress,
            },
            &spec,
            now,
        );
        // Running is durable now; a purge that claims after this loses on its terminal predicate.
        drop(worktree_guard);
        match claimed {
            Ok(TaskCasOutcome::Applied { .. }) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] owner prompt for task {task_id}: session {old_session} overflowed the model context; continuing in fresh session {new_session}");
                self.remember_claimed_revival(&task_id);
                ports.drop_candidacy(&old_session);
                self.insert_candidacy(
                    ports.as_ref(),
                    new_session.clone(),
                    SessionCandidacy::new(
                        now,
                        provider_id.as_str().into(),
                        task_session_directory(&current),
                    ),
                );
                if let Ok(Some(task)) = self.ctx.store.get_task(&task_id) {
                    self.drive_pending_broca_context_revival(
                        ports.as_ref(),
                        &task,
                        &provider_id,
                        now,
                    )
                    .await;
                }
                Ok(match self.prompt_delivery_disposition(&effect_id) {
                    PromptDeliveryDisposition::Terminal { code, detail } => {
                        let mut reply = json!({
                            "ok": false, "code": "prompt_delivery_refused", "hostCode": code,
                            "error": format!("The runner refused the fresh session {new_session} opened for task {task_id} after its session {old_session} overflowed: {code}"),
                            "sessionId": new_session, "previousSessionId": old_session,
                        });
                        if let Some(detail) = detail {
                            reply["hostDetail"] = json!(detail);
                        }
                        reply
                    }
                    disposition => {
                        self.note_session_active(ports.as_ref(), &new_session);
                        json!({
                            "ok": true, "action": "follow_up", "state": "running",
                            "sessionId": new_session, "previousSessionId": old_session,
                            "delivery": "fresh_session",
                            "firstSend": match disposition {
                                PromptDeliveryDisposition::Delivered => "delivered",
                                PromptDeliveryDisposition::WaitingOnRun { .. } => "accepted_into_run",
                                _ => "pending",
                            },
                            "note": "The worker's session overflowed the model context, so it cannot take a prompt. The worker continues in a fresh session in the same worktree, with the saved handoff and this prompt.",
                        })
                    }
                })
            }
            Ok(TaskCasOutcome::Lost) => {
                self.release_slot(&task_id);
                Ok(prompt_err(
                    "conflict",
                    "The task changed concurrently (finalized or already revived); retry",
                ))
            }
            Err(error) => {
                self.release_slot(&task_id);
                Err(ManagerOpError::store(error.to_string()))
            }
        }
    }

    pub async fn prompt_revival_reply(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        session_id: &str,
        action: &str,
        claimed_row_version: i64,
        effect_id: String,
        baseline: AssistantCheckpoint,
        mut disposition: PromptDeliveryDisposition,
    ) -> Result<Value, ManagerOpError> {
        let now = now_ms();
        let matching = self.matching_revival_prompt(task_id, &effect_id);
        if let Some((task, intent)) = matching.as_ref() {
            if matches!(
                self.revival_intent_receipt(task, intent, now),
                RunPromptLanding::Undelivered | RunPromptLanding::WaitingForAccount { .. }
            ) {
                if let Some(reply) =
                    self.pinned_revival_quota_reply(task, intent, action, session_id)
                {
                    return Ok(reply);
                }
            }
        }
        if let Some((task, intent)) = matching
            .as_ref()
            .filter(|(task, _)| task.task_state.as_deref() == Some("running"))
        {
            let mut receipt = self.revival_intent_receipt(&task, &intent, now);
            if receipt == RunPromptLanding::Undelivered && is_revival_account_refusal(&intent) {
                let runner = parse_llm_runner_run_state(&task);
                let failed_revival = runner
                    .status_run_id()
                    .and_then(|run| runner.run_sends.get(run))
                    .is_some_and(|send| send.send_id == effect_id);
                let quota = intent
                    .error_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str(raw).ok())
                    .and_then(|error| {
                        crate::llm_runner_consumer::broca_quota_exhaustion(&error, now)
                    });
                // The eager dispatch can see the refusal before the run-status poll sees it.
                // Give the very same recovery path a chance to retain the follow-up first.
                if let Some(quota) = quota.filter(|_| failed_revival) {
                    self.handle_broca_quota_exhaustion(ports, &task, session_id, &quota, now)
                        .await;
                    if let Some((current, original)) = self
                        .matching_revival_prompt(task_id, &effect_id)
                        .filter(|(task, _)| task.task_state.as_deref() == Some("running"))
                    {
                        receipt = self.revival_intent_receipt(&current, &original, now);
                    }
                }
            }
            match receipt {
                RunPromptLanding::WaitingForAccount { next_check_at } => {
                    self.arm_revival_generation_check(task_id, effect_id, baseline, now);
                    return Ok(revival_prompt_account_wait_reply(
                        action,
                        session_id,
                        next_check_at,
                    ));
                }
                RunPromptLanding::Landed => disposition = PromptDeliveryDisposition::Delivered,
                RunPromptLanding::Pending if is_revival_account_refusal(&intent) => {
                    disposition = PromptDeliveryDisposition::Pending;
                }
                _ => (),
            }
        }
        if !matches!(&disposition, PromptDeliveryDisposition::Terminal { .. }) {
            self.arm_revival_generation_check(task_id, effect_id.clone(), baseline, now_ms());
        }
        match disposition {
            PromptDeliveryDisposition::WaitingOnRun { run_id } => {
                self.note_session_active(ports, session_id);
                Ok(
                    json!({"ok":true, "action":action, "state":"running", "sessionId":session_id, "generationCheck":"armed", "delivery":"accepted_into_run", "runId":run_id}),
                )
            }
            PromptDeliveryDisposition::Delivered => {
                self.note_session_active(ports, session_id);
                Ok(with_prompt_send_receipt(
                    json!({
                        "ok": true,
                        "action": action,
                        "state": "running",
                        "sessionId": session_id,
                        "generationCheck": "armed",
                        "delivery": "delivered",
                    }),
                    matching
                        .as_ref()
                        .and_then(|(_, intent)| intent.result_json.as_deref()),
                ))
            }
            PromptDeliveryDisposition::Pending => {
                self.note_session_active(ports, session_id);
                Ok(json!({
                    "ok": true,
                    "action": action,
                    "state": "running",
                    "sessionId": session_id,
                    "generationCheck": "armed",
                    "delivery": matching.as_ref().map_or("pending", |(task, _)| pending_prompt_delivery(task, &effect_id)),
                }))
            }
            PromptDeliveryDisposition::Unreadable { error } => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] prompt delivery for task {task_id} could not be verified: {error}"
                );
                self.note_session_active(ports, session_id);
                Ok(json!({
                    "ok": true,
                    "action": action,
                    "state": "running",
                    "sessionId": session_id,
                    "generationCheck": "armed",
                    "delivery": "unverified",
                }))
            }
            PromptDeliveryDisposition::TimedOut { reply } => {
                self.note_session_active(ports, session_id);
                Ok(reply)
            }
            PromptDeliveryDisposition::Terminal { code, detail } => {
                #[cfg(any(test, feature = "test-support"))]
                if let Some(hook) = self
                    .prompt_terminal_settle_hook
                    .lock()
                    .expect("prompt terminal settle hook poisoned")
                    .take()
                {
                    hook();
                }
                // A Broca session opened under an earlier epoch of the worker's own scope
                // refuses every send. The worker continues in a fresh session that carries this
                // message, so the prompt is delivered and the task does not fail.
                if code == "scope_owner_mismatch" {
                    if let Some(new_session) = self
                        .revive_broca_session_after_scope_epoch_change(
                            ports,
                            task_id,
                            session_id,
                            &self
                                .ctx
                                .store
                                .get_task(task_id)
                                .ok()
                                .flatten()
                                .and_then(|task| task.owner_provider_id)
                                .unwrap_or_default(),
                            Some(&effect_id),
                            now_ms(),
                        )
                        .await
                        .map_err(|error| ManagerOpError {
                            code: "stored_worker_model_invalid",
                            message: error.to_string(),
                        })?
                    {
                        self.note_session_active(ports, &new_session);
                        return Ok(json!({
                            "ok": true,
                            "action": action,
                            "state": "running",
                            "sessionId": new_session,
                            "previousSessionId": session_id,
                            "delivery": "fresh_session",
                            "note": "The worker's session was opened under an earlier identity of the worker and the runner refused the message there; the worker continues in a fresh session in the same worktree, with a handoff and this message.",
                        }));
                    }
                }
                let terminalized = self
                    .finalize_prompt_delivery_refusal(ports, task_id, claimed_row_version, &code)
                    .await?;
                if code == crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED {
                    return Ok(json!({
                        "ok": false, "code": code,
                        "error": super::failure_reason::spending_placement_notice(task_id),
                        "taskState": if terminalized { "error" } else { "unchanged_concurrent" },
                    }));
                }
                let mut reply = json!({
                    "ok": false,
                    "code": "prompt_delivery_refused",
                    "hostCode": code,
                    "error": format!(
                        "Task {task_id} received the recorded host refusal {code} and was not revived."
                    ),
                    "taskState": if terminalized { "error" } else { "unchanged_concurrent" },
                });
                if let Some(detail) = detail {
                    reply["hostDetail"] = json!(detail);
                }
                Ok(reply)
            }
        }
    }

    pub async fn finalize_prompt_delivery_refusal(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        claimed_row_version: i64,
        host_code: &str,
    ) -> Result<bool, ManagerOpError> {
        let Some(task) = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        else {
            return Ok(false);
        };
        if task.row_version != claimed_row_version {
            return Ok(false);
        }
        let paused = parse_llm_runner_run_state(&task).run_paused_failure;
        let spending_changed =
            host_code == crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED;
        let spending_declined =
            host_code == crate::llm_runner_consumer::spend_limit::SPEND_LIMIT_DECLINED;
        let reason = if spending_changed || spending_declined {
            host_code
        } else if paused.is_some() {
            "run_paused"
        } else {
            "prompt_delivery_refused"
        };
        let error = paused
            .map(|paused| {
                format!(
                    "run_paused: run {} is paused ({})",
                    paused.run_id, paused.reason
                )
            })
            .unwrap_or_else(|| format!("host refusal: {host_code}"));
        let Some(tail) = self
            .finalize_terminal_durable_at_row_version(
                ports,
                &task,
                TaskTransitionEvent::SessionError,
                reason,
                if spending_declined {
                    Some(crate::llm_runner_consumer::spend_limit::DECLINED_WORKER.into())
                } else {
                    (!spending_changed).then_some(error)
                },
                false,
                false,
                false,
                Some(claimed_row_version),
                false,
            )
            .await?
        else {
            return Ok(false);
        };
        self.run_terminal_tail(ports, tail).await;
        Ok(true)
    }

    pub async fn reselect_zombie_follow_up_route(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<ManagerTaskRecord, ManagerOpError> {
        if self.runner_outage_for_task(task) {
            return Err(ManagerOpError::executor(
                "waiting for the runner to return; session liveness is unconfirmed",
            ));
        }
        let task_ref = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .map_err(ManagerOpError::store)?;
        let Some((input, widened_exclusions, mut routing_value)) =
            zombie_reselect_input(task, task_ref)
        else {
            return Ok(task.clone());
        };
        // A follow-up command has not been admitted or recorded yet; its
        // preflight owns this bounded wait. A dated refusal never sends the
        // persisted model as a fallback.
        let selected = match self
            .ctx
            .route_cooldown_recorder
            .select_route_waiting(
                input,
                tokio::time::Instant::now()
                    + Duration::from_millis(crate::routing_wait::MAX_ROUTING_WAIT_MS as u64),
            )
            .await
        {
            Ok(selected) => selected,
            Err(e) => {
                if crate::routing_wait::wait_cap_error(&e) {
                    return Err(ManagerOpError::executor(e));
                }
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] zombie_start route reselect for task {} failed; using persisted model: {e}",
                    task.background_task_id
                );
                return Ok(task.clone());
            }
        };
        let model_json = selected_model_json(&selected.selected);
        routing_value["routeKey"] = json!(selected.selected.route_key.clone());
        crate::routing_cooldown::persist_selection_project(&mut routing_value, &selected);
        routing_value["decisionID"] = json!(selected.decision_id.clone());
        routing_value["decisionSurface"] = json!(selected.decision_surface);
        routing_value["selectionDecisionID"] = json!(selected.decision_id.clone());
        routing_value["selectionDecisionSurface"] = json!(selected.decision_surface);
        routing_value["excludedRouteKeys"] = json!(widened_exclusions);
        let attempts = routing_value
            .get("reselectAttempts")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            + 1;
        routing_value["reselectAttempts"] = json!(attempts);
        let routing_json = routing_value.to_string();
        Ok(
            match self.ctx.store.set_task_model_and_routing(
                &task.background_task_id,
                &model_json,
                &routing_json,
                task.row_version,
                now_ms(),
            ) {
                Ok(TaskCasOutcome::Applied { .. }) => self
                    .ctx
                    .store
                    .get_task(&task.background_task_id)
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| task.clone()),
                Ok(TaskCasOutcome::Lost) => {
                    eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] zombie_start route reselect for task {} lost the metadata CAS; using persisted model",
                    task.background_task_id
                );
                    task.clone()
                }
                Err(e) => {
                    eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] zombie_start route reselect for task {} could not store metadata; using persisted model: {e}",
                    task.background_task_id
                );
                    task.clone()
                }
            },
        )
    }

    /// Exclude a route the target host could not resolve and prompt the next
    /// candidate on the same session. Returns true when the task must stay
    /// running: the replacement prompt was sent, or a prompt is already in
    /// flight and this drain should wait. Returns false when the caller should
    /// terminalize: the error is not a launch-time model refusal, the worker
    /// already produced output, routing has no other candidate, or the
    /// replacement prompt could not be sent.
    pub async fn refuse_unresolved_model_route(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        error_text: &str,
        now: i64,
    ) -> bool {
        if !is_unresolved_model_session_error(error_text) {
            return false;
        }
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        // The live error is not on the row yet. The attempt cap is, because a
        // previous refusal wrote it before prompting the next candidate.
        if model_resolution_reselect_attempts(&task) >= MODEL_RESOLUTION_RESELECT_MAX {
            return false;
        }
        // An unreadable transcript cannot prove the worker has not started.
        // Reselecting then would swap the model under a turn that may already
        // be doing work, so leave that case to terminalize.
        let Some(messages) =
            Box::pin(self.liveness_transcript_as(&task, "model_route_refusal")).await
        else {
            return false;
        };
        if worker_progressed_since(&messages, -1) {
            return false;
        }
        if self.prompt_intent_pending_or_unreadable(session_id) {
            return true;
        }
        let failed_route = route_identity_for_task(&task).map(|identity| identity.route_key);
        let detail = notice_failure_detail(error_text, failed_route.as_deref());
        let text = format!("{UNRESOLVED_MODEL_CONTINUATION_PROMPT} The host reported: {detail}");
        let switched = self
            .switch_launch_route_and_prompt(
                ports,
                &task,
                session_id,
                LaunchRouteRefusal {
                    route_outcome: RouteOutcome::LaunchFailed,
                    routing_summary: detail.clone(),
                    continuation_prompt: text,
                    switch_reason: format!("the host could not resolve the model ({detail})"),
                    failed_run: None,
                    prompt_id_prefix: "model-route-refusal",
                    exclude_provider: None,
                },
                now,
            )
            .await;
        if switched {
            self.clear_pending_session_error(session_id);
        }
        switched
    }

    /// Exclude the task's current route, record the refusal with routing, persist the next
    /// candidate on the still-running row, and prompt it on the same session (so the same
    /// worktree and the brief already in the conversation carry over). Every switch is also
    /// appended to the routing record's `routeSwitches`, which the completion notice and
    /// `work show` render. Returns false, with the row's previous model and routing restored,
    /// when routing has no other candidate or the prompt could not be sent.
    pub async fn switch_launch_route_and_prompt(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        refusal: LaunchRouteRefusal,
        now: i64,
    ) -> bool {
        let retry_id = format!(
            "route-reselect-{}-{}-{}",
            task.background_task_id,
            refusal.prompt_id_prefix,
            model_resolution_reselect_attempts(task)
        );
        let prior = self
            .ctx
            .store
            .get_intent(&retry_id)
            .ok()
            .flatten()
            .and_then(|intent| {
                crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
            });
        if prior.as_ref().is_some_and(|wait| now < wait.retry_at) {
            return true;
        }
        let Some(provider_id) = task.owner_provider_id.clone().filter(|id| !id.is_empty()) else {
            return false;
        };
        let failed_route = route_identity_for_task(task).map(|identity| identity.route_key);
        if let Some(decision_id) = route_decision_id_for_task(task).filter(|_| prior.is_none()) {
            let local_run = refusal.failed_run.as_deref().unwrap_or(&retry_id);
            let report = crate::routing_report::enqueue_outcome(
                &self.ctx.store,
                &decision_id,
                local_run,
                &task.background_task_id,
                refusal.route_outcome,
                None,
                None,
                now,
                refusal.failed_run.is_some(),
            );
            if let Err(error) = match report {
                Ok(true) => Ok(()),
                Ok(false) => {
                    crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task)
                        .set_decision_outcome(
                            &decision_id,
                            refusal.route_outcome,
                            Some(refusal.routing_summary.clone()),
                        )
                        .await
                }
                Err(error) => Err(error),
            } {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: launch route refusal for {} was not recorded with routing: {error}",
                    task.background_task_id
                );
            }
        }
        // The terminal-task writer refuses a running row, so a launch refusal
        // persists the next candidate through the live writer before prompting.
        let task_ref = match self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
        {
            Ok(task_ref) => task_ref,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] launch route task identity lookup failed: {error}"
                );
                return false;
            }
        };
        let Some((mut input, mut widened_exclusions, mut routing_value)) =
            zombie_reselect_input(task, task_ref)
        else {
            return false;
        };
        if let Some(provider) = refusal
            .exclude_provider
            .as_deref()
            .filter(|provider| !provider.is_empty())
        {
            if !widened_exclusions.iter().any(|key| key == provider) {
                widened_exclusions.push(provider.to_string());
            }
            input.exclude_route_keys = widened_exclusions.clone();
        }
        let selected = match self.ctx.route_cooldown_recorder.select_route(input).await {
            Ok(selected) => selected,
            Err(error) => {
                let received = now_ms().max(now);
                let deadline = prior.as_ref().map_or(
                    received.saturating_add(crate::routing_wait::MAX_ROUTING_WAIT_MS),
                    |wait| wait.deadline,
                );
                let probes = prior.as_ref().map_or(0, |wait| wait.refused_probes);
                if let Some(wait) = crate::routing_wait::RoutingWait::select_after(
                    &error, received, deadline, probes,
                ) {
                    let payload = json!({"session":session_id,"routingSummary":refusal.routing_summary,"continuationPrompt":refusal.continuation_prompt,"switchReason":refusal.switch_reason,"failedRun":refusal.failed_run,"promptPrefix":refusal.prompt_id_prefix,"excludeProvider":refusal.exclude_provider,"outcome":refusal.route_outcome.as_str(),"retryAfterSecs":refusal.route_outcome.retry_after_secs()});
                    let input = RecordIntentInput {
                        effect_id: retry_id.clone(),
                        task_id: Some(task.background_task_id.clone()),
                        effect_type: "route_reselect".into(),
                        target_session: Some(session_id.into()),
                        owner_provider: provider_id.clone(),
                        intent_epoch: 0,
                        transport: None,
                        payload_json: payload.to_string(),
                        reconcile_deadline: Some(deadline),
                    };
                    let recorded = if prior.is_some() {
                        self.ctx
                            .store
                            .defer_routing_effect(
                                &retry_id,
                                0,
                                &wait.reason,
                                &wait.error_json(),
                                wait.next_recheck_at(received),
                            )
                            .map(|_| ())
                    } else {
                        self.ctx.store.record_routing_retry_effect(
                            &input,
                            &wait.reason,
                            &wait.error_json(),
                            wait.next_recheck_at(received),
                            received,
                        )
                    };
                    return recorded.is_ok();
                }
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] launch route reselect for {} failed: {error}",
                    task.background_task_id
                );
                return false;
            }
        };
        if Some(selected.selected.route_key.as_str()) == failed_route.as_deref() {
            return false;
        }
        let model_json = selected_model_json(&selected.selected);
        routing_value["routeKey"] = json!(selected.selected.route_key.clone());
        crate::routing_cooldown::persist_selection_project(&mut routing_value, &selected);
        routing_value["decisionID"] = json!(selected.decision_id.clone());
        routing_value["decisionSurface"] = json!(selected.decision_surface);
        routing_value["selectionDecisionID"] = json!(selected.decision_id.clone());
        routing_value["selectionDecisionSurface"] = json!(selected.decision_surface);
        routing_value["excludedRouteKeys"] = json!(widened_exclusions);
        let attempts = routing_value
            .get("reselectAttempts")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            + 1;
        routing_value["reselectAttempts"] = json!(attempts);
        let mut switches = routing_value
            .get(ROUTE_SWITCHES_KEY)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut switch = json!({
            "from": failed_route,
            "to": selected.selected.route_key.clone(),
            "reason": refusal.switch_reason,
            "at": now,
        });
        if let Some(run) = refusal.failed_run.as_deref() {
            switch["run"] = json!(run);
        }
        switches.push(switch);
        routing_value[ROUTE_SWITCHES_KEY] = Value::Array(switches);
        let routing_json = routing_value.to_string();
        match self.ctx.store.set_live_task_model_and_routing(
            &task.background_task_id,
            &model_json,
            &routing_json,
            task.row_version,
            now,
        ) {
            Ok(TaskCasOutcome::Applied { .. }) => {}
            Ok(TaskCasOutcome::Lost) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] launch route reselect for {} lost the metadata CAS",
                    task.background_task_id
                );
                return false;
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] launch route reselect for {} could not store metadata: {error}",
                    task.background_task_id
                );
                return false;
            }
        }
        if !Box::pin(self.send_worker_prompt(
            ports,
            session_id,
            &provider_id,
            &refusal.continuation_prompt,
            refusal.prompt_id_prefix,
        ))
        .await
        {
            // The next candidate was never prompted. Put the failed route back
            // so terminalization and a later follow-up still name it.
            if let (Some(model), Some(routing)) =
                (task.model_json.as_deref(), task.routing_json.as_deref())
            {
                if let Ok(Some(current)) = self.ctx.store.get_task(&task.background_task_id) {
                    let _ = self.ctx.store.set_live_task_model_and_routing(
                        &task.background_task_id,
                        model,
                        routing,
                        current.row_version,
                        now,
                    );
                }
            }
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: launch route reselect for {} could not prompt the next candidate",
                task.background_task_id
            );
            return false;
        }
        true
    }

    pub async fn redrive_launch_route_selection(
        &self,
        ports: &dyn WorkPorts,
        intent: &EffectIntent,
        now: i64,
    ) {
        let Some(wait) =
            crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
        else {
            return;
        };
        if now < wait.retry_at {
            return;
        }
        let Some(task) = intent
            .task_id
            .as_deref()
            .and_then(|id| self.ctx.store.get_task(id).ok().flatten())
        else {
            return;
        };
        if task.task_state.as_deref() != Some("running") {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return;
        }
        let payload: Value = match serde_json::from_str(&intent.payload_json) {
            Ok(value) => value,
            Err(_) => return,
        };
        let session = payload["session"].as_str().unwrap_or("");
        if now < wait.deadline {
            let outcome = match payload["outcome"].as_str() {
                Some("launch_failed") => RouteOutcome::LaunchFailed,
                Some("quota_exhausted") => RouteOutcome::QuotaExhausted {
                    retry_after_secs: payload["retryAfterSecs"].as_u64().unwrap_or(1),
                },
                _ => RouteOutcome::Interrupted,
            };
            let refusal = LaunchRouteRefusal {
                route_outcome: outcome,
                routing_summary: payload["routingSummary"].as_str().unwrap_or("").into(),
                continuation_prompt: payload["continuationPrompt"].as_str().unwrap_or("").into(),
                switch_reason: payload["switchReason"].as_str().unwrap_or("").into(),
                failed_run: payload["failedRun"].as_str().map(str::to_owned),
                prompt_id_prefix: if payload["promptPrefix"] == "quota-route-refusal" {
                    "quota-route-refusal"
                } else {
                    "model-route-refusal"
                },
                exclude_provider: payload["excludeProvider"].as_str().map(str::to_owned),
            };
            if self
                .switch_launch_route_and_prompt(ports, &task, session, refusal, now)
                .await
            {
                let rescheduled = self
                    .ctx
                    .store
                    .get_intent(&intent.effect_id)
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.next_reconcile_at.is_some_and(|at| at > now));
                if !rescheduled {
                    let _ = self.ctx.store.resolve_reconciled_intent(
                        &intent.effect_id,
                        &IntentOutcome::Completed {
                            result_json: "{}".into(),
                        },
                        now,
                    );
                }
                return;
            }
        }
        let _ = self.ctx.store.resolve_reconciled_intent(
            &intent.effect_id,
            &IntentOutcome::Terminal {
                error_code: Some(wait.reason.clone()),
                error_json: Some(wait.expired_json()),
            },
            now,
        );
        self.terminalize_session(
            ports,
            session,
            TaskTransitionEvent::SessionError,
            &wait.reason,
            Some(format!(
                "{}: routing wait cap reached or selection could not be retried",
                wait.reason
            )),
        )
        .await;
    }
}
