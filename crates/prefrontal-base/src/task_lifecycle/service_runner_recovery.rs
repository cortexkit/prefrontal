use super::run_failure::RunFailure;
use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::llm_runner_consumer::service_items::routing_select_input;
use crate::llm_runner_consumer::service_items::selected_model_json;
use crate::llm_runner_consumer::service_items::task_route_completion;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::llm_runner_consumer::SpendingWait;
use crate::system_reminder::system_reminder;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry_wait;
use crate::task_lifecycle::broca_provider_retry::BrocaModelRefusal;
use crate::task_lifecycle::broca_provider_retry::BrocaProviderError;
use crate::task_lifecycle::broca_provider_retry::BrocaProviderRetry;
use crate::task_lifecycle::broca_provider_retry::BrocaProviderRetryTurn;
use crate::task_lifecycle::broca_provider_retry::BrocaRetryCredentialId;
use crate::task_lifecycle::broca_provider_retry::BrocaTerminalProviderOutcome;
use crate::task_lifecycle::broca_provider_retry::BROCA_PROVIDER_RETRY_KEY;
use crate::task_lifecycle::broca_resume::broca_admission_refusal;
use crate::task_lifecycle::broca_resume::broca_admission_retry_delay_ms;
use crate::task_lifecycle::broca_resume::broca_interrupt_resume_state;
use crate::task_lifecycle::broca_resume::broca_latest_tool_result_seq;
use crate::task_lifecycle::broca_resume::broca_previous_process_ended_cause;
use crate::task_lifecycle::broca_resume::broca_resume_cause;
use crate::task_lifecycle::broca_resume::broca_resume_provider_health;
use crate::task_lifecycle::broca_resume::broca_runner_interruption_cause;
use crate::task_lifecycle::broca_resume::broca_supervisor_restart_cause;
use crate::task_lifecycle::broca_resume::BrocaAdmissionRetry;
use crate::task_lifecycle::broca_resume::BrocaResumeCause;
use crate::task_lifecycle::broca_resume::BrocaResumeRecord;
use crate::task_lifecycle::broca_resume::BROCA_ADMISSION_REFUSAL_KIND;
use crate::task_lifecycle::broca_resume::BROCA_FLEET_INTERRUPTION_EVIDENCE;
use crate::task_lifecycle::broca_resume::BROCA_FLEET_INTERRUPTION_KEY;
use crate::task_lifecycle::broca_resume::BROCA_FLEET_INTERRUPTION_KIND;
use crate::task_lifecycle::broca_resume::BROCA_INTERRUPT_RESUME_KEY;
use crate::task_lifecycle::broca_resume::BROCA_INTERRUPT_RESUME_MAX;
use crate::task_lifecycle::broca_resume::BROCA_OUTAGE_RESUME_MAX;
use crate::task_lifecycle::broca_resume::BROCA_PREVIOUS_PROCESS_ENDED_KIND;
use crate::task_lifecycle::work_delivery_items::build_worker_prompt_payload;
use crate::task_lifecycle::work_delivery_items::finish_broca_fresh_session_first_send;
use crate::task_lifecycle::work_delivery_items::initial_prompt_payload;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::terminal_effect_message;
use crate::task_lifecycle::work_prompt_items::InitialPromptOutcome;
use crate::task_lifecycle::work_prompt_items::PromptDeliveryDisposition;
use crate::task_lifecycle::work_recovery_items::broca_provider_retry_delay_ms;
use crate::task_lifecycle::work_recovery_items::model_side_refusal_code;
use crate::task_lifecycle::work_recovery_items::worker_executed_tool_call;
use crate::task_lifecycle::work_recovery_items::worker_tool_progress_since;
use crate::task_lifecycle::work_recovery_items::ProgressEdit;
use crate::task_lifecycle::work_recovery_items::RetryableSessionErrorClass;
use crate::task_lifecycle::work_recovery_items::BROCA_PROVIDER_OUTAGE_LIMIT_MS;
use crate::task_lifecycle::work_recovery_items::BROCA_PROVIDER_RETRY_MAX;
use crate::task_lifecycle::work_recovery_items::MODEL_DEPRECATED;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::broca_context_overflow_cause;
use crate::task_lifecycle::work_session_items::broca_context_revival;
use crate::task_lifecycle::work_session_items::broca_indeterminate_calls_text;
use crate::task_lifecycle::work_session_items::broca_interrupt_resume_prompt;
use crate::task_lifecycle::work_session_items::broca_permanent_error_detail;
use crate::task_lifecycle::work_session_items::broca_policy_refusal;
use crate::task_lifecycle::work_session_items::broca_resume_tool_provider;
use crate::task_lifecycle::work_session_items::claim_context_overflow_revival;
use crate::task_lifecycle::work_session_items::context_overflow_git_handoff;
use crate::task_lifecycle::work_session_items::context_overflow_original_brief;
use crate::task_lifecycle::work_session_items::fresh_session_head_messages_section;
use crate::task_lifecycle::work_session_items::sanitize_broca_text;
use crate::task_lifecycle::work_session_items::write_progress_key;
use crate::task_lifecycle::work_session_items::BrocaContextRevival;
use crate::task_lifecycle::work_session_items::BrocaNoticeUrgency;
use crate::task_lifecycle::work_session_items::BrocaStallObservation;
use crate::task_lifecycle::work_session_items::BROCA_INTERRUPT_RESUME_STALL_MS;
use crate::task_lifecycle::work_session_items::BROCA_OWNER_FRESH_SESSION_KIND;
use crate::task_lifecycle::work_session_items::BROCA_SCOPE_EPOCH_REVIVAL_KIND;
use crate::task_lifecycle::work_session_items::{
    quote_fresh_session_data, quote_fresh_session_owner_text, quote_fresh_session_report,
};
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::worker_substrate;
use crate::work_run_state::BROCA_CONTEXT_REVIVAL_KEY;
use crate::worker_liveness::service_items::worker_nudge_payload;
use crate::worker_liveness::service_items::SESSION_ERROR_CONTINUATION_PROMPT;
use crate::worker_run_limits::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::types::RecordIntentInput;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::canonical::TranscriptOrder;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::FinalizationIntentSpec;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

impl WorkService {
    /// Permanent session-open refusals end the worker instead of entering auth retry backoff.
    ///
    /// Status polls and prompt sends await this from several sites per poll frame, so its
    /// rarely-taken revival and abort branches are built through heap_future to keep this
    /// future small.
    pub async fn handle_session_open_refusal(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
    ) -> bool {
        let Ok(Some(task)) = self.worker_reads.by_session(&self.ctx.store, session_id) else {
            return false;
        };
        let state = &task.state;
        if let Some(paused) = state.run_paused_failure.as_ref() {
            if matches!(task.task_state.as_deref(), Some("running" | "starting")) {
                self.terminalize_session(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    "run_paused",
                    Some(format!(
                        "run_paused: run {} is paused ({}) without a recoverable auth wait",
                        paused.run_id, paused.reason
                    )),
                )
                .await;
            }
            return true;
        }
        if let Some(detail) = state.wal_newer_writer.as_ref() {
            if matches!(task.task_state.as_deref(), Some("running" | "starting")) {
                self.terminalize_session(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    "wal_newer_writer",
                    crate::llm_runner_consumer::wal_newer_writer_reason(
                        "wal_newer_writer",
                        Some(detail),
                    ),
                )
                .await;
            }
            return true;
        }
        if let Some(refusal) = crate::llm_runner_consumer::latched_scope_send_refusal(&state) {
            let code = refusal["code"].as_str().unwrap_or("scope_owner_mismatch");
            if matches!(task.task_state.as_deref(), Some("running" | "starting")) {
                // Current Broca reopens an idle session at the new epoch and accepts the send.
                // This path is only the compatibility handoff for an older Broca's typed
                // scope_owner_mismatch response.
                if crate::llm_runner_consumer::scope_refusal_earlier_epoch(refusal).is_some() {
                    match heap_future(|| {
                        self.revive_broca_session_after_scope_epoch_change(
                            ports,
                            &task.background_task_id,
                            session_id,
                            provider_id,
                            None,
                            now_ms(),
                        )
                    })
                    .await
                    {
                        Ok(Some(_)) => return true,
                        Ok(None) => {}
                        Err(error) => {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] {error}");
                            self.terminalize_session(
                                ports,
                                session_id,
                                TaskTransitionEvent::SessionError,
                                "stored_worker_model_invalid",
                                Some(format!("{error}. No fresh session was sent.")),
                            )
                            .await;
                            return true;
                        }
                    }
                }
                self.terminalize_session(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    code,
                    crate::llm_runner_consumer::scope_refusal_reason(code, refusal.get("detail")),
                )
                .await;
            }
            return true;
        }
        let Some(kind) = state.scope_adoption_refused.as_deref() else {
            return false;
        };
        if matches!(task.task_state.as_deref(), Some("running" | "starting")) {
            let run = state.status_run_id().unwrap_or("unknown");
            // Use the same pinned-run cancellation and relaunch guidance as an account change.
            let _ = heap_future(|| {
                self.record_and_dispatch_session_abort(
                    ports,
                    format!(
                        "broca-scope-adoption-refused-{}-{run}",
                        task.background_task_id
                    ),
                    &task.background_task_id,
                    session_id,
                    provider_id,
                    state.status_run_id(),
                )
            })
            .await;
            self.terminalize_session(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                "scope_adoption_refused",
                Some(crate::llm_runner_consumer::scope_adoption_refusal_reason(
                    kind,
                )),
            )
            .await;
        }
        true
    }

    /// A Broca worker whose run ended without a clean finish. Returns true when this call owns
    /// the outcome (the caller must not run the generic terminal path).
    ///
    /// A run Broca interrupted (a Broca restart seals every in-flight run that way, and so does
    /// an ambiguous tool dispatch) is not the worker's failure: core resumes the worker in a new
    /// run on the same session, telling it which tool calls may or may not have happened, the
    /// same retry a spec seat or merge gets for an interrupted run. The parent hears the resume
    /// in its digest. Only worker/unknown failures spend the three-resume budget; positively
    /// evidenced provider outages have a separate rolling-hour bound.
    /// Transient account-selection refusals use that infrastructure bound and a fresh
    /// continuation too: a refused admission may have no admitting request to replay.
    /// A run another Broca caller cancelled, or one Broca cannot name, fails with Broca's own
    /// account of it instead of a bare "interrupted".
    pub async fn handle_broca_terminal_status(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        self.pause_ingress_probe
            .terminal_callbacks
            .fetch_add(1, Ordering::SeqCst);
        if self.follow_vault_error_status(session_id, snapshot).await {
            return true;
        }
        let current;
        // Parked and other non-live tasks cannot be settled here. Preserve the
        // inner handler's outcome for them without opening a runner connection.
        let task = if matches!(task.task_state.as_deref(), Some("running" | "starting"))
            && crate::llm_runner_consumer::run_state_has_ended(snapshot.state)
        {
            let Some(fresh) = Box::pin(self.broca_terminal_recovery_task(task, snapshot)).await
            else {
                return true;
            };
            current = fresh;
            &current
        } else {
            task
        };
        // Both status polling and stream-error classification await terminal
        // handling, which retains transcript reads, retries and parent wakes.
        // Keep that state off their nested poll frames: the combined stack use
        // can overflow a Tokio worker in debug builds.
        Box::pin(self.handle_broca_terminal_status_inner(
            ports,
            task,
            session_id,
            provider_id,
            snapshot,
            now,
        ))
        .await
    }

    pub async fn handle_broca_terminal_status_inner(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        if heap_future(|| self.stop_declined_worker_run(ports, task, session_id, snapshot))
            .await
            .is_some()
            || heap_future(|| self.stop_declined_worker_send(ports, task)).await
        {
            return true;
        }
        if self.follow_vault_error_status(session_id, snapshot).await {
            return true;
        }
        // This handler also accepts authoritative status replies outside the poll
        // wrapper. A named session/run state is positive evidence of a serving runner.
        if snapshot.state.is_some()
            && !matches!(
                snapshot.state,
                Some(LlmRunnerLineageRunState::Unknown | LlmRunnerLineageRunState::Unrecognized)
            )
        {
            self.runner_session_readable(session_id, now);
        }
        use crate::llm_runner_consumer::refusal_rule::{
            spending_placement_run_error, SPENDING_PLACEMENT_CHANGED,
        };
        if snapshot.state == Some(LlmRunnerLineageRunState::Error)
            && snapshot
                .error
                .as_ref()
                .is_some_and(spending_placement_run_error)
        {
            self.terminalize_session_failure(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                SPENDING_PLACEMENT_CHANGED,
                None,
                RunFailure::from_error(task, snapshot.error.as_ref()),
            )
            .await;
            return true;
        }
        if self.runner_outage_for_task(task) {
            return true;
        }
        if snapshot.is_spend_limit_pause()
            || snapshot.state == Some(LlmRunnerLineageRunState::Unrecognized)
        {
            return true;
        }
        if snapshot.step.is_some() || snapshot.state == Some(LlmRunnerLineageRunState::Completed) {
            if let Some(run) = snapshot.run_id.as_deref() {
                self.clear_resumed_spend_restriction(task, run, now);
            }
        }
        if self.queue_spend_ended_run(task, snapshot, now)
            || self.spend_move_cancel_pending(task, snapshot)
        {
            return true;
        }
        if self.worker_is_paused(&task.background_task_id) {
            if snapshot.state == Some(LlmRunnerLineageRunState::Completed) {
                heap_future(|| {
                    Box::pin(self.try_complete_owner_paused_run(ports, task, session_id, now))
                })
                .await;
            }
            return true;
        }
        let run_state = parse_llm_runner_run_state(task);
        if task.task_state.as_deref() != Some("running") {
            return crate::llm_runner_consumer::is_account_changed(snapshot);
        }
        let run = run_state
            .status_run_id()
            .unwrap_or("(run id not recorded)")
            .to_string();
        if crate::llm_runner_consumer::is_account_changed(snapshot) {
            // Broca leaves this run paused, blocking its session. Use a durable, run-specific
            // abort effect so repeated observations cannot keep issuing fresh cancellations.
            let effect_id = format!("broca-account-changed-{}-{run}", task.background_task_id);
            match heap_future(|| self.record_and_dispatch_session_abort(
                ports,
                effect_id,
                &task.background_task_id,
                session_id,
                provider_id,
                run_state.status_run_id(),
            )).await {
                Ok(intent) if intent.status == EffectStatus::Completed => {}
                Ok(intent) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account_changed cancel for run {run} did not complete: {:?}", intent.status),
                Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account_changed cancel for run {run} failed: {error}"),
            }
            // Cancellation failure must not turn an unrecoverable account switch into auth retries.
            self.terminalize_session_failure(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                "account_changed",
                Some(format!("Run {run}: account_changed — the credential now belongs to a different account than the one admitted for this run; the task needs relaunching in a new run.")),
                RunFailure::from_error(task, snapshot.error.as_ref()),
            ).await;
            return true;
        }
        // Our own cancel already terminalized the task; the generic path handles its echo.
        if run_state.abort_initiated {
            return false;
        }
        // Before any quota, account or retry handling reads the error: a withdrawn model
        // catalog is none of those, and the run may never have received its message.
        if heap_future(|| self.settle_catalog_stop(ports, task, session_id, snapshot)).await {
            return true;
        }
        if snapshot.runner_wait_at(now) {
            return true;
        }
        // The error explains a live account-limit pause, not a finished request.
        // Once the pause's grace period expires, let the stall observer report it
        // instead of retrying the input.
        if snapshot.is_account_limit_pause() {
            return false;
        }
        if let Some(reason) = snapshot.resource_limit_end() {
            if reason == "context_ceiling" {
                // Keep the structured ceiling facts for the parent notice after finalization.
                self.persist_progress_key(&task.background_task_id, "brocaContextCeiling",
                    Some(snapshot.context_ceiling.as_ref().map_or(json!({}), |detail| json!({
                        "window": detail.window, "size": detail.size, "cause": detail.cause,
                    }))), now);
            }
            self.terminalize_session_failure(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                reason,
                snapshot.resource_limit_report(),
                RunFailure::from_error(task, snapshot.error.as_ref()),
            )
            .await;
            return true;
        }
        if heap_future(|| {
            self.handle_broca_context_overflow(ports, task, session_id, provider_id, snapshot, now)
        })
        .await
            || heap_future(|| {
                self.handle_broca_output_ceiling(
                    ports,
                    task,
                    session_id,
                    provider_id,
                    snapshot,
                    now,
                )
            })
            .await
        {
            return true;
        }
        // A safety finish or a typed policy error says that this provider refuses this
        // input. After the one note, don't resume the same session. The refusal is kept
        // with the work item, so a retry of it goes to another provider and the head
        // needn't reword the brief.
        if let Some(refusal) = broca_policy_refusal(task, snapshot, now) {
            heap_future(|| {
                self.terminalize_provider_policy_refusal(
                    ports,
                    task,
                    session_id,
                    refusal,
                    snapshot.run_id.as_deref(),
                    snapshot.error.as_ref(),
                )
            })
            .await;
            return true;
        }
        if snapshot.state == Some(LlmRunnerLineageRunState::Error)
            && snapshot
                .run_id
                .as_deref()
                .is_none_or(|id| Some(id) == run_state.status_run_id())
        {
            if let Some(wait) = snapshot
                .error
                .as_ref()
                .and_then(|error| {
                    crate::routing_wait::mason_run_wait(error, snapshot.awaits.as_ref(), now)
                })
                .filter(|wait| {
                    (wait.reason != "account_limit_exhausted"
                        || snapshot
                            .error
                            .as_ref()
                            .and_then(crate::routing_wait::refused_account_continuation_reset)
                            .is_some())
                        && (wait.reason != "account_selection_refused"
                            || broca_admission_refusal(snapshot).is_some())
                })
            {
                let effect_id = format!("mason-account-resume-{}-{run}", task.background_task_id);
                let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
                if !resume.resumed_run_ids.iter().any(|id| id == &run) {
                    resume.record_resume(
                        run.clone(),
                        BrocaResumeCause {
                            kind: BROCA_ADMISSION_REFUSAL_KIND.into(),
                            provider: Some("broca".into()),
                            evidence: wait.reason.clone(),
                            interruption_reason: None,
                            provider_health: None,
                        },
                        now,
                    );
                    if !self.persist_progress_key(
                        &task.background_task_id,
                        BROCA_INTERRUPT_RESUME_KEY,
                        Some(resume.to_value()),
                        now,
                    ) {
                        return true;
                    }
                }
                if self
                    .ctx
                    .store
                    .get_intent(&effect_id)
                    .ok()
                    .flatten()
                    .is_none()
                {
                    if let Ok(mut payload) = worker_nudge_payload(task, session_id,
                        "Your run stopped because no model account was free. An account is free again. Continue the task from where you stopped: your session and checkout are unchanged, so don't start over or redo finished steps.") {
                        payload["routingWaitBudget"] = json!(wait);
                        if ports.apply_worker_prompt_context("prompt_session", &mut payload).is_ok() {
                            let input = RecordIntentInput { effect_id, task_id: Some(task.background_task_id.clone()),
                                effect_type: "prompt_session".into(), target_session: Some(session_id.into()), owner_provider: provider_id.into(),
                                intent_epoch: 0, transport: Some("in_process".into()), payload_json: payload.to_string(), reconcile_deadline: None };
                             let retry_at = if snapshot.error.as_ref().is_some_and(|error| crate::routing_wait::ordered_admission_reset(error).or_else(|| crate::routing_wait::refused_account_continuation_reset(error)).is_some()) {
                                 wait.retry_at
                             } else {
                                 wait.next_recheck_at(now)
                             };
                             let _ = self.ctx.store.record_routing_retry_effect(&input, &wait.reason, &wait.error_json(), retry_at, now);
                        }
                    }
                }
                self.clear_pending_session_error(session_id);
                return true;
            }
        }
        let admission_refusal = broca_admission_refusal(snapshot);
        let spending_wait = snapshot
            .error
            .as_ref()
            .and_then(SpendingWait::from_run_error)
            .filter(|_| snapshot.state == Some(LlmRunnerLineageRunState::Error));
        let spending_wait_ended = spending_wait.is_some();
        let resume_refused = snapshot
            .error
            .as_ref()
            .is_some_and(crate::llm_runner_consumer::provider_message::is_runner_resume_refusal);
        if (admission_refusal.is_some() || resume_refused || spending_wait_ended)
            && snapshot
                .run_id
                .as_deref()
                .is_some_and(|id| Some(id) != run_state.status_run_id())
        {
            return true;
        }
        if let Some(quota) = snapshot
            .error
            .as_ref()
            .filter(|error| {
                !error.is_null()
                    && admission_refusal.is_none()
                    && !resume_refused
                    && !spending_wait_ended
            })
            .and_then(|error| crate::llm_runner_consumer::broca_quota_exhaustion(error, now))
            .map(|quota| quota.with_auth_selection(snapshot.auth_selection.as_deref()))
        {
            // The provider's quota or account limit ended the run: reroute a launch that
            // has not run a tool yet, otherwise fail it resumably (see the handler).
            if self
                .handle_run_quota_exhaustion(
                    ports,
                    task,
                    session_id,
                    &quota,
                    RunFailure::from_error(task, snapshot.error.as_ref()),
                    now,
                )
                .await
            {
                return true;
            }
        }
        let interrupted = snapshot.state == Some(LlmRunnerLineageRunState::Interrupted)
            || snapshot
                .reason
                .as_deref()
                .is_some_and(|reason| reason.eq_ignore_ascii_case("interrupted"))
            || admission_refusal.is_some()
            || spending_wait_ended
            || resume_refused;
        if let Some(error) = snapshot
            .error
            .as_ref()
            .filter(|error| !error.is_null() && !interrupted)
        {
            if snapshot.state == Some(LlmRunnerLineageRunState::Error)
                && self.broca_stream_cut_class(task, error).await.is_some()
            {
                // Polls and stream events feed the same durable retry budget. A re-scan of
                // the old run while its continuation is pending is not another cut.
                // The poll already read and classified this run. Feed that evidence into
                // the shared budget instead of nesting another status/transcript read.
                let described = crate::llm_runner_consumer::describe_broca_run_error(error)
                    .unwrap_or_else(|| "The runner reported a stream cut".into());
                heap_future(|| {
                    self.resume_retryable_run_error(
                        ports,
                        task,
                        session_id,
                        Some(format!(
                            "{} run {run} ended in error: {described}",
                            task.worker_placement().module
                        )),
                        RetryableSessionErrorClass::StreamCut,
                        crate::llm_runner_consumer::is_response_deadline(error),
                        RunFailure::from_error(task, Some(error)),
                        false,
                        now,
                    )
                })
                .await;
                if let Some(candidacy) =
                    crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                {
                    candidacy.pending_error = Some("The run finished with reason error".into());
                }
                return true;
            }
            if snapshot.state == Some(LlmRunnerLineageRunState::Error) {
                return heap_future(|| {
                    self.handle_broca_provider_error(ports, task, session_id, snapshot, now)
                })
                .await;
            }
            // Broca ends a run on a provider error it knows a retry cannot fix (403, 400/404,
            // an exhausted account). An account out of credit (`billing_exhausted`, legacy
            // `insufficient_quota`) is owned by the quota handler above, which rotates
            // a named credential or walls and reroutes an unnamed provider. Nudging the
            // worker would only repeat it, so the task fails now and the parent's failure
            // notice (a wake) carries Broca's own reason. Any other error ending is left to the
            // generic path, whose gate keeps a worker that left output and nudges it.
            let Some(detail) = broca_permanent_error_detail(error) else {
                return false;
            };
            self.terminalize_session_failure(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                "session_error",
                Some(format!(
                    "The runner ended run {run} with a provider error a retry cannot fix ({detail}); sending the worker more work would fail the same way until someone fixes the account, credential or request"
                )),
                RunFailure::from_error(task, Some(error)),
            )
            .await;
            return true;
        }
        if snapshot.state == Some(LlmRunnerLineageRunState::Error) && !interrupted {
            return heap_future(|| {
                self.handle_broca_provider_error(ports, task, session_id, snapshot, now)
            })
            .await;
        }
        let reason = snapshot.reason.as_deref().unwrap_or_default();
        let is = |state: LlmRunnerLineageRunState, word: &str| {
            snapshot.state == Some(state) || reason.eq_ignore_ascii_case(word)
        };
        let calls = snapshot.indeterminate_tool_calls.clone();
        if interrupted {
            if let Some((at, evidence)) = self
                .worker_host_crash_evidence(task, now)
                .filter(|_| admission_refusal.is_none() && !resume_refused && !spending_wait_ended)
            {
                heap_future(|| self.park_host_crash_worker(task, &run, at, &evidence, now)).await;
                return true;
            }
            let process_ended_cause = broca_previous_process_ended_cause(snapshot.error.as_ref());
            let process_ended = process_ended_cause.is_some();
            let fleet_cause = if admission_refusal.is_none() && !spending_wait_ended {
                heap_future(|| self.worker_fleet_interruption_cause(ports, task, snapshot, now))
                    .await
            } else {
                None
            };
            let fleet_interruption = fleet_cause.is_some();
            let task_id = task.background_task_id.as_str();
            let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
            if resume.resumed_run_ids.iter().any(|id| id == &run) {
                // The resume for this run was delivered; Broca has not reported the new run yet.
                if !spending_wait_ended
                    && now.saturating_sub(resume.last_resume_at.unwrap_or(now))
                        >= BROCA_INTERRUPT_RESUME_STALL_MS
                {
                    let observation = BrocaStallObservation::interrupted(
                        &run,
                        calls.as_deref(),
                        "sent the worker a resume prompt, but the runner still reports the interrupted run and no new one; core keeps polling",
                    );
                    heap_future(|| self.observe_broca_episode(ports, task, Some(observation), now))
                        .await;
                }
                return true;
            }
            if admission_refusal.is_some() || spending_wait_ended {
                // Persist the first observation's deadline so repeated polls and core restarts
                // cannot push it out indefinitely. Only this run's continuation may bypass it.
                if !resume
                    .admission_retry
                    .as_ref()
                    .is_some_and(|wait| wait.run_id == run)
                {
                    resume.prune_outages(now);
                    resume.admission_retry = Some(BrocaAdmissionRetry {
                        run_id: run.clone(),
                        retry_at: if spending_wait_ended {
                            resume.spending_wait_retry_at(now)
                        } else {
                            now.saturating_add(broca_admission_retry_delay_ms(
                                snapshot.error.as_ref().unwrap(),
                            ))
                        },
                    });
                    if !self.persist_progress_key(
                        task_id,
                        BROCA_INTERRUPT_RESUME_KEY,
                        Some(resume.to_value()),
                        now,
                    ) {
                        return true;
                    }
                }
                if now < resume.admission_retry.as_ref().unwrap().retry_at {
                    return true;
                }
            }
            let transcript = match heap_future(|| {
                tokio::time::timeout(
                    Duration::from_secs(2),
                    Box::pin(self.liveness_transcript_as(task, "interruption_recovery")),
                )
            })
            .await
            {
                Ok(transcript) => transcript,
                Err(_) => {
                    self.note_runner_unavailable(session_id, now);
                    None
                }
            };
            if self.runner_outage_for_task(task) {
                return true;
            }
            let messages = transcript.as_deref().map(Vec::as_slice).unwrap_or_default();
            let head = heap_future(|| self.stream_cut_worktree_head(task)).await;
            // A fleet outage, admission refusal or killed Broca process can stop workers before they
            // make progress. None of these is evidence that the worker is stuck.
            // BROCA_OUTAGE_RESUME_MAX below still caps delivered continuations in a rolling hour.
            if let Some(at) = resume.last_resume_at.filter(|_| {
                !fleet_interruption
                    && !process_ended
                    && admission_refusal.is_none()
                    && !resume_refused
                    && !spending_wait_ended
            }) {
                let progress_messages: Vec<_> = messages
                    .iter()
                    .filter(|message| {
                        resume
                            .last_tool_result_seq
                            .as_deref()
                            .is_none_or(|id| !message.matches_checkpoint(id))
                    })
                    .cloned()
                    .collect();
                let progressed = transcript.is_none()
                    || worker_tool_progress_since(&progress_messages, at)
                    || head
                        .as_ref()
                        .zip(resume.last_resume_head.as_ref())
                        .is_some_and(|(head, old)| head != old);
                if !progressed {
                    self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::HostInterrupted,
                        "broca_interrupted", Some(format!("broca_interrupt_no_progress: run {run} interrupted again with no new tool result or commit since the last resume; core stopped retrying")), RunFailure::from_error(task, snapshot.error.as_ref())).await;
                    return true;
                }
            }
            resume.observe_progress(&messages, now);
            resume.prune_outages(now);
            let health = if admission_refusal.is_none() && !spending_wait_ended {
                broca_resume_provider_health(&self.ctx.connection_file).await
            } else {
                None
            };
            let runner_cause = if resume_refused {
                Some(BrocaResumeCause {
                    kind: "supervisor_restart".into(),
                    provider: Some("broca".into()),
                    evidence:
                        crate::llm_runner_consumer::provider_message::FROZEN_RENDER_CONFIG_DRIFT
                            .into(),
                    interruption_reason: snapshot.reason.clone(),
                    provider_health: None,
                })
            } else if matches!(
                snapshot.reason.as_deref(),
                Some("runner_shutdown" | "runner_crash" | "host_exited" | "host_interrupted")
            ) {
                tokio::time::timeout(Duration::from_secs(2), async {
                    let consumer = Box::pin(self.llm_runner_consumer_for_session(session_id))
                        .await
                        .ok()?;
                    broca_runner_interruption_cause(
                        snapshot.reason.as_deref(),
                        &consumer.advertised_groups().await,
                    )
                })
                .await
                .ok()
                .flatten()
            } else {
                None
            };
            let initial_tools = self
                .ctx
                .store
                .get_intent(&format!("initial-prompt-{task_id}"))
                .ok()
                .flatten()
                .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok());
            let active_progress = self
                .ctx
                .store
                .task_active_run_progress(&task.background_task_id)
                .ok()
                .flatten();
            let cause = spending_wait
                .map(|wait| BrocaResumeCause {
                    kind: wait.code().into(),
                    provider: None,
                    evidence: wait.code().into(),
                    interruption_reason: None,
                    provider_health: None,
                })
                .or(admission_refusal.clone().or(runner_cause))
                .or_else(|| {
                    broca_supervisor_restart_cause(
                        active_progress.as_deref(),
                        &run,
                        snapshot.reason.as_deref(),
                        health.as_deref(),
                        now,
                    )
                })
                .or(process_ended_cause)
                .or(fleet_cause)
                .or_else(|| {
                    resume
                        .pending_resume
                        .as_ref()
                        .filter(|pending| pending.run_id == run)
                        .map(|pending| pending.cause.clone())
                })
                .unwrap_or_else(|| {
                    broca_resume_cause(
                        if snapshot.pause_reason
                            == Some(crate::llm_runner_consumer::LlmRunnerPauseReason::Restart)
                        {
                            Some("restart")
                        } else {
                            snapshot.reason.as_deref()
                        },
                        snapshot.error.as_ref(),
                        &messages,
                        broca_resume_tool_provider(&run_state, &messages, initial_tools.as_ref()),
                        health.as_deref(),
                        resume.evidence_since(),
                        resume.last_tool_result_seq.as_deref(),
                        now,
                    )
                });
            if !cause.counted()
                && !spending_wait_ended
                && cause.kind != BROCA_ADMISSION_REFUSAL_KIND
                && resume.outage_resume_at.len() >= BROCA_OUTAGE_RESUME_MAX
            {
                if cause.kind == BROCA_FLEET_INTERRUPTION_KIND {
                    let message = format!("{}; core already delivered {BROCA_OUTAGE_RESUME_MAX} not-counted resumes in the last hour; check before resuming", cause.evidence);
                    heap_future(|| {
                        self.park_interrupted_worker(
                            task,
                            &run,
                            now,
                            &cause.evidence,
                            &message,
                            "fleet_interruption_limit",
                            now,
                        )
                    })
                    .await;
                    return true;
                }
                self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::HostInterrupted,
                    "broca_provider_outage", Some(format!(
                        "broca_provider_outage: {} outage interrupted run {run}; core already delivered {BROCA_OUTAGE_RESUME_MAX} not-counted resumes in the last hour, so it stopped retrying the provider ({})",
                        cause.provider_name(), sanitize_broca_text(&cause.evidence)
                    )), RunFailure::from_error(task, snapshot.error.as_ref())).await;
                return true;
            }
            if cause.counted() && resume.count >= BROCA_INTERRUPT_RESUME_MAX {
                let message = format!(
                    "broca_interrupted: the runner interrupted run {run} ({}; {}); core had already counted {} worker/unknown interruptions since healthy progress, so it gave up instead of resuming again",
                    broca_indeterminate_calls_text(calls.as_deref()),
                    sanitize_broca_text(&cause.evidence),
                    resume.count
                );
                self.terminalize_session_failure(
                    ports,
                    session_id,
                    TaskTransitionEvent::HostInterrupted,
                    "broca_interrupted",
                    Some(message),
                    RunFailure::from_error(task, snapshot.error.as_ref()),
                )
                .await;
                return true;
            }
            // The resume is sent under an id derived from the run, so repeated passes find the
            // same send instead of sending a second one. A send that settled terminal (refused)
            // under that id would answer every later pass with the same refusal, and the worker
            // would sit idle with core believing it had tried. So a refused resume gets one new
            // attempt under a second id; when that is refused too, the owner is told instead.
            let base_effect_id = format!("broca-interrupt-resume-{task_id}-{run}");
            let refusal = |id: &str| {
                self.ctx
                    .store
                    .get_intent(id)
                    .ok()
                    .flatten()
                    .filter(|intent| intent.status == EffectStatus::Terminal)
                    .map(|intent| {
                        intent
                            .error_code
                            .or(intent.terminal_reason)
                            .unwrap_or_else(|| "refused".into())
                    })
            };
            let effect_id = match refusal(&base_effect_id) {
                None => base_effect_id,
                Some(first) => {
                    let retry_effect_id = format!("{base_effect_id}-retry");
                    match refusal(&retry_effect_id) {
                        None => {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: broca-interrupt-resume task_id={task_id} run_id={run} outcome=retrying reason=earlier_resume_refused:{first}");
                            retry_effect_id
                        }
                        Some(second) => {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: broca-interrupt-resume task_id={task_id} run_id={run} outcome=owner_notice reason=resume_refused_twice:{first},{second}");
                            let observation = BrocaStallObservation::interrupted(
                                &run,
                                calls.as_deref(),
                                &format!("not resuming the worker: its resume prompt was refused twice ({first}; then {second}), so core stopped retrying it"),
                            );
                            heap_future(|| {
                                self.observe_broca_episode(ports, task, Some(observation), now)
                            })
                            .await;
                            return true;
                        }
                    }
                }
            };
            // Identify core-owned calls for the admission ledger lookup. Calls the
            // ledger cannot account for stay on Broca's list.
            let declarations = initial_tools
                .as_ref()
                .and_then(|payload| payload.get("substrate_tool_declarations"))
                .or_else(|| run_state.last_send.as_ref()?.request.get("tools"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let core_tool = |call: &str| -> Option<String> {
                let name = messages
                    .iter()
                    .flat_map(|message| message.parts.iter())
                    .find_map(|part| match part {
                        CanonicalPart::ToolCall {
                            name,
                            call_id: Some(id),
                            ..
                        } if id == call => Some(name.clone()),
                        _ => None,
                    })?;
                declarations
                    .iter()
                    .any(|tool| {
                        tool["name"] == name.as_str()
                            && tool["module"]
                                .as_str()
                                .is_some_and(prefrontal_core::is_self)
                    })
                    .then_some(name)
            };
            let (core_lines, other_calls) = match calls.as_deref() {
                Some(list) if !list.is_empty() => {
                    let (lines, others) =
                        ports.account_for_interrupted_core_calls(session_id, list, &core_tool);
                    (lines, Some(others))
                }
                _ => (Vec::new(), calls.clone()),
            };
            let mut prompt = match spending_wait {
                Some(SpendingWait::CheckUnavailable) => "Your last turn ended because CortexKit couldn't check the person's spending limits for a while. Nothing is wrong with your work, and everything that you finished is still there. Go on from where you stopped.".to_owned(),
                Some(SpendingWait::Unsettled) => "Your last turn ended because CortexKit was still adding up earlier spending and couldn't check the person's spending limits yet. No limit was reached, and everything that you finished is still there. Go on from where you stopped.".to_owned(),
                None => broca_interrupt_resume_prompt(&run, other_calls.as_deref(), &core_lines),
            };
            if let Some(block) = super::checkout_state::mason_checkout_state(task).await {
                prompt.push_str("\n\n");
                prompt.push_str(&block);
            }
            let delivered = heap_future(|| {
                Box::pin(self.send_worker_prompt_with_effect_id(
                    ports,
                    session_id,
                    provider_id,
                    &prompt,
                    effect_id.clone(),
                ))
            })
            .await;
            eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: broca-interrupt-resume task_id={task_id} run_id={run} effect_id={effect_id} outcome={}",
                if delivered { "resumed" } else { "not_sent_retrying_next_pass" });
            if delivered {
                let disposition = if cause.kind == "supervisor_restart" {
                    "Runner restarted; resumed, not counted".to_string()
                } else if cause.kind == BROCA_ADMISSION_REFUSAL_KIND {
                    "routing briefly refused the run's account; resumed, not counted".to_string()
                } else if cause.kind == "harness_host_exited" {
                    if cause.interruption_reason.as_deref() == Some("host_interrupted") {
                        "The worker's host reported an interruption; resumed, not counted"
                            .to_string()
                    } else {
                        "The runner's harness host exited; resumed, not counted".to_string()
                    }
                } else if cause.kind == BROCA_PREVIOUS_PROCESS_ENDED_KIND {
                    "previous runner process ended; resumed, not counted".to_string()
                } else if cause.kind == BROCA_FLEET_INTERRUPTION_KIND {
                    "fleet-wide interruption; resumed, not counted".to_string()
                } else if cause.counted() {
                    "counted".to_string()
                } else {
                    format!("not counted: {} outage", cause.provider_name())
                };
                let evidence = sanitize_broca_text(&cause.evidence);
                resume.last_tool_result_seq =
                    broca_latest_tool_result_seq(&messages).or(resume.last_tool_result_seq);
                resume.record_resume(run.clone(), cause, now);
                resume.last_resume_head = head;
                resume.resumes.last_mut().unwrap().indeterminate_tool_calls = calls.clone();
                let _ = self.persist_progress_key(
                    task_id,
                    BROCA_INTERRUPT_RESUME_KEY,
                    Some(resume.to_value()),
                    now,
                );
                if let Some(why) = resume.notice_reason(now) {
                    let text = format!(
                        "The runner interrupted run {run} ({evidence}; {}). Core resumed the worker in a new run on the same session (resume {} of {BROCA_INTERRUPT_RESUME_MAX}; {disposition}).",
                        broca_indeterminate_calls_text(calls.as_deref()),
                        resume.count
                    );
                    let notice = format!("{text} Attention: {why}. Investigate before the next interruption ends the task.");
                    heap_future(|| {
                        self.send_broca_parent_notice(
                            ports,
                            task,
                            format!("broca-resume-warning-{task_id}-{run}"),
                            &notice,
                            BrocaNoticeUrgency::Wake,
                            "interruption_budget",
                        )
                    })
                    .await;
                }
                // The resume replaced the run, so an episode opened for it is over.
                heap_future(|| self.observe_broca_episode(ports, task, None, now)).await;
            } else {
                // A failed delivery is not a resume, but the interruption still ends
                // any healthy-progress stretch observed before it.
                resume.last_interrupted_at = Some(now);
                resume.pending_resume = Some(BrocaResumeRecord {
                    run_id: run.clone(),
                    at: now,
                    counted: cause.counted(),
                    cause,
                    indeterminate_tool_calls: calls.clone(),
                    counted_total: resume.count,
                });
                let _ = self.persist_progress_key(
                    task_id,
                    BROCA_INTERRUPT_RESUME_KEY,
                    Some(resume.to_value()),
                    now,
                );
                if spending_wait_ended {
                    return true;
                }
                let observation = BrocaStallObservation::interrupted(
                    &run,
                    calls.as_deref(),
                    "retrying on every status poll to resume the worker in a new run; its first resume prompt was not delivered",
                );
                heap_future(|| self.observe_broca_episode(ports, task, Some(observation), now))
                    .await;
            }
            return true;
        }
        let described = if is(LlmRunnerLineageRunState::Cancelled, "cancelled") {
            Some(format!(
                "Run {run} was cancelled by another caller, not by core"
            ))
        } else if is(LlmRunnerLineageRunState::Unknown, "unknown") {
            Some(format!(
                "Run {run} ended in a state the runner could not name, so its outcome is unknown"
            ))
        } else {
            None
        };
        let Some(described) = described else {
            return false;
        };
        self.terminalize_session(
            ports,
            session_id,
            TaskTransitionEvent::HostInterrupted,
            "host_interrupted",
            Some(described),
        )
        .await;
        true
    }

    /// Whether a streak of transient failures has used up both its quick retries and the time
    /// that a provider's outage may last.
    fn provider_retries_spent(&self, retry: &BrocaProviderRetry, now: i64) -> bool {
        retry.attempts >= BROCA_PROVIDER_RETRY_MAX
            && retry.failing_since_ms.is_some_and(|since| {
                self.awake.awake_between(since, now) >= BROCA_PROVIDER_OUTAGE_LIMIT_MS
            })
    }

    pub async fn handle_broca_provider_error(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session: &str,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) else {
            return true;
        };
        let run_state = parse_llm_runner_run_state(&task);
        if task.task_state.as_deref() != Some("running") || run_state.abort_initiated {
            return true;
        }
        let Some(run) = snapshot.run_id.as_deref().or(run_state.status_run_id()) else {
            return true;
        };
        if run_state.status_run_id() != Some(run) {
            return true;
        }
        let run_failure = RunFailure::from_error(&task, snapshot.error.as_ref());
        let error = BrocaProviderError::from_wire(snapshot.error.as_ref().unwrap_or(&Value::Null));
        let root = task_project_root(&self.ctx.project_root, &task);
        let credential_id = BrocaRetryCredentialId::for_run(&task, &root, session, run);
        let safe_error = json!(error);
        let mut detail = error.message(&task, run);
        let mut retry = broca_provider_retry(&task);
        // Repeated polls of one ended run share one wait and one durable send id.
        if retry
            .pending
            .as_ref()
            .is_some_and(|pending| pending.run_id == run)
        {
            heap_future(|| self.drive_broca_provider_retry(ports, &task, now)).await;
            return true;
        }
        let transient = error.class == Some("transient");
        // Terminal usage counts completed model steps, including ones without token totals.
        // Starting a new request is not progress: it may fail on the very first step again.
        let made_progress = transient
            && snapshot.run_id.as_deref() == Some(run)
            && snapshot
                .usage
                .as_ref()
                .and_then(|usage| usage["steps"].as_u64())
                .is_some_and(|steps| steps > 0);
        if made_progress {
            retry.reset_after_progress(run);
        }
        if !transient || self.provider_retries_spent(&retry, now) {
            let runner_reports =
                crate::llm_runner_consumer::run_reports_admissions(&run_state, Some(run));
            let mut evidence = false;
            if let Some(class) = error.class.filter(|_| !runner_reports) {
                let credential = credential_id.as_ref().map(|id| id.as_str().to_owned());
                retry.terminal_provider_outcome = Some(BrocaTerminalProviderOutcome {
                    run_id: run.into(),
                    provider_outcome: crate::routing_wire::ProviderOutcome {
                        account_ref: credential.clone().unwrap_or_default(),
                        credential_id: credential,
                        error_class: Some(class.into()),
                        provider_code: error.provider_code,
                        ..Default::default()
                    },
                });
                evidence = true;
            }
            // An owner's retry of the work item reads this to exclude the refusing route.
            if let (Some(code), Some(route)) = (
                model_side_refusal_code(&safe_error),
                route_identity_for_task(&task),
            ) {
                retry.terminal_model_refusal = Some(BrocaModelRefusal {
                    run_id: run.into(),
                    route_key: route.route_key,
                    provider_code: code.into(),
                });
                if code == MODEL_DEPRECATED {
                    if let Ok(Some(item)) = self
                        .ctx
                        .store
                        .work_item_for_execution(&task.background_task_id)
                    {
                        detail.push_str(&format!(
                            ". The provider withdrew this model. Use work(action=\"run\", id={}) without a model pin to retry on another route.",
                            json!(item)
                        ));
                    }
                }
                evidence = true;
            }
            // Terminal recovery and a later retry must retain the evidence even if
            // they happen after a restart. Do not settle before it is durable.
            if evidence
                && !self.persist_progress_key(
                    &task.background_task_id,
                    BROCA_PROVIDER_RETRY_KEY,
                    Some(json!(retry)),
                    now,
                )
            {
                return true;
            }
            let detail = if transient {
                format!(
                    "{detail}; it failed again after {} retries in a row, so the worker stopped",
                    retry.attempts
                )
            } else {
                detail
            };
            self.terminalize_session_failure(
                ports,
                session,
                TaskTransitionEvent::SessionError,
                "session_error",
                Some(detail),
                run_failure,
            )
            .await;
            return true;
        }
        if run_state.send_for_run(&root, session, run).is_none() {
            self.terminalize_session_failure(
                ports,
                session,
                TaskTransitionEvent::SessionError,
                "session_error",
                Some(format!(
                    "{detail}; cannot retry safely: the admitting turn is not recorded"
                )),
                run_failure,
            )
            .await;
            return true;
        }
        // Repeating input after a tool call can repeat a side effect. If the
        // history or worktree cannot prove the turn did no work, continue the
        // existing session instead of replaying the original instruction.
        let replay_turn = self
            .broca_provider_retry_transcript(&task, session)
            .await
            .is_some_and(|messages| {
                !worker_executed_tool_call(&messages)
                    && !messages
                        .iter()
                        .flat_map(|message| &message.parts)
                        .any(|part| matches!(part, CanonicalPart::ToolCall { .. }))
            });
        let replay_turn = if let Some(worktree) = parse_worktree(&task) {
            replay_turn
                && self.stream_cut_worktree_head(&task).await.as_deref()
                    == Some(worktree.base_sha.as_str())
        } else {
            replay_turn
        };
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let guard = lock.lock().await;
        let Ok(Some(fresh)) = self.ctx.store.get_task(&task.background_task_id) else {
            return true;
        };
        if fresh.task_state.as_deref() != Some("running")
            || parse_llm_runner_run_state(&fresh).status_run_id() != Some(run)
        {
            return true;
        }
        let mut retry = broca_provider_retry(&fresh);
        if retry
            .pending
            .as_ref()
            .is_some_and(|pending| pending.run_id == run)
        {
            return true;
        }
        if made_progress {
            retry.reset_after_progress(run);
        }
        if self.provider_retries_spent(&retry, now) {
            return true;
        }
        let retry_at =
            now.saturating_add(broca_provider_retry_delay_ms(&safe_error, retry.attempts));
        retry.attempts += 1;
        retry.failing_since_ms.get_or_insert(now);
        retry.pending = Some(BrocaProviderRetryTurn {
            routing_probes: 0,
            run_id: run.into(),
            error: error.clone(),
            runner_causes: run_failure.map(|failure| failure.causes.to_value()),
            credential_id: credential_id.clone(),
            retry_at,
            routing_deadline: retry_at.saturating_add(crate::routing_wait::MAX_ROUTING_WAIT_MS),
            replay_turn,
            effect_id: format!("broca-provider-retry-{}-{run}", task.background_task_id),
        });
        let persisted = self.persist_progress_key(
            &task.background_task_id,
            BROCA_PROVIDER_RETRY_KEY,
            Some(json!(retry)),
            now,
        );
        drop(guard);
        if persisted {
            let _ = self
                .record_broca_provider_cooldown(
                    self.ctx.route_cooldown_recorder.clone(),
                    &task,
                    &error,
                    credential_id.as_ref(),
                    now,
                )
                .await;
            self.clear_pending_session_error(session);
        }
        true
    }

    pub async fn broca_provider_retry_transcript(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
    ) -> Option<Vec<CanonicalMessage>> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(messages) = self
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .get(session)
            .cloned()
        {
            return Some(messages);
        }
        // Liveness treats a permanently refused history read as empty evidence.
        // Replay admission needs a successful read: a refusal cannot prove that
        // no tool ran, even when the worktree HEAD has not moved.
        let consumer = Box::pin(self.llm_runner_consumer_for_session(session))
            .await
            .ok()?;
        crate::bus::broca_run_events::read_as(
            "provider_retry",
            consumer.read(&task_project_root(&self.ctx.project_root, task), session),
        )
        .await
        .ok()
    }

    pub async fn drive_broca_provider_retry(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) {
        let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) else {
            return;
        };
        let Some(wait) = broca_provider_retry_wait(&task) else {
            return;
        };
        if now < wait.retry_at || self.worker_is_paused(&task.background_task_id) {
            return;
        }
        let Some(session) = task.session_id.as_deref() else {
            return;
        };
        let Some(provider) = task.owner_provider_id.as_deref() else {
            return;
        };
        let run_failure = || {
            let causes = prefrontal_core::manager::runner_causes::RunnerCauses::from_value(
                wait.runner_causes.as_ref()?,
            )?;
            Some(Box::new(RunFailure::new(&task, causes)))
        };
        // The effect dispatcher freezes the first attempted request and reuses its
        // id after ambiguous transport failures. Only a new admission asks routing;
        // replaying an already frozen send must not change its bytes or account.
        if let Some(intent) = self.ctx.store.get_intent(&wait.effect_id).ok().flatten() {
            if intent.status == EffectStatus::Terminal {
                // A failed account admission can already have a durable continuation.
                // That continuation owns recovery; the older provider retry must not
                // cancel the worker while it waits for an account.
                if intent
                    .error_code
                    .as_deref()
                    .is_some_and(crate::routing_wait::account_refusal_code)
                    && self
                        .ctx
                        .store
                        .mason_account_continuation_effects(&task.background_task_id)
                        .is_ok_and(|effects| !effects.is_empty())
                {
                    return;
                }
                self.terminalize_session_failure(
                    ports,
                    session,
                    TaskTransitionEvent::SessionError,
                    "session_error",
                    Some(format!(
                        "{}; provider retry send refused: {}",
                        wait.error.message(&task, &wait.run_id),
                        terminal_effect_message(intent.error_json.as_deref())
                    )),
                    run_failure(),
                )
                .await;
                return;
            }
            self.eager_dispatch_intent(ports, &wait.effect_id, provider)
                .await;
            return;
        }
        let state = parse_llm_runner_run_state(&task);
        let root = task_project_root(&self.ctx.project_root, &task);
        let Some(recorded) = state.send_for_run(&root, session, &wait.run_id) else {
            return;
        };
        let mut routing = task
            .routing_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or_else(|| json!({}));
        if routing.get("requirements").is_none() {
            routing["requirements"] = json!({});
        }
        let task_ref = match self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
        {
            Ok(task_ref) => task_ref,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] provider retry task identity lookup failed: {error}"
                );
                return;
            }
        };
        let Some(mut input) = routing_select_input(
            &routing,
            Some(task.background_task_id.clone()),
            task_ref,
            task.parent_session_id.clone(),
            task_route_completion(&task),
        ) else {
            return;
        };
        input.project_root = input
            .project_root
            .or_else(|| parse_worktree(&task).map(|worktree| worktree.repo_root))
            .or_else(|| task.parent_directory.clone());
        input.target_agent = "mason".into();
        input.substrate = worker_substrate(&task);
        input.send_id = Some(wait.effect_id.clone());
        if input.available_models.is_empty() {
            if let Some(route) = route_identity_for_task(&task) {
                input.available_models.push(route.route_key);
            }
        }
        let selected = if !wait.replay_turn {
            // An established session retains its account and prompt cache. A
            // continuation revalidates that credential instead of allocating a
            // new one merely because the provider was temporarily overloaded.
            let retained = task
                .model_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
            let credential = wait
                .credential_id
                .clone()
                .or_else(|| BrocaRetryCredentialId::from_request(&recorded.request));
            let Some(model) = retained else {
                return;
            };
            let Some(route) = route_identity_for_task(&task) else {
                return;
            };
            let pin = model["variant"].as_str().map_or_else(
                || route.capacity_key.clone(),
                |variant| format!("{}:{variant}", route.capacity_key),
            );
            let revalidated = if let Some(credential) = credential {
                let recorder = &self.ctx.route_cooldown_recorder;
                let bound = routing["project_id"]
                    .as_str()
                    .and_then(|project| recorder.for_project(project));
                bound
                    .as_ref()
                    .unwrap_or(recorder)
                    .revalidate_worker_account(input, &pin, credential.as_str())
                    .await
                    .map_err(|error| error.to_string())
            } else {
                Ok(None)
            };
            revalidated.map(|selected| {
                selected.unwrap_or_else(|| crate::routing_cooldown::RouteSelectResult {
                    decision_surface: crate::routing_cooldown::DecisionSurface::of_record(&routing),
                    decision_id: routing["decisionID"].as_str().unwrap_or_default().into(),
                    selected: crate::routing_cooldown::SelectedRoute {
                        model: model.clone(),
                        prompt_params: model,
                        route_key: route.route_key,
                        capacity_key: route.capacity_key,
                    },
                })
            })
        } else if let Some(pin) = routing["modelPin"].as_str() {
            input.pin_origin = Some(cortexkit_role_routing::select::PinOrigin::User);
            self.ctx
                .route_cooldown_recorder
                .select_pinned_route(input, pin)
                .await
                .map_err(crate::routing_cooldown::PoolCallError::selection_evidence)
        } else {
            self.ctx.route_cooldown_recorder.select_route(input).await
        };
        let selected = match selected {
            Ok(selected) => selected,
            Err(error) => {
                let deadline =
                    if crate::routing_wait::concurrency_full_error_reset(&error).is_some() {
                        i64::MAX
                    } else {
                        // Routing also refuses the route of a provider that is out, so its
                        // refusals must not end the worker before the outage may.
                        let outage_end =
                            broca_provider_retry(&task)
                                .failing_since_ms
                                .map_or(0, |since| {
                                    now + BROCA_PROVIDER_OUTAGE_LIMIT_MS
                                        - self.awake.awake_between(since, now)
                                });
                        wait.routing_deadline.max(outage_end)
                    };
                if now < deadline {
                    if let Some(routing_wait) = crate::routing_wait::RoutingWait::select_after(
                        &error,
                        now,
                        deadline,
                        wait.routing_probes,
                    ) {
                        self.update_progress_with_retry(&task.background_task_id, now, |fresh| {
                            let mut retry = broca_provider_retry(fresh);
                            let Some(pending) = retry.pending.as_mut().filter(|pending| {
                                pending.effect_id == wait.effect_id
                                    && pending.retry_at == wait.retry_at
                                    && pending.routing_probes == wait.routing_probes
                            }) else {
                                // Routing may return after the wait has been replaced or cleared.
                                return ProgressEdit::Done(());
                            };
                            if fresh.task_state.as_deref() != Some("running")
                                || fresh.session_id != task.session_id
                                || parse_llm_runner_run_state(fresh).status_run_id()
                                    != Some(wait.run_id.as_str())
                            {
                                return ProgressEdit::Done(());
                            }
                            pending.retry_at = routing_wait.retry_at;
                            pending.routing_probes = routing_wait.refused_probes;
                            let progress = write_progress_key(
                                fresh.progress_json.as_deref(),
                                BROCA_PROVIDER_RETRY_KEY,
                                Some(json!(retry)),
                            );
                            ProgressEdit::progress(progress, ())
                        });
                        return;
                    }
                }
                self.terminalize_session_failure(
                    ports,
                    session,
                    TaskTransitionEvent::SessionError,
                    "session_error",
                    Some(format!(
                        "{}; provider retry routing refused: {error}",
                        wait.error.message(&task, &wait.run_id)
                    )),
                    run_failure(),
                )
                .await;
                return;
            }
        };
        let stored_placement = task.worker_placement();
        if let Err(error) = selected.selected.broca_runner().and_then(|runner| {
            (runner.placement() == stored_placement).then_some(()).ok_or_else(|| format!("the worker was placed on runner {} harness {}, but routing now selects runner {} harness {}", stored_placement.module, stored_placement.harness, runner.placement().module, runner.placement().harness))
        }) {
            let _ = self.ctx.route_cooldown_recorder.cancel_route_decision(&selected.decision_id).await;
            self.terminalize_session_failure(ports, session, TaskTransitionEvent::SessionError, "session_error",
                Some(format!("{}; provider retry route is not admitted by the runner: {error}", wait.error.message(&task, &wait.run_id))), run_failure()).await;
            return;
        }
        routing["routeKey"] = json!(selected.selected.route_key);
        routing["capacityKey"] = json!(selected.selected.capacity_key);
        crate::routing_cooldown::persist_selection_project(&mut routing, &selected);
        routing["decisionID"] = json!(selected.decision_id);
        routing["decisionSurface"] = json!(selected.decision_surface);
        routing["selectionDecisionID"] = routing["decisionID"].clone();
        routing["selectionDecisionSurface"] = json!(selected.decision_surface);
        let model = selected_model_json(&selected.selected);
        if !matches!(
            self.ctx.store.set_live_task_model_and_routing(
                &task.background_task_id,
                &model,
                &routing.to_string(),
                task.row_version,
                now
            ),
            Ok(TaskCasOutcome::Applied { .. })
        ) {
            return;
        }
        // Use a continuation after possible side effects, otherwise re-admit the
        // original turn. Both use a new send id: the old id returns the failed run.
        let mut payload = if wait.replay_turn {
            recorded.request.as_ref().clone()
        } else {
            match build_worker_prompt_payload(&task, session, SESSION_ERROR_CONTINUATION_PROMPT) {
                Ok(payload) => payload,
                Err(_) => return,
            }
        };
        if let Some(object) = payload.as_object_mut() {
            for key in ["send_id", "plan", "auth", "auth_selection", "delivery"] {
                object.remove(key);
            }
        }
        payload["target_session_id"] = json!(session);
        payload["broca_provider_retry_run"] = json!(wait.run_id);
        payload["model"] = serde_json::from_str::<Value>(&model).unwrap_or(Value::Null);
        if let Some(tools) = recorded.request.get("tools") {
            payload["substrate_tool_declarations"] = tools.clone();
        }
        let dispatch = EffectDispatchInput {
            effect_id: wait.effect_id.clone(),
            task_id: Some(task.background_task_id.clone()),
            effect_type: "prompt_session".into(),
            target_session: Some(session.into()),
            owner_provider: provider.into(),
            transport: Some("in_process".into()),
            payload,
            reconcile_deadline: None,
        };
        let _ = heap_future(|| ports.dispatch_effect(provider, dispatch)).await;
    }

    pub async fn worker_fleet_interruption_cause(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> Option<BrocaResumeCause> {
        use crate::worker_liveness::host_crash::WINDOW_MS;
        if snapshot
            .reason
            .as_deref()
            .is_some_and(|reason| !reason.eq_ignore_ascii_case("interrupted"))
            || snapshot
                .error
                .as_ref()
                .is_some_and(|error| !error.is_null())
        {
            return None;
        }
        let cause = || BrocaResumeCause {
            kind: BROCA_FLEET_INTERRUPTION_KIND.into(),
            provider: Some("broca".into()),
            evidence: BROCA_FLEET_INTERRUPTION_EVIDENCE.into(),
            interruption_reason: snapshot.reason.clone(),
            provider_health: None,
        };
        let started = task.started_at.unwrap_or(task.time_created);
        let progress: Value = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        let run = parse_llm_runner_run_state(task)
            .status_run_id()
            .map(str::to_string);
        let fleet = &progress[BROCA_FLEET_INTERRUPTION_KEY];
        if fleet["runId"].as_str() == run.as_deref()
            && fleet["runStartedAt"].as_i64() == Some(started)
        {
            return Some(cause());
        }
        // A Broca hang or restart can interrupt the whole fleet without an OS crash.
        // Resume those runs in place rather than requiring every parent to intervene.
        // Status polling is bounded by the in-memory working set, not the durable task table.
        // Read only its current running Broca members to classify a fleet interruption.
        let mut tasks = Vec::new();
        for target in self.working_set.status_targets() {
            if target.owner_provider_id.as_deref()
                != Some(prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER)
            {
                continue;
            }
            if !self.working_set.contains_current(&target) {
                return None;
            }
            let candidate = self.ctx.store.get_task(&target.task_id).ok()??;
            if candidate.task_state.as_deref() != Some("running") || !runs_on_llm_runner(&candidate)
            {
                return None;
            }
            tasks.push(candidate);
        }
        if tasks.len() < 2 {
            return None;
        }
        for candidate in &tasks {
            let active = self
                .ctx
                .store
                .task_run_heartbeat(&candidate.background_task_id)
                .ok()??;
            let current = parse_llm_runner_run_state(candidate);
            if active.active_run_id.as_deref() != current.status_run_id() {
                return None;
            }
            let at = active.active_at?;
            if at > now || now - at > WINDOW_MS {
                return None;
            }
            if candidate.background_task_id == task.background_task_id {
                continue;
            }
            let session = candidate.session_id.as_deref()?;
            let (_, status) = tokio::time::timeout(
                Duration::from_secs(2),
                Box::pin(self.llm_runner_status_snapshot_for_task_as(
                    ports,
                    candidate,
                    session,
                    "fleet_interruption",
                )),
            )
            .await
            .ok()?
            .ok()??;
            if status.state != Some(LlmRunnerLineageRunState::Interrupted)
                || status
                    .reason
                    .as_deref()
                    .is_some_and(|reason| reason != "interrupted")
                || status.error.as_ref().is_some_and(|error| !error.is_null())
            {
                return None;
            }
        }
        // Save the fleet classification for every run before resuming the first one.
        // Otherwise the last interrupted worker would appear alone and spend its failure budget.
        for candidate in tasks {
            let current = parse_llm_runner_run_state(&candidate);
            if !self.persist_progress_key(&candidate.background_task_id, BROCA_FLEET_INTERRUPTION_KEY, Some(json!({
                "at": now,
                "runId": current.status_run_id(), "runStartedAt": candidate.started_at.unwrap_or(candidate.time_created),
            })), now) { return None; }
        }
        Some(cause())
    }

    pub async fn park_host_crash_worker(
        &self,
        task: &ManagerTaskRecord,
        run: &str,
        at: i64,
        evidence: &str,
        now: i64,
    ) {
        self.park_interrupted_worker(
            task,
            run,
            at,
            evidence,
            &crate::worker_liveness::host_crash::notice(at),
            "host_crash",
            now,
        )
        .await;
    }

    pub async fn park_interrupted_worker(
        &self,
        task: &ManagerTaskRecord,
        run: &str,
        at: i64,
        evidence: &str,
        message: &str,
        notice_kind: &str,
        now: i64,
    ) {
        use crate::worker_liveness::host_crash::HOLD_KEY;
        let task_id = &task.background_task_id;
        let Ok(Some(current)) = self.ctx.store.get_task(task_id) else {
            return;
        };
        if current.task_state.as_deref() != Some("running")
            || current.started_at != task.started_at
            || parse_llm_runner_run_state(&current).status_run_id()
                != parse_llm_runner_run_state(task).status_run_id()
        {
            return;
        }
        let notice_id = format!("{}-{task_id}-{run}", notice_kind.replace('_', "-"));
        let progress = write_progress_key(
            current.progress_json.as_deref(),
            HOLD_KEY,
            Some(json!({
                "at": at, "evidence": evidence, "runId": run, "runStartedAt": task.started_at.unwrap_or(task.time_created),
                "message": message, "noticeKind": notice_kind, "noticeId": notice_id,
            })),
        );
        let work_item_id = self
            .ctx
            .store
            .work_item_for_execution(task_id)
            .ok()
            .flatten();
        let title = work_item_id
            .as_deref()
            .and_then(|id| self.ctx.store.get_item(id).ok().flatten())
            .map(|item| item.title);
        let identity = crate::delivery::work_execution_identity_line(
            task_id,
            work_item_id.as_deref(),
            title.as_deref(),
        );
        let payload = json!({"broca_notice":notice_kind,"parts":[{"type":"text","text":format!("{identity}\n{message} Evidence: {evidence}.")}]});
        if self
            .ctx
            .store
            .inbox_park_interrupted_worker(
                task_id,
                current.row_version,
                &progress,
                message,
                &notice_id,
                task.parent_session_id.as_deref().unwrap_or(""),
                &payload,
                now,
            )
            .unwrap_or(false)
        {
            self.working_set
                .update_state(task_id, Some("detached_running"), Some("detached"));
            self.release_slot(task_id);
            if let Some(session) = task.session_id.as_deref() {
                crate::session_lock!(self.candidacy, Candidacy).remove(session);
            }
        }
    }

    pub async fn redrive_host_crash_notices(&self, ports: &dyn WorkPorts) {
        use crate::worker_liveness::host_crash::HOLD_KEY;
        for target in self.working_set.detached_targets() {
            if !self.working_set.contains_current(&target) {
                continue;
            }
            let Ok(Some(task)) = self.ctx.store.get_task(&target.task_id) else {
                continue;
            };
            if task.recovery_state != "detached" {
                continue;
            }
            let progress: Value = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_default();
            let hold = &progress[HOLD_KEY];
            if hold["runStartedAt"].as_i64() != Some(task.started_at.unwrap_or(task.time_created)) {
                continue;
            }
            let (Some(at), Some(run)) = (hold["at"].as_i64(), hold["runId"].as_str()) else {
                continue;
            };
            // The detached state is saved before sending the parent notice. Reuse the notice's
            // stable delivery identifier after a core restart so a missing notice is sent
            // but an already-delivered notice is not duplicated.
            let message = hold["message"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| crate::worker_liveness::host_crash::notice(at));
            let evidence = hold["evidence"].as_str().unwrap_or("host crash");
            let notice_kind = hold["noticeKind"].as_str().unwrap_or("host_crash");
            let notice_id = hold["noticeId"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| format!("host-crash-{}-{run}", task.background_task_id));
            self.send_broca_parent_notice(
                ports,
                &task,
                notice_id,
                &format!("{message} Evidence: {evidence}."),
                BrocaNoticeUrgency::Wake,
                notice_kind,
            )
            .await;
        }
    }

    /// An overflowed conversation cannot accept a continuation. Replace its identity
    /// and journal the fresh session's first send together, so a crash never routes a
    /// recovery prompt back to the conversation that exhausted the context window.
    pub async fn handle_broca_context_overflow(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        if !task
            .agent
            .as_deref()
            .is_some_and(crate::worktree::is_mason_worktree_eligible)
        {
            return false;
        }
        let run_state = parse_llm_runner_run_state(task);
        let run = run_state.status_run_id().unwrap_or("(run id not recorded)");
        let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
        let overflow = (snapshot.state == Some(LlmRunnerLineageRunState::Error))
            .then(|| {
                snapshot
                    .error
                    .as_ref()
                    .and_then(broca_context_overflow_cause)
            })
            .flatten();
        let Some(evidence) = overflow else {
            if matches!(
                snapshot.state,
                Some(
                    LlmRunnerLineageRunState::Completed
                        | LlmRunnerLineageRunState::MaxSteps
                        | LlmRunnerLineageRunState::Interrupted
                        | LlmRunnerLineageRunState::Error
                        | LlmRunnerLineageRunState::Cancelled
                        | LlmRunnerLineageRunState::Unknown
                )
            ) && resume
                .last_context_overflow_run_id
                .as_deref()
                .is_some_and(|previous| previous != run)
            {
                resume.last_context_overflow_run_id = None;
                self.persist_progress_key(
                    &task.background_task_id,
                    BROCA_INTERRUPT_RESUME_KEY,
                    Some(resume.to_value()),
                    now,
                );
            }
            return false;
        };
        // Broca reports one overflow twice, through the session error event and through the
        // status poll, often milliseconds apart. The first report owns this run's revival until
        // the fresh session is recorded or the task ends. A second report for the same run
        // returns here as handled: running on, it would find the worktree busy with the first
        // report's preservation and fail the task while that revival was still succeeding.
        // The claim is keyed on the run, so the next run's overflow is handled normally.
        let Some(_revival_claim) = claim_context_overflow_revival(
            &self.context_overflow_revivals_in_flight,
            &task.background_task_id,
            run,
        ) else {
            return true;
        };
        // Read the row only after claiming: a report that arrives after an earlier owner has
        // finished then sees the replaced session or the terminal state and stops below.
        // A concurrent poll may still hold the old task snapshot after the replacement CAS.
        let Ok(Some(current)) = self.ctx.store.get_task(&task.background_task_id) else {
            return true;
        };
        if current.task_state.as_deref() != Some("running")
            || current.session_id.as_deref() != Some(session_id)
            || parse_llm_runner_run_state(&current).status_run_id() != run_state.status_run_id()
        {
            return true;
        }
        if self
            .drive_pending_broca_context_revival(ports, &current, provider_id, now)
            .await
        {
            return true;
        }
        if resume.resumed_run_ids.iter().any(|id| id == run) {
            return true;
        }
        let mut handoff = self.broca_context_overflow_handoff(&current).await;
        let unreadable_ignored_skipped;
        // Freeze the old worker's edits before planning or delivering its replacement can
        // fail. A retained Git ref keeps those edits available after worktree reclamation.
        match self
            .preserve_broca_context_overflow_work(ports, &current)
            .await
        {
            Ok((preservation, unreadable)) => {
                handoff.push_str(&preservation);
                unreadable_ignored_skipped = unreadable;
            }
            Err(error) => {
                let path = parse_worktree(&current)
                    .map(|worktree| worktree.path)
                    .unwrap_or_else(|| {
                        "(recorded worktree path unavailable; inspect the task's worktree metadata)"
                            .into()
                    });
                // End the session visibly, but pin its checkout independently of the terminal
                // state: neither inactivity nor explicit cleanup may discard unpreserved files.
                self.persist_progress_key(&task.background_task_id, BROCA_CONTEXT_REVIVAL_KEY,
                    Some(json!({"handoff": handoff, "runId": run, "failure": format!("context_overflow_preservation_failed: {error}"),
                        "retainWorktreeForRecovery": true, "worktreePath": path, "overflowedSession": session_id})), now);
                self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::SessionError, "context_overflow_preservation_failed",
                    Some(format!("context_overflow_preservation_failed: {error}. The checkout is kept at {path}: recover the earlier session's files by hand. Once it is clean and at least seven days old, prefrontal removes the checkout but keeps the task branch. No fresh session was sent.\n\n{handoff}")), RunFailure::from_error(task, snapshot.error.as_ref())).await;
                return true;
            }
        }
        if let Some(previous) = resume.last_context_overflow_run_id.as_deref() {
            self.persist_progress_key(&task.background_task_id, BROCA_CONTEXT_REVIVAL_KEY,
                Some(json!({"handoff": handoff, "runId": run, "previousRunId": previous, "failure": "context overflow twice",
                    "overflowedSession": session_id})), now);
            self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::SessionError, "context_overflow",
                Some(format!("The runner hit context overflow twice in a row (runs {previous} and {run}); core stopped the mason instead of opening a third session. The complete handoff is retained in work show history.\n\n{handoff}")), RunFailure::from_error(task, snapshot.error.as_ref())).await;
            return true;
        }
        resume.prune_outages(now);
        if resume.outage_resume_at.len() >= BROCA_OUTAGE_RESUME_MAX {
            self.persist_progress_key(
                &task.background_task_id,
                BROCA_CONTEXT_REVIVAL_KEY,
                Some(json!({"handoff": handoff, "runId": run, "overflowedSession": session_id})),
                now,
            );
            self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::SessionError, "context_overflow",
                Some(format!("Context overflow in run {run}; core already delivered {BROCA_OUTAGE_RESUME_MAX} not-counted resumes in the last hour, so it stopped retrying.\n\n{handoff}")), RunFailure::from_error(task, snapshot.error.as_ref())).await;
            return true;
        }
        let current = match self
            .refresh_mason_service_tier(
                ports,
                &current,
                super::work_service_launch::TierRefresh::Revival(now),
            )
            .await
        {
            Ok(Some(task)) => task,
            Ok(None) => return true,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] task {}: service tier revival selection unavailable: {}", task.background_task_id, error.message);
                return true;
            }
        };
        let new_session = format!("{}-context-revival-{run}", task.background_task_id);
        let Some(mut payload) = current
            .initial_prompt_json
            .as_deref()
            .and_then(|body| initial_prompt_payload(body, &new_session))
        else {
            self.persist_progress_key(
                &task.background_task_id,
                BROCA_CONTEXT_REVIVAL_KEY,
                Some(json!({"handoff": handoff, "runId": run, "overflowedSession": session_id})),
                now,
            );
            self.terminalize_session(ports, session_id, TaskTransitionEvent::SessionError, "plan_unavailable",
                Some(format!("plan_unavailable: Context overflow revival has no usable initial prompt for plan composition; no fresh session was sent.\n\n{handoff}"))).await;
            return true;
        };
        // A fresh conversation gets the launch composition and provider preflight path,
        // not the old session's frozen plan or a planless fallback.
        payload[crate::llm_runner_consumer::SEND_SCOPED_KEY] = json!(true);
        if let Err(outcome) =
            Box::pin(self.prepare_broca_mason_plan(&current, &mut payload, false)).await
        {
            self.persist_progress_key(
                &task.background_task_id,
                BROCA_CONTEXT_REVIVAL_KEY,
                Some(json!({"handoff": handoff, "runId": run, "overflowedSession": session_id})),
                now,
            );
            if let InitialPromptOutcome::PlanFailure(reason) = outcome {
                self.terminalize_session(ports, session_id, TaskTransitionEvent::SessionError, "plan_unavailable",
                    Some(format!("{reason}; context overflow revival sent no fresh session. Work is preserved under {}.\n\n{handoff}",
                        parse_worktree(&current).and_then(|worktree| crate::worktree::confirmed_reclaimed_delivery_ref(&worktree, &task.background_task_id))
                            .unwrap_or_else(|| "none".into())))).await;
            }
            return true;
        }
        // A transient planning attempt can update progress. Re-read for the replacement
        // CAS, and leave a concurrent cancellation or replacement alone.
        let Ok(Some(current)) = self.ctx.store.get_task(&task.background_task_id) else {
            return true;
        };
        if current.task_state.as_deref() != Some("running")
            || current.session_id.as_deref() != Some(session_id)
            || parse_llm_runner_run_state(&current).status_run_id() != run_state.status_run_id()
        {
            return true;
        }
        let handoff = system_reminder(&handoff);
        let effect_id = format!(
            "broca-context-overflow-revive-{}-{run}",
            task.background_task_id
        );
        if let Err(error) =
            finish_broca_fresh_session_first_send(&mut payload, &current, &run_state, &new_session)
        {
            self.terminalize_session(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                "stored_worker_model_invalid",
                Some(format!("{error}. No fresh session was sent.\n\n{handoff}")),
            )
            .await;
            return true;
        }
        payload["parts"] = json!([{ "type": "text", "text": handoff }]);
        let revival = BrocaContextRevival {
            run_id: run.into(),
            old_session: session_id.into(),
            new_session: new_session.clone(),
            effect_id: effect_id.clone(),
            handoff,
            cause: BrocaResumeCause {
                kind: "context_overflow".into(),
                provider: Some("broca".into()),
                evidence: format!("{evidence}; fresh session {session_id} -> {new_session}"),
                interruption_reason: Some("context_overflow".into()),
                provider_health: None,
            },
            delivery_pending: true,
            unreadable_ignored_skipped,
        };
        let progress = write_progress_key(
            current.progress_json.as_deref(),
            BROCA_CONTEXT_REVIVAL_KEY,
            Some(serde_json::to_value(&revival).expect("revival serializes")),
        );
        let fresh_state = crate::llm_runner_consumer::LlmRunnerRunState {
            scoped_sends: true,
            session_send_scope: run_state.session_send_scope.clone(),
            ..Default::default()
        };
        let spec = FinalizationIntentSpec {
            effect_id,
            effect_type: "prompt_session".into(),
            target_session: Some(new_session.clone()),
            owner_provider: provider_id.into(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: payload.to_string(),
            next_reconcile_at: now,
            reconcile_deadline: Some(now + INITIAL_PROMPT_RECONCILE_DEADLINE_MS),
        };
        if matches!(
            self.ctx.store.replace_running_task_session(
                &task.background_task_id,
                current.row_version,
                session_id,
                &serde_json::to_string(&fresh_state).unwrap(),
                &progress,
                &spec,
                now
            ),
            Ok(TaskCasOutcome::Applied { .. })
        ) {
            ports.drop_candidacy(session_id);
            self.insert_candidacy(
                ports,
                new_session,
                SessionCandidacy::new(now, provider_id.into(), task_session_directory(&current)),
            );
            if let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) {
                self.drive_pending_broca_context_revival(ports, &task, provider_id, now)
                    .await;
            }
        }
        true
    }

    /// Preserve eligible edits on the task branch and retention ref without resetting files.
    /// The matching index is installed, so committed edits remain in the same checkout for
    /// the takeover. Skipped or conflicting files stay on disk and are named in the handoff.
    /// Returns the handoff text and, separately, the unreadable gitignored paths preservation
    /// skipped, which the revival record keeps so work show can list them.
    pub async fn preserve_broca_context_overflow_work(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> Result<(String, Vec<String>), String> {
        let Some(worktree) = parse_worktree(task) else {
            return if task.worktree_json.is_some() {
                Err("recorded worktree metadata is unreadable".into())
            } else {
                Ok((String::new(), Vec::new()))
            };
        };
        let task_id = task.background_task_id.clone();
        let guard = ports
            .claim_named_worktree_op_slot(&task_id, "preserve context overflow revival")
            .ok_or_else(|| ports.worktree_op_busy_reason(&task_id))?;
        let control = crate::worktree::RetryPreservationControl::new();
        #[cfg(any(test, feature = "test-support"))]
        let control = self
            .retry_preservation_control
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(control);
        guard.set_retry_preservation(Arc::clone(&control));
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            WorkService::retry_broca_context_overflow_preservation(&control, ||
                crate::worktree::preserve_retry_tip(&worktree, &task_id, &worktree.repo_root, &control))
                .map(|preserved| {
                    let placement = match &preserved.carried {
                        crate::worktree::Carried::All => "eligible edits are committed on the task branch",
                        crate::worktree::Carried::HeldBack { .. } => "edits that could not be carried onto the task branch are retained in the recovery ref",
                    };
                    (format!("\n\nWork preserved under {} at {}. Preservation did not reset working files; {placement}. Skipped or conflicting edits remain on disk.\n<carried-git-data>\n{}\n</carried-git-data>",
                        crate::worktree::reclaimed_delivery_ref(&task_id), preserved.tip,
                        quote_fresh_session_data(&preserved.skipped_report)),
                        preserved.unreadable_ignored_skips())
                })
        }).await.map_err(|error| error.to_string())?
    }

    /// Resume a durably claimed replacement even when its first send never reached
    /// Broca. It has no run to poll yet; retries must use the saved new-session intent.
    pub async fn drive_pending_broca_context_revival(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        provider_id: &str,
        now: i64,
    ) -> bool {
        if self.worker_is_paused(&task.background_task_id) || self.runner_outage_for_task(task) {
            return false;
        }
        let Some(mut revival) =
            broca_context_revival(task.progress_json.as_deref()).filter(|revival| {
                revival.delivery_pending
                    && task.session_id.as_deref() == Some(&revival.new_session)
                    && task.task_state.as_deref() == Some("running")
            })
        else {
            return false;
        };
        // The replacement transaction already journaled this prompt. Dispatch the
        // recorded intent, then charge the recovery only after durable delivery.
        self.eager_dispatch_intent(ports, &revival.effect_id, provider_id)
            .await;
        match self.prompt_delivery_disposition(&revival.effect_id) {
            PromptDeliveryDisposition::Delivered => {
                let Ok(Some(current)) = self.ctx.store.get_task(&task.background_task_id) else {
                    return true;
                };
                let mut resume = broca_interrupt_resume_state(current.progress_json.as_deref());
                if revival.cause.kind == BROCA_OWNER_FRESH_SESSION_KIND {
                    // The owner chose to continue after core stopped the worker; this is not an
                    // automatic recovery. It spends none of the hourly recovery allowance, and the
                    // fresh session starts with no overflow on record, so its first overflow gets
                    // the usual automatic revival.
                    resume.last_context_overflow_run_id = None;
                } else if !resume.resumed_run_ids.contains(&revival.run_id) {
                    resume.prune_outages(now);
                    resume.record_resume(revival.run_id.clone(), revival.cause.clone(), now);
                }
                revival.delivery_pending = false;
                let progress = write_progress_key(
                    current.progress_json.as_deref(),
                    BROCA_INTERRUPT_RESUME_KEY,
                    Some(resume.to_value()),
                );
                let progress = write_progress_key(
                    Some(&progress),
                    BROCA_CONTEXT_REVIVAL_KEY,
                    Some(serde_json::to_value(revival).unwrap()),
                );
                let _ = self.ctx.store.update_task_state(
                    &task.background_task_id,
                    &TaskStateUpdate {
                        progress_json: Some(progress),
                        ..Default::default()
                    },
                    current.row_version,
                    now,
                );
            }
            PromptDeliveryDisposition::Terminal { code, detail } => {
                // The fresh session's own first send was refused: the task ends under the
                // reason that opened the fresh session, with the handoff for the head.
                let (reason, what) = if revival.cause.kind == BROCA_SCOPE_EPOCH_REVIVAL_KIND {
                    (
                        "scope_owner_mismatch",
                        "the fresh session opened after the worker's scope identity changed",
                    )
                } else if revival.cause.kind == BROCA_OWNER_FRESH_SESSION_KIND {
                    (
                        "context_overflow",
                        "the fresh session opened for the owner's prompt after a context overflow",
                    )
                } else {
                    ("context_overflow", "the fresh context overflow session")
                };
                self.terminalize_session(
                    ports,
                    &revival.new_session,
                    TaskTransitionEvent::SessionError,
                    reason,
                    Some(format!(
                        "The runner refused {what}: {code}: {}\n\n{}",
                        detail.as_deref().unwrap_or("send refused"),
                        revival.handoff
                    )),
                )
                .await;
            }
            _ => {}
        }
        true
    }

    /// Continue a Broca mason in a fresh session only when an older Broca refuses a send to its
    /// session with a typed `scope_owner_mismatch` proving the same worker scope was reopened at
    /// a later epoch (see [`crate::llm_runner_consumer::scope_refusal_earlier_epoch`]). Current
    /// Broca admits that send in the existing session instead.
    /// The fresh session is bound to the same task row, worktree, branch and model; its first
    /// send carries a handoff (brief, commits, diff, last report) and the message that could
    /// not be delivered. The replacement and its first send are journaled together, exactly
    /// as the context-overflow revival does, so the status poll finishes a delivery a crash
    /// interrupted.
    ///
    /// `refused_send` names the refused prompt intent; without it the run state's last refused
    /// send is used. Returns the fresh session id when the task now runs (or already ran) in
    /// one, and None when the refusal is not an epoch change or no fresh session could be
    /// prepared; the caller then keeps its ordinary refusal handling.
    pub async fn revive_broca_session_after_scope_epoch_change(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        old_session: &str,
        provider_id: &str,
        refused_send: Option<&str>,
        now: i64,
    ) -> Result<Option<String>, crate::worker_prompt::WorkerPromptError> {
        let Some(current) = self.ctx.store.get_task(task_id).ok().flatten() else {
            return Ok(None);
        };
        if let Some(revival) =
            broca_context_revival(current.progress_json.as_deref()).filter(|revival| {
                revival.cause.kind == BROCA_SCOPE_EPOCH_REVIVAL_KIND
                    && revival.old_session == old_session
                    && current.session_id.as_deref() == Some(revival.new_session.as_str())
            })
        {
            // A concurrent caller (the status poll or the prompt reply) already moved the task
            // to the fresh session opened for this old session.
            return Ok(Some(revival.new_session));
        }
        if current.task_state.as_deref() != Some("running")
            || current.session_id.as_deref() != Some(old_session)
            || !current
                .agent
                .as_deref()
                .is_some_and(crate::worktree::is_mason_worktree_eligible)
        {
            return Ok(None);
        }
        let run_state = parse_llm_runner_run_state(&current);
        let Some((frozen, presented)) = run_state
            .scope_send_refusal
            .as_ref()
            .and_then(crate::llm_runner_consumer::scope_refusal_earlier_epoch)
        else {
            return Ok(None);
        };
        let refused_send = refused_send.map(str::to_owned).or_else(|| {
            run_state
                .last_send_refusal
                .as_ref()
                .map(|refusal| refusal.send_id.clone())
        });
        let undelivered = refused_send
            .as_deref()
            .and_then(|id| self.ctx.store.get_intent(id).ok().flatten())
            .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok())
            .map(|payload| {
                payload["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|part| part["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .filter(|text| !text.trim().is_empty());
        let opening = format!(
            "Core could not deliver to your previous session: that session was opened under an earlier identity of this worker (scope epoch {frozen}; the worker now runs under epoch {presented}, after a restart or an idle period), and the runner accepts sends only under the identity a session was opened with. This is a fresh session for the same task, worktree, branch and model. Your earlier conversation is not in this session: rely on the handoff below and on the worktree itself. Inspect any uncommitted changes before editing; do not discard the previous worker's work."
        );
        let mut handoff = self.broca_fresh_session_handoff(&current, &opening).await;
        if let Some(text) = undelivered.as_deref() {
            handoff.push_str(&format!(
                "\n\n<undelivered-message>\nThe message that could not be delivered to the previous session (act on it now):\n{}\n</undelivered-message>",
                quote_fresh_session_owner_text(text)
            ));
        }
        let handoff = system_reminder(&handoff);
        let new_session = format!("{task_id}-rescoped-e{presented}");
        let effect_id = format!("broca-scope-epoch-revive-{task_id}-e{presented}");
        let current = match self
            .refresh_mason_service_tier(
                ports,
                &current,
                super::work_service_launch::TierRefresh::Revival(now),
            )
            .await
        {
            Ok(Some(task)) => task,
            Ok(None) => return Ok(None),
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task {task_id}: refreshing its speed tier before reviving it under a new scope failed; it stays as it is and the next pass retries: {error:?}");
                return Ok(None);
            }
        };
        let Some(mut payload) = self
            .broca_fresh_session_first_send(&current, &run_state, &new_session)
            .await?
        else {
            return Ok(None);
        };
        payload["parts"] = json!([{ "type": "text", "text": handoff }]);
        let run = run_state
            .status_run_id()
            .unwrap_or("(run id not recorded)")
            .to_string();
        let revival = BrocaContextRevival {
            run_id: run, old_session: old_session.into(), new_session: new_session.clone(),
            effect_id: effect_id.clone(), handoff,
            cause: BrocaResumeCause { kind: BROCA_SCOPE_EPOCH_REVIVAL_KIND.into(), provider: Some("broca".into()),
                evidence: format!("scope_owner_mismatch: session {old_session} was opened under scope epoch {frozen}, core now sends under epoch {presented}; fresh session {new_session}"),
                interruption_reason: Some("scope_owner_mismatch".into()), provider_health: None },
            delivery_pending: true,
            unreadable_ignored_skipped: Vec::new(),
        };
        // The task's run state may have moved while the handoff was built; replace against the
        // row as it is now.
        let Some(current) = self.ctx.store.get_task(task_id).ok().flatten() else {
            return Ok(None);
        };
        let progress = write_progress_key(
            current.progress_json.as_deref(),
            BROCA_CONTEXT_REVIVAL_KEY,
            Some(serde_json::to_value(&revival).expect("revival serializes")),
        );
        // The new run state carries no recorded session scope from the old session: the fresh
        // session's first send goes under the worker's live scope and epoch, and Broca freezes
        // that one for the fresh session.
        let fresh_state = crate::llm_runner_consumer::LlmRunnerRunState {
            scoped_sends: true,
            ..Default::default()
        };
        let spec = FinalizationIntentSpec {
            effect_id,
            effect_type: "prompt_session".into(),
            target_session: Some(new_session.clone()),
            owner_provider: provider_id.into(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: payload.to_string(),
            next_reconcile_at: now,
            reconcile_deadline: Some(now + INITIAL_PROMPT_RECONCILE_DEADLINE_MS),
        };
        if !matches!(
            self.ctx.store.replace_running_task_session(
                task_id,
                current.row_version,
                old_session,
                &serde_json::to_string(&fresh_state).unwrap(),
                &progress,
                &spec,
                now
            ),
            Ok(TaskCasOutcome::Applied { .. })
        ) {
            return Ok(None);
        }
        eprintln!("[{PREFRONTAL_MODULE_ID}] Runner session {old_session} of task {task_id} was opened under scope epoch {frozen}; continuing in fresh session {new_session} under epoch {presented} or later");
        ports.drop_candidacy(old_session);
        self.insert_candidacy(
            ports,
            new_session.clone(),
            SessionCandidacy::new(now, provider_id.into(), task_session_directory(&current)),
        );
        if let Ok(Some(task)) = self.ctx.store.get_task(task_id) {
            self.working_set.remember(&task);
            self.drive_pending_broca_context_revival(ports, &task, provider_id, now)
                .await;
        }
        Ok(Some(new_session))
    }

    /// The first send of a fresh session for a Broca mason, before its text is set: the
    /// launch's stored prompt with a freshly composed fetch plan, as the launch itself builds
    /// it. A restart or a long idle period can leave the launch's plan stale, so a recorded
    /// plan is only the fallback, used when no plan can be composed now.
    pub async fn broca_fresh_session_first_send(
        &self,
        task: &ManagerTaskRecord,
        run_state: &crate::llm_runner_consumer::LlmRunnerRunState,
        new_session: &str,
    ) -> Result<Option<Value>, crate::worker_prompt::WorkerPromptError> {
        let composed = match task
            .initial_prompt_json
            .as_deref()
            .and_then(|body| initial_prompt_payload(body, new_session))
        {
            Some(mut payload) => {
                payload[crate::llm_runner_consumer::SEND_SCOPED_KEY] = json!(true);
                match Box::pin(self.prepare_broca_mason_plan(task, &mut payload, false)).await {
                    Ok(()) => Some(payload),
                    Err(_) => None,
                }
            }
            None => None,
        };
        let mut payload = match composed {
            Some(payload) => payload,
            None => {
                let planned_send = run_state
                    .plan
                    .as_ref()
                    .map(|plan| plan.send_id.clone())
                    .unwrap_or_else(|| format!("initial-prompt-{}", task.background_task_id));
                let Some(payload) = self
                    .ctx
                    .store
                    .get_intent(&planned_send)
                    .ok()
                    .flatten()
                    .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok())
                    .filter(|payload| {
                        payload
                            .get(crate::llm_runner_consumer::SEND_PLAN_KEY)
                            .is_some_and(|plan| !plan.is_null())
                    })
                else {
                    return Ok(None);
                };
                payload
            }
        };
        finish_broca_fresh_session_first_send(&mut payload, task, run_state, new_session)?;
        Ok(Some(payload))
    }

    pub async fn broca_context_overflow_handoff(&self, task: &ManagerTaskRecord) -> String {
        self.broca_fresh_session_handoff(task, "The previous session overflowed its model context. This is a fresh session for the same task, worktree, branch, model and fetch plan. Work in smaller steps, read files in ranges, and avoid re-reading large outputs. Inspect any uncommitted changes before editing; do not discard the previous worker's work.").await
    }

    /// What a fresh Broca session for the same task needs to carry on: `opening` (why the
    /// session is new), the original brief and later messages from the task owner, the worktree's commits
    /// and diff, and the worker's last report.
    pub async fn broca_fresh_session_handoff(
        &self,
        task: &ManagerTaskRecord,
        opening: &str,
    ) -> String {
        let messages = tokio::time::timeout(
            Duration::from_secs(2),
            Box::pin(self.liveness_transcript_as(task, "fresh_session_handoff")),
        )
        .await
        .ok()
        .flatten();
        let report = messages
            .as_deref()
            .and_then(|messages| {
                TranscriptOrder::oldest_first(messages)
                    .into_iter()
                    .rev()
                    .filter(|message| message.role == "assistant" && !message.is_compaction)
                    .find_map(|message| {
                        let text = message
                            .parts
                            .iter()
                            .filter_map(|part| match part {
                                prefrontal_core::manager::canonical::CanonicalPart::Text {
                                    text,
                                } => Some(text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                        (!text.trim().is_empty()).then_some(text)
                    })
            })
            .or_else(|| {
                self.ctx
                    .store
                    .get_result(&task.background_task_id)
                    .ok()
                    .flatten()
                    .and_then(|result| result.result_text)
            });
        let worktree = task
            .worktree_json
            .as_deref()
            .and_then(|body| serde_json::from_str::<crate::worktree::TaskWorktree>(body).ok());
        let git =
            tokio::task::spawn_blocking(move || context_overflow_git_handoff(worktree.as_ref()))
                .await
                .unwrap_or_else(|_| {
                    "Git handoff unavailable; inspect the task worktree before editing.".into()
                });
        let head_messages = self.ctx.store.fresh_session_head_messages(&task.background_task_id)
            .unwrap_or_else(|error| {
                eprintln!("[{PREFRONTAL_MODULE_ID}] could not read head messages for fresh session of {}: {error}", task.background_task_id);
                Vec::new()
            });
        let brief = quote_fresh_session_owner_text(&context_overflow_original_brief(task));
        let head_messages = fresh_session_head_messages_section(&head_messages);
        let git = quote_fresh_session_data(&git);
        let report = quote_fresh_session_report(report.as_deref().unwrap_or("(none available)"));
        format!("{opening}\n\n<original-owner-brief>\nOriginal brief:\n{brief}\n</original-owner-brief>\n\n\
            <owner-messages>\n{head_messages}\n</owner-messages>\n\n\
            <carried-git-data>\n{git}\n</carried-git-data>\n\n\
            <prior-worker-data>\nLast worker report or final assistant text (bounded to 4 KiB):\n{report}\n</prior-worker-data>")
    }

    /// A mason can recover from an oversized output by splitting its next edits. Keep
    /// the consecutive-ending fence durable; activity in the new run is not a reset.
    pub async fn handle_broca_output_ceiling(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        if !task
            .agent
            .as_deref()
            .is_some_and(crate::worktree::is_mason_worktree_eligible)
        {
            return false;
        }
        let run_state = parse_llm_runner_run_state(task);
        let run = run_state.status_run_id().unwrap_or("(run id not recorded)");
        let task_id = &task.background_task_id;
        let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
        let ceiling = snapshot.state == Some(LlmRunnerLineageRunState::Error)
            && snapshot
                .error
                .as_ref()
                .is_some_and(|error| error["provider_code"] == "output_ceiling");
        if !ceiling {
            // A different terminal ending breaks the streak, not an active/paused poll
            // or a re-read of the original run after its continuation was delivered.
            if matches!(
                snapshot.state,
                Some(
                    LlmRunnerLineageRunState::Completed
                        | LlmRunnerLineageRunState::MaxSteps
                        | LlmRunnerLineageRunState::Interrupted
                        | LlmRunnerLineageRunState::Error
                        | LlmRunnerLineageRunState::Cancelled
                        | LlmRunnerLineageRunState::Unknown
                )
            ) && resume
                .last_output_ceiling_run_id
                .as_deref()
                .is_some_and(|previous| previous != run)
            {
                resume.last_output_ceiling_run_id = None;
                self.persist_progress_key(
                    task_id,
                    BROCA_INTERRUPT_RESUME_KEY,
                    Some(resume.to_value()),
                    now,
                );
            }
            return false;
        }
        if resume.resumed_run_ids.iter().any(|id| id == run) {
            return true;
        }
        if let Some(previous) = resume.last_output_ceiling_run_id.as_deref() {
            self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::SessionError, "output_ceiling",
                Some(format!("The runner hit the output ceiling twice in a row (runs {previous} and {run}); core stopped the mason instead of attempting a third run.")), RunFailure::from_error(task, snapshot.error.as_ref())).await;
            return true;
        }
        resume.prune_outages(now);
        if resume.outage_resume_at.len() >= BROCA_OUTAGE_RESUME_MAX {
            self.terminalize_session_failure(ports, session_id, TaskTransitionEvent::SessionError, "output_ceiling",
                Some(format!("Output ceiling in run {run}; core already delivered {BROCA_OUTAGE_RESUME_MAX} not-counted resumes in the last hour, so it stopped retrying.")), RunFailure::from_error(task, snapshot.error.as_ref())).await;
            return true;
        }
        let prompt = "The runner stopped your previous run at the output ceiling. Continue on this session: change files with small edits; write a large new file in several parts instead of one call.";
        if Box::pin(self.send_worker_prompt_with_effect_id(
            ports,
            session_id,
            provider_id,
            prompt,
            format!("broca-output-ceiling-resume-{task_id}-{run}"),
        ))
        .await
        {
            resume.record_resume(
                run.to_string(),
                BrocaResumeCause {
                    kind: "output_ceiling".into(),
                    provider: Some("broca".into()),
                    evidence: "Broca run error.provider_code == output_ceiling".into(),
                    interruption_reason: Some("output_ceiling".into()),
                    provider_health: None,
                },
                now,
            );
            self.persist_progress_key(
                task_id,
                BROCA_INTERRUPT_RESUME_KEY,
                Some(resume.to_value()),
                now,
            );
            self.observe_broca_episode(ports, task, None, now).await;
        } else {
            // Only delivered continuations consume the shared cap or arm the fence.
            self.observe_broca_episode(
                ports,
                task,
                Some(BrocaStallObservation::run_error(task, snapshot)),
                now,
            )
            .await;
        }
        true
    }
}
