use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::llm_runner_consumer::service_items::structured_rate_limit_signal;
use crate::routing_cooldown::RouteCooldownRecorder;
use crate::routing_cooldown::RouteCooldownUpdate;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_service_prompt_recovery::waits_at_spend_limit;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use prefrontal_core::failure_detail::render_failure_detail;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::rate_limit::capture_rate_limit_signal;
use prefrontal_core::manager::rate_limit::ProviderWallClass;
use prefrontal_core::manager::rate_limit::RateLimitKind;
use prefrontal_core::manager::rate_limit::RateLimitSignalInput;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::CoreStoreError;
use serde_json::Value;
use std::sync::Arc;

#[path = "vault_send_recovery.rs"]
mod vault_send_recovery;

impl WorkService {
    pub fn schedule_worker_tool_refetch(
        &self,
        session: &str,
        change: &cortexkit_role_llm_runner::live::ToolChanged,
    ) {
        use crate::llm_runner_consumer::worker_plan_refresh::{
            log_worker_tool_refetch_skip, RefetchTrigger,
        };
        use crate::runner_head_refresh::tool_refetch::{Pass, Skip};
        use crate::runner_head_refresh::RefetchClaim;
        let provider = &change.provider;
        let reading = match self.worker_reads.by_session(&self.ctx.store, session) {
            Ok(Some(reading)) => reading,
            Ok(None) => {
                log_worker_tool_refetch_skip(session, provider, "worker_read_missing");
                return;
            }
            Err(_) => {
                log_worker_tool_refetch_skip(session, provider, "worker_read_failed");
                return;
            }
        };
        let task = &reading.task;
        let placement = task.worker_placement();
        let Some(claim) =
            RefetchClaim::acquire(&placement.module, &placement.harness, session, provider)
        else {
            log_worker_tool_refetch_skip(session, provider, "refetch_in_flight");
            return;
        };
        let (work, task_id, session, change) = (
            self.clone(),
            task.background_task_id.clone(),
            session.to_owned(),
            change.clone(),
        );
        tokio::spawn(async move {
            let result = async {
                let consumer = work
                    .llm_runner_consumer_for_placement(&placement)
                    .await
                    .map_err(|error| subc_protocol::ErrorBody::new(error.code, error.message))?;
                work.llm_runner_effect_executor(consumer)
                    .refetch_worker_tool_provider(
                        &task_id,
                        &session,
                        &change.provider,
                        &placement,
                        claim,
                        RefetchTrigger::Event(&change),
                    )
                    .await
            }
            .await;
            match result {
                Ok(Pass::Skipped(Skip::Unsupported)) => {
                    static LOGGED: std::sync::LazyLock<
                        std::sync::Mutex<
                            std::collections::HashSet<
                                prefrontal_core::manager::substrate::WorkerPlacement,
                            >,
                        >,
                    > = std::sync::LazyLock::new(Default::default);
                    if LOGGED.lock().unwrap().insert(placement) {
                        log_worker_tool_refetch_skip(
                            &session,
                            &change.provider,
                            Skip::Unsupported.code(),
                        );
                    }
                }
                Ok(Pass::Skipped(Skip::AlreadyCurrentPin) | Pass::Refreshed) => {}
                Ok(Pass::Skipped(skip)) => {
                    log_worker_tool_refetch_skip(&session, &change.provider, skip.code())
                }
                Err(error) => log_worker_tool_refetch_skip(&session, &change.provider, &error.code),
            }
        });
    }

    pub async fn refetch_worker_for_fleet(
        &self,
        task_id: &str,
        session: &str,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        provider: &str,
    ) -> Result<crate::runner_head_refresh::tool_refetch::Pass, subc_protocol::ErrorBody> {
        use crate::llm_runner_consumer::worker_plan_refresh::RefetchTrigger;
        use crate::runner_head_refresh::{
            tool_refetch::{Pass, Skip, FLEET_SLOTS},
            RefetchClaim,
        };

        let Some(claim) =
            RefetchClaim::acquire(&placement.module, &placement.harness, session, provider)
        else {
            return Ok(Pass::Skipped(Skip::InFlight));
        };
        let _slot = FLEET_SLOTS
            .acquire()
            .await
            .expect("fleet semaphore is never closed");
        let consumer = self
            .llm_runner_consumer_for_placement(placement)
            .await
            .map_err(|error| subc_protocol::ErrorBody::new(error.code, error.message))?;
        self.llm_runner_effect_executor(consumer)
            .refetch_worker_tool_provider(
                task_id,
                session,
                provider,
                placement,
                claim,
                RefetchTrigger::Fleet {
                    connection_file: &self.ctx.connection_file,
                    catalogs: &self.fleet_refetch_catalogs,
                },
            )
            .await
    }

    pub async fn task_lifecycle_reconcile_broca_run(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        event: &crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> bool {
        // Keep the frame ahead of its usage, end and canonical effects. A retry
        // must reacquire the task lock and read the current owner and replay marks.
        let mut retries = crate::subscription_hub::SubscriptionRetries::default();
        loop {
            match self.try_reconcile_broca_run(ports, session_id, event).await {
                Ok(current) => return current,
                Err(error) => {
                    tracing::warn!(%error, session_id, "retrying worker run reconciliation");
                    tokio::time::sleep(retries.next_frame_retry_delay()).await;
                    if let Ok(task) = self.ctx.store.task_run_state_by_session(session_id) {
                        if task.as_ref().and_then(|task| task.task_state.as_deref())
                            != Some("running")
                        {
                            return false;
                        }
                    }
                }
            }
        }
    }

    async fn try_reconcile_broca_run(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        event: &crate::llm_runner_consumer::LlmRunnerSubscriptionEvent,
    ) -> Result<bool, CoreStoreError> {
        // The session may have changed tasks since the event was decoded. Select
        // the lock key here and recheck ownership under the lock below.
        let (task_id, prepare_report) = if event.run_observation.is_some() {
            let Some(identity) = self
                .ctx
                .store
                .task_identity_by_session(session_id)
                .map_err(|error| CoreStoreError::new(error.0))?
            else {
                return Ok(false);
            };
            let mason = crate::finalization_contract::contract_agent(identity.agent.as_deref())
                == Some(crate::finalization_contract::ContractAgent::Mason);
            (identity.background_task_id, mason)
        } else {
            let Some(id) = self
                .ctx
                .store
                .task_id_by_session(session_id)
                .map_err(|error| CoreStoreError::new(error.0))?
            else {
                return Ok(false);
            };
            (id, false)
        };
        if self.defer_unclassified_send_end(session_id, event).await {
            return Ok(false);
        }
        let task_id = if prepare_report {
            let Some(reading) = self.worker_reads.by_session(&self.ctx.store, session_id)? else {
                return Ok(false);
            };
            Box::pin(self.prepare_mason_report_state(&reading.task))
                .await
                .unwrap_or_else(|| reading.task.clone())
                .background_task_id
        } else {
            task_id
        };
        let lock =
            crate::llm_runner_consumer::task_run_state_lock(&self.llm_runner_task_locks, &task_id)
                .await;
        let _guard = lock.lock().await;
        let Some(reading) = self.worker_reads.by_id(&self.ctx.store, &task_id)? else {
            return Ok(false);
        };
        let task = &reading.task;
        if task.session_id.as_deref() != Some(session_id) {
            return Ok(false);
        }
        let state = &reading.state;
        // Repair a pause left behind if the prior start committed just before
        // a crash. Replayed starts must repair ownership before deduplication.
        self.repair_owner_pause_run_start(&task, &state, event, now_ms());
        if event.run_start
            && event.run_id.as_ref().is_some_and(|run| {
                state.control_started_runs.contains(run)
                    || state.control_terminal_run_id.as_ref() == Some(run)
            })
        {
            return Ok(false);
        }
        if let Some(run) = event.run_id.as_deref() {
            let terminal = event.run_observation.is_some_and(|observation| {
                !matches!(
                    observation,
                    HarnessRunObservation::Active
                        | HarnessRunObservation::Paused
                        | HarnessRunObservation::TransformUnavailable
                )
            });
            let retry_report = event.run_observation == Some(HarnessRunObservation::Completed)
                && state.mason_run_anchors.get(run).is_some_and(|at| {
                    crate::finalization_contract::mason_run_in_task_window(&task, &state, run, *at)
                })
                && !crate::finalization_contract::mason_report_captured(&task, &state, run);
            if (state.active_run_id.is_none()
                && state.control_terminal_run_id.as_deref() == Some(run)
                && !retry_report)
                || (!terminal
                    && state.status_run_id() != Some(run)
                    && state.control_started_runs.iter().any(|known| known == run))
            {
                return Ok(false);
            }
        }
        // A runner may publish a message start after its run has ended. Only a
        // different run's explicit start can reopen that terminal live-stream boundary.
        if task.worker_placement().module == crate::llm_runner_consumer::THALAMUS_MODULE_ID
            && state.active_run_id.is_none()
            && state
                .control_terminal_run_id
                .as_deref()
                .is_some_and(|ended| {
                    state.status_run_id() == Some(ended)
                        && event
                            .run_started
                            .as_ref()
                            .is_none_or(|started| started.run_id == ended)
                })
        {
            return Ok(false);
        }
        let now = now_ms();
        // A live attach replays the step still in flight. Counting that replay as
        // session activity is safe, but tool clocks and run transitions use their
        // own identities below rather than restarting with the receipt time.
        let mut state = state.clone();
        self.fold_pending_runner_control(&reading, &mut state);
        let marks = structural_marks(&state);
        state.last_control_event_at = state.last_control_event_at.max(Some(now));
        let queued_before = state.queued_send_ids.clone();
        if let Some(started) = &event.run_started {
            state.record_run_started(started);
        }
        let current = event
            .run_id
            .as_deref()
            .is_none_or(|run| state.observe_run(run, event.run_observation));
        if current
            && (event.run_start
                || matches!(
                    event.run_observation,
                    Some(
                        HarnessRunObservation::Active
                            | HarnessRunObservation::Paused
                            | HarnessRunObservation::TransformUnavailable
                    )
                ))
        {
            if let Some(run) = event.run_id.as_deref() {
                state.anchor_live_mason_run(task, run);
            }
        }
        if current && event.run_start {
            if let Some(run) = &event.run_id {
                state.control_started_runs.push(run.clone());
                let excess = state.control_started_runs.len().saturating_sub(8);
                state.control_started_runs.drain(..excess);
            }
        }
        let tool_run = event
            .run_id
            .as_deref()
            .or(state.status_run_id())
            .map(str::to_owned);
        let different_tool_run = state.control_tool_run_id != tool_run;
        let replayed_step = !different_tool_run
            && event.step_started
            && event.cursor.is_some()
            && event.cursor == state.control_step_cursor;
        if current
            && (different_tool_run
                || (event.step_started
                    && event.cursor.is_some()
                    && event.cursor != state.control_step_cursor))
        {
            state.control_tool_calls.clear();
            state.control_tool_results.clear();
            state.control_step_cursor = event.cursor.clone().filter(|_| event.step_started);
            state.control_tool_run_id = tool_run;
        }
        let replayed_tool = current
            && event.events.iter().any(|event| match event {
                CanonicalEvent::ToolCall {
                    part_id: Some(id), ..
                } => !state.control_tool_calls.insert(id.clone()),
                _ => false,
            });
        let replayed_result = current
            && event
                .tool_result_id
                .as_ref()
                .is_some_and(|id| !state.control_tool_results.insert(id.clone()));
        let capture_run = event
            .run_id
            .as_deref()
            .filter(|run| {
                event.run_observation == Some(HarnessRunObservation::Completed)
                    && !event.events.iter().any(|event| {
                        matches!(
                            event,
                            CanonicalEvent::SessionStatus {
                                status: CanonicalStatus::Terminal { .. },
                                ..
                            } | CanonicalEvent::SessionError { .. }
                        )
                    })
                    && state.mason_run_anchors.get(*run).is_some_and(|at| {
                        crate::finalization_contract::mason_run_in_task_window(
                            &task, &state, run, *at,
                        )
                    })
                    && !crate::finalization_contract::mason_report_captured(&task, &state, run)
            })
            .map(str::to_owned);
        if current && event.run_observation.is_some() {
            state.control_terminal_run_id = event.run_id.clone().filter(|_| {
                event.run_observation.is_some_and(|observation| {
                    !matches!(
                        observation,
                        HarnessRunObservation::Active
                            | HarnessRunObservation::Paused
                            | HarnessRunObservation::TransformUnavailable
                    )
                })
            });
        }
        // A frame inside a running step changes only the run overlay (observations and
        // the control clock), which the store keeps beside the run. Unless a step above
        // changed the run itself, write the overlay alone: serializing and comparing the
        // whole run, with every recorded send request, on each tool call is what made
        // this path expensive.
        let overlay_only = event.run_started.is_none() && structural_marks(&state) == marks;
        #[cfg(debug_assertions)]
        if overlay_only {
            debug_assert_eq!(
                without_overlay(&reading.state),
                without_overlay(&state),
                "a control frame changed the run outside its overlay"
            );
        }
        // Run and status transitions can live in the overlay too. They still
        // change what recovery and the inbox see, so they cannot wait for the timer.
        let control_only = overlay_only
            && !event.run_start
            && event.run_observation.is_none()
            && !event.status_changed
            && !event.events.iter().any(|event| {
                matches!(
                    event,
                    CanonicalEvent::SessionStatus {
                        status: CanonicalStatus::Terminal { .. },
                        ..
                    } | CanonicalEvent::SessionError { .. }
                )
            })
            && state.active_run_id == reading.state.active_run_id
            && state.latest_run_id == reading.state.latest_run_id;
        let deferred = control_only && self.defer_runner_control(&reading, &state, now, &lock);
        let flushed = if overlay_only {
            None
        } else {
            match self.flush_runner_control(&task.background_task_id, Some(&reading))? {
                super::runner_control_overlays::Flush::Written(reading) => reading,
                _ => None,
            }
        };
        let started_send = event
            .run_started
            .as_ref()
            .and_then(|started| started.send_id.as_deref());
        // A run event can promote a queued send before its status reply arrives.
        for send in started_send.into_iter().chain(
            queued_before
                .iter()
                .filter(|send| !state.queued_send_ids.contains(send))
                .map(String::as_str),
        ) {
            if let Err(error) = self
                .ctx
                .store
                .record_owned_send_receipt(session_id, send, false)
            {
                tracing::error!(%error, session_id, send, "could not record send admission");
            }
        }
        let encoding = |error: serde_json::Error| CoreStoreError::new(error.to_string());
        let snapshot = if deferred {
            None
        } else if overlay_only {
            let overlay = super::run_overlay::run_overlay(&state).map_err(encoding)?;
            self.worker_reads
                .write_overlay(&self.ctx.store, &reading, overlay, now)?
        } else {
            #[cfg(any(test, feature = "test-support"))]
            FULL_RUN_WRITES.with(|writes| writes.set(writes.get() + 1));
            self.ctx.store.set_task_run_value_if_changed(
                &task.background_task_id,
                serde_json::to_value(&flushed.as_ref().unwrap_or(&reading).state)
                    .map_err(encoding)?,
                serde_json::to_value(&state).map_err(encoding)?,
                now,
            )?;
            None
        };
        // The frame already includes the pending replay markers. Discard them only
        // after its write succeeds, while the run-state lock still excludes the timer.
        if overlay_only && !control_only {
            self.take_runner_control(&task.background_task_id);
        }
        if event.run_observation == Some(HarnessRunObservation::Completed)
            && !event.events.iter().any(|event| {
                matches!(
                    event,
                    CanonicalEvent::SessionError { .. }
                        | CanonicalEvent::SessionStatus {
                            status: CanonicalStatus::Terminal { .. },
                            ..
                        }
                )
            })
        {
            if let Some(run) = event.run_id.as_deref() {
                self.reset_broca_provider_retry_after_completion(task, run, now);
            }
        }
        if current {
            self.repair_owner_pause_run_start(&task, &state, event, now);
        }
        if current
            && event
                .run_id
                .as_deref()
                .is_none_or(|run| state.status_run_id() == Some(run))
            && (event.run_observation.is_some() || event.step_started || event.status_changed)
        {
            self.runner_session_readable(session_id, now);
        }
        let account_limit_resumed = current
            && event.step_started
            && crate::task_lifecycle::runner_wait::account_limit_for_task(&task).is_some();
        if account_limit_resumed {
            let _ = self.persist_progress_key(
                &task.background_task_id,
                "account_limit_pause",
                None,
                now,
            );
        }
        let spend_limit_resumed = current
            && ((event.step_started && !replayed_step)
                || event.run_start
                || event.run_outcome.as_ref().is_some_and(|outcome| {
                    crate::llm_runner_consumer::run_state_has_ended(Some(outcome.state))
                }))
            && crate::task_lifecycle::runner_wait::spend_limit_for_task(&task).is_some();
        if current
            && event
                .run_id
                .as_deref()
                .is_some_and(|run| state.current_run_id() == Some(run))
        {
            if let Some(outcome) = event.run_outcome.as_ref().filter(|outcome| {
                outcome.pause_reason
                    == Some(crate::llm_runner_consumer::LlmRunnerPauseReason::SpendLimit)
            }) {
                self.remember_spend_limit_pause(
                    &task,
                    true,
                    event.run_id.as_deref(),
                    outcome.spend_limit.as_ref(),
                    now,
                );
            }
        }
        if spend_limit_resumed {
            self.remember_spend_limit_pause(&task, false, event.run_id.as_deref(), None, now);
        }
        // Almost no worker waits at a limit, so only one that does is read again.
        if current
            && event.step_started
            && !replayed_step
            && waits_at_spend_limit(task.routing_json.as_deref())
        {
            if let Some(run) = event.run_id.as_deref() {
                if let Ok(Some(fresh)) = self.ctx.store.get_task(&task.background_task_id) {
                    self.clear_resumed_spend_restriction(&fresh, run, now);
                }
            }
        }
        if current
            && ((event.status_changed
                && event
                    .run_id
                    .as_deref()
                    .is_some_and(|run| state.current_run_id() == Some(run)))
                || account_limit_resumed
                || spend_limit_resumed)
        {
            // Subscribe status records are partial: refetch the full, capability-checked
            // status rather than retaining a cached hold after the clearing record.
            ports.forget_broca_status(session_id);
            let session_ref = crate::bus::broca_run_events::worker_session_ref(
                &task.worker_placement(),
                &task_project_root(&self.ctx.project_root, &task),
                session_id,
            );
            self.ctx
                .broca_run_events
                .note_worker(&session_ref, session_id, BROCA_SUBSTRATE_OWNER);
            self.ctx
                .broca_run_events
                .subscription_status_changed(&session_ref);
        }
        if let Some(snapshot) = snapshot {
            self.worker_reads
                .remember_overlay(&reading, snapshot, state);
        }
        drop(_guard);
        // Read this terminal run before publishing its idle event. The next prompt can
        // start a different run, whose absent report says nothing about this declaration.
        if let Some(run) = capture_run {
            if !heap_future(|| Box::pin(self.capture_mason_run_report(&task, &run))).await {
                return Ok(false);
            }
            // The terminal marker has committed. Retrying the whole frame now
            // would mistake it for a replay and suppress the idle event.
            let mut retries = crate::subscription_hub::SubscriptionRetries::default();
            let fresh = loop {
                match self.ctx.store.get_task(&task.background_task_id) {
                    Ok(Some(fresh)) => break fresh,
                    Ok(None) => return Ok(false),
                    Err(_) => tokio::time::sleep(retries.next_frame_retry_delay()).await,
                }
            };
            let state = parse_llm_runner_run_state(&fresh);
            if state.status_run_id() != Some(run.as_str())
                || !state.queued_send_ids.is_empty()
                || !state.queued_submission_ids.is_empty()
                || !state.pending_steers.is_empty()
            {
                return Ok(false);
            }
        }
        ports.bootstrap_running_candidacy(session_id);
        Ok(current && !replayed_tool && !replayed_step && !replayed_result)
    }

    /// A completed task keeps its last transport error for forensics (eight of eleven
    /// "output already emitted" may accompany a good committed delivery), but a
    /// completed execution has no failure to report: rendering the note as
    /// `failureDetail` read as a failure on every completed row.
    pub fn execution_failure_detail(task: &ManagerTaskRecord) -> Option<String> {
        use crate::routing_cooldown::{routing_refusal_summary, ROUTING_LAUNCH_REFUSED};

        if task.task_state.as_deref() == Some("completed") {
            return None;
        }
        let error = task.last_error.as_deref()?;
        Some(
            if task.terminal_reason.as_deref() == Some(ROUTING_LAUNCH_REFUSED) {
                routing_refusal_summary(error)
            } else {
                render_failure_detail(error)
            },
        )
    }

    pub fn follow_up_failure_reason(task: &ManagerTaskRecord) -> Option<String> {
        serde_json::from_str::<Value>(task.progress_json.as_deref()?)
            .ok()?
            .pointer("/follow_up_failure/reason")?
            .as_str()
            .filter(|reason| !reason.is_empty())
            .map(str::to_string)
    }

    pub fn spawn_rate_limit_capture(
        &self,
        ports: &dyn WorkPorts,
        session_id: String,
        name: String,
        message: String,
    ) {
        let runtime = self.clone();
        let runtime_ports = ports.clone_work_ports();
        let recorder = Arc::clone(&self.ctx.route_cooldown_recorder);
        tokio::spawn(async move {
            let Ok(Some(task)) = runtime.ctx.store.get_task_by_session(&session_id) else {
                return;
            };
            if runs_on_llm_runner(&task) {
                use crate::task_lifecycle::broca_provider_retry::{
                    BrocaProviderError, BrocaRetryCredentialId,
                };
                let snapshot = Box::pin(runtime.llm_runner_status_snapshot_for_task_as(
                    runtime_ports.as_ref(),
                    &task,
                    &session_id,
                    "session_error_cooldown",
                ))
                .await
                .ok()
                .flatten()
                .map(|(_, snapshot)| snapshot);
                let fallback = serde_json::from_str::<Value>(&message).ok();
                // A late error may arrive after a new run starts. Without a
                // structured diagnostic we cannot infer a provider cooldown.
                let Some(error) = snapshot
                    .as_ref()
                    .and_then(|status| status.error.as_ref())
                    .or(fallback.as_ref())
                else {
                    return;
                };
                let state = parse_llm_runner_run_state(&task);
                let credential = state
                    .status_run_id()
                    .filter(|run| {
                        snapshot
                            .as_ref()
                            .and_then(|status| status.run_id.as_deref())
                            == Some(*run)
                    })
                    .and_then(|run| {
                        BrocaRetryCredentialId::for_run(
                            &task,
                            &task_project_root(&runtime.ctx.project_root, &task),
                            &session_id,
                            run,
                        )
                    });
                let safe_error = BrocaProviderError::from_wire(error);
                runtime
                    .record_broca_provider_cooldown(
                        recorder,
                        &task,
                        &safe_error,
                        credential.as_ref(),
                        now_ms(),
                    )
                    .await;
                return;
            }
            let _ = runtime
                .record_rate_limit_signal_for_task(
                    recorder,
                    &task,
                    Some(name),
                    Some(message),
                    None,
                    None,
                    now_ms(),
                )
                .await;
        });
    }

    pub async fn record_rate_limit_signal_for_task(
        &self,
        recorder: Arc<dyn RouteCooldownRecorder>,
        task: &ManagerTaskRecord,
        error_name: Option<String>,
        error_message: Option<String>,
        status: Option<u16>,
        structured_error: Option<&Value>,
        now: i64,
    ) -> bool {
        self.record_rate_limit_signal_for_task_attributed(
            recorder,
            task,
            error_name,
            error_message,
            status,
            structured_error,
            None,
            now,
        )
        .await
    }

    pub(super) async fn record_broca_provider_cooldown(
        &self,
        recorder: Arc<dyn RouteCooldownRecorder>,
        task: &ManagerTaskRecord,
        error: &crate::task_lifecycle::broca_provider_retry::BrocaProviderError,
        credential: Option<&crate::task_lifecycle::broca_provider_retry::BrocaRetryCredentialId>,
        now: i64,
    ) -> bool {
        self.record_rate_limit_signal_for_task_attributed(
            recorder,
            task,
            None,
            None,
            None,
            Some(&serde_json::json!(error)),
            credential,
            now,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_rate_limit_signal_for_task_attributed(
        &self,
        recorder: Arc<dyn RouteCooldownRecorder>,
        task: &ManagerTaskRecord,
        error_name: Option<String>,
        error_message: Option<String>,
        status: Option<u16>,
        structured_error: Option<&Value>,
        credential: Option<&crate::task_lifecycle::broca_provider_retry::BrocaRetryCredentialId>,
        now: i64,
    ) -> bool {
        let input = if structured_error.is_some() {
            structured_rate_limit_signal(structured_error).0
        } else {
            RateLimitSignalInput {
                status,
                error_name: error_name.clone(),
                error_message: error_message.clone(),
                ..Default::default()
            }
        };
        let runner_wall = capture_rate_limit_signal(&input, now)
            .is_some_and(|signal| signal.quota_wall_class != Some(ProviderWallClass::Billing));
        if runner_wall && self.runner_reports_admissions_for_task(task) {
            return false;
        }
        Self::record_rate_limit_signal_for_task_with_recorder(
            recorder,
            task,
            error_name,
            error_message,
            status,
            structured_error,
            credential,
            now,
        )
        .await
    }

    pub async fn record_rate_limit_signal_for_task_with_recorder(
        recorder: Arc<dyn RouteCooldownRecorder>,
        task: &ManagerTaskRecord,
        error_name: Option<String>,
        error_message: Option<String>,
        status: Option<u16>,
        structured_error: Option<&Value>,
        credential: Option<&crate::task_lifecycle::broca_provider_retry::BrocaRetryCredentialId>,
        now: i64,
    ) -> bool {
        let recorder = crate::routing_cooldown::task_recorder(&recorder, task);
        let input = if structured_error.is_some() {
            structured_rate_limit_signal(structured_error).0
        } else {
            RateLimitSignalInput {
                status,
                error_name: error_name.clone(),
                error_message: error_message.clone(),
                ..Default::default()
            }
        };
        let Some(signal) = capture_rate_limit_signal(&input, now) else {
            return false;
        };
        let Some(route) = route_identity_for_task(task) else {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: rate-limit signal for task {} had no route metadata; dropping cooldown", task.background_task_id);
            return false;
        };
        let last_error = structured_error
            .map(Value::to_string)
            .or(error_message)
            .filter(|m| !m.is_empty())
            .or(error_name)
            .unwrap_or_else(|| format!("{:?}:{}", signal.kind, signal.source));
        let update = RouteCooldownUpdate {
            route_key: route.route_key,
            capacity_key: route.capacity_key,
            credential_id: credential
                .map(|id| id.as_str().to_owned())
                .or_else(|| prefrontal_core::manager::rate_limit::credential_in_error(&last_error))
                .or_else(|| {
                    let state = parse_llm_runner_run_state(task);
                    if crate::llm_runner_consumer::runner_owned_run(&state, state.status_run_id()) {
                        return None;
                    }
                    let model: Value = serde_json::from_str(task.model_json.as_deref()?).ok()?;
                    let provider = model["providerID"].as_str()?;
                    let auth = &model["runner"]["auth"];
                    Some(format!(
                        "{}:{provider}:{}",
                        auth["method"].as_str()?,
                        auth["account"].as_str()?
                    ))
                }),
            cooldown_until: Some(signal.cooldown_until as f64),
            quota_exhausted_until: signal.quota_exhausted_until.map(|v| v as f64),
            wall_class: signal.quota_wall_class,
            provider_wide: signal.kind == RateLimitKind::QuotaExhausted,
            increment_quota_error: signal.kind == RateLimitKind::QuotaExhausted,
            increment_failure: true,
            last_error: Some(last_error),
        };
        match recorder.record_cooldown(update).await {
            Ok(()) => true,
            Err(e) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: dropped route cooldown write: {e}");
                false
            }
        }
    }

    /// Header for a delivery shown from the current run's stored result row whose text is not a
    /// structured delivery declaration (for example a cancellation capture of the final answer).
    pub const RECOVERED_HOST_SESSION_HEADER: &str =
    "recovered from the current run's stored result row; it holds no structured delivery declaration";
    pub fn work_surface_label(title: &str) -> String {
        let token = title.split_whitespace().next().unwrap_or("campaign");
        let label = token
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
            .collect::<String>()
            .to_ascii_lowercase();
        if label.is_empty() {
            "campaign".to_string()
        } else {
            label
        }
    }

    /// The current run's stored result text when it is not a structured declaration, shown as
    /// a recovered delivery. The stored result row is the only source: `work show` never reads
    /// the host session here, so a run with no result row shows no recovered text.
    pub fn recovered_host_session_text(result_text: Option<&str>) -> Option<String> {
        let text = result_text.map(str::trim).filter(|text| !text.is_empty())?;
        if crate::delivery::work_surface_delivery_value(Some(text)).is_object() {
            return None;
        }
        Some(text.to_string())
    }
}

type StructuralMarks = (
    usize,
    usize,
    usize,
    usize,
    Option<i64>,
    Vec<String>,
    Vec<String>,
);

/// The run fields outside the overlay that a control frame's steps can change:
/// `record_run_started` (run causes and Mason anchors), `anchor_live_mason_run` (a
/// new anchor), and an `observe_run` that switches the current run (the admission
/// clock, and a promoted queued send with its run). Equal marks before and after a
/// frame that started no run mean the frame changed only the overlay.
fn structural_marks(state: &crate::llm_runner_consumer::LlmRunnerRunState) -> StructuralMarks {
    (
        state.run_causes.len(),
        state.mason_run_anchors.len(),
        state.mason_send_anchors.len(),
        state.run_sends.len(),
        state.last_account_admission_at,
        state.queued_send_ids.clone(),
        state.queued_submission_ids.clone(),
    )
}

/// The serialized run without its overlay keys, to check in debug builds that a
/// frame written as overlay-only really left the rest of the run alone.
#[cfg(debug_assertions)]
fn without_overlay(state: &crate::llm_runner_consumer::LlmRunnerRunState) -> Value {
    let mut value = serde_json::to_value(state).unwrap_or_default();
    if let Some(root) = value.as_object_mut() {
        root.retain(|key, _| !prefrontal_core_store::task_run_heartbeat::is_run_overlay_key(key));
    }
    value
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Control frames reconciled on this thread that wrote the whole run.
    static FULL_RUN_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many control frames reconciled on the calling thread wrote the whole run
/// rather than only its overlay, for tests that bound that cost.
#[cfg(any(test, feature = "test-support"))]
pub fn full_run_writes_on_this_thread() -> usize {
    FULL_RUN_WRITES.with(std::cell::Cell::get)
}
