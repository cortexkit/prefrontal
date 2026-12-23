use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::{
    LlmRunnerRunState, LlmRunnerStatusSnapshot, TERMINAL_BACKSTOP_SILENCE_MS,
};
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::broca_provider_retry::broca_retry_wait_with_state;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::AwaitingCheck;
use crate::task_lifecycle::work_prompt_items::CompletionFreshness;
use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::BrocaStallObservation;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::worker_substrate;
use crate::worker_liveness::completion_retry::RetryWhen;
use crate::worker_liveness::service_items::latest_run_declaration_block;
use crate::worker_liveness::service_items::pending_tool_busy_without_provider_boundary;
use crate::worker_liveness::service_items::pending_tool_suppression_line;
use crate::worker_liveness::service_items::probe_liveness_concurrently;
use crate::worker_liveness::service_items::run_declaration_block;
use crate::worker_liveness::service_items::silent_stall_release_probe_due;
use crate::worker_liveness::service_items::silent_stall_state;
use crate::worker_liveness::service_items::task_has_commit_contract;
use crate::worker_liveness::service_items::unconditional_completion_sweep_skip_reason;
use crate::worker_liveness::service_items::AssistantCheckpoint;
use crate::worker_liveness::service_items::MasonReportRetryEvent;
use crate::worker_liveness::service_items::PendingToolBusy;
use crate::worker_liveness::service_items::PendingToolIdleArm;
use crate::worker_liveness::service_items::UnconditionalCompletionSweepGuard;
use crate::worker_liveness::service_items::WorkerLivenessObservation;
#[cfg(any(test, feature = "test-support"))]
use crate::worker_liveness::service_items::LIVENESS_TRANSCRIPT_TEST_GATES;
use crate::worker_liveness::service_items::UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS;
use crate::worker_liveness::service_items::UNCONDITIONAL_COMPLETION_SWEEP_LIMIT;
use crate::worker_liveness::service_items::UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS;
use crate::worker_liveness::FinalizedWorkerSession;
use crate::worker_liveness::FinalizedWorkerSessionClose;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::effects::{store::EffectStore, types::EffectStatus, DispatchOutcome};
use prefrontal_core::manager::candidacy::apply_event_to_candidacy;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::store::ManagerStoreResult;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::awaited_work::LandedWorkerResult;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;
use std::sync::Arc;

const AWAITED_WORK_FOLLOWUP_PREFIX: &str = "awaited-work-followup-";
/// How long the completion path waits for a complete read of a submitted
/// worker's transcript before treating the read as failed.
const SUBMITTED_TRANSCRIPT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const ACTIVE_MASON_REPORT_RETRY_MS: i64 = 2 * 60_000;

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub static MASON_REPORT_RETRY_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn mason_report_runs<'a>(
    task: &'a ManagerTaskRecord,
    state: &'a LlmRunnerRunState,
) -> impl Iterator<Item = &'a str> {
    state.mason_run_anchors.iter().filter_map(move |(run, at)| {
        (crate::finalization_contract::mason_run_in_task_window(task, state, run, *at)
            && (state.status_run_id() == Some(run.as_str())
                || !crate::finalization_contract::mason_report_captured(task, state, run)))
        .then_some(run.as_str())
    })
}

fn mason_report_poll_due(
    task: &ManagerTaskRecord,
    state: &LlmRunnerRunState,
    run: &str,
    now: i64,
) -> bool {
    let active = state.active_run_id.as_deref() == Some(run)
        && state.control_terminal_run_id.as_deref() != Some(run)
        && !crate::finalization_contract::mason_report_captured(task, state, run);
    if active
        && state
            .last_control_event_at
            .is_some_and(|at| now.saturating_sub(at) < TERMINAL_BACKSTOP_SILENCE_MS)
    {
        return false;
    }
    state.mason_report_retries.get(run).is_none_or(|retry| {
        // An earlier poll with zero failures and no terminal evidence is a liveness
        // observation, not a missing report. Terminal frames bypass this longer delay.
        let delay = if active && retry.failures == 0 && retry.last_attempt_at > 0 {
            ACTIVE_MASON_REPORT_RETRY_MS
        } else {
            crate::finalization_contract::MASON_REPORT_RETRY_MS
        };
        now >= retry.last_attempt_at.saturating_add(delay)
    })
}

pub(crate) enum LateWorkCompletion {
    Ready,
    Waiting,
    Held(RetryWhen),
    FollowupUnavailable,
}

enum MasonInboxAnchor {
    Proven,
    Run(String),
}

#[derive(serde::Deserialize)]
struct MasonReportProjection {
    _mason_anchor_repair_pending: Option<bool>,
    #[serde(flatten)]
    state: LlmRunnerRunState,
}

impl MasonReportProjection {
    fn read(task: &ManagerTaskRecord) -> Option<Self> {
        serde_json::from_str(task.substrate_run_json.as_deref()?).ok()
    }

    fn action_due(&self, task: &ManagerTaskRecord, now: i64) -> bool {
        let state = &self.state;
        if self._mason_anchor_repair_pending != Some(false) || !state.queued_send_ids.is_empty() {
            return true;
        }
        let mut runs = mason_report_runs(task, state).peekable();
        if runs.peek().is_none() {
            return !crate::finalization_contract::mason_submit_tool_offered_with_state(
                task, state,
            ) || state
                .status_run_id()
                .is_none_or(|run| mason_report_poll_due(task, state, run, now));
        }
        runs.any(|run| mason_report_poll_due(task, state, run, now))
    }
}

impl WorkService {
    pub fn pending_tool_busy_observation(
        &self,
        _provider_id: &str,
        messages: &[CanonicalMessage],
        now: i64,
    ) -> Option<PendingToolBusy> {
        pending_tool_busy_without_provider_boundary(messages, now)
    }

    pub fn log_pending_tool_suppression(
        &self,
        session_id: &str,
        arm: PendingToolIdleArm,
        observation: PendingToolBusy,
    ) {
        eprintln!(
            "{}",
            pending_tool_suppression_line(session_id, arm, observation)
        );
    }

    pub fn pending_tool_suppresses_arm(
        &self,
        session_id: &str,
        provider_id: &str,
        messages: &[CanonicalMessage],
        arm: PendingToolIdleArm,
        now: i64,
    ) -> bool {
        let Some(observation) = self.pending_tool_busy_observation(provider_id, messages, now)
        else {
            return false;
        };
        self.log_pending_tool_suppression(session_id, arm, observation);
        true
    }

    /// Derive the worker probe population from durable task rows. The working set is membership
    /// authority; candidacy only overlays event/status freshness and gate state. This runs during
    /// boot hydration, on recovery cadence, and before failure-detail sweeps so a dead session never
    /// needs to emit an event to become visible again.
    pub fn seed_liveness_probe_population_from(
        &self,
        ports: &dyn WorkPorts,
        tasks: &[ManagerTaskRecord],
        now: i64,
    ) -> usize {
        let mut seeded = 0;
        for task in tasks {
            self.working_set.remember(task);
            if task.recovery_state == "terminal"
                || task.recovery_state == "detached"
                || task.task_state.as_deref() != Some("running")
                || task.session_id.as_deref().is_none_or(str::is_empty)
            {
                continue;
            }
            let session_id = task.session_id.clone().expect("filtered bound session");
            let release_probe_due = silent_stall_release_probe_due(
                &silent_stall_state(task.progress_json.as_deref()),
                now,
            );
            let mut map = crate::session_lock!(self.candidacy, Candidacy);
            let reseed_released = release_probe_due
                && map
                    .get(&session_id)
                    .is_some_and(|candidate| candidate.has_observed_activity);
            if map.contains_key(&session_id) && !reseed_released {
                continue;
            }
            if reseed_released {
                map.remove(&session_id);
            }
            drop(map);
            // The durable start clock bounds transcript reads; it is not proof that the task is
            // active. Newly seeded candidacy stays unobserved until a host event or active status
            // poll confirms activity. Once a previous stall release cools down, seed candidacy once
            // so monitoring resumes without requiring another event.
            let started = task.started_at.unwrap_or(task.time_created);
            self.insert_candidacy(
                ports,
                session_id,
                SessionCandidacy::new(
                    started,
                    task.owner_provider_id.clone().unwrap_or_default(),
                    task_session_directory(task),
                ),
            );
            seeded += 1;
        }
        seeded
    }

    /// Classify this task's own daemon-created OpenCode session without collapsing a store
    /// read failure into "not a worker". Primary sessions are linked as a task's parent/root
    /// and must never become abort targets merely because a work item reaches a terminal state.
    pub fn finalized_worker_session_id(&self, task: &ManagerTaskRecord) -> FinalizedWorkerSession {
        if task.finalized_at.is_none() || !worker_substrate(task).is_opencode() {
            return FinalizedWorkerSession::NotWorker;
        }
        let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
            return FinalizedWorkerSession::NotWorker;
        };
        match self.ctx.store.get_task_by_session(session_id) {
            Ok(Some(bound)) if bound.background_task_id == task.background_task_id => {
                FinalizedWorkerSession::Worker(session_id.to_string())
            }
            Ok(Some(_other)) => FinalizedWorkerSession::NotWorker,
            Ok(None) => FinalizedWorkerSession::NotWorker,
            Err(error) => FinalizedWorkerSession::Unknown(error.to_string()),
        }
    }

    /// Durably close a finalized worker session. The record-before-dispatch order lets the normal
    /// finalization reconciler recover a host outage, while the operation-scoped effect id prevents
    /// a retried settlement from aborting the same worker twice.
    pub async fn emit_finalized_worker_session_close(
        &self,
        task: &ManagerTaskRecord,
        _effect_id: String,
    ) -> Result<FinalizedWorkerSessionClose, ManagerOpError> {
        match self.finalized_worker_session_id(task) {
            FinalizedWorkerSession::Worker(_) => {}
            FinalizedWorkerSession::NotWorker => {
                return Ok(FinalizedWorkerSessionClose::NotWorker);
            }
            FinalizedWorkerSession::Unknown(error) => {
                return Ok(FinalizedWorkerSessionClose::Unknown(error));
            }
        }
        Ok(FinalizedWorkerSessionClose::NoLiveOwner)
    }

    /// A worker-unresponsive failure may coexist with a durable delivery from its last generation.
    /// Preserve that result row while using the ordinary failure terminal tail (abort + owner wake),
    /// so recovery asks for review instead of erasing evidence or relaunching blindly.
    pub async fn terminalize_unresponsive_worker(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        last_error: String,
    ) -> bool {
        if self.runner_outage_for_task(task) {
            return false;
        }
        let tail = self
            .finalize_terminal_durable(
                ports,
                task,
                TaskTransitionEvent::SessionError,
                "worker_unresponsive",
                Some(last_error),
                false,
                false,
                true,
            )
            .await;
        let Ok(Some(tail)) = tail else {
            return false;
        };
        self.run_terminal_tail(ports, tail).await;
        true
    }

    pub fn claim_first_send_probe(&self) -> Option<UnconditionalCompletionSweepGuard> {
        if self.first_send_probe_in_flight.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(UnconditionalCompletionSweepGuard {
            in_flight: Arc::clone(&self.first_send_probe_in_flight),
        })
    }

    /// Every non-terminal task row, read on the blocking pool. The store runs this query
    /// synchronously behind its connection mutex, so reading it inline would hold this
    /// async worker thread, and every future scheduled on it, until the query returns.
    /// A panic inside the read resumes here, exactly where an inline read would have
    /// panicked; a read cancelled by runtime shutdown reports as a store error.
    pub async fn worker_liveness_non_terminal_tasks(
        &self,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>> {
        self.non_terminal_tasks_off_runtime("worker_liveness.non_terminal_tasks")
            .await
    }

    /// Every non-terminal task row, read on the blocking pool for an async pass.
    /// `default_label` names the read in the store ledger when the caller set
    /// no label of its own. Recovery, drains and quota notices each refresh the
    /// same census, so every read observes the latest committed task markers.
    pub async fn non_terminal_tasks_off_runtime(
        &self,
        default_label: &'static str,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>> {
        let mut held = self.task_census.lock().await;
        let previous = held.take();
        #[cfg(any(test, feature = "test-support"))]
        if previous.is_none() {
            crate::worker_liveness::completion_sweep_reads::record_full(&self.ctx.sqlite_path);
        }
        let store = Arc::clone(&self.ctx.store);
        let label = prefrontal_core::write_ledger::current_store_label()
            .unwrap_or_else(|| default_label.to_owned());
        let read = tokio::task::spawn_blocking(move || {
            prefrontal_core::write_ledger::with_store_label(label, || {
                store.non_terminal_census(previous)
            })
        })
        .await;
        match read {
            Ok(Ok((next, _reads))) => {
                #[cfg(any(test, feature = "test-support"))]
                crate::worker_liveness::completion_sweep_reads::record_census(
                    &self.ctx.sqlite_path,
                    _reads,
                );
                let tasks = next.tasks();
                *held = Some(next);
                Ok(tasks)
            }
            // The next read takes a full census again.
            Ok(Err(error)) => Err(prefrontal_core::manager::store::ManagerStoreError(
                error.to_string(),
            )),
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(prefrontal_core::manager::store::ManagerStoreError(format!(
                "non-terminal task read did not finish: {error}"
            ))),
        }
    }

    pub(crate) async fn recovery_task_read(
        &self,
        default_label: &'static str,
        read: impl FnOnce(
                &prefrontal_core_store::AlfonsoCoreStore,
            ) -> ManagerStoreResult<Vec<ManagerTaskRecord>>
            + Send
            + 'static,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>> {
        let store = Arc::clone(&self.ctx.store);
        let label = prefrontal_core::write_ledger::current_store_label()
            .unwrap_or_else(|| default_label.to_owned());
        match tokio::task::spawn_blocking(move || {
            prefrontal_core::write_ledger::with_store_label(label, || read(&store))
        })
        .await
        {
            Ok(read) => read,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(prefrontal_core::manager::store::ManagerStoreError(format!(
                "non-terminal task read did not finish: {error}"
            ))),
        }
    }

    /// Ask Broca about a bounded batch of running Masons whose first send has not
    /// confirmed its plan (see [`crate::llm_runner_consumer::first_send_probe`]). Runs
    /// from the recovery loop, so a send Broca received is confirmed, and a send it has
    /// no record of is resent once under the same send id and, if it still never
    /// arrives, core fails the launch within a minute or two. Runner outages hold the launch;
    /// unusable replies from a serving runner retain the five-minute plan deadline.
    /// Returns how many launches it failed.
    pub async fn worker_liveness_probe_unconfirmed_first_sends(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) -> usize {
        use crate::llm_runner_consumer::first_send_probe::{
            first_send_unconfirmed, FirstSendProbeOutcome,
        };
        let mut tasks = self
            .recovery_task_read("worker_liveness.first_send_probe", |store| {
                store.first_send_probe_tasks()
            })
            .await
            .unwrap_or_else(|error| {
                eprintln!("[{PREFRONTAL_MODULE_ID}] first-send-probe task_list_error={error}");
                Vec::new()
            });
        // Past the deadline the completion sweep fails the launch; probing is for before it.
        tasks.retain(|task| {
            worker_substrate(task).is_llm_runner()
                && first_send_unconfirmed(task)
                && !Self::broca_mason_plan_confirmation_expired(task, now)
        });
        if tasks.is_empty() {
            return 0;
        }
        tasks.sort_by_key(|task| task.started_at.unwrap_or(task.time_created));
        let mut failed = 0;
        tasks.truncate(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT);
        let mut placements = Vec::new();
        for task in &tasks {
            let placement = task.worker_placement();
            if !placements.contains(&placement) {
                placements.push(placement);
            }
        }
        let executors = probe_liveness_concurrently(&placements, |placement| {
            Box::pin(async move {
                let executor = match self.llm_runner_consumer_for_placement(placement).await {
                    Ok(consumer) => Some(self.llm_runner_effect_executor(consumer)),
                    Err(error) => {
                        eprintln!("[prefrontal] worker liveness: no connection to runner={} harness={}: {error:?}", placement.module, placement.harness);
                        None
                    }
                };
                (placement.clone(), executor)
            })
        }).await;
        let outcomes = probe_liveness_concurrently(&tasks, |task| {
            let (_, executor) = executors
                .iter()
                .find(|(placement, _)| *placement == task.worker_placement())
                .expect("each worker placement has an executor group");
            Box::pin(async move {
                match executor {
                    Some(executor) => {
                        executor
                            .probe_unconfirmed_first_send(&task.background_task_id, now)
                            .await
                    }
                    None => Ok(FirstSendProbeOutcome::RunnerUnavailable),
                }
            })
        })
        .await;
        for (task, outcome) in tasks.iter().zip(outcomes) {
            let task_id = &task.background_task_id;
            match outcome {
                Ok(FirstSendProbeOutcome::Confirmed) => {
                    if let Some(session) = task.session_id.as_deref() { self.runner_session_readable(session, now); }
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: first-send-probe task_id={task_id} outcome=plan_confirmed");
                }
                Ok(outcome @ (FirstSendProbeOutcome::NeverReachedBroca | FirstSendProbeOutcome::Failed(_))) => {
                    if let Some(session) = task.session_id.as_deref() { self.runner_session_readable(session, now); }
                    self.worker_liveness_fail_unconfirmed_mason_plan(ports, task, now, Some(outcome)).await;
                    failed += 1;
                }
                Ok(FirstSendProbeOutcome::RunnerUnavailable) => {
                    if let Some(session) = task.session_id.as_deref() { self.note_runner_unavailable(session, now); }
                }
                Ok(FirstSendProbeOutcome::Waiting) => {
                    if let Some(session) = task.session_id.as_deref() { self.runner_session_readable(session, now); }
                }
                Ok(FirstSendProbeOutcome::NotApplicable) => {}
                Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: first-send-probe task_id={task_id} error={error}"),
            }
        }
        failed
    }

    pub fn claim_unconditional_completion_sweep_due(
        &self,
        now: i64,
    ) -> Option<UnconditionalCompletionSweepGuard> {
        if self
            .unconditional_completion_sweep_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return None;
        }
        let guard = UnconditionalCompletionSweepGuard {
            in_flight: Arc::clone(&self.unconditional_completion_sweep_in_flight),
        };
        let mut observed = self
            .last_unconditional_completion_sweep_at
            .load(Ordering::Acquire);
        loop {
            // A stamp later than `now` means the wall clock stepped back since the last claim.
            // Treating that negative age as "recent" would hold the sweep off until the clock
            // caught up with the old stamp, so a backward step makes the sweep due instead.
            if observed != 0
                && now >= observed
                && now - observed < UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS
            {
                return None;
            }
            let claim_stamp = now.max(1);
            match self
                .last_unconditional_completion_sweep_at
                .compare_exchange(observed, claim_stamp, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some(guard),
                Err(actual) => observed = actual,
            }
        }
    }

    pub async fn unconditional_completion_sweep_transcript(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<Vec<CanonicalMessage>> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(messages) = task.session_id.as_deref().and_then(|session_id| {
            self.unconditional_completion_sweep_transcripts
                .lock()
                .expect("completion sweep transcripts poisoned")
                .get(session_id)
                .cloned()
        }) {
            return Some(messages);
        }
        self.liveness_transcript_as(task, "completion_backstop")
            .await
            .map(|messages| (*messages).clone())
    }

    pub async fn update_mason_report_retry(
        &self,
        task: &ManagerTaskRecord,
        run: &str,
        now: i64,
        event: MasonReportRetryEvent,
    ) -> bool {
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        let Ok(Some((start, mut retry))) = self
            .ctx
            .store
            .mason_report_retry(&task.background_task_id, run)
        else {
            return false;
        };
        if start > task.started_at.unwrap_or(task.time_created) {
            return false;
        }
        let was_fallback = retry.fallback_at.is_some();
        match event {
            MasonReportRetryEvent::Attempt => retry.last_attempt_at = now,
            MasonReportRetryEvent::Failure(reason) => {
                retry.last_attempt_at = now;
                retry.first_failure_at.get_or_insert(now);
                retry.failures = retry.failures.saturating_add(1);
                retry.failure_reason = Some(reason.into());
            }
            MasonReportRetryEvent::Active => {
                retry.last_attempt_at = now;
                retry.failures = 0;
                retry.first_failure_at = None;
                retry.fallback_at = None;
                retry.failure_reason = None;
            }
            MasonReportRetryEvent::LegacyNudged => retry.nudged_at = Some(now),
        }
        if retry.failures >= crate::finalization_contract::MASON_REPORT_MAX_FAILURES
            || retry.first_failure_at.is_some_and(|at| {
                now.saturating_sub(at) >= crate::finalization_contract::MASON_REPORT_WAIT_MS
            })
        {
            retry.fallback_at.get_or_insert(now);
        }
        let log_fallback = !was_fallback && retry.fallback_at.is_some();
        let failures = retry.failures;
        if !prefrontal_core::write_ledger::with_store_label(
            "drains:mason_report_recovery:retry",
            || {
                self.ctx.store.set_mason_report_retry(
                    &task.background_task_id,
                    run,
                    start,
                    &retry,
                    now,
                )
            },
        )
        .unwrap_or(false)
        {
            return false;
        }
        #[cfg(any(test, feature = "test-support"))]
        MASON_REPORT_RETRY_WRITES.with(|writes| writes.set(writes.get() + 1));
        if log_fallback {
            let reason = match event {
                MasonReportRetryEvent::Failure(reason) => reason,
                _ => "recovery_deadline",
            };
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: mason-report-fallback task_id={} run_id={run} failures={failures} reason={reason} action=declaration_recovery_nudge", task.background_task_id);
        }
        true
    }

    pub fn observe_mason_terminal_for_gate(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) {
        let Some(session) = task.session_id.as_deref() else {
            return;
        };
        ports.bootstrap_running_candidacy(session);
        if let Some(candidate) = self
            .candidacy
            .lock()
            .expect("candidacy poisoned")
            .get_mut(session)
        {
            if !candidate.last_status.is_idle() {
                apply_event_to_candidacy(
                    candidate,
                    &CanonicalEvent::SessionStatus {
                        session_id: session.to_owned(),
                        status: CanonicalStatus::Idle,
                    },
                    now,
                );
            }
        }
    }

    pub async fn repair_mason_inbox_run_anchors(&self, task: &ManagerTaskRecord) {
        let state = self.worker_reads.run_state(task);
        self.repair_mason_inbox_run_anchors_with_state(task, &state)
            .await;
    }

    async fn repair_mason_inbox_run_anchors_with_state(
        &self,
        task: &ManagerTaskRecord,
        state: &LlmRunnerRunState,
    ) {
        use crate::llm_runner_consumer::MasonAnchorRepairCursor;

        let Some(session) = task.session_id.as_deref() else {
            return;
        };
        let start = task.started_at.unwrap_or(task.time_created);
        let cursor = |cursor: &MasonAnchorRepairCursor| {
            cursor.session == session && cursor.started_at == start
        };
        let after = state
            .mason_anchor_repaired_through
            .as_ref()
            .filter(|value| cursor(value))
            .map_or(-1, |value| value.sequence);
        let Ok(attempts) =
            self.ctx
                .store
                .inbox_mason_anchor_attempts(&task.background_task_id, start, after)
        else {
            return;
        };
        let mut through = after;
        let mut blocked = false;
        let mut anchors = Vec::new();
        for attempt in attempts {
            let resolution = if attempt.session.as_deref() != Some(session) {
                Some(MasonInboxAnchor::Proven)
            } else {
                self.resolve_mason_inbox_anchor(task, state, session, &attempt.send_id)
                    .await
            };
            let Some(resolution) = resolution else {
                // Later sends can still be anchored, but the cursor must not
                // pass an unresolved send. Legacy sends all share sequence 0.
                blocked = true;
                if through == attempt.sequence {
                    through = after;
                }
                continue;
            };
            if !blocked {
                through = attempt.sequence;
            }
            if let MasonInboxAnchor::Run(run) = resolution {
                anchors.push((attempt.send_id, run));
            }
        }
        if through == after && anchors.is_empty() {
            return;
        }
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        if anchors.is_empty() {
            let _ = self
                .ctx
                .store
                .advance_mason_anchor_repair_cursor(task, through);
            return;
        }
        let Ok(Some(fresh)) = self.ctx.store.get_task(&task.background_task_id) else {
            return;
        };
        if fresh.session_id.as_deref() != Some(session)
            || fresh.started_at.unwrap_or(fresh.time_created) != start
        {
            return;
        }
        let mut current = parse_llm_runner_run_state(&fresh);
        let before = (
            current.mason_send_anchors.len(),
            current.mason_run_anchors.len(),
        );
        for (send_id, run) in anchors {
            // The attempt was created and sent in this window, to this session.
            // Do not change latest_run_id: later nudges may already have ended too.
            current.mason_send_anchors.entry(send_id).or_insert(start);
            current.mason_run_anchors.entry(run).or_insert(start);
        }
        if before
            != (
                current.mason_send_anchors.len(),
                current.mason_run_anchors.len(),
            )
        {
            let Ok(json) = serde_json::to_string(&current) else {
                return;
            };
            if self
                .ctx
                .store
                .set_task_substrate_run_json(&fresh.background_task_id, Some(&json), now_ms())
                .is_err()
            {
                return;
            }
        }
        if through > after
            && current
                .mason_anchor_repaired_through
                .as_ref()
                .is_none_or(|value| !cursor(value) || through > value.sequence)
        {
            // Advance only after new anchors are durable. A retry can prove those anchors.
            let _ = self
                .ctx
                .store
                .advance_mason_anchor_repair_cursor(&fresh, through);
        }
    }

    async fn resolve_mason_inbox_anchor(
        &self,
        task: &ManagerTaskRecord,
        state: &crate::llm_runner_consumer::LlmRunnerRunState,
        session: &str,
        send: &str,
    ) -> Option<MasonInboxAnchor> {
        use crate::llm_runner_consumer::{
            LlmRunnerDeliveredAs, LlmRunnerRunCause, LlmRunnerSendFollow, LlmRunnerSendResponse,
        };

        if state.mason_send_anchors.contains_key(send) {
            return Some(MasonInboxAnchor::Proven);
        }
        let known_run = state
            .run_sends
            .iter()
            .find(|(_, recorded)| recorded.send_id == send)
            .map(|(run, _)| run)
            .or_else(|| {
                state
                    .run_causes
                    .iter()
                    .find_map(|(run, cause)| match cause {
                        LlmRunnerRunCause::Core { send_id }
                        | LlmRunnerRunCause::OtherSender { send_id }
                            if send_id == send =>
                        {
                            Some(run)
                        }
                        _ => None,
                    })
            });
        if let Some(run) = known_run {
            return Some(if state.mason_run_anchors.contains_key(run) {
                MasonInboxAnchor::Proven
            } else {
                MasonInboxAnchor::Run(run.clone())
            });
        }
        // A settled inbox receipt can outlive the missing run anchor. Read its
        // send identity without resending anything, including on older runners.
        let consumer = self.llm_runner_consumer_for_session(session).await.ok()?;
        let root = task_project_root(&self.ctx.project_root, task);
        if consumer.inbox_send_joined_step(&root, session, send) {
            return Some(MasonInboxAnchor::Proven);
        }
        let Some(LlmRunnerSendFollow::Reply(reply)) = crate::bus::broca_run_events::read_as(
            "inbox_anchor_repair",
            consumer.read_send_status_once(&root, session, None, send),
        )
        .await
        .ok()?
        else {
            return None;
        };
        match reply.delivered {
            Some(LlmRunnerDeliveredAs::Step) => {
                consumer.note_inbox_step_receipt(&root, session, send);
                Some(MasonInboxAnchor::Proven)
            }
            Some(LlmRunnerDeliveredAs::Turn) => match reply.response {
                LlmRunnerSendResponse::Active { run_id }
                | LlmRunnerSendResponse::Paused { run_id, .. }
                | LlmRunnerSendResponse::Finished { run_id, .. } => {
                    Some(MasonInboxAnchor::Run(run_id))
                }
                _ => None,
            },
            _ => None,
        }
    }

    pub async fn worker_liveness_recover_mason_reports(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) -> usize {
        let tasks = self.mason_report_recovery_tasks().await;
        let candidates = Self::mason_report_recovery_due_candidates(&tasks, now);
        self.worker_liveness_recover_mason_reports_from(ports, candidates, now)
            .await
    }

    pub async fn mason_report_recovery_tasks(&self) -> Vec<ManagerTaskRecord> {
        #[cfg(any(test, feature = "test-support"))]
        crate::worker_liveness::completion_sweep_reads::record_projection(&self.ctx.sqlite_path);
        let store = Arc::clone(&self.ctx.store);
        match tokio::task::spawn_blocking(move || {
            prefrontal_core::write_ledger::with_store_label(
                "drains:mason_report_recovery:projection",
                || store.list_mason_report_recovery_tasks(),
            )
        })
        .await
        {
            Ok(Ok(tasks)) => tasks,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            _ => Vec::new(),
        }
    }

    /// The running Broca Masons whose terminal report may still need recovering, oldest
    /// retry attempt first, selected from a hydrated task list or recovery projection.
    pub fn mason_report_recovery_candidates(tasks: &[ManagerTaskRecord]) -> Vec<ManagerTaskRecord> {
        Self::mason_report_recovery_select(tasks, |task| {
            Self::mason_report_candidate_key(task, &parse_llm_runner_run_state(task))
        })
    }

    fn mason_report_recovery_due_candidates(
        tasks: &[ManagerTaskRecord],
        now: i64,
    ) -> Vec<ManagerTaskRecord> {
        Self::mason_report_recovery_select(tasks, |task| {
            let Some(projection) = MasonReportProjection::read(task) else {
                return Self::mason_report_candidate_key(task, &parse_llm_runner_run_state(task));
            };
            if !projection.action_due(task, now) {
                return None;
            }
            Self::mason_report_candidate_key(task, &projection.state)
        })
    }

    fn mason_report_recovery_select(
        tasks: &[ManagerTaskRecord],
        key: impl Fn(&ManagerTaskRecord) -> Option<i64>,
    ) -> Vec<ManagerTaskRecord> {
        let mut keyed: Vec<_> = tasks
            .iter()
            .filter(|task| Self::can_recover_mason_reports(task))
            .filter_map(|task| key(task).map(|key| (key, task)))
            .collect();
        keyed.sort_by_key(|(key, _)| *key);
        keyed.into_iter().map(|(_, task)| task.clone()).collect()
    }

    fn can_recover_mason_reports(task: &ManagerTaskRecord) -> bool {
        worker_substrate(task).is_llm_runner()
            && task_has_commit_contract(task)
            && matches!(task.task_state.as_deref(), Some("running" | "starting"))
    }

    fn mason_report_candidate_key(
        task: &ManagerTaskRecord,
        state: &LlmRunnerRunState,
    ) -> Option<i64> {
        if broca_retry_wait_with_state(task, state).is_some()
            || (state.status_run_id().is_none() && state.queued_send_ids.is_empty())
        {
            return None;
        }
        let last_attempt = |run: &str| {
            state
                .mason_report_retries
                .get(run)
                .map_or(0, |r| r.last_attempt_at)
        };
        mason_report_runs(task, state)
            .map(last_attempt)
            .min()
            .or_else(|| {
                crate::finalization_contract::mason_submit_tool_offered_with_state(task, state)
                    .then(|| state.status_run_id().map_or(0, last_attempt))
            })
    }

    /// Skip loading the full task when no run needs polling and the projection
    /// proves there are no queued sends or inbox run anchors to reconcile first.
    pub fn mason_report_recovery_action_due(task: &ManagerTaskRecord, now: i64) -> bool {
        MasonReportProjection::read(task).is_none_or(|projection| projection.action_due(task, now))
    }

    /// Recover terminal reports for candidates chosen by
    /// [`Self::mason_report_recovery_candidates`]. Writes task state only when the list is
    /// non-empty.
    async fn worker_liveness_recover_mason_reports_from(
        &self,
        ports: &dyn WorkPorts,
        tasks: Vec<ManagerTaskRecord>,
        now: i64,
    ) -> usize {
        use prefrontal_core::write_ledger::{store_labelled, with_store_label};
        let mut completed = 0;
        // Unlike missed-event recovery, this pass must run even when a terminal control
        // marker is already present and ordinary progress writes keep the task row fresh.
        for projected in tasks.into_iter().take(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT) {
            let Ok(Some(mut task)) = self
                .worker_reads
                .by_id(&self.ctx.store, &projected.background_task_id)
            else {
                continue;
            };
            // Candidate reads can race a revival or completion. Recheck the complete
            // current record before following sends or adopting report anchors.
            if task.started_at.unwrap_or(task.time_created)
                > projected.started_at.unwrap_or(projected.time_created)
                || !Self::can_recover_mason_reports(&task.task)
                || Self::mason_report_candidate_key(&task.task, &task.state).is_none()
            {
                continue;
            }
            // A Pending receipt names no run. Let the shared ordered-delivery follower
            // resolve the send ID before selecting a report; never derive a run ID here.
            if !task.state.queued_send_ids.is_empty() {
                let Some(session) = task.session_id.as_deref() else {
                    continue;
                };
                let Ok(consumer) = self.llm_runner_consumer_for_session(session).await else {
                    continue;
                };
                let executor = self.llm_runner_effect_executor(consumer);
                if store_labelled(
                    "drains:mason_report_recovery:follow_queued_sends",
                    heap_future(|| executor.follow_queued_sends(session)),
                )
                .await
                .is_err()
                {
                    continue;
                }
                let Ok(Some(updated)) = self
                    .worker_reads
                    .by_id(&self.ctx.store, &task.background_task_id)
                else {
                    continue;
                };
                task = updated;
                if !task.state.queued_send_ids.is_empty() {
                    continue;
                }
            }
            store_labelled(
                "drains:mason_report_recovery:repair_anchors",
                self.repair_mason_inbox_run_anchors_with_state(&task.task, &task.state),
            )
            .await;
            let Some(mut fresh) = store_labelled(
                "drains:mason_report_recovery:prepare_report",
                self.prepare_mason_report_reading(&task),
            )
            .await
            else {
                continue;
            };
            let state = &fresh.state;
            if state.active_run_id.is_none()
                && state.status_run_id().is_some_and(|run| {
                    state.control_terminal_run_id.as_deref() == Some(run)
                        && state.mason_run_anchors.get(run).is_some_and(|at| {
                            crate::finalization_contract::mason_run_in_task_window(
                                &fresh, &state, run, *at,
                            )
                        })
                })
            {
                with_store_label("drains:mason_report_recovery:observe_terminal", || {
                    self.observe_mason_terminal_for_gate(ports, &fresh, now)
                });
            }
            let mut runs = state
                .mason_run_anchors
                .iter()
                .filter(|(run, at)| {
                    crate::finalization_contract::mason_run_in_task_window(
                        &fresh, &state, run, **at,
                    )
                })
                .map(|(run, _)| run.clone())
                .collect::<Vec<_>>();
            if runs.is_empty()
                && crate::finalization_contract::mason_submit_tool_offered_with_state(&fresh, state)
            {
                if let Some(run) = state.status_run_id() {
                    runs.push(run.to_owned());
                }
            }
            runs.sort_by_key(|run| state.status_run_id() == Some(run.as_str()));
            for run in runs {
                // Whether `fresh` was read after the last write of this run's turn.
                let mut current_read = false;
                let state = &fresh.state;
                let already_captured =
                    crate::finalization_contract::mason_report_captured(&fresh, &state, &run);
                if state.status_run_id() != Some(run.as_str()) && already_captured {
                    continue;
                }
                if !mason_report_poll_due(&fresh, state, &run, now) {
                    continue;
                }
                let tracked = state.mason_run_anchors.get(&run).is_some_and(|at| {
                    crate::finalization_contract::mason_run_in_task_window(
                        &fresh, &state, &run, *at,
                    )
                });
                if !tracked
                    && fresh
                        .session_id
                        .as_deref()
                        .is_some_and(|session| self.prompt_intent_pending_or_unreadable(session))
                {
                    continue;
                }
                if !tracked {
                    if !self
                        .update_mason_report_retry(
                            &fresh,
                            &run,
                            now,
                            MasonReportRetryEvent::Attempt,
                        )
                        .await
                    {
                        continue;
                    }
                    self.update_mason_report_retry(
                        &fresh,
                        &run,
                        now,
                        MasonReportRetryEvent::Failure("admission_window_unproven"),
                    )
                    .await;
                } else {
                    // Keep the attempt-window check before I/O, but only record an
                    // attempt separately when there is a report or failure to process.
                    let valid_window = self
                        .ctx
                        .store
                        .mason_report_retry(&fresh.background_task_id, &run)
                        .is_ok_and(|window| {
                            window.is_some_and(|(start, _)| {
                                start <= fresh.started_at.unwrap_or(fresh.time_created)
                            })
                        });
                    if !valid_window {
                        continue;
                    }
                    let snapshot = store_labelled(
                        "drains:mason_report_recovery:read_report",
                        heap_future(|| self.mason_run_report_snapshot(&fresh, &run)),
                    )
                    .await;
                    let active = snapshot
                        .as_ref()
                        .is_ok_and(|s| s.state == Some(LlmRunnerLineageRunState::Active));
                    if !active
                        && !self
                            .update_mason_report_retry(
                                &fresh,
                                &run,
                                now,
                                MasonReportRetryEvent::Attempt,
                            )
                            .await
                    {
                        continue;
                    }
                    match snapshot {
                        Ok(snapshot) => {
                            if let Some(updated) = store_labelled(
                                "drains:mason_report_recovery:capture_report",
                                self.persist_mason_report_reading(&fresh, &snapshot, now),
                            )
                            .await
                            {
                                fresh = updated;
                            }
                            let state = &fresh.state;
                            if crate::finalization_contract::mason_report_captured(
                                &fresh, &state, &run,
                            ) {
                                if !already_captured {
                                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: mason-report-recovered task_id={} run_id={run} task_window_start={} trigger=autonomous_recovery", fresh.background_task_id, fresh.started_at.unwrap_or(fresh.time_created));
                                }
                                self.update_mason_report_retry(
                                    &fresh,
                                    &run,
                                    now,
                                    MasonReportRetryEvent::Active,
                                )
                                .await;
                            } else if matches!(
                                snapshot.state,
                                Some(
                                    LlmRunnerLineageRunState::Active
                                        | LlmRunnerLineageRunState::Paused
                                        | LlmRunnerLineageRunState::Error
                                )
                            ) {
                                self.update_mason_report_retry(
                                    &fresh,
                                    &run,
                                    now,
                                    MasonReportRetryEvent::Active,
                                )
                                .await;
                            } else {
                                self.update_mason_report_retry(
                                    &fresh,
                                    &run,
                                    now,
                                    MasonReportRetryEvent::Failure("terminal_report_missing"),
                                )
                                .await;
                            }
                            let current = self
                                .worker_reads
                                .by_id(&self.ctx.store, &fresh.background_task_id)
                                .ok()
                                .flatten();
                            let read = current.is_some();
                            fresh = current.unwrap_or(fresh);
                            let state = &fresh.state;
                            if state.status_run_id() == Some(run.as_str())
                                && state.active_run_id.is_none()
                            {
                                if snapshot.state == Some(LlmRunnerLineageRunState::Completed) {
                                    with_store_label(
                                        "drains:mason_report_recovery:observe_terminal",
                                        || self.observe_mason_terminal_for_gate(ports, &fresh, now),
                                    );
                                }
                                if store_labelled(
                                    "drains:mason_report_recovery:apply_terminal",
                                    heap_future(|| {
                                        self.worker_liveness_apply_broca_terminal(
                                            ports, &fresh, &snapshot, now, false,
                                        )
                                    }),
                                )
                                .await
                                {
                                    completed += 1;
                                }
                            } else {
                                // Nothing was written since that read, so the end of
                                // this run's turn can use it instead of reading again.
                                current_read = read;
                            }
                        }
                        Err(reason) => {
                            self.update_mason_report_retry(
                                &fresh,
                                &run,
                                now,
                                MasonReportRetryEvent::Failure(reason),
                            )
                            .await;
                        }
                    }
                }
                if !current_read {
                    let Ok(Some(updated)) = self
                        .worker_reads
                        .by_id(&self.ctx.store, &fresh.background_task_id)
                    else {
                        break;
                    };
                    fresh = updated;
                }
                if fresh.task_state.as_deref() != Some("running") {
                    break;
                }
                let state = &fresh.state;
                if broca_retry_wait_with_state(&fresh, state).is_some() {
                    break;
                }
                if crate::finalization_contract::mason_report_fallback_with_state(&fresh, state)
                    && !state.mason_report_retries.values().any(|retry| {
                        retry.started_at >= fresh.started_at.unwrap_or(fresh.time_created)
                            && retry.nudged_at.is_some()
                    })
                {
                    let text = crate::finalization_contract::mason_nudge_text_with_state(
                        &fresh,
                        state,
                        &crate::finalization_contract::MasonContractFailure::MissingContract {
                            refusal: None,
                        },
                        parse_worktree(&fresh).as_ref(),
                        None,
                    );
                    if let (Some(session), Some(provider)) = (
                        fresh.session_id.as_deref(),
                        fresh.owner_provider_id.as_deref(),
                    ) {
                        // A worker holding a background research request answered its turn on
                        // purpose; the notice starts the next one, so no recovery reminder here
                        // and its retry marker stays unset for a later pass.
                        if !crate::awaited_work::holds_stall_reminders(
                            &self.ctx.store,
                            &fresh.background_task_id,
                            now,
                        ) && store_labelled(
                            "drains:mason_report_recovery:fallback_prompt",
                            self.send_worker_prompt(
                                ports,
                                session,
                                provider,
                                &text,
                                "mason-report-fallback",
                            ),
                        )
                        .await
                        {
                            self.update_mason_report_retry(
                                &fresh,
                                &run,
                                now,
                                MasonReportRetryEvent::LegacyNudged,
                            )
                            .await;
                        }
                    }
                }
                let Ok(Some(updated)) = self
                    .worker_reads
                    .by_id(&self.ctx.store, &fresh.background_task_id)
                else {
                    break;
                };
                fresh = updated;
                let state = &fresh.state;
                if crate::finalization_contract::mason_report_fallback_with_state(&fresh, state)
                    && state.active_run_id.is_none()
                    && state
                        .control_terminal_run_id
                        .as_deref()
                        .is_some_and(|run| state.status_run_id() == Some(run))
                    && state.queued_send_ids.is_empty()
                    && state.queued_submission_ids.is_empty()
                    && state.pending_steers.is_empty()
                {
                    if let Some(messages) = heap_future(|| self.liveness_transcript(&fresh)).await {
                        if crate::worker_liveness::service_items::run_declaration_block_with_state(
                            &fresh, state, &messages,
                        )
                        .is_some()
                            && matches!(
                                store_labelled(
                                    "drains:mason_report_recovery:check_contract",
                                    heap_future(|| self.check_finalization_contract(
                                        ports,
                                        fresh.session_id.as_deref().unwrap_or_default(),
                                        &messages
                                    ))
                                )
                                .await,
                                ContractCheck::Satisfied
                            )
                        {
                            if let (Some(session), Some(provider)) = (
                                fresh.session_id.as_deref(),
                                fresh.owner_provider_id.as_deref(),
                            ) {
                                if store_labelled(
                                    "drains:mason_report_recovery:complete",
                                    heap_future(|| {
                                        self.run_completion_path(
                                            ports,
                                            session,
                                            provider,
                                            &messages,
                                            CompletionFreshness::broca_terminal(&fresh),
                                        )
                                    }),
                                )
                                .await
                                .unwrap_or(false)
                                {
                                    completed += 1;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        completed
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn worker_liveness_recover_broca_terminal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> bool {
        let Some((fresh, snapshot)) = self.broca_missed_terminal_probe(ports, task, now).await
        else {
            return false;
        };
        self.worker_liveness_apply_broca_terminal(ports, &fresh, &snapshot, now, false)
            .await
    }

    /// Ask Broca whether a quiet run ended (see `llm_runner_probe_missed_terminal`), returning the
    /// task row and run status to settle when it did.
    pub async fn broca_missed_terminal_probe(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<(ManagerTaskRecord, LlmRunnerStatusSnapshot)> {
        if !worker_substrate(task).is_llm_runner() {
            return None;
        }
        let session_id = task.session_id.as_deref()?;
        match self
            .llm_runner_probe_missed_terminal(ports, task, session_id, now, false)
            .await
        {
            Ok(observed) => observed,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: broca-missed-terminal-backstop task_id={} error={error:?}", task.background_task_id);
                None
            }
        }
    }

    pub async fn broca_terminal_recovery_task(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
    ) -> Option<ManagerTaskRecord> {
        // Without a session there is nothing newer to look for; settle as before.
        let Some(session) = task.session_id.as_deref() else {
            return Some(task.clone());
        };
        let recorded = self
            .worker_reads
            .for_task(task)
            .map(|reading| reading.state.status_run_id().map(str::to_owned))
            .unwrap_or_else(|| {
                parse_llm_runner_run_state(task)
                    .status_run_id()
                    .map(str::to_owned)
            });
        // A refused admission has a run id even though it never started. Its
        // status must not settle a retry that already owns the worker session.
        #[cfg(any(test, feature = "test-support"))]
        let scripted = self.llm_runner_status_override.lock().unwrap().clone();
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted: Option<LlmRunnerStatusSnapshot> = None;
        let read = match scripted {
            Some(scripted) => Some(scripted),
            None => match self.llm_runner_consumer_for_session(session).await {
                Ok(consumer) => crate::bus::broca_run_events::read_as(
                    "terminal_recovery",
                    consumer.status_snapshot(
                        &task_project_root(&self.ctx.project_root, task),
                        session,
                        None,
                    ),
                )
                .await
                .ok(),
                Err(_) => None,
            },
        };
        let session_status = match read {
            Some(status) => status,
            // Test runners that script no session status: a real runner would
            // report the same ended run the snapshot describes.
            None if crate::test_mode::active() => snapshot.clone(),
            // A runner core can't reach or read right now: try again on a later pass.
            None => return None,
        };
        // The session read awaits transport. Re-read the task so a newer send
        // admitted during that read also prevents applying the older snapshot.
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        let fresh = self
            .worker_reads
            .by_id(&self.ctx.store, &task.background_task_id)
            .ok()
            .flatten()?;
        if fresh.session_id.as_deref() != Some(session)
            || !matches!(fresh.task_state.as_deref(), Some("running" | "starting"))
        {
            return None;
        }
        let state = &fresh.state;
        if matches!(
            session_status.state,
            Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
        ) {
            if let Some(live) = session_status.run_id.as_deref() {
                // If the task still points to the run we read, update it to the
                // live run. Do not replace a run admitted after this read began.
                if state.status_run_id() == recorded.as_deref() {
                    // The write starts from the stored document, not the shared decode.
                    let mut state = parse_llm_runner_run_state(&fresh);
                    if state.current_run_id() != Some(live) {
                        state.abort_initiated = false;
                    }
                    state.active_run_id = Some(live.into());
                    state.latest_run_id = Some(live.into());
                    state.anchor_live_mason_run(&fresh, live);
                    self.ctx
                        .store
                        .set_task_substrate_run_json(
                            &fresh.background_task_id,
                            Some(&serde_json::to_string(&state).ok()?),
                            now_ms(),
                        )
                        .ok()?;
                }
            }
            return None;
        }
        // The session is not live. Refuse only on positive evidence that the
        // ended snapshot belongs to an older run than the task's current one.
        // Rows or snapshots without a run id settle as they always have.
        if let (Some(ended), Some(current)) = (snapshot.run_id.as_deref(), state.current_run_id()) {
            if ended != current {
                return None;
            }
        }
        Some(fresh.task.clone())
    }

    /// Settle a Broca run that ended without the task reaching a terminal state.
    ///
    /// With `hold_unconfirmed_steers`, a completed run whose pending steer still carries a
    /// failed delivery confirmation after the read-only follow is not completed: the steer
    /// may or may not have reached the worker, so the task stays running and the parent is
    /// told why. The status poll asks for this; the silence backstop and pause do not.
    pub async fn worker_liveness_apply_broca_terminal(
        &self,
        ports: &dyn WorkPorts,
        fresh: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
        hold_unconfirmed_steers: bool,
    ) -> bool {
        let Some(session_id) = fresh.session_id.as_deref() else {
            return false;
        };
        if self.follow_vault_error_status(session_id, snapshot).await {
            return false;
        }
        if self.worker_is_paused(&fresh.background_task_id)
            && (snapshot.state != Some(LlmRunnerLineageRunState::Completed)
                || !self.owner_pause_has_run_to_settle(&fresh.background_task_id))
        {
            return false;
        }
        let state = parse_llm_runner_run_state(&fresh);
        let reason = if state.control_terminal_run_id.as_deref() == snapshot.run_id.as_deref() {
            "terminal_report_recovered"
        } else {
            "control_event_missing"
        };
        eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: broca-terminal-recovery task_id={} session_id={session_id} run_id={} state={:?} reason={reason}",
            fresh.background_task_id, snapshot.run_id.as_deref().unwrap_or_default(), snapshot.state);
        let completed = snapshot.state == Some(LlmRunnerLineageRunState::Completed);
        let ended = crate::llm_runner_consumer::run_state_has_ended(snapshot.state);
        if !ended {
            return false;
        }
        let skip = |why: &str| {
            eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: broca-terminal-recovery task_id={} run_id={} outcome=skipped reason={why}",
            fresh.background_task_id, snapshot.run_id.as_deref().unwrap_or_default())
        };
        let Some(current) = self.broca_terminal_recovery_task(fresh, snapshot).await else {
            skip("session_live_or_newer_run");
            return false;
        };
        let fresh = &current;
        let refreshed;
        let fresh = if !parse_llm_runner_run_state(fresh).pending_steers.is_empty() {
            // An ended run cannot consume more steers. Settle delivered receipts;
            // preserve unlanded steers for the continuation unless the task completed.
            match self.llm_runner_consumer_for_session(session_id).await {
                Ok(consumer) => {
                    let executor = self.llm_runner_effect_executor(consumer);
                    let result = if completed { executor.follow_ended_run_steers(session_id).await }
                        else { executor.follow_noncompleted_run_steers(session_id).await };
                    if let Err(error) = result {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: ended-run steer follow task_id={} error={error}", fresh.background_task_id);
                    }
                }
                Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: ended-run steer follow task_id={} error={error:?}", fresh.background_task_id),
            }
            let Ok(Some(task)) = self.ctx.store.get_task(&fresh.background_task_id) else {
                return false;
            };
            refreshed = task;
            &refreshed
        } else {
            fresh
        };
        let state = parse_llm_runner_run_state(fresh);
        if completed
            && hold_unconfirmed_steers
            && state.pending_steers.iter().any(|(id, pending)| {
                pending.confirmation_error.is_some()
                    && !state.unknown_send_ids.contains(id)
                    && !pending.request["send_id"]
                        .as_str()
                        .is_some_and(|send| state.unknown_send_ids.contains(send))
            })
        {
            // Delivery of this steer is still unconfirmed: Broca's send status did not settle
            // it, and the earlier transcript check recorded in `confirmation_error` failed.
            // Completing now could drop it silently, while replaying it could repeat it, so
            // keep the task running and record a stall episode naming the steer.
            let status =
                crate::llm_runner_consumer::map_status_snapshot(snapshot, state.abort_initiated);
            let observation =
                BrocaStallObservation::from_status(fresh, status, Some(snapshot), now);
            heap_future(|| self.observe_broca_episode(ports, fresh, observation, now)).await;
            return false;
        }
        // An ended run is held only by core's own next-turn work. Steers that were
        // admitted into it, and Broca's list of steers it did not deliver, describe a
        // run that is over; they never stop its declared delivery from being recorded.
        let held = state.holds_ended_run();
        // Steer reconciliation can admit a continuation, so the task may now
        // name a newer run than the snapshot. Then the snapshot is stale: stop.
        // When either side has no run id, the ended-run record can't be tied to
        // a run, so settle from the task as read.
        let recorded = self
            .record_broca_ended_recovery(fresh, snapshot, held, now)
            .await;
        let stale = recorded.is_none()
            && snapshot.run_id.is_some()
            && self
                .ctx
                .store
                .get_task(&fresh.background_task_id)
                .ok()
                .flatten()
                .is_none_or(|now_task| {
                    parse_llm_runner_run_state(&now_task)
                        .current_run_id()
                        .is_some_and(|current| Some(current) != snapshot.run_id.as_deref())
                });
        if stale {
            skip("snapshot_older_than_current_run");
            return false;
        }
        let fresh = recorded.as_ref().unwrap_or(fresh);
        let state = parse_llm_runner_run_state(fresh);
        if held {
            if crate::finalization_contract::mason_submission_report(fresh)
                .is_some_and(|report| report.submitted_reply().is_some())
            {
                self.retry_completion(fresh, RetryWhen::RunDelivery);
            }
            // Record why this pass did not act, so a run that stays held shows in the log.
            eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: broca-terminal-recovery task_id={} run_id={} outcome=held reason=pending_delivery",
                fresh.background_task_id, snapshot.run_id.as_deref().unwrap_or_default());
            if state
                .current_ended_run()
                .and_then(|ended| ended.held_since_ms)
                .is_some_and(|since| now.saturating_sub(since) > 10 * 60_000)
            {
                let observation = BrocaStallObservation::held_ended_run(
                    snapshot.run_id.as_deref().unwrap_or_default(),
                );
                heap_future(|| self.observe_broca_episode(ports, fresh, Some(observation), now))
                    .await;
            }
            return false;
        }
        let provider = fresh.owner_provider_id.as_deref().unwrap_or_default();
        let status =
            crate::llm_runner_consumer::map_status_snapshot(&snapshot, state.abort_initiated);
        if let CanonicalStatus::Terminal { kind } = status {
            let terminal_ports = ports.clone_work_ports();
            if !self
                .handle_broca_terminal_status(ports, &fresh, session_id, provider, &snapshot, now)
                .await
            {
                self.route_terminal_status(terminal_ports, session_id, provider, kind)
                    .await;
            }
            return self
                .ctx
                .store
                .get_task(&fresh.background_task_id)
                .ok()
                .flatten()
                .is_some_and(|task| task.task_state.as_deref() == Some("completed"));
        }
        if status != CanonicalStatus::Idle {
            skip(&format!("status_not_idle:{status:?}"));
            return false;
        }
        let Some(messages) = self.unconditional_completion_sweep_transcript(fresh).await else {
            skip("transcript_unavailable");
            return false;
        };
        let declaration = if completed {
            latest_run_declaration_block(fresh, &messages)
        } else {
            run_declaration_block(fresh, &messages)
        };
        if declaration.is_none() {
            skip("declaration_missing");
            return false;
        }
        match self
            .check_finalization_contract(ports, session_id, &messages)
            .await
        {
            ContractCheck::Satisfied | ContractCheck::NotApplicable => {}
            ContractCheck::Unknown => {
                skip("contract_unconfirmed");
                return false;
            }
            ContractCheck::ImmediateTerminal { reason, .. } => {
                skip(&format!("contract_terminal:{reason:?}"));
                return false;
            }
            ContractCheck::Failed { kind, .. } => {
                skip(&format!("contract_{kind}"));
                return false;
            }
        }
        if self.worker_is_paused(&fresh.background_task_id) {
            // A natural finish wins the stop race only with an acceptable delivery.
            // Ending a turn on a parent ask or without a declaration keeps the hold.
            if !self.owner_pause_has_run_to_settle(&fresh.background_task_id)
                || !matches!(
                    self.session_awaiting_parent(session_id),
                    AwaitingCheck::NotAwaiting
                )
                || self
                    .ctx
                    .store
                    .end_task_pause(&fresh.background_task_id, "completed_before_pause", now)
                    .is_err()
            {
                return false;
            }
        }
        // A completed run.status reply proves the run ended even when transcript messages
        // have no completion timestamp. The completion claim still checks unanswered questions,
        // records the declared delivery and rejects task-row writes made after this observation.
        let completed = self
            .run_completion_path(
                ports,
                session_id,
                provider,
                &messages,
                CompletionFreshness::broca_terminal(fresh),
            )
            .await;
        if !matches!(completed, Ok(true)) {
            skip(&format!("completion_not_claimed:{completed:?}"));
        }
        completed.unwrap_or(false)
    }

    pub(crate) async fn reconcile_submitted_awaited_work(
        &self,
        task: &ManagerTaskRecord,
        state: &LlmRunnerRunState,
        session_id: &str,
        messages: &[CanonicalMessage],
    ) -> Option<i64> {
        use crate::llm_runner_consumer::{finish_read_pages, READ_LIMIT};

        let (_, run_id, report) =
            crate::finalization_contract::mason_submission_report_with_time(task, state)?;
        report.submitted_reply()?;
        let id = &task.background_task_id;
        let started_at = task.started_at.unwrap_or(task.time_created);
        let turn_at = crate::awaited_work::worker_turn_watermark(messages).filter(|&at| {
            matches!(
                self.ctx
                    .store
                    .has_late_worker_result_receipts(id, started_at, at),
                Ok(true)
            )
        });
        let check_run_start = report.mode.as_deref() == Some("submit_tool")
            && state.current_run_id() == Some(run_id.as_str())
            && matches!(
                self.ctx.store.has_supersedable_worker_results(id, now_ms()),
                Ok(true)
            );
        // Late results whose steer went unconfirmed hold this delivery until the
        // transcript, now that the run has ended, shows whether the worker saw them.
        let unconfirmed = self
            .ctx
            .store
            .inbox_unconfirmed_worker_result_sends(id)
            .unwrap_or_default();
        if turn_at.is_none() && !check_run_start && unconfirmed.is_empty() {
            return None;
        }
        let consumer = self
            .llm_runner_consumer_for_session(session_id)
            .await
            .ok()?;
        let root = task_project_root(&self.ctx.project_root, task);
        // The default read omits send IDs and acceptance times. Request them
        // for both standalone notices and notices carried in a tool result.
        let read_page = |from| consumer.read_page_with_facts(&root, session_id, from, READ_LIMIT);
        // A stuck read must not stall the completion path; a timeout counts as
        // a failed read, which settles nothing.
        let page = tokio::time::timeout(SUBMITTED_TRANSCRIPT_READ_TIMEOUT, async {
            let first = read_page(0).await?;
            finish_read_pages(first, 0, read_page).await
        })
        .await
        .ok()?
        .ok()?;
        if !unconfirmed.is_empty() {
            crate::awaited_work::unconfirmed_results::settle_from_transcript(
                &self.ctx.store,
                &unconfirmed,
                &page,
                now_ms(),
                self.catalog_policy.get().is_some(),
            );
        }
        if let Some(turn_at) = turn_at {
            let mut receipts = crate::awaited_work::before_mason_submit(&page, &run_id, turn_at);
            // An inbox idle wake delivers its result in the prompt of a new run.
            // A delayed receipt can be newer than that run's worker turn even
            // though the result was already in its input.
            let state = parse_llm_runner_run_state(task);
            if let Some((send, opened_at)) = state.current_run_id().and_then(|current| {
                let send = state.send_for_run(&root, session_id, current)?;
                let opened_at =
                    crate::awaited_work::worker_run_opened_at(&page, current, started_at)?;
                let attempt = self
                    .ctx
                    .store
                    .inbox_send_metadata(&send.send_id)
                    .ok()
                    .flatten()?;
                (attempt.delivery_mode
                    == prefrontal_core_store::awaited_work::delivery::IDLE_RESULT_TURN_MODE
                    && opened_at < turn_at)
                    .then_some((send, opened_at))
            }) {
                receipts.push((&send.send_id, opened_at));
            }
            if !receipts.is_empty() {
                let _ = self
                    .ctx
                    .store
                    .repair_worker_result_receipts(id, session_id, started_at, &receipts);
            }
        }
        // Task-window anchors group all turns in one attempt; they do not say
        // when this turn started. Use Broca's run-bound opener, not a later
        // message, the time Core polled the report, or an earlier run's submit.
        check_run_start
            .then(|| crate::awaited_work::worker_run_opened_at(&page, &run_id, started_at))
            .flatten()
    }

    /// The inbox owns results that have not landed; the follow-up never resends
    /// an inbox item. Its effect intent records the exact batch covered by the turn.
    pub(crate) async fn settle_or_wake_late_awaited_work(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session: &str,
        provider: &str,
        decision_watermark: i64,
        submitted_run_start: Option<i64>,
    ) -> Result<LateWorkCompletion, ManagerOpError> {
        let store = self.ctx.store.as_ref();
        let id = &task.background_task_id;
        let window = task.started_at.unwrap_or(task.time_created);
        let state = parse_llm_runner_run_state(task);
        let Some(run) = state.current_run_id() else {
            return Ok(LateWorkCompletion::Ready);
        };
        let decode_results = |effect: &prefrontal_core::effects::types::EffectIntent| {
            let payload: Value = serde_json::from_str(&effect.payload_json).ok()?;
            (effect.task_id.as_deref() == Some(id.as_str())
                && effect.target_session.as_deref() == Some(session)
                && payload["awaited_work_task_window"].as_i64() == Some(window))
            .then(|| {
                serde_json::from_value::<Vec<LandedWorkerResult>>(
                    payload["awaited_work_results"].clone(),
                )
                .ok()
            })?
        };
        let get_effect = |key: &str| {
            store
                .get_intent(key)
                .map_err(|e| ManagerOpError::store(e.to_string()))
        };
        let store_err =
            |e: prefrontal_core_store::CoreStoreError| ManagerOpError::store(e.to_string());
        let send_id = state
            .run_sends
            .get(run)
            .map(|send| send.send_id.as_str())
            .or_else(|| match state.run_cause(run)? {
                crate::llm_runner_consumer::LlmRunnerRunCause::Core { send_id } => {
                    Some(send_id.as_str())
                }
                _ => None,
            });
        if let Some(key) = send_id.filter(|key| key.starts_with(AWAITED_WORK_FOLLOWUP_PREFIX)) {
            if let Some(results) = get_effect(key)?.as_ref().and_then(decode_results) {
                store
                    .settle_landed_worker_results(id, session, window, &results, decision_watermark)
                    .map_err(store_err)?;
            }
        }
        let key = format!(
            "{AWAITED_WORK_FOLLOWUP_PREFIX}{:x}",
            Sha256::digest(json!([id, session, window, run]).to_string())
        );
        if let Some(effect) = get_effect(&key)? {
            if matches!(
                effect.status,
                EffectStatus::NotSent | EffectStatus::Terminal | EffectStatus::Superseded
            ) && decode_results(&effect).is_some()
            {
                return Ok(LateWorkCompletion::FollowupUnavailable);
            }
            return Ok(LateWorkCompletion::Held(RetryWhen::AwaitedFollowup(key)));
        }
        if store
            .awaited_work_is_open_or_undelivered(id, submitted_run_start)
            .map_err(store_err)?
        {
            return Ok(LateWorkCompletion::Held(RetryWhen::AwaitedDelivery(
                submitted_run_start,
            )));
        }
        let results = store
            .unconsumed_landed_worker_results(id)
            .map_err(store_err)?;
        if results.is_empty() {
            return Ok(LateWorkCompletion::Ready);
        }
        if self.worker_is_paused(id)
            || !matches!(
                self.session_awaiting_parent(session),
                AwaitingCheck::NotAwaiting
            )
            || !matches!(store.task_has_unanswered_held_worker_ask(id), Ok(false))
        {
            return Ok(LateWorkCompletion::Waiting);
        }
        let mut payload = crate::worker_liveness::service_items::worker_nudge_payload(
            task, session, "Results of background work you started arrived after you submitted your result; they are attached. Read them. If they change your work or your report, make the changes and call submit_result again. If they change nothing, end your turn: your earlier result stands.",
        ).map_err(|e| ManagerOpError::executor(e.to_string()))?;
        payload["broca_automatic_prompt"] = json!(true);
        payload["awaited_work_task_window"] = json!(window);
        payload["awaited_work_results"] = json!(results);
        let outcome = heap_future(|| {
            ports.dispatch_effect(
                provider,
                EffectDispatchInput {
                    effect_id: key.clone(),
                    task_id: Some(id.clone()),
                    effect_type: "prompt_session".into(),
                    target_session: Some(session.into()),
                    owner_provider: provider.into(),
                    transport: Some("in_process".into()),
                    payload,
                    reconcile_deadline: Some(now_ms().saturating_add(
                        crate::task_lifecycle::work_launch_items::INITIAL_PROMPT_RECONCILE_DEADLINE_MS,
                    )),
                },
            )
        })
        .await;
        if matches!(
            outcome,
            Ok(DispatchOutcome::Result { .. }
                | DispatchOutcome::OutcomeUnknown
                | DispatchOutcome::WaitingOnRun { .. })
        ) {
            return Ok(LateWorkCompletion::Held(RetryWhen::AwaitedFollowup(key)));
        }
        // A refusal that admitted nothing cannot start a turn. An unknown
        // outcome stays owned by the journal above, never by a second send.
        if let Some(effect) = get_effect(&key)? {
            if !matches!(
                effect.status,
                EffectStatus::NotSent | EffectStatus::Terminal | EffectStatus::Superseded
            ) {
                return Ok(LateWorkCompletion::Held(RetryWhen::AwaitedFollowup(key)));
            }
        }
        Ok(LateWorkCompletion::FollowupUnavailable)
    }

    pub async fn record_broca_ended_recovery(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        held: bool,
        now: i64,
    ) -> Option<ManagerTaskRecord> {
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        let fresh = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .ok()
            .flatten()?;
        let mut state = parse_llm_runner_run_state(&fresh);
        if fresh.session_id != task.session_id
            || !matches!(fresh.task_state.as_deref(), Some("running" | "starting"))
            || state.current_run_id() != snapshot.run_id.as_deref()
        {
            return None;
        }
        state.observe_ended_run(snapshot, now);
        state.observe_run(
            snapshot.run_id.as_deref()?,
            snapshot
                .state
                .map(crate::harness_attach::map_llm_runner_lineage),
        );
        if let Some(ended) = state.ended_run.as_mut() {
            if held {
                ended.held_since_ms.get_or_insert(now);
                ended.hold_reason = Some("pending delivery".into());
            } else {
                ended.held_since_ms = None;
                ended.hold_reason = None;
            }
        }
        self.ctx
            .store
            .set_task_substrate_run_json(
                &fresh.background_task_id,
                Some(&serde_json::to_string(&state).ok()?),
                now,
            )
            .ok()?;
        self.ctx
            .store
            .get_task(&fresh.background_task_id)
            .ok()
            .flatten()
    }

    pub fn broca_mason_plan_confirmation_expired(task: &ManagerTaskRecord, now: i64) -> bool {
        let state = parse_llm_runner_run_state(task);
        let runner_wait = state.first_send_runner_wait();
        matches!(task.task_state.as_deref(), Some("running" | "starting"))
            && state.plan.is_some()
            && runner_wait.is_none_or(|wait| wait.wait.is_none())
            && crate::llm_runner_consumer::refused_send::first_send_vault_retry_at(task).is_none()
            && crate::llm_runner_consumer::refused_send::waiting_account(task, None).is_none()
            && crate::llm_runner_consumer::mason_plan_wake_refusal(task, None).is_some()
            && now
                .saturating_sub(task.started_at.unwrap_or(task.time_created))
                .saturating_sub(crate::task_lifecycle::runner_wait::plan_paused_ms(task))
                .saturating_sub(runner_wait.map_or(0, |wait| wait.paused_ms))
                >= 5 * 60_000
    }

    /// Fail a Mason launch whose first send never confirmed a loaded plan. `early` is
    /// the probe's finding that ends it before the five-minute deadline: `Failed`
    /// carries its own reason, and `NeverReachedBroca` is described from the recorded
    /// first-send failure and the probe's answers. Without `early`, the deadline must
    /// have passed, and the reason reports the same recorded failure and answers.
    pub async fn worker_liveness_fail_unconfirmed_mason_plan(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        now: i64,
        early: Option<crate::llm_runner_consumer::first_send_probe::FirstSendProbeOutcome>,
    ) {
        if self.runner_outage_for_task(task) {
            return;
        }
        use crate::llm_runner_consumer::first_send_probe::{
            first_send_unconfirmed, unconfirmed_first_send_reason, FirstSendProbeOutcome,
        };
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let guard = lock.lock().await;
        let Ok(Some(fresh)) = self.ctx.store.get_task(&task.background_task_id) else {
            return;
        };
        let reason = match early {
            None if Self::broca_mason_plan_confirmation_expired(&fresh, now) => {
                unconfirmed_first_send_reason(
                    &fresh,
                    "no plan was confirmed within five minutes of launch",
                )
            }
            Some(FirstSendProbeOutcome::NeverReachedBroca) if first_send_unconfirmed(&fresh) => {
                let elapsed = now
                    .saturating_sub(fresh.started_at.unwrap_or(fresh.time_created))
                    .max(0)
                    / 1000;
                unconfirmed_first_send_reason(&fresh, &format!(
                    "the send never reached the runner, so the launch failed {elapsed}s after it started, not at five minutes"))
            }
            Some(FirstSendProbeOutcome::Failed(reason)) if first_send_unconfirmed(&fresh) => reason,
            _ => return,
        };
        // Baseline writes share the send lock but do not advance row_version. Keep the
        // lock through the terminal CAS so a late confirmed admission cannot be killed.
        let terminal = self
            .finalize_terminal_durable_at_row_version(
                ports,
                &fresh,
                TaskTransitionEvent::SessionError,
                "plan_baseline_unconfirmed",
                Some(reason),
                false,
                false,
                false,
                Some(fresh.row_version),
                false,
            )
            .await;
        drop(guard);
        match terminal {
            Ok(Some(tail)) => {
                self.release_pool_session(&fresh).await;
                self.run_terminal_tail(ports, tail).await;
            }
            Ok(None) => {}
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] unconfirmed-mason-plan task_id={} error={error:?}",
                fresh.background_task_id
            ),
        }
    }

    /// Refresh only tasks selected for a launch/report action. Unrelated rows retain
    /// the pass's initial consistency point; each action still checks current truth.
    pub fn worker_liveness_refresh_completion_sweep_tasks(
        &self,
        tasks: &mut Vec<ManagerTaskRecord>,
        task_ids: &[String],
    ) -> ManagerStoreResult<()> {
        for task_id in task_ids {
            let current = self.ctx.store.get_task(task_id)?;
            let Some(index) = tasks
                .iter()
                .position(|task| task.background_task_id == *task_id)
            else {
                continue;
            };
            match current {
                Some(task)
                    if task.recovery_state != "terminal"
                        && !matches!(
                            task.task_state.as_deref(),
                            None | Some("completed" | "error" | "cancelled" | "interrupt")
                        ) =>
                {
                    tasks[index] = task;
                }
                _ => {
                    tasks.remove(index);
                }
            }
        }
        Ok(())
    }

    pub async fn worker_liveness_completion_sweep_preamble(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) -> (usize, ManagerStoreResult<Vec<ManagerTaskRecord>>) {
        // An ambiguous first-send receipt can move a Mason to running without a run ID
        // or loaded-plan baseline. The terminal backstop requires a run ID, and the
        // transcript sweep cannot recover a worker that never produced a message.
        // Use the launch age, not time_updated: status polls must not renew this wait.
        //
        // Use one hydrated snapshot for all three selectors. Candidate presence is
        // not a mutation: reread only selected tasks after launch/report recovery,
        // so changed run/heartbeat/retry facts reach the next selector without
        // hydrating every unrelated task again.
        let mut shared_tasks = self.worker_liveness_non_terminal_tasks().await;
        let initial_read_failed = shared_tasks.is_err();
        if let Err(error) = &shared_tasks {
            eprintln!("[{PREFRONTAL_MODULE_ID}] unconfirmed-mason-plan task_list_error={error}");
        }
        let mut unconfirmed: Vec<ManagerTaskRecord> = shared_tasks
            .iter()
            .flatten()
            .filter(|task| Self::broca_mason_plan_confirmation_expired(task, now))
            .cloned()
            .collect();
        unconfirmed.sort_by_key(|task| task.started_at.unwrap_or(task.time_created));
        unconfirmed.truncate(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT);
        for task in &unconfirmed {
            self.worker_liveness_fail_unconfirmed_mason_plan(ports, task, now, None)
                .await;
        }
        if let Ok(tasks) = &mut shared_tasks {
            let ids = unconfirmed
                .iter()
                .map(|task| task.background_task_id.clone())
                .collect::<Vec<_>>();
            if let Err(error) = self.worker_liveness_refresh_completion_sweep_tasks(tasks, &ids) {
                shared_tasks = Err(error);
            }
        }
        let mut report_candidates = match &shared_tasks {
            Ok(tasks) => Self::mason_report_recovery_candidates(tasks),
            Err(_) => Self::mason_report_recovery_due_candidates(
                &self.mason_report_recovery_tasks().await,
                now,
            ),
        };
        report_candidates.truncate(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT);
        let report_ids = report_candidates
            .iter()
            .map(|task| task.background_task_id.clone())
            .collect::<Vec<_>>();
        // Report recovery contains terminal/fallback branches even for legacy workers
        // that skip it. Construct it off-stack so they do not inherit those poll frames.
        let completed = heap_future(|| {
            self.worker_liveness_recover_mason_reports_from(ports, report_candidates, now)
        })
        .await;
        if let Ok(tasks) = &mut shared_tasks {
            if let Err(error) =
                self.worker_liveness_refresh_completion_sweep_tasks(tasks, &report_ids)
            {
                shared_tasks = Err(error);
            }
        }
        // Preserve the independent recovery reads when the initial list was unreadable.
        // A failed selected-task refresh instead fails closed for terminal probing.
        if initial_read_failed {
            shared_tasks = self.worker_liveness_non_terminal_tasks().await;
        }
        (completed, shared_tasks)
    }

    fn next_unconditional_completion_sweep_page(
        &self,
        cutoff: i64,
    ) -> ManagerStoreResult<Vec<ManagerTaskRecord>> {
        let mut cursor = self.unconditional_completion_sweep_cursor.lock().unwrap();
        let list = |after| {
            self.ctx.store.list_stale_completion_sweep_candidates_after(
                cutoff,
                UNCONDITIONAL_COMPLETION_SWEEP_LIMIT,
                after,
            )
        };
        let mut tasks = list(cursor.as_ref().map(|(time, id)| (*time, id.as_str())))?;
        if tasks.is_empty() && cursor.is_some() {
            tasks = list(None)?;
        }
        // Advance past the last listed row even if it is skipped without a store write.
        *cursor = if tasks.len() == UNCONDITIONAL_COMPLETION_SWEEP_LIMIT {
            tasks
                .last()
                .map(|task| (task.time_updated, task.background_task_id.clone()))
        } else {
            None
        };
        Ok(tasks)
    }

    pub async fn worker_liveness_run_unconditional_completion_sweep(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) -> usize {
        let (mut completed, broca_read) = self
            .worker_liveness_completion_sweep_preamble(ports, now)
            .await;
        // Status polling and progress writes can keep time_updated fresh forever. Select
        // nonterminal Broca tasks with a status run ID independently of the transcript sweep's
        // stale-row cutoff. A terminal control event only requests reconciliation; it does not
        // prove finalization succeeded.
        let broca_tasks = broca_read.unwrap_or_else(|error| {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: broca-missed-terminal-backstop task_list_error={error}");
            Vec::new()
        });
        let mut keyed: Vec<_> = broca_tasks
            .into_iter()
            .filter(|task| {
                worker_substrate(task).is_llm_runner()
                    && matches!(task.task_state.as_deref(), Some("running" | "starting"))
            })
            .filter_map(|task| {
                let state = parse_llm_runner_run_state(&task);
                state.status_run_id()?;
                let last = state
                    .last_control_event_at
                    .unwrap_or(task.started_at.unwrap_or(task.time_created))
                    .max(state.last_terminal_probe_at.unwrap_or(0));
                (now.saturating_sub(last) >= TERMINAL_BACKSTOP_SILENCE_MS).then_some((last, task))
            })
            .collect();
        keyed.sort_by_key(|(last, _)| *last);
        let broca_tasks: Vec<_> = keyed
            .into_iter()
            .take(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT)
            .map(|(_, task)| task)
            .collect();
        // Broca status reads for the whole batch run at once; each ended run is then settled one
        // task at a time, in the order above.
        let broca_probes = probe_liveness_concurrently(&broca_tasks, |task| {
            self.broca_missed_terminal_probe(ports, task, now)
        })
        .await;
        for (fresh, snapshot) in broca_probes.into_iter().flatten() {
            if self
                .worker_liveness_apply_broca_terminal(ports, &fresh, &snapshot, now, false)
                .await
            {
                completed += 1;
            }
        }
        let cutoff = now.saturating_sub(UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS);
        let tasks = match self.next_unconditional_completion_sweep_page(cutoff) {
            Ok(tasks) => tasks,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep summary candidates=0 swept_completed=0 skipped=0 error={error}"
                );
                return completed;
            }
        };
        let candidate_count = tasks.len();
        let mut skipped = 0usize;
        let mut nudged = 0usize;
        let mut readable = Vec::new();
        for task in tasks {
            let task_id = task.background_task_id.as_str();
            if self.worker_is_paused(task_id) || self.runner_outage_for_task(&task) {
                skipped += 1;
                continue;
            }
            if task
                .session_id
                .as_deref()
                .filter(|id| !id.trim().is_empty())
                .is_none()
            {
                skipped += 1;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=missing_session"
                );
                continue;
            }
            readable.push(task);
        }
        // The first transcript read for every candidate runs at once; each candidate is then
        // handled one at a time below, and re-reads its transcript before any claim.
        let first_transcripts = probe_liveness_concurrently(&readable, |task| {
            self.unconditional_completion_sweep_transcript(task)
        })
        .await;
        for (task, first_messages) in readable.into_iter().zip(first_transcripts) {
            let task_id = task.background_task_id.as_str();
            let session_id = task.session_id.as_deref().unwrap_or_default();
            let Some(first_messages) = first_messages else {
                skipped += 1;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=transcript_unavailable"
                );
                continue;
            };
            let first_pending_tool = task.owner_provider_id.as_deref().and_then(|provider_id| {
                self.pending_tool_busy_observation(provider_id, &first_messages, now)
            });
            if let Some(pending) = first_pending_tool {
                self.log_pending_tool_suppression(
                    session_id,
                    PendingToolIdleArm::FinalizeNudge,
                    pending,
                );
            }
            if let Some(reason) = unconditional_completion_sweep_skip_reason(
                &task,
                &first_messages,
                now,
                first_pending_tool.is_some(),
            ) {
                if reason == "declaration_missing"
                    && self
                        .maybe_nudge_undeclared_idle(
                            ports,
                            &task,
                            session_id,
                            &first_messages,
                            now,
                            first_pending_tool.is_some(),
                        )
                        .await
                {
                    nudged += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=nudged"
                    );
                    continue;
                }
                skipped += 1;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason={reason}"
                );
                continue;
            }

            let first_declaration = run_declaration_block(&task, &first_messages)
                .expect("the skip classifier requires a declaration");
            match self
                .check_finalization_contract(ports, session_id, &first_messages)
                .await
            {
                ContractCheck::NotApplicable | ContractCheck::Satisfied => {}
                ContractCheck::Unknown => {
                    skipped += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=contract_unconfirmed"
                    );
                    continue;
                }
                ContractCheck::ImmediateTerminal { reason, message } => {
                    self.terminalize_session(
                        ports,
                        session_id,
                        TaskTransitionEvent::StaleTimeout,
                        reason,
                        Some(message),
                    )
                    .await;
                    continue;
                }
                ContractCheck::Failed { kind, .. } => {
                    skipped += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=contract_{kind}"
                    );
                    continue;
                }
            }

            // Refresh store truth after the potentially blocking contract observation. A recent
            // manager write returns ownership to the fast/recovery arms and starts a fresh stale
            // window instead of letting this pass act on its original row snapshot.
            let current = match self.ctx.store.get_task(task_id) {
                Ok(Some(current))
                    if current.recovery_state != "terminal"
                        && matches!(
                            current.task_state.as_deref(),
                            Some("running" | "starting")
                        )
                        && current.time_updated <= cutoff
                        && current.session_id.as_deref() == Some(session_id) =>
                {
                    current
                }
                _ => {
                    skipped += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=row_refreshed"
                    );
                    continue;
                }
            };

            // Re-read immediately before the claim. The event plane is deliberately absent from
            // this path, so transcript truth itself must catch a generation that began after the
            // first tail read instead of relying on a candidacy epoch bump that may never arrive.
            let Some(messages) = self
                .unconditional_completion_sweep_transcript(&current)
                .await
            else {
                skipped += 1;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=transcript_recheck_unavailable"
                );
                continue;
            };
            let pending_tool = current
                .owner_provider_id
                .as_deref()
                .and_then(|provider_id| {
                    self.pending_tool_busy_observation(provider_id, &messages, now)
                });
            if let Some(pending) = pending_tool {
                self.log_pending_tool_suppression(
                    session_id,
                    PendingToolIdleArm::FinalizeNudge,
                    pending,
                );
            }
            if let Some(reason) = unconditional_completion_sweep_skip_reason(
                &current,
                &messages,
                now,
                pending_tool.is_some(),
            ) {
                if reason == "declaration_missing"
                    && self
                        .maybe_nudge_undeclared_idle(
                            ports,
                            &current,
                            session_id,
                            &messages,
                            now,
                            pending_tool.is_some(),
                        )
                        .await
                {
                    nudged += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=nudged"
                    );
                    continue;
                }
                skipped += 1;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason={reason}"
                );
                continue;
            }
            if run_declaration_block(&current, &messages).as_deref()
                != Some(first_declaration.as_str())
            {
                skipped += 1;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=declaration_changed"
                );
                continue;
            }
            let provider_id = current.owner_provider_id.as_deref().unwrap_or_default();
            match self
                .run_completion_path(
                    ports,
                    session_id,
                    provider_id,
                    &messages,
                    CompletionFreshness::EventIndependentSweep,
                )
                .await
            {
                Ok(true) => {
                    completed += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=swept-completed"
                    );
                }
                Ok(false) => {
                    skipped += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=claim_or_finalize_deferred"
                    );
                }
                Err(error) => {
                    skipped += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep row_id={task_id} outcome=skipped reason=completion_error error={}",
                        error.message
                    );
                }
            }
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] unconditional-completion-sweep summary candidates={candidate_count} swept_completed={completed} skipped={skipped} nudged={nudged}"
        );
        completed
    }

    /// The labelled transcript read, built in this short frame and returned on the heap so
    /// an async caller holds only a pointer rather than the whole read inline.
    pub fn liveness_transcript_as<'a>(
        &'a self,
        task: &'a ManagerTaskRecord,
        caller: &'static str,
    ) -> std::pin::Pin<
        Box<impl std::future::Future<Output = Option<Arc<Vec<CanonicalMessage>>>> + 'a>,
    > {
        crate::bus::broca_run_events::read_as(caller, self.liveness_transcript(task))
    }

    pub async fn liveness_transcript(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<Arc<Vec<CanonicalMessage>>> {
        #[cfg(any(test, feature = "test-support"))]
        self.pause_ingress_probe
            .transcript_reads
            .fetch_add(1, Ordering::SeqCst);
        let session_id = task.session_id.as_deref()?.trim();
        if session_id.is_empty() {
            return None;
        }
        #[cfg(any(test, feature = "test-support"))]
        let scripted = self
            .unconditional_completion_sweep_transcripts
            .lock()
            .expect("completion sweep transcripts poisoned")
            .get(session_id)
            .cloned();
        #[cfg(any(test, feature = "test-support"))]
        if let Some(messages) = scripted {
            let gate = LIVENESS_TRANSCRIPT_TEST_GATES
                .lock()
                .expect("liveness transcript test gates poisoned")
                .iter()
                .find(|(gated, _, _)| gated == session_id)
                .map(|(_, gate, captured)| (Arc::clone(gate), captured.clone()));
            if let Some((gate, captured)) = gate {
                if let Some(captured) = captured {
                    captured.notify_one();
                }
                gate.wait().await;
            }
            self.runner_session_readable(session_id, now_ms());
            return Some(Arc::new(messages));
        }
        if worker_substrate(task).is_llm_runner() {
            return self.llm_runner_liveness_transcript(task, session_id).await;
        }
        None
    }

    /// The newest page of a worker's transcript, which holds its final reply
    /// however long the session is. For readers that need only the newest
    /// messages, so they don't page through the whole history. Counted with
    /// the full reads in tests.
    pub async fn liveness_final_page(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<Arc<Vec<CanonicalMessage>>> {
        #[cfg(any(test, feature = "test-support"))]
        self.pause_ingress_probe
            .transcript_reads
            .fetch_add(1, Ordering::SeqCst);
        let session_id = task.session_id.as_deref()?.trim();
        if session_id.is_empty() {
            return None;
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(messages) = self
            .unconditional_completion_sweep_transcripts
            .lock()
            .expect("completion sweep transcripts poisoned")
            .get(session_id)
            .cloned()
        {
            return Some(Arc::new(messages));
        }
        if worker_substrate(task).is_llm_runner() {
            return self.llm_runner_liveness_final_page(task, session_id).await;
        }
        None
    }

    pub(super) async fn worker_failure_host_status(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> HostStatusProbe {
        let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
            return HostStatusProbe::Unconfirmed;
        };
        let Some(provider_id) = task
            .owner_provider_id
            .as_deref()
            .filter(|id| !id.is_empty())
        else {
            return HostStatusProbe::Unconfirmed;
        };
        let directory = task_session_directory(task);
        crate::bus::broca_run_events::read_as(
            "worker_failure",
            self.session_status_for_provider(ports, session_id, provider_id, directory.as_deref()),
        )
        .await
    }

    pub(super) fn observe_worker_liveness(
        &self,
        task: &ManagerTaskRecord,
        host_status: HostStatusProbe,
        messages: Option<&[CanonicalMessage]>,
    ) -> WorkerLivenessObservation {
        let provider_id = task
            .owner_provider_id
            .as_deref()
            .filter(|id| !id.is_empty());
        let messages = messages.filter(|_| provider_id.is_some());
        let pending_tool_busy = provider_id
            .zip(messages)
            .and_then(|(provider_id, messages)| {
                self.pending_tool_busy_observation(provider_id, messages, now_ms())
            });
        let assistant_checkpoint = messages.map(AssistantCheckpoint::read);
        WorkerLivenessObservation {
            host_status,
            newest_assistant: assistant_checkpoint
                .as_ref()
                .map(|newest| (newest.at, newest.seq.clone())),
            assistant_checkpoint,
            pending_tool_busy,
        }
    }
}
