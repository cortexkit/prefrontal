use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::llm_runner_consumer::broca_mason_stop_when;
use crate::llm_runner_consumer::BROCA_MASON_WORKLOAD;
use crate::llm_runner_consumer::SESSION_SEND_FRAME_KEY;
use crate::op_error::ManagerOpError;
use crate::projects_consumer::SessionLivenessState;
use crate::task_lifecycle::work_delivery_items::ended_before_runners;
use crate::task_lifecycle::work_delivery_items::initial_prompt_payload;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_delivery_items::INITIAL_LAUNCH_WINDOW_KEY;
use crate::task_lifecycle::work_delivery_items::{FIRST_SENDS_PER_WINDOW, FIRST_SEND_WINDOW_MS};
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::move_system_into_prompt;
use crate::task_lifecycle::work_prompt_items::resolve_model_key;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::terminal_effect_message;
use crate::task_lifecycle::work_prompt_items::InitialPromptOutcome;
use crate::task_lifecycle::work_prompt_items::SessionLivenessMetadata;
use crate::task_lifecycle::work_prompt_items::BROCA_MASON_PLAN_TRANSIENT_ATTEMPTS;
use crate::task_lifecycle::work_prompt_items::BROCA_PLAN_TRANSIENT_KEY;
use crate::task_lifecycle::work_prompt_items::LAUNCH_SCOPE_SYNC_PENDING;
use crate::task_lifecycle::work_recovery_items::ProgressEdit;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::write_progress_key;
use crate::task_lifecycle::worker_plan_admission::worker_preflight_scope;
use crate::task_lifecycle::worker_plan_admission::MasonPlanUnavailable;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::task_workload;
use crate::work_run_state::worker_substrate;
use crate::worker_run_limits::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::candidacy::apply_event_to_candidacy;
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;

use crate::subscription_hub;

pub(super) fn attach_first_send_plan(
    payload: &mut Value,
    role: &str,
    kind: crate::fetch_plan::plan::SessionKind,
    plan: Value,
) {
    move_system_into_prompt(payload);
    if kind == crate::fetch_plan::plan::SessionKind::Worker
        && payload.get("stop_when").is_none_or(Value::is_null)
    {
        payload["stop_when"] = broca_mason_stop_when();
    }
    payload["work_class"] = json!(role);
    payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = plan;
}

impl WorkService {
    pub fn note_primary_session_evidence(
        &self,
        session_id: &str,
        directory: &str,
        activity_ms: i64,
    ) -> bool {
        if session_id.is_empty() || directory.is_empty() {
            return false;
        }
        match crate::primary_session_evidence::upsert_with_resolved_identity(
            &self.ctx.store,
            session_id,
            directory,
            activity_ms,
        ) {
            Ok(()) => true,
            Err(error) => {
                eprintln!(
                    "[session evidence] could not record session {session_id} in {directory}: {error}; project resolution for this session uses older evidence until the next activity"
                );
                false
            }
        }
    }

    /// Queue a session liveness transition for the KV writer.
    /// Uses caller-supplied primary metadata or derives managed-session metadata from
    /// its task row, including the project_id_hint when available.
    /// Sessions with no known directory are omitted; every other observation
    /// reaches the KV writer without debounce.
    /// Intake is synchronous so scheduling cannot reverse successive reports;
    /// only the emitter's workers wait on processing and network delivery.
    pub fn emit_session_liveness_transition(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        state: SessionLivenessState,
        now: i64,
        metadata: SessionLivenessMetadata<'_>,
    ) {
        let (canonical_root, project_id_hint, harness) = match metadata {
            SessionLivenessMetadata::Known {
                canonical_root,
                harness,
                project_id_hint,
            } => (
                canonical_root.to_string(),
                project_id_hint,
                harness.to_string(),
            ),
            SessionLivenessMetadata::ManagedTask => {
                match self.worker_reads.by_session(&self.ctx.store, session_id) {
                    Ok(Some(task)) => {
                        let dir = parse_worktree(&task)
                            .map(|wt| wt.path)
                            .or_else(|| task.parent_directory.clone())
                            .unwrap_or_default();
                        let harness = task
                            .agent
                            .as_deref()
                            .unwrap_or(prefrontal_core::MODULE_ID)
                            .to_string();
                        let hint = parse_worktree(&task).and_then(|wt| wt.project_id_hint);
                        (dir, hint, harness)
                    }
                    _ => return,
                }
            }
        };
        if canonical_root.is_empty() {
            return;
        }
        let emitter = ports.session_liveness_emitter();
        drop(emitter.observe_transition(
            session_id,
            &harness,
            project_id_hint,
            canonical_root,
            state,
            now,
        ));
    }

    /// Add a session to the local candidacy/active bookkeeping after a resume/follow-up re-prompts it,
    /// so the completion gate tracks the revived turn. Seeds a candidacy entry if absent.
    pub fn note_session_active(&self, ports: &dyn WorkPorts, session_id: &str) {
        if let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) {
            // A revival starts a new run on the same session. Candidacy left from the previous
            // run (its tool-call window, a tripped breaker, a pending error, nudge ladders) is
            // that run's history and must not judge this one.
            self.reseed_candidacy_from_earlier_run(session_id, &task);
            let owner = task.owner_provider_id.clone().unwrap_or_default();
            self.insert_candidacy_if_absent(
                ports,
                session_id.to_string(),
                SessionCandidacy::new(now_ms(), owner.clone(), task_session_directory(&task)),
            );
            // The lifecycle subscription is Broca's event stream; a Pi worker's
            // events arrive on its own RPC pipe.
            if is_substrate_owner(&owner) == Some(WorkerSubstrate::Broca) {
                ports.ensure_task_lifecycle_subscription(session_id);
            }
        }
    }

    /// Replace a session's candidacy when it was seeded for an earlier run of its task. Every
    /// seed uses the run's anchor (`started_at`, falling back to `time_created`) or a later
    /// time, so an entry older than the task's current anchor belongs to a previous run. The
    /// fresh entry starts at the current anchor with none of the old run's history. Returns
    /// whether a stale entry was replaced.
    pub fn reseed_candidacy_from_earlier_run(
        &self,
        session_id: &str,
        task: &ManagerTaskRecord,
    ) -> bool {
        let run_anchor = task.started_at.unwrap_or(task.time_created);
        let mut map = crate::session_lock!(self.candidacy, Candidacy);
        let Some(existing) = map.get_mut(session_id) else {
            return false;
        };
        if existing.started_at >= run_anchor {
            return false;
        }
        *existing = SessionCandidacy::new(
            run_anchor,
            task.owner_provider_id.clone().unwrap_or_default(),
            task_session_directory(task),
        );
        true
    }

    pub fn note_host_session_activity(&self, ports: &dyn WorkPorts, session_id: &str, now: i64) {
        self.note_session_active(ports, session_id);
        let event = CanonicalEvent::SessionActivity {
            session_id: session_id.to_string(),
        };
        if let Some(candidacy) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
        {
            apply_event_to_candidacy(candidacy, &event, now);
        }
    }

    /// Cached execution directory for a tracked session. Worktree sessions need this to read the
    /// host's directory-scoped busy map without adding a store lookup to the sweep hot path.
    pub fn session_directory_for_session(&self, session_id: &str) -> Option<String> {
        crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .and_then(|c| c.session_directory.clone())
    }

    /// Probe the status of a bound session for the resume/follow-up pre-checks, collapsing the
    /// substrate or host reads into the four cases the caller branches on.
    pub async fn session_status_for_provider(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        _directory: Option<&str>,
    ) -> HostStatusProbe {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(status) = *self
            .prompt_status_override
            .lock()
            .expect("prompt status override poisoned")
        {
            return status;
        }
        if is_substrate_owner(provider_id).is_some() {
            let task = match self.ctx.store.get_task_by_session(session_id) {
                Ok(Some(task)) => task,
                Ok(None) => return HostStatusProbe::Gone,
                Err(_) => return HostStatusProbe::Unconfirmed,
            };
            return match crate::bus::broca_run_events::read_as(
                crate::bus::broca_run_events::read_caller().unwrap_or("session_status"),
                Box::pin(self.llm_runner_status_for_task(ports, &task, session_id)),
            )
            .await
            {
                // A parked run still owns the session, so a prompt must not treat it as idle.
                Ok(Some(status)) if status.is_active() || status.is_waiting() => {
                    HostStatusProbe::Active
                }
                Ok(Some(CanonicalStatus::Terminal { .. })) => HostStatusProbe::Gone,
                Ok(Some(_)) => HostStatusProbe::Idle,
                Ok(None) => HostStatusProbe::Gone,
                Err(_) => HostStatusProbe::Unconfirmed,
            };
        }
        HostStatusProbe::Unconfirmed
    }

    /// Diagnostic seam (e2e): force a gate eval for a session NOW, bypassing the wall-
    /// clock maturity gate so the completion path is deterministically testable over the
    /// wire. `reason` defaults to Idle. Not part of the production cadence (that is
    /// controlled by `spawn_cadence`).
    pub async fn task_lifecycle_gate_eval_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let session_id = req_str(&params, "sessionId")?;
        let provider_id = req_str(&params, "providerId")?;
        let reason = match params.get("reason").and_then(Value::as_str) {
            Some("session_gone") => CandidateReason::SessionGone,
            _ => CandidateReason::Idle,
        };
        let result = self
            .run_gate_eval(ports, &session_id, &provider_id, reason)
            .await?;
        match result {
            Some(r) => Ok(json!({
                "ok": true,
                "ran": true,
                "decision": r.decision.stall_reason().unwrap_or("complete"),
                "completed": r.completed,
            })),
            None => Ok(json!({ "ok": true, "ran": false })),
        }
    }

    /// Dispatch the worker's first message from the complete provider-independent prompt stored at
    /// launch, including the workload class used during substrate recovery. The deterministic effect
    /// id (`initial-prompt-{task_id}`) makes launch and recovery retries the same delivery. A bounded
    /// reconciliation deadline prevents an unresolved delivery from leaving the task in `starting`
    /// indefinitely. The result distinguishes durable delivery, permanent rejection, and retryable
    /// pre-dispatch failure so the caller can advance, terminalize, or retry respectively.
    pub async fn dispatch_initial_prompt(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
    ) -> InitialPromptOutcome {
        let Some(body) = task.initial_prompt_json.as_deref() else {
            return InitialPromptOutcome::Durable; // no initial prompt to send (pure resume / no-op)
        };
        let task_id = &task.background_task_id;
        // Build the effect payload from the OPAQUE stored body. A corrupt (non-object) body cannot be
        // sent and never will be (it is permanently malformed) → TerminalFailure so the caller fails
        // the task + aborts the bound session, instead of stranding it `starting` forever.
        let Some(mut payload) = initial_prompt_payload(body, session_id) else {
            crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
                &self.ctx.store,
                task_id,
                "invalid_initial_prompt",
                true,
                body.len(),
                "initial prompt must be a JSON object",
            );
            return InitialPromptOutcome::TerminalFailure;
        };
        let now = now_ms();
        let model_key = resolve_model_key(task);
        // While an account retry is pending, the effect reconciler owns retrying the saved send.
        // The same holds while the runner's model catalog is withdrawn.
        if self.routing_wait_for_task(task_id).is_some() || self.launch_waits_for_catalog(task_id) {
            return InitialPromptOutcome::RetryLater;
        }
        // Look before doing provider I/O, but charge the window only at dispatch. If it fills
        // during composition, the next pass can use the prepared plan.
        let window_full = self
            .initial_launch_sends
            .lock()
            .expect("launch window poisoned")
            .get(&model_key)
            .is_some_and(|times| {
                times
                    .iter()
                    .filter(|at| now.saturating_sub(**at) < FIRST_SEND_WINDOW_MS)
                    .count()
                    >= FIRST_SENDS_PER_WINDOW
            });
        if window_full {
            self.launches_held_back.note(task_id, now);
            return InitialPromptOutcome::RetryLater;
        }
        // A mason's prompt before its plan was attached: a `plan_stale` refusal rebuilds the
        // plan on it once. A mason never sends without a plan (see `prepare_broca_mason_plan`).
        let mut plan_base: Option<Value> = None;
        let initial_id = format!("initial-prompt-{task_id}");
        let mut replan = false;
        if runs_on_llm_runner(task) {
            if self
                .runner_outage_for(&task.worker_placement().module)
                .is_some_and(|outage| outage.is_gone())
            {
                return self
                    .initial_prompt_outage(task)
                    .unwrap_or(InitialPromptOutcome::RetryLater);
            }
            // Every managed worker's provider tools must carry that task's worker
            // scope, including read-only explore workers that do not use a Mason plan.
            payload[crate::llm_runner_consumer::SEND_SCOPED_KEY] = json!(true);
            // Record the launch brief as this worker's latest input; see
            // `LlmRunnerRunState::latest_input`.
            crate::llm_runner_consumer::mark_send_input_from(
                &self.ctx.store,
                task,
                &mut payload,
                prefrontal_core::manager::provider_policy::SendInput::Brief,
            );
            // If the runner already refused the original send as stale, resume sending the
            // replacement plan rather than reprocessing that refusal on every recovery pass.
            replan = self
                .ctx
                .store
                .get_intent(&initial_id)
                .ok()
                .flatten()
                .is_some_and(|intent| {
                    intent.status == EffectStatus::Terminal
                        && intent.error_code.as_deref()
                            == Some(crate::fetch_plan::admission::PLAN_STALE)
                        && intent.target_session.as_deref() == Some(session_id)
                });
            plan_base = Some(payload.clone());
            if let Err(outcome) = crate::heap_future::heap_future(|| {
                self.prepare_first_send_plan(task, &mut payload, replan)
            })
            .await
            {
                return outcome;
            }
            // The initial prompt is the first send of every Broca worker session. Flag it so the
            // executor records its frame and shapes the session's later sends (nudges, finalize
            // reminders, reasks, ask answers) to reuse the cached prompt prefix: they omit tools
            // and the system prompt, which Broca keeps from this first send, and repeat its
            // model, tool choice, generation, cache, work class and stop conditions.
            payload[SESSION_SEND_FRAME_KEY] = json!(true);
        }
        // Keep the live checkout observation out of the stored brief and cached plan. A retry or
        // continuation may have reused the brief on a different checkout.
        let checkout_state =
            crate::heap_future::heap_future(|| super::checkout_state::mason_checkout_state(task))
                .await;
        super::checkout_state::attach_checkout_state(&mut payload, checkout_state.as_deref());
        // Session creation can finish late and bunch up previously staggered admissions.
        // Recheck the same bound at first-send time; recovery retries a held starting task.
        if !self.reserve_launch_window(
            &self.initial_launch_sends,
            INITIAL_LAUNCH_WINDOW_KEY,
            &model_key,
            now_ms(),
        ) {
            self.launches_held_back.note(task_id, now_ms());
            return InitialPromptOutcome::RetryLater;
        }
        // FENCE against prompt-after-terminal: re-read the task IMMEDIATELY before dispatch and send
        // ONLY if it is still `starting` AND bound to THIS session. A concurrent cancel / session-
        // deleted / session-error can terminalize the task (and record its abort) between the bind and
        // this dispatch; without this guard the prompt still escapes to the host → a terminal/cancelled
        // task receives work, and if the abort dispatch is delayed/down the runner does real work after
        // the slot was released. A terminalized task → RetryLater is wrong (it would re-dispatch); treat
        // it as Durable (nothing to send, the task is already terminal: the caller's Starting→Running
        // CAS then loses Illegal and runs no side effects). A store-read error fails to RetryLater (the
        // recovery pass re-checks). The intent's deterministic id keeps a legitimate redrive idempotent.
        match self.ctx.store.get_task(task_id) {
            Ok(Some(t)) => {
                let still_startable = t.task_state.as_deref() == Some("starting")
                    && t.session_id.as_deref() == Some(session_id);
                if !still_startable {
                    self.first_send_plans.remove(task_id);
                    return InitialPromptOutcome::Durable;
                }
            }
            Ok(None) => return InitialPromptOutcome::Durable,
            Err(error) => {
                crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
                    &self.ctx.store,
                    task_id,
                    "store_error",
                    false,
                    body.len(),
                    &error.to_string(),
                );
                return InitialPromptOutcome::RetryLater;
            }
        }
        // Plan preparation and dispatch can be nested inside a status sweep's recovery.
        // Heap-backed futures keep that path bounded.
        let mut dispatch = crate::heap_future::heap_future(|| {
            self.dispatch_initial_effect(
                ports,
                task_id,
                session_id,
                provider_id,
                if replan {
                    format!("{initial_id}-replan")
                } else {
                    initial_id
                },
                payload,
            )
        })
        .await;
        if let Ok(Some(fresh)) = self.ctx.store.get_task(task_id) {
            if self.queue_spend_refused_send(&fresh, now_ms()) {
                self.first_send_plans.remove(task_id);
                return InitialPromptOutcome::Durable;
            }
        }
        if let Some(base) = plan_base {
            // Broca refused the plan as stale: preflight again and retry once, under a new send
            // id (the refused one wrote nothing, but its effect row is settled). That is a retry
            // of the planned send, never a send without the plan.
            if let Ok(DispatchOutcome::Terminal {
                error_code: Some(code),
                ..
            }) = &dispatch
            {
                if !replan && code == crate::fetch_plan::admission::PLAN_STALE {
                    let mut payload = base;
                    payload[SESSION_SEND_FRAME_KEY] = json!(true);
                    let prepared = crate::heap_future::heap_future(|| {
                        self.prepare_first_send_plan(task, &mut payload, true)
                    })
                    .await;
                    if let Err(outcome) = prepared {
                        return outcome;
                    }
                    super::checkout_state::attach_checkout_state(
                        &mut payload,
                        checkout_state.as_deref(),
                    );
                    dispatch = crate::heap_future::heap_future(|| {
                        self.dispatch_initial_effect(
                            ports,
                            task_id,
                            session_id,
                            provider_id,
                            format!("initial-prompt-{task_id}-replan"),
                            payload,
                        )
                    })
                    .await;
                }
            }
            // A plan or fetch refusal left standing ends the launch by name: a second
            // `plan_stale` (after the one re-preflight), any other plan/fetch code,
            // or the named default-system-text compatibility refusal at once.
            // Auth, quota and routing refusals keep their own handling.
            if let Ok(DispatchOutcome::Terminal {
                error_code: Some(code),
                error_json,
            }) = &dispatch
            {
                if crate::fetch_plan::admission::is_plan_fetch_refusal(code) {
                    let message = crate::fetch_plan::preflight::bounded_diagnostic(
                        &terminal_effect_message(error_json.as_deref()),
                    );
                    let reason = if code == crate::fetch_plan::admission::PLAN_STALE {
                        format!(
                            "{}: Broca refused the plan as stale after one re-preflight: {message}",
                            crate::fetch_plan::admission::PLAN_STALE_AFTER_RETRY
                        )
                    } else {
                        format!("{code}: {message}")
                    };
                    return self.fail_broca_mason_plan(task_id, reason);
                }
            }
        }
        if self.routing_wait_for_task(task_id).is_some() || self.launch_waits_for_catalog(task_id) {
            return InitialPromptOutcome::RetryLater;
        }
        let outcome = match dispatch {
            Ok(DispatchOutcome::Terminal {
                error_code: Some(code),
                ..
            }) if code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN => {
                InitialPromptOutcome::SendFailure {
                    code: "plan_baseline_unconfirmed".into(),
                    message: format!("{code}: The program that runs this worker can't tell whether the worker ever got its instructions, because its data was replaced by a restore in the meantime. The worker was ended, so that nothing runs twice. Look into its checkout before you start it again."),
                }
            }
            Ok(DispatchOutcome::RunnerNotSent) => self
                .initial_prompt_outage(task)
                .unwrap_or(InitialPromptOutcome::RetryLater),
            // Sent or ambiguous-but-recorded → the prompt is durable; proceed to Running.
            Ok(DispatchOutcome::Result { .. }) | Ok(DispatchOutcome::OutcomeUnknown) => {
                InitialPromptOutcome::Durable
            }
            // The host REJECTED the prompt (invalid_payload / target_session_missing / agent-not-
            // found); this is PERMANENT: every redrive re-serves the same stored Terminal outcome,
            // so the task would strand `starting` forever (no candidacy, no stall ladder, slot held).
            // Fail the task + abort the bound session.
            Ok(DispatchOutcome::Terminal {
                error_code: Some(code),
                ..
            }) if code == crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED => {
                InitialPromptOutcome::SendFailure {
                    code,
                    message: super::failure_reason::spending_placement_notice(task_id),
                }
            }
            Ok(DispatchOutcome::Terminal {
                error_code,
                error_json,
            }) => InitialPromptOutcome::SendFailure {
                code: error_code.unwrap_or_else(|| "initial_prompt_failed".into()),
                message: format!(
                    "the runner refused the worker's first prompt ({} bytes): {}",
                    body.len(),
                    terminal_effect_message(error_json.as_deref())
                ),
            },
            // NotSent (provably not sent → dedup retired the row) or a dispatch Err (channel down):
            // TRANSIENT: keep the task pre-Running; recovery re-dispatches the same deterministic id.
            _ => InitialPromptOutcome::RetryLater,
        };
        if crate::task_lifecycle::runner_wait::for_task(task)
            .is_some_and(|wait| wait.daemon_refusal)
            && self
                .runner_outage_for(&task.worker_placement().module)
                .is_none()
        {
            self.runner_session_readable(session_id, now_ms());
        }
        if !matches!(outcome, InitialPromptOutcome::RetryLater) {
            self.first_send_plans.remove(task_id);
        }
        outcome
    }

    /// Dispatch one initial-prompt effect, under `effect_id`.
    pub async fn dispatch_initial_effect(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        session_id: &str,
        provider_id: &str,
        effect_id: String,
        mut payload: Value,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        if provider_id == BROCA_SUBSTRATE_OWNER {
            crate::llm_runner_consumer::send_size::replace_oversized_prompt(&mut payload);
        }
        let payload_bytes = crate::llm_runner_consumer::send_size::original_payload_bytes(&payload)
            .unwrap_or_else(|| serde_json::to_vec(&payload).map_or(0, |body| body.len()));
        let input = EffectDispatchInput {
            effect_id,
            task_id: Some(task_id.to_string()),
            effect_type: "prompt_session".to_string(),
            target_session: Some(session_id.to_string()),
            owner_provider: provider_id.to_string(),
            transport: Some("in_process".to_string()),
            payload,
            reconcile_deadline: Some(now_ms() + INITIAL_PROMPT_RECONCILE_DEADLINE_MS),
        };
        #[cfg(any(test, feature = "test-support"))]
        let scripted_outcome = self
            .broca_worker_test
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|worker| worker.sends.pop_front())
            .or_else(|| {
                self.dispatch_outcome_override
                    .lock()
                    .expect("dispatch outcome override poisoned")
                    .clone()
            });
        #[cfg(any(test, feature = "test-support"))]
        let dispatch = match scripted_outcome {
            Some(outcome) => self.dispatch_scripted_effect(input, outcome).await,
            None => ports.dispatch_effect(provider_id, input).await,
        };
        #[cfg(not(any(test, feature = "test-support")))]
        let dispatch = ports.dispatch_effect(provider_id, input).await;
        let failure = match &dispatch {
            Ok(DispatchOutcome::Terminal {
                error_code,
                error_json,
            }) => Some((
                error_code.as_deref().unwrap_or("initial_prompt_failed"),
                true,
                terminal_effect_message(error_json.as_deref()),
            )),
            Ok(DispatchOutcome::NotSent) => {
                let recorded = self
                    .ctx
                    .store
                    .get_task(task_id)
                    .ok()
                    .flatten()
                    .and_then(|task| task.progress_json)
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                    .is_some_and(|progress| progress["initialPromptSendFailures"].is_object());
                (!recorded).then(|| ("not_sent", false, "initial prompt was not sent".into()))
            }
            Err(error) => Some((error.code, false, error.message.clone())),
            _ => None,
        };
        if let Some((code, permanent, message)) = failure {
            crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
                &self.ctx.store,
                task_id,
                code,
                permanent,
                payload_bytes,
                &message,
            );
        }
        dispatch
    }

    /// Count one launch attempt of this run whose plan was transiently unavailable. The
    /// count is kept in the task's progress, keyed by the run's start, so neither a module
    /// restart nor an earlier run resets or inflates it. Returns the count including this
    /// attempt, or `None` when the task is no longer starting or the count was not written.
    pub fn count_broca_plan_transient_attempt(&self, task_id: &str) -> Option<u64> {
        self.update_progress_with_retry(task_id, now_ms(), |task| {
            if task.task_state.as_deref() != Some("starting") {
                return ProgressEdit::Done(None);
            }
            let run = task.started_at.unwrap_or(task.time_created);
            let recorded = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|progress| progress.get(BROCA_PLAN_TRANSIENT_KEY).cloned())
                .filter(|recorded| recorded["runStartedAt"].as_i64() == Some(run))
                .and_then(|recorded| recorded["attempts"].as_u64())
                .unwrap_or(0);
            let attempts = recorded + 1;
            let progress = write_progress_key(
                task.progress_json.as_deref(),
                BROCA_PLAN_TRANSIENT_KEY,
                Some(json!({"runStartedAt": run, "attempts": attempts})),
            );
            ProgressEdit::progress(progress, Some(attempts))
        })
        .flatten()
    }

    pub async fn compose_runner_session_until(
        &self,
        cwd: &std::path::Path,
        role: &str,
        kind: crate::fetch_plan::plan::SessionKind,
        model: Option<&crate::fetch_plan::plan::PlanModel>,
        refresh: bool,
        head_session_id: &str,
        allow_paths: &Value,
        substrate: WorkerSubstrate,
        scope_task: Option<&ManagerTaskRecord>,
        deadline: tokio::time::Instant,
    ) -> Result<crate::fetch_plan::plan::PlanSpec, MasonPlanUnavailable> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(worker) = self.broca_worker_test.lock().unwrap().as_mut() {
            worker.allow_paths.push(allow_paths.clone());
            return worker
                .compositions
                .pop_front()
                .expect("worker composition script exhausted");
        }
        #[cfg(any(test, feature = "test-support"))]
        if kind == crate::fetch_plan::plan::SessionKind::ReadOnlyWorker
            && self.dispatch_outcome_override.lock().unwrap().is_some()
        {
            return Ok(crate::task_lifecycle::work_test_support::read_only_worker_plan_spec(role));
        }
        // Write grants need the launching head's authority. Refuse a launch
        // whose head has no scope by that name before reaching the runner, so
        // the refusal doesn't depend on whether the runner is reachable.
        if kind == crate::fetch_plan::plan::SessionKind::Worker {
            crate::fetch_plan::production::worker_preflight_context(allow_paths, json!({}), || {
                crate::flow_relay::FlowScopeDirectory::resolve_head_scope(
                    self.ctx.store.as_ref(),
                    head_session_id,
                )
            })
            .map_err(|error| MasonPlanUnavailable::HeadScopeUnavailable {
                cause: format!("allow_paths_requires_head_scope: {error:?}"),
            })?;
        }
        // A launch approval runs before the worker exists and has no scope of
        // its own; a worker being admitted composes under its own scope.
        let worker_scope = Some(
            self.runner_composition_scope(cwd, head_session_id, scope_task)
                .await?,
        );
        let placement = scope_task
            .map(ManagerTaskRecord::worker_placement)
            .unwrap_or_else(|| {
                prefrontal_core::manager::substrate::WorkerPlacement::from_substrate(Some(
                    substrate.as_db_str(),
                ))
            });
        let consumer =
            crate::heap_future::heap_future(|| self.llm_runner_consumer_for_placement(&placement))
                .await
                .map_err(|error| MasonPlanUnavailable::broca_unreachable(&error.message))?;
        let catalog_role = scope_task
            .map(|task| super::mason_role::catalog_mason_launch(&self.persona, task))
            .transpose()
            .map_err(MasonPlanUnavailable::CatalogRole)?
            .flatten();
        let inherited = super::inherited_capabilities::Inherited::read(
            &self.ctx.store,
            &self.persona,
            scope_task,
            head_session_id,
            None,
        )?;
        crate::heap_future::heap_future(|| {
            crate::llm_runner_consumer::worker_plan_refresh::compose_session_until(
                &self.ctx.store,
                &self.ctx.core_config,
                &self.ctx.connection_file,
                &self.ctx.catalog_consumer,
                &consumer,
                cwd,
                role,
                kind,
                model,
                refresh,
                head_session_id,
                allow_paths,
                worker_scope,
                scope_task,
                catalog_role.as_ref(),
                true,
                Default::default(),
                inherited,
                deadline,
            )
        })
        .await
    }

    /// Put a fetch plan on a Broca mason's first send in place of tools and a system prompt.
    /// A mason never launches without its plan: a worker sent without one would run with the
    /// head's toolset and without the worker preset's limits, so a planning defect would hide
    /// as a degraded worker. Every way the plan can be missing ends the launch by name
    /// (`plan_unavailable: <cause>`), except a transient one (Broca unreachable, a preflight
    /// past its deadline), which is retried by a later recovery pass up to
    /// `BROCA_MASON_PLAN_TRANSIENT_ATTEMPTS` times and then ends the launch the same way.
    ///
    /// The plan's core text item is the mason role, served by core's own `tool.catalog` under
    /// the worker's scope. Launcher-supplied system text cannot ride beside a plan, so it goes
    /// ahead of the prompt as user content (per-session content belongs in user-role
    /// content, so the system prompt stays the same for every session of a role).
    pub async fn prepare_broca_mason_plan(
        &self,
        task: &ManagerTaskRecord,
        payload: &mut Value,
        refresh: bool,
    ) -> Result<(), InitialPromptOutcome> {
        crate::heap_future::heap_future(|| {
            self.prepare_broca_plan_for_role(
                task,
                payload,
                BROCA_MASON_WORKLOAD,
                crate::fetch_plan::plan::SessionKind::Worker,
                refresh,
            )
        })
        .await
    }

    pub async fn prepare_broca_reader_plan(
        &self,
        task: &ManagerTaskRecord,
        payload: &mut Value,
        refresh: bool,
    ) -> Result<(), InitialPromptOutcome> {
        if task.agent.as_deref() == Some("mason") {
            return Err(self.fail_broca_mason_plan(
                &task.background_task_id,
                "plan_unavailable: a Mason requires the mason workload and worker plan".into(),
            ));
        }
        let role = task_workload(task).unwrap_or_else(|| "sidekick.gather".into());
        crate::heap_future::heap_future(|| {
            self.prepare_broca_plan_for_role(
                task,
                payload,
                &role,
                crate::fetch_plan::plan::SessionKind::ReadOnlyWorker,
                refresh,
            )
        })
        .await
    }

    pub async fn prepare_broca_plan_for_role(
        &self,
        task: &ManagerTaskRecord,
        payload: &mut Value,
        role: &str,
        kind: crate::fetch_plan::plan::SessionKind,
        refresh: bool,
    ) -> Result<(), InitialPromptOutcome> {
        let task_id = &task.background_task_id;
        let project_root = task_project_root(&self.ctx.project_root, task);
        // Composition and the worker-scoped schema read share one launch budget;
        // a successful first phase must not grant the second phase another 75 s.
        let preflight_deadline = crate::fetch_plan::production::launch_preflight_deadline();
        let model = crate::fetch_plan::system_text_facts::worker_model(
            task.model_json.as_deref(),
            &payload["model"],
        );
        let Some(substrate) = worker_substrate(task) else {
            let error = ended_before_runners();
            return Err(InitialPromptOutcome::SendFailure {
                code: error.code.into(),
                message: error.message,
            });
        };
        // Composition runs beneath a worker's first send; box it so this frame
        // keeps a pointer rather than the composition's whole state.
        let prepared = crate::heap_future::heap_future(|| async {
            let mut spec = self
                .compose_runner_session_until(
                    &project_root,
                    role,
                    kind,
                    model.as_ref(),
                    refresh,
                    task.parent_session_id.as_deref().unwrap_or_default(),
                    &crate::work_allow_paths::recorded_list(task).unwrap_or_else(|| json!([])),
                    substrate,
                    Some(task),
                    preflight_deadline,
                )
                .await?;
            if !spec
                .system_text_items
                .iter()
                .any(|item| item.params.contains_key(super::mason_role::TEXT_PARAM))
                && spec
                    .tool_items
                    .iter()
                    .flat_map(|item| &item.tools)
                    .any(|tool| {
                        tool.capabilities
                            .iter()
                            .any(|tag| tag == crate::fetch_plan::preflight::SHELL_EXEC_CAPABILITY)
                    })
            {
                // Launch approvals may have used the head's authority before the
                // worker existed. Read shell schemas with the frozen plan params
                // under the same admitted worker scope Broca will use.
                let scope = worker_preflight_scope(&self.ctx.store, task, &project_root).await?;
                let port = Arc::new(crate::fetch_plan::production::SubcPreflightPort::new(
                    &self.ctx.connection_file,
                ));
                #[cfg(any(test, feature = "test-support"))]
                let port = self
                    .broca_worker_catalog
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or(port);
                spec.shell_takes_runon =
                    crate::fetch_plan::production::worker_shell_takes_runon_until(
                        &port,
                        &project_root,
                        &spec,
                        &scope,
                        preflight_deadline,
                    )
                    .await
                    .map_err(|error| {
                        MasonPlanUnavailable::from(
                            crate::fetch_plan::production::ComposeError::Preflight(error),
                        )
                    })?;
            }
            Ok(spec)
        })
        .await;
        let spec = match prepared {
            Err(MasonPlanUnavailable::CatalogRole(error)) => {
                return Err(InitialPromptOutcome::RoleRefusal(error));
            }
            Ok(spec) => spec,
            Err(MasonPlanUnavailable::CapabilityUnserved(unserved)) => {
                return Err(InitialPromptOutcome::RoleRefusal(unserved.wire_error()));
            }
            Err(MasonPlanUnavailable::ParamRefused { message, detail }) => {
                return Err(self.fail_broca_mason_plan(
                    task_id,
                    format!("plan_param_refused: {message}: {detail}"),
                ));
            }
            Err(MasonPlanUnavailable::HeadScopeUnavailable { cause }) => {
                return Err(self.fail_broca_mason_plan(task_id, cause));
            }
            Err(MasonPlanUnavailable::ScopeSyncPending { cause }) => {
                // Scope publication is repaired independently of plan composition.
                // Waiting for it must not exhaust the plan's transient retry budget.
                crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
                    &self.ctx.store,
                    task_id,
                    LAUNCH_SCOPE_SYNC_PENDING,
                    false,
                    task.initial_prompt_json.as_deref().map_or(0, str::len),
                    &cause,
                );
                crate::scope_owner::scope_set_changed();
                return Err(InitialPromptOutcome::RetryLater);
            }
            Err(MasonPlanUnavailable::RunnerUnavailable { cause }) => {
                if let Some(outcome) = self.initial_prompt_outage(task) {
                    return Err(outcome);
                }
                return Err(
                    self.fail_broca_mason_plan(task_id, format!("runner_unavailable: {cause}"))
                );
            }
            Err(MasonPlanUnavailable::Failed { cause }) => {
                return Err(self.fail_broca_mason_plan(
                    task_id,
                    format!(
                        "{}: {cause}",
                        crate::fetch_plan::admission::PLAN_UNAVAILABLE
                    ),
                ));
            }
            Err(MasonPlanUnavailable::Transient { cause }) => {
                crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
                    &self.ctx.store,
                    task_id,
                    "plan_temporarily_unavailable",
                    false,
                    task.initial_prompt_json.as_deref().map_or(0, str::len),
                    &cause,
                );
                let attempts = self.count_broca_plan_transient_attempt(task_id);
                if attempts.is_some_and(|attempts| attempts >= BROCA_MASON_PLAN_TRANSIENT_ATTEMPTS)
                {
                    return Err(self.fail_broca_mason_plan(
                        task_id,
                        format!(
                            "{}: {cause} (after {BROCA_MASON_PLAN_TRANSIENT_ATTEMPTS} attempts)",
                            crate::fetch_plan::admission::PLAN_UNAVAILABLE
                        ),
                    ));
                }
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worker {task_id} cannot compose its Broca session yet (attempt {} of {BROCA_MASON_PLAN_TRANSIENT_ATTEMPTS}): {cause}",
                    attempts.map_or_else(|| "?".to_string(), |attempts| attempts.to_string()),
                );
                return Err(InitialPromptOutcome::RetryLater);
            }
        };
        let requires = WorkService::persona_requirements(&project_root, role);
        if let Err(refusal) = crate::fetch_plan::persona_check::check(
            &requires,
            &spec,
            crate::fetch_plan::persona_check::Strictness::default(),
        ) {
            return Err(self.fail_broca_mason_plan(
                task_id,
                format!(
                    "{}: {}: {refusal}",
                    crate::fetch_plan::admission::PLAN_UNAVAILABLE,
                    refusal.code()
                ),
            ));
        }
        let built = crate::fetch_plan::plan::check_broca_forwarding(&spec)
            .and_then(|()| crate::fetch_plan::plan::build_plan(&spec))
            .and_then(|mut plan| {
                spec.system_text_facts.decorate(&mut plan, model.as_ref())?;
                Ok(plan)
            });
        let plan = match built {
            Ok(plan) => plan,
            Err(error) => {
                return Err(self.fail_broca_mason_plan(
                    task_id,
                    format!(
                        "{}: {}: {error}",
                        crate::fetch_plan::admission::PLAN_UNAVAILABLE,
                        error.code()
                    ),
                ));
            }
        };
        attach_first_send_plan(
            payload,
            role,
            kind,
            json!({
                "plan": plan.value,
                "identity": plan.identity,
                "composition_digest": plan.composition_digest,
                "provider_fingerprints": plan.provider_fingerprints,
                "app_server_state": plan.app_server_state,
                crate::llm_runner_consumer::SEND_PLAN_REMOTE_RUNS_KEY: spec.shell_takes_runon,
            }),
        );
        Ok(())
    }

    /// Resolve `role` for a worker task through `persona.material kind=role`, for the
    /// task's model (or `model` when the send names one) and `session_tools`, with the
    /// task's routing demand and project root. The Broca mason's first send and the
    /// worker scope's `system_text` fetch both resolve through here, so a worker's role
    /// text is the same either way. Of `task` it reads only `background_task_id`,
    /// `model_json`, `routing_json`, `worktree_json` and `parent_directory`: the
    /// `system_text` fetch passes a record holding just those.
    pub fn resolve_task_role_material(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        role: &str,
        model: Option<&Value>,
        variant: Option<&str>,
        session_tools: &[&str],
    ) -> Result<crate::persona::role::RoleMaterial, String> {
        let model = model
            .filter(|model| !model.is_null())
            .cloned()
            .or_else(|| {
                task.model_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            })
            .ok_or_else(|| format!("the task carries no model to resolve the {role} role for"))?;
        let provider = model
            .get("providerID")
            .or_else(|| model.get("provider"))
            .and_then(Value::as_str)
            .ok_or_else(|| format!("the task model {model} names no provider"))?
            .to_string();
        let model_id = model
            .get("modelID")
            .or_else(|| model.get("model"))
            .and_then(Value::as_str)
            .ok_or_else(|| format!("the task model {model} names no model id"))?
            .to_string();
        let variant = model
            .get("variant")
            .and_then(Value::as_str)
            .or(variant)
            .map(str::to_string);
        let tool_names = WorkService::role_persona_tools(session_tools);
        let requirements = task
            .routing_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|routing| routing.get("requirements").cloned());
        let demand = |key: &str, default: u8| {
            requirements
                .as_ref()
                .and_then(|requirements| requirements.get(key))
                .and_then(Value::as_u64)
                .map(|value| value.min(100) as u8)
                .unwrap_or(default)
        };
        let project_root = task_project_root(&self.ctx.project_root, task);
        // The material is resolved once here and kept in the session send frame, so the
        // role resolver's per-task pin is released as soon as this returns.
        let _pin_release =
            crate::sidekick::task_role_pin::LanePinGuard::new(&task.background_task_id);
        ports
            .resolve_role_material_for_dispatch(
                role,
                role,
                &provider,
                &model_id,
                variant.as_deref(),
                &tool_names,
                &project_root,
                &task.background_task_id,
                demand("iq", 70),
                demand("eq", 30),
            )
            .map_err(|error| format!("{}: {}", error.code, error.message))
    }

    /// A worker scope's role text for the `system_text` item of core's `tool.catalog`:
    /// `role` resolved for the worker's task, with the session's composed tool names.
    /// Every fetch, `digest_only` included, comes here, so it reads only the task
    /// columns role resolution uses, not the whole task with its run document.
    pub fn task_role_system_text(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        role: &str,
        composed_tools: &[String],
    ) -> Result<crate::persona::role::RoleMaterial, String> {
        self.task_role_system_text_with_catalog(ports, task_id, role, None, composed_tools)
            .map_err(|error| error.message)
    }

    pub fn task_role_system_text_with_catalog(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        role: &str,
        catalog_mason: Option<&crate::forwarding_provider::system_text::CatalogMasonText>,
        composed_tools: &[String],
    ) -> Result<crate::persona::role::RoleMaterial, crate::persona::wire::WireError> {
        let unresolved =
            |message| crate::persona::wire::WireError::new("persona_role_unresolved", message);
        let task = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|error| unresolved(format!("read task {task_id}: {error}")))?
            .ok_or_else(|| unresolved(format!("task {task_id} is not recorded")))?;
        if let Some(material) =
            self.task_catalog_mason_text(&task, role, catalog_mason, composed_tools)?
        {
            return Ok(material);
        }
        let tools: Vec<&str> = composed_tools.iter().map(String::as_str).collect();
        self.resolve_task_role_material(ports, &task, role, None, None, &tools)
            .map_err(unresolved)
    }

    pub async fn apply_initial_prompt(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
    ) -> bool {
        crate::heap_future::heap_future(|| {
            self.apply_initial_prompt_with_role_refusal(ports, task, session_id, provider_id)
        })
        .await
        .unwrap_or(false)
    }

    pub(crate) async fn apply_initial_prompt_with_role_refusal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
    ) -> Result<bool, crate::persona::wire::WireError> {
        // A mason task must NOT be prompted until its worktree is materialized + hydrated.
        // ensure_worktree_ready re-materializes a reclaimed directory (continuation) and runs the
        // DEFERRED hydration (the heavy copy-on-write seed is awaited here, not on launch, so a launch
        // answers quickly). Cache hydration is best effort, but a missing tree or an unavailable
        // machine build budget defers the prompt to the next recovery pass.
        // The preparation window is recorded so the give-up can tell the task's own
        // preparation apart from a prompt that cannot be delivered.
        let has_worktree = parse_worktree(task).is_some();
        if has_worktree {
            ports.note_worktree_preparation_started(&task.background_task_id, now_ms());
        }
        let outcome = if let Some(reason) = ports
            .ensure_worktree_ready_detail(
                task,
                crate::worktree_runtime::WorktreeReadinessMode::NewStart,
            )
            .await
        {
            let permanent = reason.starts_with("internal_doc_input_refused:");
            crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
                &self.ctx.store,
                &task.background_task_id,
                if permanent {
                    "internal_doc_input_refused"
                } else {
                    "worktree_not_ready"
                },
                permanent,
                task.initial_prompt_json.as_deref().map_or(0, str::len),
                &reason,
            );
            if !reason.starts_with("internal_doc_input_refused:") {
                return Ok(false);
            }
            InitialPromptOutcome::SendFailure {
                code: "internal_doc_input_refused".into(),
                message: reason,
            }
        } else {
            if has_worktree {
                ports.note_worktree_preparation_ready(&task.background_task_id, now_ms());
            }
            crate::heap_future::heap_future(|| {
                self.dispatch_initial_prompt(ports, task, session_id, provider_id)
            })
            .await
        };
        // A named launch failure (a mason without its fetch plan) carries its own reason; the
        // host's recorded rejection is read only for an unnamed one.
        let check_session_refusal = matches!(
            outcome,
            InitialPromptOutcome::TerminalFailure | InitialPromptOutcome::SendFailure { .. }
        );
        let mut role_refusal = None;
        let named = match outcome {
            InitialPromptOutcome::Durable => {
                ports.forget_worktree_preparation(&task.background_task_id);
                self.launches_held_back.forget(&task.background_task_id);
                return Ok(true);
            }
            InitialPromptOutcome::RetryLater => return Ok(false),
            InitialPromptOutcome::PlanFailure(reason) => {
                Some(("initial_prompt_failed".to_string(), reason))
            }
            InitialPromptOutcome::SendFailure { code, message } => Some((code, message)),
            InitialPromptOutcome::RoleRefusal(error) => {
                if error.retryable {
                    return Ok(false);
                }
                let named = Some((error.code.to_string(), error.message.clone()));
                role_refusal = Some(error);
                named
            }
            InitialPromptOutcome::TerminalFailure => None,
        };
        if check_session_refusal
            && named.as_ref().is_none_or(|(code, _)| {
                code != crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED
                    && code != crate::llm_runner_consumer::spend_limit::SPEND_LIMIT_DECLINED
                    && code != "plan_baseline_unconfirmed"
            })
            && self
                .handle_session_open_refusal(ports, session_id, provider_id)
                .await
        {
            return Ok(false);
        }
        ports.forget_worktree_preparation(&task.background_task_id);
        // fail_unbound_task is for an UNBOUND task; here the session IS bound, so terminalize
        // through finalize_terminal (re-reads, writes the abort + parent-notify intents, and
        // releases the slot exactly once). SessionError is legal from `starting`.
        if let Ok(Some(cur)) = self.ctx.store.get_task(&task.background_task_id) {
            let intent = || {
                self.ctx
                    .store
                    .get_intent(&format!("initial-prompt-{}", task.background_task_id))
                    .ok()
                    .flatten()
            };
            // The host's terminal effect already records the rejection. Carry its
            // message into the task and wake instead of losing the cause at this boundary.
            let (refusal, detail) = match named {
                Some((code, _))
                    if code
                        == crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED =>
                {
                    (Some(code), None)
                }
                Some((code, reason)) => (Some(code), Some(reason)),
                None => (
                    intent()
                        .and_then(|intent| intent.error_code)
                        .filter(|code| crate::routing_wait::account_refusal_code(code)),
                    intent().and_then(|intent| {
                        intent
                            .error_json
                            .as_deref()
                            .map(|raw| terminal_effect_message(Some(raw)))
                            .or(intent.error_code)
                    }),
                ),
            };
            let code = refusal.as_deref().unwrap_or("initial_prompt_failed");
            let _ = self
                .finalize_terminal(
                    ports,
                    &cur,
                    TaskTransitionEvent::SessionError,
                    code,
                    detail,
                    false,
                )
                .await;
        }
        role_refusal.map_or(Ok(false), Err)
    }

    pub fn insert_candidacy(
        &self,
        ports: &dyn WorkPorts,
        session_id: String,
        candidacy: SessionCandidacy,
    ) {
        let owner = candidacy.owner_provider_id.clone();
        if let Ok(Some(task)) = self.ctx.store.get_task_by_session(&session_id) {
            self.working_set.remember(&task);
        }
        crate::session_lock!(self.candidacy, Candidacy).insert(session_id.clone(), candidacy);
        ports.resolve_harness_session(&session_id);
        if is_substrate_owner(&owner).is_some() {
            ports.ensure_task_lifecycle_subscription(&session_id);
        }
    }

    pub fn insert_candidacy_if_absent(
        &self,
        ports: &dyn WorkPorts,
        session_id: String,
        candidacy: SessionCandidacy,
    ) -> bool {
        let owner = candidacy.owner_provider_id.clone();
        let inserted = {
            let mut map = crate::session_lock!(self.candidacy, Candidacy);
            if map.contains_key(&session_id) {
                false
            } else {
                map.insert(session_id.clone(), candidacy);
                true
            }
        };
        if inserted {
            ports.resolve_harness_session(&session_id);
        }
        if inserted && is_substrate_owner(&owner).is_some() {
            ports.ensure_task_lifecycle_subscription(&session_id);
        }
        inserted
    }

    /// Re-register a running substrate task when the periodic status sweep finds its
    /// candidacy intact but its transport subscription missing.
    pub fn ensure_running_substrate_subscription(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        task: &ManagerTaskRecord,
    ) {
        let task_is_attached = task.task_state.as_deref() == Some("running")
            && task
                .owner_provider_id
                .as_deref()
                .and_then(is_substrate_owner)
                .is_some();
        let candidacy_exists =
            crate::session_lock!(self.candidacy, Candidacy).contains_key(session_id);
        if task_is_attached
            && candidacy_exists
            && !self
                .ctx
                .subscription_hub
                .has_task_lifecycle_subscription(session_id)
        {
            ports.ensure_task_lifecycle_subscription(session_id);
        }
    }

    /// The registered residual-core consumer owns candidacy checks and task-row
    /// access. The subscription hub receives only this derived routing context.
    pub fn task_lifecycle_subscription_context(
        &self,
        session_id: &str,
    ) -> subscription_hub::SubscriptionEligibility<subscription_hub::SubscriptionContext> {
        if !crate::session_lock!(self.candidacy, Candidacy,
            _error => subscription_hub::SubscriptionEligibility::Ineligible)
        .contains_key(session_id)
        {
            return subscription_hub::SubscriptionEligibility::Ineligible;
        }
        let task = match self.ctx.store.task_run_projection_by_session(session_id) {
            Ok(Some(task)) => task,
            Ok(None) => return subscription_hub::SubscriptionEligibility::Ineligible,
            Err(error) => {
                return subscription_hub::SubscriptionEligibility::Unknown(error.to_string())
            }
        };
        if task.task_state.as_deref() != Some("running") {
            return subscription_hub::SubscriptionEligibility::Ineligible;
        }
        subscription_hub::SubscriptionEligibility::Ready(subscription_hub::SubscriptionContext {
            project_root: task
                .worktree_path
                .or(task.parent_directory)
                .map(PathBuf::from)
                .unwrap_or_else(|| self.ctx.project_root.clone()),
            abort_initiated: task.abort_initiated,
        })
    }

    /// Per-frame form of [`Self::task_lifecycle_subscription_context`]: the same
    /// candidacy and `running` checks and the current abort flag, without the
    /// launch-time routing the open stream already holds. It reads only the task
    /// state and the run's abort flag.
    pub fn task_lifecycle_frame_eligibility(
        &self,
        session_id: &str,
    ) -> subscription_hub::SubscriptionEligibility<bool> {
        if !crate::session_lock!(self.candidacy, Candidacy,
            _error => subscription_hub::SubscriptionEligibility::Ineligible)
        .contains_key(session_id)
        {
            return subscription_hub::SubscriptionEligibility::Ineligible;
        }
        match self.ctx.store.task_run_state_by_session(session_id) {
            Ok(Some(task)) if task.task_state.as_deref() == Some("running") => {
                subscription_hub::SubscriptionEligibility::Ready(task.abort_initiated)
            }
            Ok(_) => subscription_hub::SubscriptionEligibility::Ineligible,
            Err(error) => subscription_hub::SubscriptionEligibility::Unknown(error.to_string()),
        }
    }
}
