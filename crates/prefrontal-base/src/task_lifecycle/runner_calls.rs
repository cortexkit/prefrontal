use crate::clock::now_ms;
use crate::effect_dispatch::dispatch_one;
use crate::effect_dispatch::sweep_provider_or_warn;
use crate::effect_dispatch::EffectDispatchInput;
use crate::llm_runner_consumer::oneshot::LlmOneshotOutcome;
use crate::llm_runner_consumer::oneshot::LlmOneshotParams;
use crate::llm_runner_consumer::service_items::consult_attempt_session_bind;
use crate::llm_runner_consumer::service_items::detail_with_usage;
use crate::llm_runner_consumer::service_items::gather_wire_session;
use crate::llm_runner_consumer::service_items::latest_assistant_text;
use crate::llm_runner_consumer::service_items::lineage_usage;
use crate::llm_runner_consumer::service_items::llm_finished_send_error;
use crate::llm_runner_consumer::service_items::llm_oneshot_error_from_consumer;
use crate::llm_runner_consumer::service_items::llm_oneshot_error_value;
use crate::llm_runner_consumer::service_items::llm_oneshot_scope_owner_mismatch_error;
use crate::llm_runner_consumer::service_items::llm_oneshot_status_outcome;
use crate::llm_runner_consumer::service_items::llm_send_outcome_unknown;
use crate::llm_runner_consumer::service_items::mint_oneshot_session_id;
use crate::llm_runner_consumer::service_items::oneshot_structured_output_report;
use crate::llm_runner_consumer::service_items::record_mason_submission;
use crate::llm_runner_consumer::service_items::runner_wire_session;
use crate::llm_runner_consumer::service_items::transcript_lookup_session;
use crate::llm_runner_consumer::service_items::AbandonedSendGuard;
use crate::llm_runner_consumer::service_items::LlmOneshotError;
use crate::llm_runner_consumer::service_items::ObserveRunGuard;
use crate::llm_runner_consumer::service_items::RunnerTranscriptRoute;
use crate::llm_runner_consumer::service_items::TranscriptRoute;
use crate::llm_runner_consumer::service_items::TRANSCRIPT_ACTIVITY_STATUS_PROBE_TIMEOUT;
use crate::llm_runner_consumer::service_items::{
    runner_transcript_matches, runner_transcript_page,
};
use crate::llm_runner_consumer::BrocaUsage;
use crate::llm_runner_consumer::LlmRunnerConsumer;
use crate::llm_runner_consumer::LlmRunnerConsumerError;
use crate::llm_runner_consumer::LlmRunnerEffectExecutor;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::llm_runner_consumer::WorkerFitError;
use crate::llm_runner_consumer::BROCA_MASON_WORKLOAD;
use crate::op_error::ManagerOpError;
use crate::routing_wire::RouteOutcome;
use crate::task_lifecycle::runner_wait::RunnerRecovery;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use crate::task_lifecycle::work_recovery_items::ProgressEdit;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::write_progress_key;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::task_workload;
use crate::work_run_state::worker_substrate;
use prefrontal_core::consult::ConsultStore;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::path::PathBuf;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

const RUNNER_ADMISSION_SINCE_KEY: &str = "runner_admission_unavailable_since";
const RUNNER_ADMISSION_LIMIT_MS: i64 = 15 * 60_000;

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Run documents `persist_mason_report_snapshot` wrote on this thread.
    static MASON_REPORT_SNAPSHOT_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static MASON_REPORT_SNAPSHOT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many run documents the Mason report snapshot path wrote on the calling
/// thread, for tests that check a status read with nothing new writes nothing.
#[cfg(any(test, feature = "test-support"))]
pub fn mason_report_snapshot_writes_on_this_thread() -> usize {
    MASON_REPORT_SNAPSHOT_WRITES.with(std::cell::Cell::get)
}

#[cfg(any(test, feature = "test-support"))]
pub fn mason_report_snapshot_reads_on_this_thread() -> usize {
    MASON_REPORT_SNAPSHOT_READS.with(std::cell::Cell::get)
}

impl WorkService {
    /// Relays person-only replies without passing through any model-facing queue.
    /// Caller identity is transport authority and must never come from params.
    pub async fn session_user_command_op(
        &self,
        method: &str,
        params: Value,
        caller: Option<&str>,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        use crate::user_commands::{invalid, text, unsupported, INVOKE};
        use prefrontal_core_store::session_scope::{ScopeHarness, SessionScopeKind};
        let caller = caller.filter(|caller| !caller.is_empty()).ok_or_else(|| {
            subc_protocol::ErrorBody::new(
                "unauthorized_caller",
                "user commands require a verified caller",
            )
        })?;
        let target = if params.get("session").is_some() {
            if params.get("session_ref").is_some() {
                return Err(invalid("session_ref"));
            }
            text(&params, "session", 4096)?
        } else {
            text(&params, "session_ref", 4096)?
        };
        fn store_error(error: impl std::fmt::Display) -> subc_protocol::ErrorBody {
            subc_protocol::ErrorBody::new("store_error", error.to_string())
        }
        let mut row = self
            .ctx
            .store
            .session_scope_for_ref(target)
            .map_err(store_error)?;
        let session = row
            .as_ref()
            .and_then(|row| row.bound_session.as_deref())
            .and_then(|bound| bound.strip_prefix("broca:"))
            .unwrap_or(target);
        let session = crate::llm_runner_consumer::unwrap_broca_session(session).to_string();
        // Any task binding is a worker, including terminal tasks and stale scopes.
        // Check this before opening a runner connection or reading its description.
        if self
            .ctx
            .store
            .get_task_by_session(&session)
            .map_err(store_error)?
            .is_some()
            || row
                .as_ref()
                .is_some_and(|row| row.kind == SessionScopeKind::Worker)
            || self
                .ctx
                .store
                .get_llm_attempt_by_session(&session)
                .map_err(store_error)?
                .is_some()
            || self
                .ctx
                .store
                .observe_run("oneshot", &session)
                .map_err(store_error)?
                .is_some()
        {
            return Err(subc_protocol::ErrorBody::new(
                "no_person",
                "worker sessions have no person",
            ));
        }
        // Resolve the runner's session_ref, core's scope_ref, or the native session
        // ID from core's session list by matching registered heads.
        if row.is_none() {
            for candidate in self
                .ctx
                .store
                .list_live_session_scopes()
                .map_err(store_error)?
            {
                if candidate.kind != SessionScopeKind::Head
                    || candidate.harness != ScopeHarness::Broca
                {
                    continue;
                }
                let Some(native) = candidate
                    .bound_session
                    .as_deref()
                    .and_then(|s| s.strip_prefix("broca:"))
                else {
                    continue;
                };
                // TRANSITION: a caller may still hold the folder-based reference
                // of this head; computing the head's reference remembers it, and
                // the caller's reference is read through the same translation run
                // events use. Both go with that translation (see
                // `crate::session_ref::current`).
                let matches = native == target
                    || self
                        .resolve_enqueue_target_directory(native)
                        .is_some_and(|root| {
                            crate::session_ref::broca_remembering_legacy("broca", &root, native)
                                == crate::session_ref::current(target.to_owned())
                        });
                if matches {
                    if row.is_some() {
                        return Err(unsupported("ambiguous_session"));
                    }
                    row = Some(candidate);
                }
            }
        }
        let row = row
            .filter(|row| row.removed_at.is_none())
            .ok_or_else(|| unsupported("no_runner_for_session"))?;
        if row.kind == SessionScopeKind::Worker {
            return Err(subc_protocol::ErrorBody::new(
                "no_person",
                "worker sessions have no person",
            ));
        }
        if row.harness != ScopeHarness::Broca {
            return Err(unsupported("no_runner_for_session"));
        }
        let native = row
            .bound_session
            .as_deref()
            .and_then(|s| s.strip_prefix("broca:"))
            .ok_or_else(|| unsupported("no_runner_for_session"))?;
        let agent = self
            .ctx
            .store
            .get_agent_row(
                row.agent_id
                    .as_deref()
                    .ok_or_else(|| unsupported("no_runner_for_session"))?,
            )
            .map_err(store_error)?
            .ok_or_else(|| unsupported("no_runner_for_session"))?;
        let live = agent.terminal.is_none()
            && agent.residence.as_ref().is_some_and(|residence| {
                residence.state == prefrontal_core_store::agent_registry::ResidenceState::Live
                    && residence.harness
                        == prefrontal_core_store::agent_registry::ResidenceHarness::Broca
                    && serde_json::from_str::<Value>(&residence.address_json)
                        .ok()
                        .is_some_and(|address| address["lineage"] == native)
            });
        if !live {
            return Err(unsupported("no_runner_for_session"));
        }
        self.resolve_enqueue_target_directory(native)
            .ok_or_else(|| unsupported("no_runner_for_session"))?;
        let request = if method == INVOKE {
            let command = text(&params, "command", 32)?;
            let input = params["input"]
                .as_str()
                .filter(|input| input.len() <= 4096)
                .ok_or_else(|| invalid("input"))?;
            let id =
                crate::user_commands::invocation_id(caller, text(&params, "invocation_id", 4096)?)?;
            serde_json::to_value(
                cortexkit_role_llm_runner::user_commands::UserCommandRequest::new(
                    command, input, id,
                ),
            )
            .expect("user command serializes")
        } else {
            serde_json::to_value(
                cortexkit_role_llm_runner::user_commands::UserCommandStatusRequest::new(text(
                    &params, "call_key", 4096,
                )?),
            )
            .expect("user command status serializes")
        };
        let consumer = self
            .llm_runner_consumer()
            .await
            .map_err(|error| subc_protocol::ErrorBody::new("runner_unavailable", error.message))?;
        consumer.user_command_relay(native, method, request).await
    }

    pub async fn llm_runner_consumer_runtime_start_task_body(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
    ) -> Result<Value, ManagerOpError> {
        let session_id = task_id.to_string();
        let started = now_ms();
        let cur = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError::store(format!("Worker start: task {task_id} gone")))?;
        if cur.session_id.is_none()
            && cur
                .model_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .as_ref()
                .and_then(prefrontal_core::manager::substrate::WorkerPlacement::from_model)
                .is_some()
        {
            let placement = cur.worker_placement();
            let root = task_project_root(&self.ctx.project_root, &cur);
            let needs = if task_workload(&cur).as_deref() == Some(BROCA_MASON_WORKLOAD)
                || cur.agent.as_deref() == Some("mason")
            {
                crate::llm_runner_consumer::WorkerNeeds::Mason
            } else {
                crate::llm_runner_consumer::WorkerNeeds::SubmitTool
            };
            if let Err(error) = crate::heap_future::heap_future(|| {
                self.open_worker_runner(&placement, &root, &session_id, needs)
            })
            .await
            {
                if error.code == "runner_unavailable"
                    && !self
                        .runner_outage_for(&placement.module)
                        .is_some_and(|outage| outage.is_gone())
                    && self.runner_admission_can_retry(task_id, now_ms())
                {
                    // The recovery sweep sends this task back to the launch queue: no session
                    // was bound and no session creation request was recorded.
                    return Ok(json!({
                        "ok": true, "backgroundTaskId": task_id, "state": "waiting",
                        "reason": error.code, "note": error.message,
                    }));
                }
                if crate::heap_future::heap_future(|| {
                    self.fail_unbound_task(ports, task_id, error.code, &error.message)
                })
                .await
                {
                    self.ctx
                        .store
                        .finalize_unlaunched(task_id, error.code, now_ms())
                        .map_err(ManagerOpError::store)?;
                    crate::scope_owner::scope_set_changed();
                }
                return Ok(
                    json!({"ok":false,"backgroundTaskId":task_id,"state":"error","code":error.code,"error":error.message}),
                );
            }
        }
        if cur.session_id.as_deref() != Some(session_id.as_str()) {
            self.ctx
                .store
                .set_task_session(task_id, &session_id, cur.row_version, now_ms())
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
        }
        let task = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| {
                ManagerOpError::store(format!("Worker start: task {task_id} gone after bind"))
            })?;
        // Recovery can observe the durable bind before worktree readiness and
        // the first prompt finish. Refresh every compared field from the same
        // reloaded row so a launch held `starting` does not leave memory unbound.
        self.working_set.remember(&task);
        // The first send runs beneath this call; keep its large future out of
        // this frame (unoptimized builds give every call site its own slot).
        let prompted = crate::heap_future::heap_future(|| {
            self.apply_initial_prompt_with_role_refusal(
                ports,
                &task,
                &session_id,
                BROCA_SUBSTRATE_OWNER,
            )
        })
        .await;
        let prompted = match prompted {
            Ok(prompted) => prompted,
            Err(error) => {
                let mut reply = crate::task_lifecycle::mason_role::role_refusal(error);
                reply["backgroundTaskId"] = json!(task_id);
                return Ok(reply);
            }
        };
        if !prompted {
            if let Some(wait) = self.routing_wait_for_task(task_id) {
                return Ok(json!({
                    "ok": true, "backgroundTaskId": task_id, "sessionId": session_id,
                    "state": "waiting", "reason": wait.reason, "retryAt": wait.retry_at,
                    "note": wait.message(),
                }));
            }
            if let Ok(Some(task)) = self.ctx.store.get_task(task_id) {
                // A permanent refusal already ended the launch. Return its cause,
                // not a starting reply that promises a recovery retry.
                if task.task_state.as_deref() == Some("error") {
                    return Ok(
                        json!({"ok": false, "backgroundTaskId": task_id, "state": "error", "code": task.terminal_reason, "reason": task.terminal_reason, "error": task.last_error}),
                    );
                }
            }
            return Ok(json!({
                "ok": true, "backgroundTaskId": task_id, "sessionId": session_id,
                "state": "starting", "note": "Prompt dispatch deferred"
            }));
        }
        match self
            .transition_task(
                ports,
                task_id,
                TaskTransitionEvent::SessionCreatedAndPrompted,
                move |u| {
                    u.started_at = Some(started);
                },
            )
            .await
        {
            Ok(TransitionResult::Applied) => {
                self.insert_candidacy(
                    ports,
                    session_id.clone(),
                    SessionCandidacy::new(started, BROCA_SUBSTRATE_OWNER.to_string(), None),
                );
                self.drain_startup_steers(ports, task_id).await;
                Ok(json!({
                    "ok": true, "backgroundTaskId": task_id, "sessionId": session_id,
                    "state": "running"
                }))
            }
            Ok(TransitionResult::Lost) | Ok(TransitionResult::Illegal { .. }) => Ok(json!({
                "ok": true, "backgroundTaskId": task_id, "sessionId": session_id,
                "state": "starting", "note": "Running transition owned elsewhere"
            })),
            Err(e) => Err(e),
        }
    }

    fn runner_admission_can_retry(&self, task_id: &str, now: i64) -> bool {
        self.update_progress_with_retry(task_id, now, |task| {
            if task.task_state.as_deref() != Some("starting") || task.session_id.is_some() {
                return ProgressEdit::Done(false);
            }
            let progress = task.progress_json.as_deref();
            let since = progress
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|value| value[RUNNER_ADMISSION_SINCE_KEY].as_i64());
            match since {
                Some(since) => {
                    ProgressEdit::Done(now < since.saturating_add(RUNNER_ADMISSION_LIMIT_MS))
                }
                None => ProgressEdit::progress(
                    write_progress_key(progress, RUNNER_ADMISSION_SINCE_KEY, Some(json!(now))),
                    true,
                ),
            }
        })
        // If a concurrent writer wins, recovery can retry after rereading the task.
        .unwrap_or(true)
    }

    /// Find the session's transcript route in durable records.
    pub fn resolve_transcript_route(
        &self,
        session_id: &str,
    ) -> Result<Option<TranscriptRoute>, ManagerOpError> {
        let lookup_session = transcript_lookup_session(session_id);
        let task = match self
            .ctx
            .store
            .task_routing_by_session(lookup_session)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            Some(task) => Some(task),
            None if lookup_session != session_id => self
                .ctx
                .store
                .task_routing_by_session(session_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?,
            None => None,
        };
        if let Some(task) = task {
            let session = task.session_id.as_deref().unwrap_or(lookup_session);
            if self
                .ctx
                .store
                .task_placement_for_session(session)
                .map_err(ManagerOpError::store)?
                .is_some()
            {
                return Ok(Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
                    project_root: task
                        .directory
                        .as_ref()
                        .map(PathBuf::from)
                        .unwrap_or_else(|| self.ctx.project_root.clone()),
                    session: runner_wire_session(session),
                })));
            }
            return Ok(Some(
                match WorkerSubstrate::parse(task.substrate.as_deref()) {
                    Some(WorkerSubstrate::Opencode) => TranscriptRoute::Opencode,
                    _ => TranscriptRoute::IdentityUnsupported,
                },
            ));
        }

        let attempt = match self
            .ctx
            .store
            .get_llm_attempt_by_session(lookup_session)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            Some(attempt) => Some(attempt),
            None if lookup_session != session_id => self
                .ctx
                .store
                .get_llm_attempt_by_session(session_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?,
            None => None,
        };
        if let Some(attempt) = attempt {
            let consult = self
                .ctx
                .store
                .get_consult(&attempt.consult_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .ok_or_else(|| {
                    ManagerOpError::executor(format!(
                        "read transcript page: consult {} for attempt {} is missing",
                        attempt.consult_id, attempt.attempt_id
                    ))
                })?;
            if consult.caller_directory.trim().is_empty() {
                return Err(ManagerOpError::executor(format!(
                    "read transcript page: consult {} has no caller directory",
                    consult.consult_id
                )));
            }
            return Ok(Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
                project_root: consult_attempt_session_bind(&attempt, &consult.caller_directory),
                session: runner_wire_session(&attempt.session_id),
            })));
        }

        let oneshot = match self
            .ctx
            .store
            .observe_run("oneshot", lookup_session)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            Some(run) => Some(run),
            None if lookup_session != session_id => self
                .ctx
                .store
                .observe_run("oneshot", session_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?,
            None => None,
        };
        if let Some(run) = oneshot {
            return Ok(Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
                project_root: PathBuf::from(run.project_root),
                session: runner_wire_session(&run.session_id),
            })));
        }

        let looks_like_broca_session = matches!(
            lookup_session.split('-').next(),
            Some("consult") | Some("oneshot")
        );
        if looks_like_broca_session {
            if lookup_session.starts_with("consult-") {
                return Err(ManagerOpError::executor(format!(
                    "read transcript page: Broca session {session_id} has no stored consult record"
                )));
            }
            return Ok(Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
                project_root: self.ctx.project_root.clone(),
                session: runner_wire_session(lookup_session),
            })));
        }

        let has_opencode_route = self.session_directory_for_session(session_id).is_some()
            || self.resolve_enqueue_target_directory(session_id).is_some();
        Ok(has_opencode_route.then_some(TranscriptRoute::Opencode))
    }

    pub async fn lazy_fill_transcript_activity_state(
        &self,
        session_id: &str,
        route: Option<&TranscriptRoute>,
    ) {
        if self
            .ctx
            .session_activity_states
            .lock()
            .expect("session activity states poisoned")
            .contains_key(session_id)
        {
            return;
        }

        let probe = tokio::time::timeout(TRANSCRIPT_ACTIVITY_STATUS_PROBE_TIMEOUT, async {
            match route {
                Some(TranscriptRoute::Broca(route)) => {
                    let consumer = self
                        .llm_runner_consumer_for_session(&route.session)
                        .await
                        .ok()?;
                    match crate::bus::broca_run_events::read_as(
                        "transcript_activity",
                        consumer
                            // Boot-recovery wants only "is this session busy now": session status.
                            .status(&route.project_root, &route.session, None, false),
                    )
                    .await
                    {
                        // A parked run still owns the session: report it busy, as before the
                        // lifecycle distinguished parked from generating.
                        Ok(Some(status)) if status.is_active() || status.is_waiting() => {
                            Some(HostStatusProbe::Active)
                        }
                        Ok(Some(CanonicalStatus::Terminal { .. })) | Ok(None) => {
                            Some(HostStatusProbe::Gone)
                        }
                        Ok(Some(_)) => Some(HostStatusProbe::Idle),
                        Err(_) => Some(HostStatusProbe::Unconfirmed),
                    }
                }
                Some(TranscriptRoute::Opencode | TranscriptRoute::IdentityUnsupported) | None => {
                    None
                }
            }
        })
        .await
        .ok()
        .flatten();

        let state = match probe {
            Some(HostStatusProbe::Active) => "busy",
            Some(HostStatusProbe::Idle) => "idle",
            Some(HostStatusProbe::Gone | HostStatusProbe::Unconfirmed) | None => return,
        };
        let observed_at = now_ms();
        self.ctx
            .session_activity_states
            .lock()
            .expect("session activity states poisoned")
            .entry(session_id.to_string())
            // A canonical event may have landed while the host probe was in flight. Its newer
            // observation wins over this boot-recovery snapshot.
            .or_insert((state, observed_at));
    }

    pub async fn read_session_transcript(&self, params: Value) -> Result<Value, ManagerOpError> {
        let session_id = req_str(&params, "session")?;
        if session_id.trim().is_empty() {
            return Err(ManagerOpError::invalid("session must not be empty"));
        }
        let message_ordinal = params
            .get("messageOrdinal")
            .map(|value| {
                value
                    .as_i64()
                    .filter(|ordinal| *ordinal >= 0 && *ordinal < i64::MAX)
                    .ok_or_else(|| {
                        ManagerOpError::invalid(
                            "messageOrdinal must be an integer >= 0 and < i64::MAX",
                        )
                    })
            })
            .transpose()?
            .map(|ordinal| ordinal as u64);
        let route = self.resolve_transcript_route(&session_id)?;
        let full_content_unavailable = match message_ordinal {
            Some(ordinal) => match self
                .read_full_transcript_message(ordinal, route.as_ref())
                .await
            {
                Ok(page) => return Ok(page),
                Err(reason) => Some(reason),
            },
            None => None,
        };
        let limit = if message_ordinal.is_some() {
            1
        } else {
            params
                .get("limit")
                .map(|value| {
                    value.as_u64().ok_or_else(|| {
                        ManagerOpError::invalid("limit must be a non-negative integer")
                    })
                })
                .transpose()?
                .unwrap_or(100)
                .min(100)
        };
        if matches!(route, Some(TranscriptRoute::IdentityUnsupported)) {
            return Err(ManagerOpError::executor(format!(
                "read transcript page: session {session_id} has an unsupported stored substrate"
            )));
        }
        self.lazy_fill_transcript_activity_state(&session_id, route.as_ref())
            .await;
        let Some(TranscriptRoute::Broca(route)) = route else {
            return Err(ManagerOpError::executor(format!(
                "session '{session_id}' has no available transcript provider"
            )));
        };
        let consumer = self.llm_runner_consumer_for_session(&route.session).await?;
        if let Some(filter) = params.get("filter").and_then(Value::as_str) {
            // Broca's newest page is only a tail. A forward read from ordinal zero
            // follows every continuation and checks that the pages fit together.
            let read_page = |ordinal| {
                crate::bus::broca_run_events::read_as(
                    "transcript_page",
                    consumer.observed_page(
                        &route.project_root,
                        &route.session,
                        Some(ordinal),
                        crate::llm_runner_consumer::READ_LIMIT,
                    ),
                )
            };
            let first = read_page(0)
                .await
                .or_else(crate::llm_runner_consumer::exhausted_read_page)
                .map_err(|error| {
                    ManagerOpError::executor(format!("read transcript page: {error}"))
                })?;
            let page = crate::llm_runner_consumer::finish_read_pages(first, 0, read_page)
                .await
                .map_err(|error| {
                    ManagerOpError::executor(format!("read transcript page: {error}"))
                })?;
            return Ok(runner_transcript_matches(page, filter, limit as usize));
        }
        let result = crate::bus::broca_run_events::read_as(
            "transcript_page",
            consumer.observed_page(&route.project_root, &route.session, message_ordinal, limit),
        )
        .await;
        let page = if message_ordinal.is_some() {
            result.or_else(crate::llm_runner_consumer::exhausted_read_page)
        } else {
            result
        }
        .map_err(|error| ManagerOpError::executor(format!("read transcript page: {error}")))?;
        if page.messages.is_empty()
            && message_ordinal.is_none()
            && page.snapshot_identity().is_none()
            && page.lineage_state.last_run_id.is_none()
            && page.lineage_state.state.is_none()
            && page.lineage_state.reason.is_none()
            && page.lineage_state.error.is_none()
        {
            return Err(ManagerOpError::executor(format!(
                "read transcript page: Broca session {} has no lineage in Broca",
                route.session
            )));
        }
        let mut reply = runner_transcript_page(page);
        if let Some(reason) = full_content_unavailable {
            // A retained list row is still useful when the complete record is unavailable.
            reply["fullContentUnavailable"] = json!(reason);
        }
        Ok(reply)
    }

    pub async fn read_full_transcript_message(
        &self,
        ordinal: u64,
        route: Option<&TranscriptRoute>,
    ) -> Result<Value, String> {
        match route {
            Some(TranscriptRoute::Broca(route)) => {
                let consumer = self
                    .llm_runner_consumer_for_session(&route.session)
                    .await
                    .map_err(|error| error.message)?;
                crate::llm_runner_consumer::full_message::broca_message(
                    &consumer,
                    &route.project_root,
                    &route.session,
                    ordinal,
                )
                .await
            }
            Some(TranscriptRoute::IdentityUnsupported) => {
                Err("unsupported stored substrate".into())
            }
            Some(TranscriptRoute::Opencode) | None => {
                Err("no available transcript provider".into())
            }
        }
    }

    /// Fetch immutable per-model timing after a named terminal run is observed.
    pub fn spawn_broca_run_result_generation(&self, session_id: &str, run_id: &str) {
        let run_id = run_id.trim();
        if run_id.is_empty() {
            return;
        }
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return;
        };
        let work = self.clone();
        let session_id = session_id.to_owned();
        let run_id = run_id.to_owned();
        let root = task_project_root(&self.ctx.project_root, &task);
        // The terminal stream carries only accounting totals. Fetch generation timing
        // separately, off the subscription stream, so telemetry never delays worker frames.
        tokio::spawn(async move {
            let Ok(consumer) = work.llm_runner_consumer_for_session(&session_id).await else {
                return;
            };
            match consumer.run_result(&root, &session_id, &run_id).await {
                Ok(result) if result.run_id == run_id => {
                    if let Some(usage) = result.usage.as_ref() {
                        crate::llm_runner_consumer::spawn_broca_run_generation(
                            Arc::clone(&work.ctx.route_cooldown_recorder), &task,
                            &run_id, result.state, usage, now_ms(),
                        );
                    }
                }
                Ok(_) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: Broca generation result named another run than {run_id}"),
                Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: Broca generation result for {run_id} unavailable: {error}"),
            }
        });
    }

    /// Stores a terminal run's accumulated usage with the worker's existing durable run state,
    /// and reports it to routing as that run's usage row.
    ///
    /// `run_id` is the run the terminal unit names. A unit without one (a Broca build that
    /// predates the field) is stored but not reported: guessing the run from the task's
    /// latest send could file this run's usage under a later run's id, and routing would then
    /// drop the later run's own report as a duplicate.
    pub async fn llm_runner_consumer_runtime_record_substrate_usage(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        usage: BrocaUsage,
    ) {
        let Ok(Some(initial_task)) = self.ctx.store.get_task_by_session(session_id) else {
            return;
        };
        if let Some(run) = run_id {
            let state = parse_llm_runner_run_state(&initial_task);
            if let Err(error) = crate::routing_report::record_usage(
                &self.ctx.store,
                &initial_task,
                &state,
                run,
                &usage,
                now_ms(),
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist route.report usage for {run}: {error}");
            }
            let work = self.clone();
            tokio::spawn(async move {
                if let Err(error) = crate::routing_report::sweep(
                    &work.ctx.store,
                    &work.ctx.route_cooldown_recorder,
                    now_ms(),
                )
                .await
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: route.report usage sweep: {error}");
                }
            });
        }
        let state_lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &initial_task.background_task_id,
        )
        .await;
        let _state_guard = state_lock.lock().await;
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return;
        };
        let mut state = parse_llm_runner_run_state(&task);
        if state.usage.as_ref() == Some(&usage) {
            return;
        }
        state.usage = Some(usage);
        let Ok(run_json) = serde_json::to_string(&state) else {
            return;
        };
        if let Err(error) = self.ctx.store.set_task_substrate_run_json(
            &task.background_task_id,
            Some(&run_json),
            now_ms(),
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not record terminal Broca usage for worker {}: {error}",
                task.background_task_id
            );
        }
    }

    pub async fn llm_runner_consumer(&self) -> Result<Arc<LlmRunnerConsumer>, ManagerOpError> {
        self.llm_runner_consumer_for_substrate(WorkerSubstrate::Broca)
            .await
    }

    pub async fn llm_runner_consumer_for_session(
        &self,
        session: &str,
    ) -> Result<Arc<LlmRunnerConsumer>, ManagerOpError> {
        let session = crate::llm_runner_consumer::unwrap_broca_session(session);
        let placement = self
            .ctx
            .store
            .task_placement_for_session(session)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let placement = match placement {
            Some(placement) => placement,
            None => self
                .ctx
                .store
                .transient_worker_placement(session)
                .map_err(ManagerOpError::store)?
                .unwrap_or_default(),
        };
        self.llm_runner_consumer_for_placement(&placement).await
    }

    pub fn runner_reports_admissions_for_task(&self, task: &ManagerTaskRecord) -> bool {
        if !worker_substrate(task).is_llm_runner() {
            return false;
        }
        let state = parse_llm_runner_run_state(task);
        crate::llm_runner_consumer::run_reports_admissions(&state, state.status_run_id())
    }

    pub async fn llm_runner_consumer_for_substrate(
        &self,
        substrate: WorkerSubstrate,
    ) -> Result<Arc<LlmRunnerConsumer>, ManagerOpError> {
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::from_substrate(Some(
            substrate.as_db_str(),
        ));
        self.llm_runner_consumer_for_placement(&placement).await
    }

    pub async fn llm_runner_consumer_for_placement(
        &self,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Result<Arc<LlmRunnerConsumer>, ManagerOpError> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let key = if placement.module == crate::llm_runner_consumer::THALAMUS_MODULE_ID {
                WorkerSubstrate::ThalamusOpencode.as_db_str()
            } else {
                WorkerSubstrate::Broca.as_db_str()
            };
            let mut overrides = self.llm_runner_substrate_overrides.lock().unwrap();
            let key = if overrides.contains_key(&placement.module) {
                &placement.module
            } else {
                key
            };
            let scripted = overrides.get_mut(key).map(|(calls, result)| {
                *calls += 1;
                result.clone()
            });
            drop(overrides);
            if let Some(result) = scripted {
                let consumer = result.map_err(ManagerOpError::executor)?;
                consumer.set_read_events(&self.ctx.broca_run_events);
                return Ok(consumer);
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(consumer) = self.llm_runner_consumer_override.lock().unwrap().clone() {
            consumer.set_read_events(&self.ctx.broca_run_events);
            return Ok(consumer);
        }
        let consumer = Box::pin(self.ctx.subscription_hub.runner_consumer(placement))
            .await
            .map_err(|error| {
                ManagerOpError::executor(format!(
                    "couldn't connect to runner {} on harness {}: {error}",
                    placement.module, placement.harness
                ))
            })?;
        consumer.set_read_events(&self.ctx.broca_run_events);
        Ok(consumer)
    }

    pub async fn open_worker_runner(
        &self,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        root: &Path,
        session: &str,
        needs: crate::llm_runner_consumer::WorkerNeeds,
    ) -> Result<Arc<LlmRunnerConsumer>, ManagerOpError> {
        let consumer = self.llm_runner_consumer_for_placement(placement).await?;
        consumer
            .require_worker_fit(placement, root, session, needs)
            .await
            .map_err(|error| ManagerOpError {
                code: match &error {
                    WorkerFitError::DescribeUnavailable(_) => "runner_unavailable",
                    WorkerFitError::CapabilityMissing { .. } => "runner_capability_missing",
                },
                message: error.to_string(),
            })?;
        Ok(consumer)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_llm_runner_consumer_for_test(&self, consumer: Arc<LlmRunnerConsumer>) {
        *self.llm_runner_consumer_override.lock().unwrap() = Some(consumer);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_worker_runner_for_test(&self, consumer: Arc<LlmRunnerConsumer>) {
        self.llm_runner_substrate_overrides
            .lock()
            .unwrap()
            .insert(consumer.runner_name(), (0, Ok(consumer)));
    }

    /// Release runner sessions whose release intents are due (see
    /// `crate::runner_session_release`). Connects to the runner only when
    /// some intent is due.
    pub async fn run_runner_session_release_pass(
        &self,
    ) -> crate::runner_session_release::ReleasePass {
        self.run_runner_session_release_pass_at(now_ms()).await
    }

    /// Drive releases at the given clock time: sessions, then the sealed parts
    /// of deleted chats, then the sessions that only waited for one of those.
    pub async fn run_runner_session_release_pass_at(
        &self,
        now: i64,
    ) -> crate::runner_session_release::ReleasePass {
        let mut pass = self.release_due_sessions(now).await;
        if self.release_due_history_parts(now).await.released > 0 {
            pass += self.release_due_sessions(now).await;
        }
        pass
    }

    async fn release_due_history_parts(
        &self,
        now: i64,
    ) -> crate::history_part_release::PartReleasePass {
        let runners = tokio::sync::OnceCell::new();
        let runners = &runners;
        crate::history_part_release::run_part_release_pass(&self.ctx.store, now, |row| async move {
            let runners = runners.get_or_init(|| self.sealed_stores()).await;
            let runner = runners.get(&row.part.store)?;
            Some(
                runner
                    .release_history_part(&row.part, &row.request_key)
                    .await,
            )
        })
        .await
    }

    /// The running runners by the store each writes its sealed parts to. What
    /// a runner declares can depend on the harness it is asked for.
    async fn sealed_stores(&self) -> std::collections::BTreeMap<String, Arc<LlmRunnerConsumer>> {
        let mut stores = std::collections::BTreeMap::new();
        for (module, harness) in self.catalog_runner_harnesses().await {
            let placement =
                prefrontal_core::manager::substrate::WorkerPlacement::new(&module, Some(&harness));
            let Ok(consumer) = self.llm_runner_consumer_for_placement(&placement).await else {
                continue;
            };
            // A release is rare, and the module may have been updated since its
            // description was read for something else.
            let Ok(description) = consumer
                .role_description_fresh(consumer.connection_epoch())
                .await
            else {
                continue;
            };
            if let Some(store) = crate::history_part_release::declared_store(&description) {
                stores.entry(store.to_owned()).or_insert(consumer);
            }
        }
        stores
    }

    async fn catalog_runner_harnesses(&self) -> Vec<(String, String)> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let overridden: Vec<_> = self
                .llm_runner_substrate_overrides
                .lock()
                .unwrap()
                .values()
                .filter_map(|(_, runner)| runner.as_ref().ok())
                .map(|runner| runner.worker_placement())
                .map(|placement| (placement.module, placement.harness))
                .collect();
            if !overridden.is_empty() {
                return overridden;
            }
        }
        let modules = match crate::catalog_follower::read_daemon_catalog_modules(
            &self.ctx.connection_file,
            &self.ctx.catalog_consumer,
        )
        .await
        {
            Ok(modules) => modules,
            Err(error) => {
                tracing::debug!(
                    code = error.code,
                    "could not read which runners are there; their sealed parts wait"
                );
                return Vec::new();
            }
        };
        crate::agent_details::runner_harnesses_from_catalog(&modules)
            .into_iter()
            .flat_map(|(module, harnesses)| {
                harnesses
                    .into_iter()
                    .map(move |harness| (module.clone(), harness))
            })
            .collect()
    }

    async fn release_due_sessions(&self, now: i64) -> crate::runner_session_release::ReleasePass {
        use crate::runner_session_release::{
            cancel_owned_run, CleanupOutcome, OwnedRunCancel, ReleaseTarget,
        };
        use cortexkit_role_llm_runner::session_retention::ReleaseState;

        if let Err(error) = self
            .runner_cleanup_startup
            .get_or_try_init(|| async {
                let count = self.ctx.store.enqueue_terminal_runner_cleanup(now)?;
                if count > 0 {
                    tracing::warn!(count, "queued cancels for runner runs left behind by ended workers and sidekick readers");
                }
                Ok::<_, prefrontal_core_store::CoreStoreError>(())
            })
            .await
        {
            tracing::warn!(%error, "could not queue cancels for runs left behind by ended workers and sidekick readers; the next release pass tries again");
        }
        if let Err(error) = self.ctx.store.enqueue_abandoned_switch_source_releases(now) {
            tracing::warn!(%error, "could not queue abandoned switch source releases; the next release pass tries again");
        }
        crate::runner_session_release::run_placed_release_pass(
            &self.ctx.store,
            now,
            |root, session| {
                let root = if root.as_os_str().is_empty() {
                    &self.ctx.project_root
                } else {
                    root
                };
                crate::llm_runner_consumer::session_retention::may_release(root, session)
            },
            |placement, root, session, run, release, target, acknowledged_cancel_run_id| async move {
                let consumer = self
                    .llm_runner_consumer_for_placement(&placement)
                    .await
                    .ok()?;
                // A published move source is already frozen, and a session the
                // chat left runs nothing. Release them as their owner without
                // probing or trying to cancel a run.
                if matches!(
                    target,
                    ReleaseTarget::PublishedSwitchSource | ReleaseTarget::LeftSession
                ) {
                    return Some(crate::runner_session_release::release_head_session(&consumer, &session).await);
                }
                let root = if root.as_os_str().is_empty() {
                    &self.ctx.project_root
                } else {
                    &root
                };
                if let Some(run) = run {
                    match cancel_owned_run(&self.ctx.store, &consumer, root, &session, &run).await {
                        Ok(OwnedRunCancel::SessionAbsent) if release => {
                            return Some(Ok(CleanupOutcome::Released(ReleaseState::absent())));
                        }
                        Ok(_) => {}
                        Err(error) => return Some(Err(error)),
                    }
                }
                if !release {
                    return Some(Ok(CleanupOutcome::Cancelled));
                }
                if consumer.session_retention_declared().await != Some(true) {
                    return None;
                }
                if target == ReleaseTarget::FormerHead {
                    Some(crate::runner_session_release::release_former_head(
                        &consumer, &session, acknowledged_cancel_run_id.as_deref(),
                    ).await)
                } else {
                    Some(
                        crate::runner_session_release::release_completed_session(
                            &consumer, root, &session,
                        )
                        .await,
                    )
                }
            },
        )
        .await
    }

    pub fn llm_runner_effect_executor(
        &self,
        consumer: Arc<LlmRunnerConsumer>,
    ) -> LlmRunnerEffectExecutor {
        let work = self.clone();
        LlmRunnerEffectExecutor::new(
            consumer,
            Arc::clone(&self.ctx.store),
            self.ctx.project_root.clone(),
            Arc::clone(&self.llm_runner_task_locks),
        )
        .with_routing_recorder(Arc::clone(&self.ctx.route_cooldown_recorder))
        .with_worker_plan_refresh(
            self.ctx.connection_file.clone(),
            Arc::clone(&self.ctx.catalog_consumer),
            Arc::clone(&self.ctx.core_config),
            Arc::clone(&self.persona),
        )
        .with_session_readable(Arc::new(move |session| {
            work.runner_session_readable(session, now_ms())
        }))
        .with_worker_catalog(self.worker_catalog())
    }

    pub async fn llm_runner_consumer_runtime_dispatch_substrate_effect(
        &self,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        let consumer = self
            .llm_runner_consumer_for_session(
                input
                    .target_session
                    .as_deref()
                    .or(input.task_id.as_deref())
                    .unwrap_or_default(),
            )
            .await?;
        let executor = self.llm_runner_effect_executor(consumer);
        let mirror = Arc::clone(&self.llm_runner_mirror);
        // Plan/scoped-send and steer reconciliation keep a large executor future.
        // Heap-allocate it so nested stream-cut recovery fits the worker stack.
        let result = Box::pin(dispatch_one(
            self.ctx.store.as_ref(),
            &executor,
            &mirror,
            &input,
            now_ms(),
        ))
        .await
        .map_err(|e| ManagerOpError::executor(e.to_string()))?;
        if result.sweep_triggered {
            sweep_provider_or_warn(
                self.ctx.store.as_ref(),
                &mirror,
                &input.owner_provider,
                now_ms(),
            );
        }
        if let Some(id) = input.task_id.as_deref() {
            self.remember_refused_slot_prompt(id);
        }
        Ok(result.outcome)
    }

    pub async fn llm_runner_consumer_runtime_llm_oneshot<F>(
        &self,
        params: LlmOneshotParams,
        cancelled: F,
        decision: Option<&str>,
        caller_project_id: Option<&str>,
    ) -> LlmOneshotOutcome
    where
        F: std::future::Future<Output = ()>,
    {
        let session_id = mint_oneshot_session_id();
        // Oneshots bind to the daemon's STABLE root, never the caller's cwd: a
        // mason's worktree is reclaimed within the hour, and the bind triple is
        // the ONLY address a paused run has - six auth-paused oneshots bound to
        // a reclaimed worktree were unreachable by every management op (cancel
        // included) until the path was recreated by hand. The root is a naming
        // key (oneshot sends carry tools:[], nothing ever reads the directory);
        // uniqueness rides the session id, and the caller's directory stays in
        // params for the send itself.
        let project_root = self.ctx.project_root.clone();
        let model = format!("{}/{}", params.provider, params.model);
        let wire_session = gather_wire_session(&session_id);
        let placement = params.runner.as_ref().map(|runner| runner.placement());
        if self
            .ctx
            .store
            .start_observe_worker_run(
                "oneshot",
                &session_id,
                &wire_session,
                &project_root.to_string_lossy(),
                &model,
                now_ms(),
                caller_project_id,
                None,
                placement.as_ref(),
            )
            .is_err()
        {
            return LlmOneshotOutcome::Emit(llm_oneshot_error_value(LlmOneshotError { code:"attribution_store".into(),message:"prefrontal couldn't record who this call belongs to, so it didn't start the call; retry".into() }));
        }
        let mut observation = ObserveRunGuard::recorded(
            self.ctx.store.clone(),
            "oneshot",
            session_id.clone(),
            &wire_session,
        );
        let mut observed_usage = None;
        let mut observed_run = None;
        let mut structured_report = None;
        let contract = params.contract;
        let mut outcome = self
            .llm_oneshot_inner(
                params,
                cancelled,
                session_id.clone(),
                &mut observed_usage,
                &mut structured_report,
                decision,
                &mut observed_run,
            )
            .await;
        if let Some(decision) = decision {
            let route_outcome = match &outcome {
                LlmOneshotOutcome::Cancelled => RouteOutcome::Cancelled,
                LlmOneshotOutcome::Emit(value) if value.get("text").is_some() => {
                    RouteOutcome::Completed
                }
                LlmOneshotOutcome::Emit(value) => {
                    crate::llm_runner_consumer::oneshot_failure_route_outcome(
                        &value["error"].to_string(),
                    )
                }
            };
            let local_run = observed_run
                .as_deref()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("unstarted:{session_id}"));
            if let Err(error) = crate::routing_report::enqueue_outcome(
                &self.ctx.store,
                decision,
                &local_run,
                &session_id,
                route_outcome,
                None,
                observed_run.as_ref().and(observed_usage.as_ref()),
                now_ms(),
                observed_run.is_some(),
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist oneshot route.report: {error}");
            }
            let work = self.clone();
            tokio::spawn(async move {
                let _ = crate::routing_report::sweep(
                    &work.ctx.store,
                    &work.ctx.route_cooldown_recorder,
                    now_ms(),
                )
                .await;
            });
        }
        if let (LlmOneshotOutcome::Emit(value), Some(usage)) =
            (&mut outcome, observed_usage.as_ref())
        {
            if let Some(object) = value.as_object_mut() {
                object.insert("usage".to_string(), usage.as_json_value());
            }
        }
        // A contract call records Broca's enforcement and whether the caller's decoder
        // accepted the reply, so enforcement and retry rates can be counted per contract.
        let structured_detail = |reply: Option<&str>| {
            contract.as_ref().map(|contract| {
                crate::structured_output::observation_detail(
                    contract,
                    structured_report.as_ref(),
                    reply,
                )
            })
        };
        let with_structured = |mut detail: Value, structured: Option<Value>| {
            if let (Some(object), Some(structured)) = (detail.as_object_mut(), structured) {
                object.insert("structuredOutput".to_string(), structured);
            }
            detail
        };
        match &outcome {
            LlmOneshotOutcome::Emit(value) => {
                if let Some(text) = value.get("text").and_then(Value::as_str) {
                    observation.finish(
                        "ok",
                        detail_with_usage(
                            with_structured(
                                json!({ "preview": truncate_wire_preview(text, 500) }),
                                structured_detail(Some(text)),
                            ),
                            observed_usage.as_ref(),
                        ),
                    );
                } else {
                    let code = value
                        .get("error")
                        .and_then(|error| error.get("code"))
                        .and_then(Value::as_str)
                        .unwrap_or("unknown_error");
                    let state = if code == "timeout" {
                        "timeout"
                    } else {
                        "failed"
                    };
                    observation.finish(
                        state,
                        detail_with_usage(
                            with_structured(json!({ "errorCode": code }), structured_detail(None)),
                            observed_usage.as_ref(),
                        ),
                    );
                }
            }
            LlmOneshotOutcome::Cancelled => {
                observation.finish(
                    "failed",
                    with_structured(json!({ "errorCode": "cancelled" }), structured_detail(None)),
                );
            }
        }
        outcome
    }

    pub async fn llm_oneshot_inner<F>(
        &self,
        params: LlmOneshotParams,
        cancelled: F,
        session_id: String,
        observed_usage: &mut Option<BrocaUsage>,
        structured_report: &mut Option<crate::structured_output::RunReport>,
        decision: Option<&str>,
        observed_run: &mut Option<String>,
    ) -> LlmOneshotOutcome
    where
        F: std::future::Future<Output = ()>,
    {
        let consumer = match params.runner.as_ref() {
            Some(runner) => {
                Box::pin(self.open_worker_runner(
                    &runner.placement(),
                    &self.ctx.project_root,
                    &session_id,
                    crate::llm_runner_consumer::WorkerNeeds::FinalText,
                ))
                .await
            }
            None => self.llm_runner_consumer().await,
        };
        let consumer = match consumer {
            Ok(consumer) => consumer,
            Err(error) => {
                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(LlmOneshotError {
                    code: if error.code == "executor_error" {
                        "llm_runner_unavailable"
                    } else {
                        error.code
                    }
                    .into(),
                    message: error.message,
                }))
            }
        };
        let routes = crate::llm_runner_consumer::EphemeralSessionRoutes::new(
            consumer.clone(),
            &self.ctx.project_root,
            &session_id,
        );
        let outcome = self
            .llm_oneshot_on_consumer(
                params,
                cancelled,
                session_id,
                observed_usage,
                structured_report,
                &consumer,
                &routes,
                decision,
                observed_run,
            )
            .await;
        routes.close().await;
        outcome
    }

    pub async fn llm_oneshot_on_consumer<F>(
        &self,
        params: LlmOneshotParams,
        cancelled: F,
        session_id: String,
        observed_usage: &mut Option<BrocaUsage>,
        structured_report: &mut Option<crate::structured_output::RunReport>,
        consumer: &Arc<LlmRunnerConsumer>,
        routes: &crate::llm_runner_consumer::EphemeralSessionRoutes,
        decision: Option<&str>,
        observed_run: &mut Option<String>,
    ) -> LlmOneshotOutcome
    where
        F: std::future::Future<Output = ()>,
    {
        let original_send_id = format!("send-{session_id}");
        let send_id = original_send_id.clone();
        let mut account_episodes = 0;
        let mut account_budget = None;
        // Broca exposes no session-delete operation, so single-use sessions rely on its
        // advertised session retention to age out of the durable WAL. Oneshots are
        // fire-and-forget: Prefrontal never reopens their sessions after completion. The
        // retention field is sent only when role.describe advertises that capability.
        let mut payload = json!({
            "prompt": params.prompt.clone(),
            "model": { "provider": params.provider.clone(), "model": params.model.clone() },
            "one_shot": true,
            "session_class": crate::llm_runner_consumer::BrocaSessionClass::Oneshot.as_str(),
        });
        if let Some(runner) = &params.runner {
            payload["model"]["runner"] = json!(runner);
        }
        if let Some(decision) = decision {
            crate::llm_runner_consumer::attach_routing_send(
                &mut payload,
                decision,
                &params.provider,
                &params.model,
            );
        }
        if let Some(tier) = &params.service_tier_chosen {
            payload["model"]["service_tier_chosen"] = json!(tier);
        }
        if let Some(prefix) = &params.comment_review_prefix {
            crate::llm_runner_consumer::apply_comment_review_cache(
                &mut payload,
                prefix,
                &params.prompt,
            );
        }
        // The schema for this contract's reply. LlmRunnerConsumer's send path drops it again
        // unless Broca's role.describe lists the structured_output capability group.
        if let Some(contract) = &params.contract {
            payload[crate::structured_output::SEND_FIELD] = contract.send_member();
        }
        let lane = params
            .short_call_lane
            .as_deref()
            .or(params.workload.as_deref())
            .unwrap_or("llm.oneshot");
        let policy =
            crate::short_model_calls::for_lane(lane).unwrap_or(crate::short_model_calls::ONESHOT);
        policy.apply(&mut payload);

        // Stable root only (see llm_oneshot): binding to a caller worktree
        // strands paused runs when the worktree is reclaimed.
        let project_root = &self.ctx.project_root;

        tokio::pin!(cancelled);
        let mut active_run_id: Option<String> = None;
        let mut queued_send = false;
        let mut abandon = AbandonedSendGuard::new(
            consumer.clone(),
            project_root,
            &session_id,
            &send_id,
            routes.clone(),
        );
        // Registered before the send so no event of the run it starts can be missed.
        let run_events =
            self.ctx
                .broca_run_events
                .register(crate::bus::broca_run_events::worker_session_ref(
                    &consumer.worker_placement(),
                    project_root,
                    &session_id,
                ));
        let mut opening_payload = payload.clone();
        crate::llm_runner_consumer::mark_raw_session_opening(&mut opening_payload);
        let send_fence = abandon.send_fence.clone();
        let send = |send_id: &str, payload: Value| {
            let (root, session, send_id) =
                (project_root.clone(), session_id.clone(), send_id.to_owned());
            let (consumer, fence) = (consumer.clone(), send_fence.clone());
            async move {
                fence
                    .send(async move {
                        consumer
                            .send_short_without_tools(&root, &session, &send_id, payload, policy)
                            .await
                    })
                    .await
            }
        };
        let send_result = tokio::select! {
            result = crate::routing_wait::retry_send_routed(
                crate::routing_wait::admission_deadline(), Some(self.ctx.route_cooldown_recorder.as_ref()), &params.provider,
                || send(&send_id, opening_payload.clone()),
            ) => result,
            _ = &mut cancelled => {
                return abandon.cancelled_outcome(&params.provider).await;
            }
        };
        if let Ok(response) = &send_result {
            abandon.admitted(response);
        }
        let mut runner_send_wait = send_result
            .as_ref()
            .ok()
            .and_then(|response| response.runner_wait())
            .cloned();
        let mut send_deadline = runner_send_wait
            .as_ref()
            .map(|wait| wait.monotonic_deadline());
        let mut finished_run_id = None;
        let mut finished_reason = None;
        let unavailable_run = || {
            LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                crate::llm_runner_consumer::service_items::llm_oneshot_no_output(&params.provider),
            ))
        };
        match send_result {
            Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::Finished { run_id, reason }) => {
                finished_run_id = Some(run_id);
                finished_reason = Some(reason);
            }
            Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::Active { run_id })
            | Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::Paused { run_id, .. }) => {
                active_run_id = Some(run_id);
            }
            Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. }) => {
                queued_send = true;
            }
            Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { reason }) => {
                abandon.disarm();
                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(llm_finished_send_error(
                    &params.provider,
                    &reason,
                )));
            }
            Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::Unknown) => {
                abandon.disarm();
                return LlmOneshotOutcome::Emit(
                    llm_oneshot_error_value(llm_send_outcome_unknown()),
                );
            }
            Ok(crate::llm_runner_consumer::LlmRunnerSendResponse::DeliveredStepWithoutRun) => {
                return unavailable_run()
            }
            Err(error) => {
                // Routing wait exhaustion can abandon an in-flight retry, so
                // settle that send by reading its receipt after the send has returned. A
                // Broca wire refusal is already definitive and must keep its
                // previous no-follow-up-call outcome (notably newer-writer).
                if matches!(&error, LlmRunnerConsumerError::Module { code, .. } if crate::routing_wait::account_refusal_code(code))
                {
                    if let Err(abort_error) = abandon.abort().await {
                        if crate::llm_runner_consumer::is_scope_owner_mismatch_error(&abort_error) {
                            return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                                llm_oneshot_scope_owner_mismatch_error(
                                    &params.provider,
                                    &abort_error,
                                ),
                            ));
                        }
                    }
                }
                abandon.disarm();
                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                    llm_oneshot_error_from_consumer(&params.provider, error),
                ));
            }
        }

        let mut terminal_status: Option<LlmRunnerStatusSnapshot> = None;
        let mut terminal_page_retried = false;
        let mut run_started = false;
        run_events.set_run(finished_run_id.as_deref().or(active_run_id.as_deref()));
        *observed_run = finished_run_id.clone().or_else(|| active_run_id.clone());
        if let Some(run) = observed_run.as_deref() {
            // The run is already executing on the runner: failing the call here
            // would discard its answer, so a lost run fact is only logged.
            if let Err(error) = self.ctx.store.record_attribution_run_for_session(
                &gather_wire_session(&session_id),
                run,
                now_ms(),
            ) {
                tracing::warn!(session = %session_id, run, %error, "one-shot run fact not recorded");
            }
        }
        // Read at once when the send already finished, or when no event will say so;
        // otherwise wait for Broca's run event (or the fallback poll) before each poll.
        let mut check_now = finished_run_id.is_some() || run_events.check_immediately();
        loop {
            if let Some(wait) = runner_send_wait.as_ref().filter(|_| {
                send_deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
            }) {
                abandon.abandon("runner_unavailable");
                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                    llm_oneshot_error_from_consumer(&params.provider, wait.not_started_error()),
                ));
            }
            let mut backstop_poll = false;
            if !std::mem::take(&mut check_now) {
                let wake = tokio::select! {
                    wake = async {
                        match send_deadline {
                            Some(deadline) => run_events.wait(deadline).await,
                            None => run_events.wait_for_event().await,
                        }
                    } => wake,
                    _ = &mut cancelled => {
                        return abandon.cancelled_outcome(&params.provider).await;
                    }
                };
                backstop_poll = wake == crate::bus::broca_run_events::WakeReason::Poll;
            }

            if queued_send {
                let event_run = run_events.observed_run();
                let follow = async {
                    if let Some(deadline) = send_deadline {
                        let follow = consumer.follow_runner_owned_send(
                            project_root,
                            &session_id,
                            &abandon.send_id,
                            None,
                        );
                        tokio::time::timeout_at(deadline, follow).await.ok()
                    } else {
                        Some(
                            consumer
                                .follow_send(
                                    project_root,
                                    &session_id,
                                    &abandon.send_id,
                                    None,
                                    event_run.as_deref(),
                                )
                                .await,
                        )
                    }
                };
                let response = tokio::select! {
                    result = crate::bus::broca_run_events::read_as("oneshot", follow) => result,
                    _ = &mut cancelled => return abandon.cancelled_outcome(&params.provider).await,
                };
                let Some(response) = response else { continue };
                match response {
                    Ok(response) => {
                        let next_wait = response.runner_wait();
                        if runner_send_wait.as_ref().map(|wait| wait.deadline_ms)
                            != next_wait.map(|wait| wait.deadline_ms)
                        {
                            send_deadline = next_wait.map(|wait| wait.monotonic_deadline());
                        }
                        runner_send_wait = next_wait.cloned();
                        abandon.admitted(&response);
                        match response {
                            crate::llm_runner_consumer::LlmRunnerSendResponse::Active {
                                run_id,
                            }
                            | crate::llm_runner_consumer::LlmRunnerSendResponse::Paused {
                                run_id,
                                ..
                            } => active_run_id = Some(run_id),
                            crate::llm_runner_consumer::LlmRunnerSendResponse::Finished {
                                run_id,
                                reason,
                            } => {
                                finished_run_id = Some(run_id);
                                finished_reason = Some(reason);
                            }
                            crate::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered {
                                reason,
                            } => {
                                abandon.disarm();
                                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                                    llm_finished_send_error(&params.provider, &reason),
                                ));
                            }
                            crate::llm_runner_consumer::LlmRunnerSendResponse::Unknown => {
                                abandon.disarm();
                                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                                    llm_send_outcome_unknown(),
                                ));
                            }
                            crate::llm_runner_consumer::LlmRunnerSendResponse::DeliveredStepWithoutRun => return unavailable_run(),
                            _ => continue,
                        }
                        queued_send = false;
                        run_events.set_run(finished_run_id.as_deref().or(active_run_id.as_deref()));
                    }
                    Err(_) if runner_send_wait.is_some() => continue,
                    Err(error) if consumer.recovery_for(&error) == Some(RunnerRecovery::Gone) => {
                        abandon.disarm();
                        return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                            llm_oneshot_error_from_consumer(&params.provider, error),
                        ));
                    }
                    Err(error) if crate::llm_runner_consumer::runner_read_unavailable(&error) => {
                        continue
                    }
                    Err(error) => {
                        return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                            llm_oneshot_error_from_consumer(&params.provider, error),
                        ));
                    }
                }
            }
            // Resolve the send before querying its run. Read the run's own status
            // before the page so a terminal read normally includes the answer;
            // retry an empty terminal page once before reporting no_output.
            let status = tokio::select! {
                result = async {
                        if let Some(status) = terminal_status.take() {
                            Ok(status)
                        } else if let Some(run_id) = finished_run_id.as_deref().or(active_run_id.as_deref()) {
                            crate::bus::broca_run_events::read_as("oneshot", consumer.status_snapshot(project_root, &session_id, Some(run_id))).await
                        } else {
                            // An unrecognized queued submission has no run to settle yet.
                            Ok(LlmRunnerStatusSnapshot::default())
                        }
                } => result,
                _ = &mut cancelled => {
                    return abandon.cancelled_outcome(&params.provider).await;
                }
            };
            let status = match status {
                Ok(status) => status,
                Err(error) if consumer.recovery_for(&error) == Some(RunnerRecovery::Gone) => {
                    abandon.disarm();
                    return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                        llm_oneshot_error_from_consumer(&params.provider, error),
                    ));
                }
                Err(error) if crate::llm_runner_consumer::runner_read_unavailable(&error) => {
                    continue
                }
                Err(error) => {
                    return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                        llm_oneshot_error_from_consumer(&params.provider, error),
                    ))
                }
            };
            // A fallback poll that finds the run still working has nothing to read:
            // the answer is read once the run is seen to end. Reading the transcript
            // on every poll would undo the event-driven wait.
            if backstop_poll
                && status.state == Some(LlmRunnerLineageRunState::Active)
                && status.error.as_ref().is_none_or(Value::is_null)
            {
                continue;
            }
            let read = tokio::select! {
                result = crate::bus::broca_run_events::read_as("oneshot", consumer.read_snapshot(project_root, &session_id)) => result,
                _ = &mut cancelled => {
                    return abandon.cancelled_outcome(&params.provider).await;
                }
            };
            let read = match read {
                Ok(snapshot) => snapshot,
                Err(error) if consumer.recovery_for(&error) == Some(RunnerRecovery::Gone) => {
                    abandon.disarm();
                    return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                        llm_oneshot_error_from_consumer(&params.provider, error),
                    ));
                }
                Err(error) if crate::llm_runner_consumer::runner_read_unavailable(&error) => {
                    continue
                }
                Err(error) => {
                    return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                        llm_oneshot_error_from_consumer(&params.provider, error),
                    ))
                }
            };
            let read_error = read
                .lineage_state
                .error
                .as_ref()
                .map(|error| serde_json::to_value(error).expect("Broca error JSON"));
            if let Some(error) = status
                .error
                .as_ref()
                .or(read_error.as_ref())
                .filter(|e| crate::routing_wait::terminal_admission_wall(e))
            {
                crate::llm_runner_consumer::record_short_call_terminal_wall(
                    self.ctx.route_cooldown_recorder.as_ref(),
                    &params.provider,
                    &params.model,
                    error,
                    crate::routing_wait::now_ms(),
                )
                .await;
                let next_send_id = format!(
                    "{original_send_id}-account-reprobe-{}",
                    account_episodes + 1
                );
                abandon.begin_send(&next_send_id);
                let response = tokio::select! {
                    result = crate::routing_wait::retry_terminal_send(
                        crate::routing_wait::admission_deadline(), self.ctx.route_cooldown_recorder.as_ref(), &params.provider,
                        error, &mut account_budget, account_episodes,
                        || send(&next_send_id, payload.clone()),
                    ) => result,
                    _ = &mut cancelled => return abandon.cancelled_outcome(&params.provider).await,
                };
                let response = match response {
                    Ok(response) => response,
                    Err(error) => {
                        if matches!(&error, LlmRunnerConsumerError::Module { code, .. } if crate::routing_wait::account_refusal_code(code))
                        {
                            if let Err(abort_error) = abandon.abort().await {
                                if crate::llm_runner_consumer::is_scope_owner_mismatch_error(
                                    &abort_error,
                                ) {
                                    return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                                        llm_oneshot_scope_owner_mismatch_error(
                                            &params.provider,
                                            &abort_error,
                                        ),
                                    ));
                                }
                            }
                        }
                        return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                            llm_oneshot_error_from_consumer(&params.provider, error),
                        ));
                    }
                };
                abandon.admitted(&response);
                account_episodes += 1;
                runner_send_wait = response.runner_wait().cloned();
                send_deadline = runner_send_wait
                    .as_ref()
                    .map(|wait| wait.monotonic_deadline());
                active_run_id = None;
                queued_send = false;
                finished_run_id = None;
                finished_reason = None;
                terminal_status = None;
                terminal_page_retried = false;
                run_started = false;
                match response {
                    crate::llm_runner_consumer::LlmRunnerSendResponse::Active { run_id }
                    | crate::llm_runner_consumer::LlmRunnerSendResponse::Paused {
                        run_id, ..
                    } => {
                        active_run_id = Some(run_id);
                    }
                    crate::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. } => {
                        queued_send = true;
                    }
                    crate::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { reason } => {
                        abandon.disarm();
                        return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                            llm_finished_send_error(&params.provider, &reason),
                        ));
                    }
                    crate::llm_runner_consumer::LlmRunnerSendResponse::Unknown => {
                        abandon.disarm();
                        return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                            llm_send_outcome_unknown(),
                        ));
                    }
                    crate::llm_runner_consumer::LlmRunnerSendResponse::DeliveredStepWithoutRun => {
                        return unavailable_run()
                    }
                    crate::llm_runner_consumer::LlmRunnerSendResponse::Finished {
                        run_id,
                        reason,
                    } => {
                        finished_run_id = Some(run_id);
                        finished_reason = Some(reason);
                    }
                }
                run_events.set_run(finished_run_id.as_deref().or(active_run_id.as_deref()));
                check_now = finished_run_id.is_some() || run_events.check_immediately();
                continue;
            }
            run_started |= matches!(status.state, Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused))
                // Broca's run.started for this run is the same evidence, for a run that
                // started and ended between two status reads.
                || finished_run_id.as_deref().or(active_run_id.as_deref())
                    .is_some_and(|run| run_events.saw_run(run));
            // Admission can precede RunStarted. Even a per-run Idle is not completion
            // until this run has been observed running; session Idle proves nothing.
            let waiting_for_start =
                status.state == Some(LlmRunnerLineageRunState::Idle) && !run_started;
            // A max_steps end is refused whatever the page holds, so only an answer state
            // re-reads an empty page.
            if !waiting_for_start
                && status.error.is_none()
                && matches!(
                    status.state,
                    Some(LlmRunnerLineageRunState::Idle | LlmRunnerLineageRunState::Completed)
                )
                && !terminal_page_retried
                && latest_assistant_text(&read.messages).is_none()
            {
                // The page was read after this terminal status, so it normally holds the
                // answer. An empty one is read once more before the call reports no_output.
                terminal_status = Some(status);
                terminal_page_retried = true;
                check_now = true;
                continue;
            }
            let outcome = (!waiting_for_start)
                .then(|| llm_oneshot_status_outcome(&params.provider, &read, &status))
                .flatten()
                .or_else(|| {
                    finished_reason
                        .as_deref()
                        .map(|reason| Err(llm_finished_send_error(&params.provider, reason)))
                });
            if let Some(outcome) = outcome {
                abandon.disarm();
                *observed_usage = lineage_usage(&read);
                *observed_run = finished_run_id
                    .clone()
                    .or_else(|| active_run_id.clone())
                    .or_else(|| read.lineage_state.last_run_id.clone());
                if let Some(run) = observed_run.as_deref() {
                    // The run has already finished with an answer; a lost run
                    // fact must not throw that answer away, so it is only logged.
                    if let Err(error) = self.ctx.store.record_attribution_run_for_session(
                        &gather_wire_session(&session_id),
                        run,
                        now_ms(),
                    ) {
                        tracing::warn!(session = %session_id, run, %error, "one-shot run fact not recorded");
                    }
                }
                if params.contract.is_some() && outcome.is_ok() {
                    let run_id = finished_run_id
                        .as_deref()
                        .or(active_run_id.as_deref())
                        .or(read.lineage_state.last_run_id.as_deref());
                    *structured_report = oneshot_structured_output_report(
                        consumer,
                        project_root,
                        &session_id,
                        run_id,
                        Some(&status),
                    )
                    .await;
                }
                return LlmOneshotOutcome::Emit(match outcome {
                    Ok(text) => json!({ "text": text }),
                    Err(error) => llm_oneshot_error_value(error),
                });
            }
        }
    }

    pub async fn llm_runner_status_for_task(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Result<Option<CanonicalStatus>, ManagerOpError> {
        Ok(Box::pin(self.llm_runner_status_snapshot_for_task_as(
            ports,
            task,
            session_id,
            crate::bus::broca_run_events::read_caller().unwrap_or("confirm_gone"),
        ))
        .await?
        .map(|(status, _)| status))
    }

    pub async fn llm_runner_probe_missed_terminal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
        force: bool,
    ) -> Result<Option<(ManagerTaskRecord, LlmRunnerStatusSnapshot)>, ManagerOpError> {
        // A recent progress beat shows that the run is active even when no
        // lifecycle transition has arrived recently; age alone need not trigger a probe.
        let session_ref = crate::bus::broca_run_events::worker_session_ref(
            &task.worker_placement(),
            &task_project_root(&self.ctx.project_root, task),
            session_id,
        );
        if !force && self.ctx.broca_run_events.worker_event_served(&session_ref) {
            return Ok(None);
        }
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let (run, queued) = {
            let _guard = lock.lock().await;
            let Some(fresh) = self
                .ctx
                .store
                .get_task(&task.background_task_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?
            else {
                return Ok(None);
            };
            if fresh.session_id.as_deref() != Some(session_id)
                || !matches!(fresh.task_state.as_deref(), Some("running" | "starting"))
            {
                return Ok(None);
            }
            let mut state = parse_llm_runner_run_state(&fresh);
            let event_at = self
                .runner_control_at(&fresh, &state)
                .unwrap_or(fresh.started_at.unwrap_or(fresh.time_created));
            let since = event_at.max(state.last_terminal_probe_at.unwrap_or(0));
            // A long streaming step is not a failure. This only asks Broca, at most once
            // per five minutes of control-lane silence, whether the run actually ended.
            // Even a received terminal event needs this retry until the task leaves
            // running/starting: its first reconciliation may have failed or core restarted.
            if !force
                && now.saturating_sub(since)
                    < crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS
            {
                return Ok(None);
            }
            let run = state.status_run_id().map(str::to_owned);
            let queued = !state.queued_send_ids.is_empty();
            if run.is_none() && !queued {
                return Ok(None);
            }
            state.last_terminal_probe_at = Some(now);
            self.ctx
                .store
                .set_task_substrate_run_json(
                    &fresh.background_task_id,
                    Some(
                        &serde_json::to_string(&state)
                            .map_err(|e| ManagerOpError::store(e.to_string()))?,
                    ),
                    now,
                )
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
            (run, queued)
        };
        let run = if queued {
            self.llm_runner_effect_executor(
                self.llm_runner_consumer_for_placement(&task.worker_placement())
                    .await?,
            )
            .follow_queued_sends(session_id)
            .await
            .map_err(ManagerOpError::executor)?;
            let Some(fresh) = self
                .ctx
                .store
                .get_task(&task.background_task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            else {
                return Ok(None);
            };
            let state = parse_llm_runner_run_state(&fresh);
            state.status_run_id().map(str::to_owned)
        } else {
            run
        };
        let Some(run) = run else {
            return Ok(None);
        };
        #[cfg(any(test, feature = "test-support"))]
        self.pause_ingress_probe
            .status_reads
            .fetch_add(1, Ordering::SeqCst);
        #[cfg(any(test, feature = "test-support"))]
        let scripted = self
            .llm_runner_status_override
            .lock()
            .expect("llm runner status override poisoned")
            .clone();
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted: Option<LlmRunnerStatusSnapshot> = None;
        let snapshot = if let Some(snapshot) = scripted {
            snapshot
        } else {
            crate::bus::broca_run_events::read_as(
                "terminal_backstop",
                self.llm_runner_consumer_for_placement(&task.worker_placement())
                    .await?
                    .status_snapshot(
                        &task_project_root(&self.ctx.project_root, task),
                        session_id,
                        Some(&run),
                    ),
            )
            .await
            .map_err(|e| {
                ManagerOpError::executor(format!("Broca terminal backstop run.status: {e}"))
            })?
        };
        if snapshot.run_id.as_deref() != Some(run.as_str()) {
            return Ok(None);
        }
        if self.follow_vault_error_status(session_id, &snapshot).await {
            return Ok(None);
        }
        let active = snapshot.state == Some(LlmRunnerLineageRunState::Active);
        let terminal = matches!(
            snapshot.state,
            Some(
                LlmRunnerLineageRunState::Completed
                    | LlmRunnerLineageRunState::MaxSteps
                    | LlmRunnerLineageRunState::BudgetExhausted
                    | LlmRunnerLineageRunState::ContextCeiling
                    | LlmRunnerLineageRunState::Error
                    | LlmRunnerLineageRunState::Cancelled
                    | LlmRunnerLineageRunState::Interrupted
            )
        );
        let _guard = lock.lock().await;
        let Some(fresh) = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        else {
            return Ok(None);
        };
        let mut state = parse_llm_runner_run_state(&fresh);
        if fresh.session_id.as_deref() != Some(session_id) {
            return Ok(None);
        }
        let reports_before = state.mason_submissions.len();
        record_mason_submission(&fresh, &mut state, &snapshot);
        if !matches!(fresh.task_state.as_deref(), Some("running" | "starting"))
            || state.status_run_id() != Some(run.as_str())
            || self
                .runner_control_at(&fresh, &state)
                .is_some_and(|at| at >= now)
        {
            if state.mason_submissions.len() != reports_before {
                self.ctx
                    .store
                    .set_task_substrate_run_json(
                        &fresh.background_task_id,
                        Some(
                            &serde_json::to_string(&state)
                                .map_err(|e| ManagerOpError::store(e.to_string()))?,
                        ),
                        now,
                    )
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
            }
            return Ok(None);
        }
        ports.remember_broca_status(&fresh, &snapshot, now);
        if !active && !terminal {
            return Ok(None);
        }
        if self.worker_is_paused(&fresh.background_task_id) {
            if snapshot.state != Some(LlmRunnerLineageRunState::Completed)
                || !self.owner_pause_has_run_to_settle(&fresh.background_task_id)
            {
                return Ok(None);
            }
            // A run can finish without declaring a delivery. Record its terminal state,
            // but keep the owner hold until the completion path accepts its contract.
        }
        state.observe_run(
            &run,
            snapshot
                .state
                .map(crate::harness_attach::map_llm_runner_lineage),
        );
        if active {
            state.anchor_live_mason_run(&fresh, &run);
        }
        state.observe_ended_run(&snapshot, now);
        if active {
            state.last_active_status_at = Some(now);
        }
        self.ctx
            .store
            .set_task_substrate_run_json(
                &fresh.background_task_id,
                Some(
                    &serde_json::to_string(&state)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?,
                ),
                now,
            )
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        if !terminal {
            return Ok(None);
        }
        Ok(self
            .ctx
            .store
            .get_task(&fresh.background_task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .map(|task| (task, snapshot)))
    }

    /// A `run.progress` event is the worker liveness clock's sign that the current run
    /// is still working, in place of an active `run.status` read.
    pub async fn note_broca_run_progress(&self, session_id: &str, run_id: &str) {
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return;
        };
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        let Ok(Some(fresh)) = self.ctx.store.get_task(&task.background_task_id) else {
            return;
        };
        if fresh.session_id.as_deref() != Some(session_id)
            || !matches!(fresh.task_state.as_deref(), Some("running" | "starting"))
        {
            return;
        }
        let mut state = parse_llm_runner_run_state(&fresh);
        if state.status_run_id() != Some(run_id) {
            return;
        }
        let now = now_ms();
        state.last_active_status_at = Some(state.last_active_status_at.unwrap_or(0).max(now));
        let Ok(json) = serde_json::to_string(&state) else {
            return;
        };
        let _ =
            self.ctx
                .store
                .set_task_substrate_run_json(&fresh.background_task_id, Some(&json), now);
        self.runner_session_readable(session_id, now);
    }

    /// Revival asks whether the session owns a run now, not whether an older run's durable
    /// row still says active after core stopped observing it.
    pub async fn llm_runner_session_status_for_prompt(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Result<LlmRunnerStatusSnapshot, crate::llm_runner_consumer::PromptStatusReadError> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(snapshot) = self
            .llm_runner_status_override
            .lock()
            .expect("llm runner status override poisoned")
            .clone()
        {
            return Ok(snapshot);
        }
        crate::bus::broca_run_events::read_as(
            "prompt_session",
            self.llm_runner_consumer_for_session(session_id)
                .await
                .map_err(|error| crate::llm_runner_consumer::PromptStatusReadError {
                    retryable: true,
                    session_gone: false,
                    reason: error.message,
                })?
                .prompt_status_snapshot(
                    &task_project_root(&self.ctx.project_root, task),
                    session_id,
                ),
        )
        .await
    }

    /// The labelled status read, built in this short frame and returned on the heap so an
    /// async caller holds only a pointer rather than the whole read inline.
    pub fn llm_runner_status_snapshot_for_task_as<'a>(
        &'a self,
        ports: &'a dyn WorkPorts,
        task: &'a ManagerTaskRecord,
        session_id: &'a str,
        caller: &'static str,
    ) -> std::pin::Pin<
        Box<
            impl std::future::Future<
                    Output = Result<
                        Option<(CanonicalStatus, LlmRunnerStatusSnapshot)>,
                        ManagerOpError,
                    >,
                > + 'a,
        >,
    > {
        crate::bus::broca_run_events::read_as(
            caller,
            self.llm_runner_status_snapshot_for_task(ports, task, session_id),
        )
    }

    /// The worker's Broca status together with the raw snapshot it was mapped from. The status
    /// poll keeps the snapshot so a parent notice can quote what Broca said (the pause reason,
    /// the error text, the tool calls in doubt), which the canonical status cannot carry.
    pub async fn llm_runner_status_snapshot_for_task(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Result<Option<(CanonicalStatus, LlmRunnerStatusSnapshot)>, ManagerOpError> {
        self.llm_runner_status_snapshot_with_poll(ports, task, session_id, None)
            .await
    }

    pub async fn llm_runner_status_snapshot_with_poll(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        active_poll_at: Option<i64>,
    ) -> Result<Option<(CanonicalStatus, LlmRunnerStatusSnapshot)>, ManagerOpError> {
        #[cfg(any(test, feature = "test-support"))]
        self.pause_ingress_probe
            .status_reads
            .fetch_add(1, Ordering::SeqCst);
        let reading = self.worker_reads.for_task(task);
        let mut run_state = reading
            .as_ref()
            .map(|reading| std::borrow::Cow::Borrowed(&reading.state))
            .unwrap_or_else(|| std::borrow::Cow::Owned(parse_llm_runner_run_state(task)));
        if !run_state.queued_send_ids.is_empty() {
            let consumer = self
                .llm_runner_consumer_for_session(session_id)
                .await
                .map_err(|error| {
                    self.note_runner_unavailable(session_id, now_ms());
                    error
                })?;
            if let Err(error) = self
                .llm_runner_effect_executor(Arc::clone(&consumer))
                .follow_queued_sends(session_id)
                .await
            {
                // The queued-send follower has a string error API. Classify a fresh
                // session read before allowing that error to age a worker deadline.
                match crate::bus::broca_run_events::read_as(
                    "queued_send_failure",
                    consumer.status_snapshot(
                        &task_project_root(&self.ctx.project_root, task),
                        session_id,
                        None,
                    ),
                )
                .await
                {
                    Ok(_) => self.runner_session_readable(session_id, now_ms()),
                    Err(read_error) => {
                        self.note_broca_read_failure(session_id, &read_error, now_ms());
                    }
                }
                return Err(ManagerOpError::executor(error));
            }
            if let Some(fresh) = self
                .worker_reads
                .by_id(&self.ctx.store, &task.background_task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                run_state = std::borrow::Cow::Owned(fresh.state.clone());
            }
            if run_state.has_known_queued_delivery() {
                return Ok(Some((
                    CanonicalStatus::Active,
                    LlmRunnerStatusSnapshot::default(),
                )));
            }
        }
        // Test seam: a scripted `run.status` reply replaces only the transport; the reply still
        // goes through the production snapshot-to-status mapping.
        #[cfg(any(test, feature = "test-support"))]
        let scripted_snapshot = self
            .llm_runner_status_override
            .lock()
            .expect("llm runner status override poisoned")
            .clone();
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted_snapshot: Option<LlmRunnerStatusSnapshot> = None;
        let (snapshot, reused) = if let Some(snapshot) = scripted_snapshot {
            (snapshot, false)
        } else {
            let consumer = self
                .llm_runner_consumer_for_session(session_id)
                .await
                .map_err(|error| {
                    self.note_runner_unavailable(session_id, now_ms());
                    error
                })?;
            let project_root = task_project_root(&self.ctx.project_root, task);
            crate::bus::broca_run_events::read_as(
                crate::bus::broca_run_events::read_caller().unwrap_or("worker_status"),
                async {
                    let read = consumer.observed_status(
                        &project_root,
                        session_id,
                        run_state.status_run_id(),
                    );
                    if crate::bus::broca_run_events::read_caller() == Some("worker_sweep") {
                        crate::llm_runner_consumer::observation::fresh(read).await
                    } else {
                        read.await
                    }
                },
            )
            .await
            .map_err(|e| {
                self.note_broca_read_failure(session_id, &e, now_ms());
                ManagerOpError::executor(format!("Broca run.status: {e}"))
            })?
        };
        if self.follow_vault_error_status(session_id, &snapshot).await {
            return Ok(Some((
                CanonicalStatus::Active,
                LlmRunnerStatusSnapshot::default(),
            )));
        }
        if !reused {
            self.runner_session_readable(session_id, now_ms());
        }
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        let Some(fresh) = self
            .worker_reads
            .by_id(&self.ctx.store, &task.background_task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        else {
            return Ok(None);
        };
        let mut current = fresh.state.clone();
        if current.status_run_id() != run_state.status_run_id() {
            let reports_before = current.mason_submissions.len();
            record_mason_submission(&fresh, &mut current, &snapshot);
            if current.mason_submissions.len() != reports_before {
                self.ctx
                    .store
                    .set_task_substrate_run_json(
                        &fresh.background_task_id,
                        Some(
                            &serde_json::to_string(&current)
                                .map_err(|e| ManagerOpError::store(e.to_string()))?,
                        ),
                        now_ms(),
                    )
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
            }
            // A new send landed during the poll. Never apply an old run's pause to it.
            return Ok(None);
        }
        if snapshot.run_id.as_deref().is_some_and(|run| {
            current.auth_pause_recoveries.contains_key(run)
                && current.latest_run_id.as_deref() != Some(run)
        }) && matches!(
            snapshot.state,
            Some(LlmRunnerLineageRunState::Paused | LlmRunnerLineageRunState::Cancelled)
        ) {
            // An interrupt admission replaced this legacy run. Its delayed pause
            // or cancellation is not the status of the recovery episode.
            return Ok(None);
        }
        if !reused {
            ports.remember_broca_step(
                &task.background_task_id,
                snapshot.run_id.as_deref().or(run_state.status_run_id()),
                snapshot.state,
                snapshot.step.clone(),
            );
        }
        if snapshot.matches_current_run(&current)
            || matches!(
                snapshot.state,
                Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
            )
        {
            if let Some(run_id) = snapshot.run_id.as_ref() {
                if let Some(state) = snapshot.state {
                    let observed = current.observe_run(
                        run_id,
                        Some(crate::harness_attach::map_llm_runner_lineage(state)),
                    );
                    if observed
                        && matches!(
                            state,
                            LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused
                        )
                    {
                        current.anchor_live_mason_run(&fresh, run_id);
                    }
                    current.observe_ended_run(&snapshot, now_ms());
                    record_mason_submission(&fresh, &mut current, &snapshot);
                    if state == LlmRunnerLineageRunState::Active && !reused {
                        current.last_active_status_at = Some(now_ms());
                    }
                }
                let active_poll = active_poll_at
                    .filter(|_| !reused && snapshot.state == Some(LlmRunnerLineageRunState::Active))
                    .and_then(|at| current.status_run_id().map(|run| (run, at)));
                // Hand the store the run as read under this lock next to the folded one, so a
                // poll that moved only observations and clocks skips re-serializing and
                // hashing the retained run document.
                let previous = serde_json::to_value(&fresh.state)
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
                let value = serde_json::to_value(&current)
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
                self.ctx
                    .store
                    .set_task_run_poll_value(
                        &task.background_task_id,
                        previous,
                        value,
                        active_poll,
                        now_ms(),
                    )
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
                if snapshot.state == Some(LlmRunnerLineageRunState::Completed)
                    && snapshot.error.as_ref().is_none_or(Value::is_null)
                    && !snapshot.provider_refused()
                {
                    self.reset_broca_provider_retry_after_completion(&fresh, run_id, now_ms());
                }
            }
        }
        if snapshot.run_id.is_none() && snapshot.state == Some(LlmRunnerLineageRunState::Active) {
            if let (Some(at), Some(run)) = (active_poll_at, current.status_run_id()) {
                let _ = self.ctx.store.persist_task_active_run(
                    &task.background_task_id,
                    Some(&json!({"runId":run,"at":at})),
                    at,
                );
            }
        }
        if snapshot.state == Some(LlmRunnerLineageRunState::Active) {
            if let Some(run_id) = snapshot.run_id.as_deref() {
                self.ctx
                    .store
                    .release_tool_permission_waits_for_new_run(&task.background_task_id, run_id)
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
            }
        }
        if !reused {
            ports.remember_broca_status(&fresh, &snapshot, now_ms());
        }
        let mut status =
            crate::llm_runner_consumer::map_status_snapshot(&snapshot, run_state.abort_initiated);
        // An admitted steer may have missed the last model step. While its run is live,
        // delivery reconciliation owns the turn until those logical messages are consumed or
        // queued as a next turn. Once Broca reports the run completed, a steer admitted into
        // it can no longer land there and is followed read-only, so it must not keep the
        // worker reading Active; only core's own continuing delivery does.
        let completed = snapshot.state == Some(LlmRunnerLineageRunState::Completed);
        let delivering = if completed {
            run_state.delivering_after_completed_run()
        } else {
            run_state.has_pending_delivery(false)
        };
        if snapshot.state != Some(LlmRunnerLineageRunState::Unknown)
            && (delivering
                || snapshot.undelivered_steers.as_ref().is_some_and(|ids| {
                    ids.iter()
                        .any(|id| !completed || !run_state.unknown_send_ids.contains(id))
                }))
            && !status.is_waiting()
        {
            status = CanonicalStatus::Active;
        }
        Ok(Some((status, snapshot)))
    }

    pub async fn prepare_mason_report_state(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<ManagerTaskRecord> {
        self.prepare_mason_report_reading(task)
            .await
            .map(|reading| reading.task.clone())
    }

    pub(crate) async fn prepare_mason_report_reading(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<Arc<crate::task_lifecycle::worker_read::WorkerReading>> {
        let lock = crate::llm_runner_consumer::task_run_state_lock(
            &self.llm_runner_task_locks,
            &task.background_task_id,
        )
        .await;
        let _guard = lock.lock().await;
        let reading = self
            .worker_reads
            .by_id(&self.ctx.store, &task.background_task_id)
            .ok()
            .flatten()?;
        let fresh = &reading.task;
        let state = &reading.state;
        if state.mason_run_anchors.is_empty()
            && state.mason_send_anchors.is_empty()
            && !crate::finalization_contract::mason_submit_tool_offered_with_state(fresh, state)
            && !crate::finalization_contract::mason_report_fallback_with_state(fresh, state)
        {
            return Some(reading);
        }
        let initial_send = format!("initial-prompt-{}", fresh.background_task_id);
        let start = fresh.started_at.unwrap_or(fresh.time_created);
        // Initial sends are journaled before started_at is assigned. Their completed receipt
        // (including a pruned tombstone) proves the first window without reviving an old one.
        if state.mason_initial_started_at.is_none()
            && fresh.started_at.is_some()
            && self
                .ctx
                .store
                .completed_effect_settled_at(&initial_send)
                .ok()
                .flatten()
                .is_some_and(|at| at >= start)
        {
            let run = state.mason_initial_run_id.clone().or_else(|| {
                state
                    .run_sends
                    .iter()
                    .find(|(_, send)| send.send_id == initial_send)
                    .map(|(run, _)| run.clone())
            });
            let Some(run) = run else {
                return Some(reading);
            };
            // Admission normally journals both IDs and the anchor. Older runs can
            // still need those facts recovered from the initial send's receipt.
            let repaired;
            let fresh = if state.mason_initial_send_id.as_deref() != Some(&initial_send)
                || state.mason_initial_run_id.as_deref() != Some(&run)
                || !state.mason_run_anchors.contains_key(&run)
            {
                let mut state = state.clone();
                state.mason_initial_send_id = Some(initial_send);
                state.mason_initial_run_id = Some(run.clone());
                state
                    .mason_run_anchors
                    .entry(run)
                    .or_insert(fresh.time_created);
                let json = serde_json::to_string(&state).ok()?;
                self.ctx
                    .store
                    .set_task_substrate_run_json(&fresh.background_task_id, Some(&json), now_ms())
                    .ok()?;
                repaired = self
                    .ctx
                    .store
                    .get_task(&fresh.background_task_id)
                    .ok()
                    .flatten()?;
                &repaired
            } else {
                fresh
            };
            self.ctx.store.record_mason_initial_started_at(fresh).ok()?;
            return self
                .worker_reads
                .by_id(&self.ctx.store, &fresh.background_task_id)
                .ok()
                .flatten();
        }
        Some(reading)
    }

    pub async fn mason_run_report_snapshot(
        &self,
        task: &ManagerTaskRecord,
        run_id: &str,
    ) -> Result<LlmRunnerStatusSnapshot, &'static str> {
        #[cfg(any(test, feature = "test-support"))]
        MASON_REPORT_SNAPSHOT_READS.with(|reads| reads.set(reads.get() + 1));
        let Some(session_id) = task.session_id.as_deref() else {
            return Err("session_missing");
        };
        #[cfg(any(test, feature = "test-support"))]
        let scripted = self.llm_runner_status_override.lock().unwrap().clone();
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted: Option<LlmRunnerStatusSnapshot> = None;
        if let Some(snapshot) =
            scripted.filter(|snapshot| snapshot.run_id.as_deref() == Some(run_id))
        {
            return Ok(snapshot);
        }
        let consumer = self
            .llm_runner_consumer_for_placement(&task.worker_placement())
            .await
            .map_err(|_| "runner_unavailable")?;
        let root = task_project_root(&self.ctx.project_root, task);
        match tokio::time::timeout(
            Duration::from_secs(5),
            crate::bus::broca_run_events::read_as(
                "mason_report",
                consumer.status_snapshot(&root, session_id, Some(run_id)),
            ),
        )
        .await
        {
            Ok(Ok(snapshot)) => Ok(snapshot),
            Ok(Err(_)) => Err("run_status_unreadable"),
            Err(_) => Err("run_status_timeout"),
        }
    }

    pub async fn persist_mason_report_snapshot(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> Option<ManagerTaskRecord> {
        self.persist_mason_report_reading(task, snapshot, now)
            .await
            .map(|reading| reading.task.clone())
    }

    pub(crate) async fn persist_mason_report_reading(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> Option<Arc<crate::task_lifecycle::worker_read::WorkerReading>> {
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
        if fresh.session_id != task.session_id
            || fresh.started_at.unwrap_or(fresh.time_created)
                > task.started_at.unwrap_or(task.time_created)
        {
            return None;
        }
        let mut state = fresh.state.clone();
        let submitted = record_mason_submission(&fresh, &mut state, snapshot);
        // The run fields `observe_run` can change. A status read of a run that is
        // still active changes none of them, and then there is nothing to write.
        let observed = |state: &crate::llm_runner_consumer::LlmRunnerRunState| {
            (
                state.active_run_id.clone(),
                state.latest_run_id.clone(),
                state.last_account_admission_at,
                state.queued_send_ids.clone(),
            )
        };
        let before = observed(&state);
        if let (Some(run), Some(observation)) = (snapshot.run_id.as_deref(), snapshot.state) {
            if state.status_run_id() == Some(run) {
                state.observe_run(
                    run,
                    Some(crate::harness_attach::map_llm_runner_lineage(observation)),
                );
            }
        }
        if !submitted && observed(&state) == before {
            return Some(fresh);
        }
        #[cfg(any(test, feature = "test-support"))]
        MASON_REPORT_SNAPSHOT_WRITES.with(|writes| writes.set(writes.get() + 1));
        let json = serde_json::to_string(&state).ok()?;
        self.ctx
            .store
            .set_task_substrate_run_json(&fresh.background_task_id, Some(&json), now)
            .ok()?;
        self.worker_reads
            .by_id(&self.ctx.store, &fresh.background_task_id)
            .ok()
            .flatten()
    }

    pub async fn capture_mason_run_report(&self, task: &ManagerTaskRecord, run_id: &str) -> bool {
        let Some(prepared) = self.prepare_mason_report_state(task).await else {
            return false;
        };
        let task = &prepared;
        let Some(session_id) = task.session_id.as_deref() else {
            return false;
        };
        let anchor = task.started_at.unwrap_or(task.time_created);
        let Ok(Some(before)) = self.ctx.store.get_task(&task.background_task_id) else {
            return false;
        };
        if before.session_id.as_deref() != Some(session_id)
            || before.started_at.unwrap_or(before.time_created) > anchor
        {
            return false;
        }
        let state = parse_llm_runner_run_state(&before);
        if !state.mason_run_anchors.get(run_id).is_some_and(|at| {
            crate::finalization_contract::mason_run_in_task_window(task, &state, run_id, *at)
        }) {
            return false;
        }
        if crate::finalization_contract::mason_report_captured(task, &state, run_id) {
            return true;
        }
        if state.mason_report_retries.get(run_id).is_some_and(|retry| {
            now_ms()
                < retry
                    .last_attempt_at
                    .saturating_add(crate::finalization_contract::MASON_REPORT_RETRY_MS)
        }) {
            return false;
        }
        let Ok(snapshot) =
            crate::heap_future::heap_future(|| self.mason_run_report_snapshot(&before, run_id))
                .await
        else {
            return false;
        };
        let Some(fresh) = self
            .persist_mason_report_snapshot(&before, &snapshot, now_ms())
            .await
        else {
            return false;
        };
        crate::finalization_contract::mason_report_captured(
            &fresh,
            &parse_llm_runner_run_state(&fresh),
            run_id,
        )
    }

    pub async fn capture_pending_mason_reports(&self, task: &ManagerTaskRecord) {
        if crate::finalization_contract::contract_agent(task.agent.as_deref())
            != Some(crate::finalization_contract::ContractAgent::Mason)
        {
            return;
        }
        let Some(prepared) = self.prepare_mason_report_reading(task).await else {
            return;
        };
        let task = &prepared.task;
        let state = &prepared.state;
        for (run, anchor) in &state.mason_run_anchors {
            if crate::finalization_contract::mason_run_in_task_window(task, state, run, *anchor)
                && !crate::finalization_contract::mason_report_captured(task, state, run)
            {
                crate::heap_future::heap_future(|| self.capture_mason_run_report(task, run)).await;
            }
        }
    }

    pub async fn llm_runner_transcript_for_task(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        caller: &'static str,
    ) -> Result<Vec<prefrontal_core::manager::canonical::CanonicalMessage>, ManagerOpError> {
        // Control events can mark a run complete before a status poll sees its submission.
        // Read the run's own report before any transcript-based completion detector runs.
        crate::heap_future::heap_future(|| self.capture_pending_mason_reports(task)).await;
        let consumer = self
            .llm_runner_consumer_for_session(session_id)
            .await
            .map_err(|error| {
                if caller != "delivery_review" {
                    self.note_runner_unavailable(session_id, now_ms());
                }
                error
            })?;
        let project_root = task_project_root(&self.ctx.project_root, task);
        crate::bus::broca_run_events::read_as(caller, async {
            if caller == "delivery_review" {
                consumer
                    .observed_transcript(&project_root, session_id)
                    .await
                    .map(|(messages, _, reused)| {
                        if !reused {
                            self.runner_session_readable(session_id, now_ms());
                        }
                        (*messages).clone()
                    })
            } else {
                crate::llm_runner_consumer::observation::fresh(
                    consumer.read(&project_root, session_id),
                )
                .await
                .map(|messages| {
                    self.runner_session_readable(session_id, now_ms());
                    messages
                })
            }
        })
        .await
        .map_err(|e| {
            self.note_broca_read_failure(session_id, &e, now_ms());
            ManagerOpError::executor(format!("Broca session.read: {e}"))
        })
    }

    /// The Broca transcript for liveness readers, which read `None` as "unknown, look again
    /// later" and an empty transcript as "no evidence". A session whose history Broca
    /// permanently refuses to read (see `session_read_refusal`) will never become readable,
    /// so it reads as the empty transcript Broca returned for it before it began refusing;
    /// a recurring `None` would instead hold every liveness decision on that task open
    /// forever. The completion gate keeps using `llm_runner_transcript_for_task`: its
    /// read error already ends the task after the unreadable deadline.
    pub async fn llm_runner_liveness_transcript(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Option<Arc<Vec<prefrontal_core::manager::canonical::CanonicalMessage>>> {
        // This best-effort reader can have no configured transport even when a
        // separate status source is serving. Only a failed runner call below
        // supplies outage evidence; consumer construction alone does not.
        let consumer = match self.llm_runner_consumer_for_session(session_id).await {
            Ok(consumer) => consumer,
            Err(_) => {
                self.stall_watchdog.tool_wait_diagnostics.read(
                    &task.background_task_id,
                    Some("consumer_unavailable".into()),
                );
                return None;
            }
        };
        let project_root = task_project_root(&self.ctx.project_root, task);
        match crate::bus::broca_run_events::read_as(
            crate::bus::broca_run_events::read_caller().unwrap_or("liveness_other"),
            async {
                let purpose = crate::bus::broca_run_events::read_caller();
                if matches!(
                    purpose,
                    Some("delivery_review" | "watchdog" | "stall_ladder")
                ) {
                    consumer
                        .observed_transcript(&project_root, session_id)
                        .await
                } else {
                    crate::llm_runner_consumer::observation::fresh(
                        consumer.read_with_diagnostics(&project_root, session_id),
                    )
                    .await
                    .map(|(messages, gap)| (Arc::new(messages), gap, false))
                }
            },
        )
        .await
        {
            Ok((messages, gap, reused)) => {
                let usable = crate::llm_runner_consumer::gap_is_tolerable(
                    gap.as_deref(),
                    crate::bus::broca_run_events::read_caller(),
                );
                self.stall_watchdog
                    .tool_wait_diagnostics
                    .read(&task.background_task_id, gap);
                if !reused {
                    self.runner_session_readable(session_id, now_ms());
                }
                usable.then_some(messages)
            }
            Err(error) => {
                let reason = match &error {
                    crate::llm_runner_consumer::LlmRunnerConsumerError::Module { code, .. } => {
                        format!("read_refused_{code:?}")
                    }
                    _ => "read_failed".into(),
                };
                self.stall_watchdog
                    .tool_wait_diagnostics
                    .read(&task.background_task_id, Some(reason));
                self.note_broca_read_failure(session_id, &error, now_ms());
                let refusal = crate::llm_runner_consumer::session_read_refusal(&error)?;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] Broca session.read for {session_id} refused permanently ({refusal:?}): {error}; liveness reads it as an empty transcript"
                );
                Some(Arc::new(Vec::new()))
            }
        }
    }

    /// The newest `session.read` page of a runner worker's session: Broca
    /// returns the page holding the final reply when no start ordinal is given.
    /// A failed read records the runner's read failure and yields `None`.
    pub async fn llm_runner_liveness_final_page(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Option<Arc<Vec<prefrontal_core::manager::canonical::CanonicalMessage>>> {
        let consumer = self
            .llm_runner_consumer_for_session(session_id)
            .await
            .ok()?;
        let project_root = task_project_root(&self.ctx.project_root, task);
        match consumer.read_snapshot(&project_root, session_id).await {
            Ok(snapshot) => {
                self.runner_session_readable(session_id, now_ms());
                Some(Arc::new(snapshot.messages))
            }
            Err(error) => {
                self.note_broca_read_failure(session_id, &error, now_ms());
                None
            }
        }
    }
}

pub fn truncate_wire_preview(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}
