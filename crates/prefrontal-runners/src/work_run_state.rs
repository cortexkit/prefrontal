use prefrontal_core::manager::{ManagerTaskRecord, WorkerSubstrate};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::broca_resume::BrocaResumeCause;
use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::op_error::ManagerOpError;

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RunState {
    pub state: &'static str,
    pub since_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<String>,
}

pub fn for_task(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    paused_at: Option<i64>,
    now: i64,
) -> Result<(Option<RunState>, i64), ManagerOpError> {
    let error = |e: prefrontal_core_store::CoreStoreError| ManagerOpError::store(e.to_string());
    let total = store
        .task_paused_total_ms(&task.background_task_id, now)
        .map_err(error)?;
    if task.finalized_at.is_some() {
        return Ok((None, total));
    }
    if let Some(since_ms) = paused_at {
        return Ok((
            Some(RunState {
                state: "paused",
                since_ms,
                waiting_on: crate::routing_wait::mason_task_wait(store, task)
                    .map(|(reason, _, _)| reason),
            }),
            total,
        ));
    }
    if let Some(pause) = crate::runner_outage::spend_limit_for_task(task) {
        return Ok((
            Some(RunState {
                state: "paused",
                since_ms: pause.since_ms,
                waiting_on: Some("spend_limit".into()),
            }),
            total,
        ));
    }
    if let Some((reason, since_ms, _)) = crate::routing_wait::mason_task_wait(store, task) {
        return Ok((
            Some(RunState {
                state: "waiting",
                since_ms,
                waiting_on: Some(reason),
            }),
            total,
        ));
    }
    if !matches!(
        task.task_state.as_deref(),
        Some("starting" | "running" | "completing")
    ) || !WorkerSubstrate::parse(task.substrate.as_deref()).is_some_and(|s| s.is_llm_runner())
    {
        return Ok((None, total));
    }
    let state: LlmRunnerRunState = task
        .substrate_run_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    if let Some(pause) = crate::runner_outage::spend_check_for_task(task)
        .filter(|pause| state.active_run_id.as_deref() == Some(pause.run_id.as_str()))
    {
        return Ok((
            Some(RunState {
                state: "paused",
                since_ms: pause.since_ms,
                waiting_on: Some(crate::llm_runner_consumer::SPEND_CHECK.into()),
            }),
            total,
        ));
    }
    let (waiting_on, resumed_at) = store
        .task_work_wait(&task.background_task_id)
        .map_err(error)?;
    // The current ended-run record supplies the waiting state's start time.
    // Matching its run identity keeps an older terminal receipt from hiding a newer live run.
    let activity = if let Some(ended) = state.current_ended_run() {
        Some(RunState {
            state: "waiting",
            since_ms: ended.since_ms.max(resumed_at.unwrap_or(0)),
            waiting_on,
        })
    } else if let Some(run) = state.active_run_id.as_deref() {
        let heartbeat = store
            .task_run_heartbeat(&task.background_task_id)
            .map_err(error)?;
        let since = heartbeat
            .filter(|beat| beat.active_run_id.as_deref() == Some(run))
            .and_then(|beat| beat.active_at)
            .or(task.started_at)
            .unwrap_or(task.time_created);
        Some(RunState {
            state: "running",
            since_ms: since.max(resumed_at.unwrap_or(0)),
            waiting_on: None,
        })
    } else {
        // Legacy records without run evidence must not turn an open execution
        // into a claim that a model is working.
        None
    };
    Ok((activity, total))
}

/// [`for_task`] for the task `id`, or `None` when no task has that id. A
/// worker's run document keeps every request it sent and reaches megabytes,
/// while the state reads only three of its keys, so the task is read without
/// it ([`AlfonsoCoreStore::task_run_summary`]). It is read in full only when
/// it is open and its run is archived, or an account wait reads the run's admission records
/// ([`crate::routing_wait::mason_wait_reads_run`]).
pub fn for_task_id(
    store: &AlfonsoCoreStore,
    id: &str,
    paused_at: Option<i64>,
    now: i64,
) -> Result<Option<(Option<RunState>, i64)>, ManagerOpError> {
    use prefrontal_core::manager::ManagerTaskStore;
    let error = |e: prefrontal_core_store::CoreStoreError| ManagerOpError::store(e.to_string());
    let task = match store.task_run_summary(id).map_err(error)? {
        None => return Ok(None),
        Some(prefrontal_core_store::TaskRunSummary::Reduced(task))
            if !crate::routing_wait::mason_wait_reads_run(store, &task) =>
        {
            task
        }
        Some(_) => match store
            .get_task(id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
        {
            Some(task) => task,
            None => return Ok(None),
        },
    };
    for_task(store, &task, paused_at, now).map(Some)
}

/// Whether `id` names a work item rather than an alias: a standalone item
/// (`wi_`) or a campaign slice (`wi:`).
pub fn is_work_item_id(id: &str) -> bool {
    id.starts_with("wi_") || id.starts_with("wi:")
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub static WORK_RUN_STATE_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn decode_run_state(raw: Option<&str>) -> Option<LlmRunnerRunState> {
    let raw = raw?;
    #[cfg(any(test, feature = "test-support"))]
    RUN_STATE_PARSES.with(|count| count.set(count.get() + 1));
    let mut state: LlmRunnerRunState = serde_json::from_str(raw).ok()?;
    state.share_repeated_requests();
    Some(state)
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Full typed run decodes on this thread, so tests can bound how often
    /// a hot path decodes a whole run document.
    pub static RUN_STATE_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn parse_llm_runner_run_state(task: &ManagerTaskRecord) -> LlmRunnerRunState {
    let mut state = task
        .substrate_run_json
        .as_deref()
        .and_then(|raw| {
            #[cfg(any(test, feature = "test-support"))]
            WORK_RUN_STATE_PARSES.with(|count| count.set(count.get() + 1));
            serde_json::from_str::<LlmRunnerRunState>(raw).ok()
        })
        .unwrap_or_default();
    crate::llm_runner_consumer::service_tier::sync(task, &mut state);
    state
}

pub fn task_workload(task: &ManagerTaskRecord) -> Option<String> {
    task.initial_prompt_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| {
            value
                .get("workload")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
}

/// The runner that owns the task's session. `None` is a task that ended before
/// runners existed; an explicit runner placement takes precedence.
pub fn worker_substrate(task: &ManagerTaskRecord) -> Option<WorkerSubstrate> {
    stored_worker_substrate(task.substrate.as_deref(), task.model_json.as_deref())
}

/// Whether an llm-runner owns the task's session.
pub fn runs_on_llm_runner(task: &ManagerTaskRecord) -> bool {
    worker_substrate(task).is_some_and(WorkerSubstrate::is_llm_runner)
}

pub fn stored_worker_substrate(raw: Option<&str>, model: Option<&str>) -> Option<WorkerSubstrate> {
    let substrate = WorkerSubstrate::parse(raw);
    if !substrate.is_some_and(WorkerSubstrate::is_llm_runner)
        && prefrontal_core::manager::substrate::WorkerPlacement::stored_for_task(model, raw)
            .is_some()
    {
        Some(WorkerSubstrate::Broca)
    } else {
        substrate
    }
}

pub const BROCA_CONTEXT_REVIVAL_KEY: &str = "brocaContextOverflowRevival";

/// Core's record that it stopped a Broca worker whose current session overflowed the model
/// context, read from the task's progress. Such a session can never take another message:
/// anything appended to it overflows again at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrocaContextOverflowStop {
    /// The handoff core saved for a fresh session: opening, brief, commits, diff, last report.
    pub handoff: String,
    /// The run that overflowed last.
    pub run_id: String,
    /// Core could not preserve the worker's edits and pinned the checkout for recovery by hand.
    pub unpreserved_worktree: bool,
    /// The checkout core pinned when it could not save the changes, as recorded at the stop.
    pub worktree_path: Option<String>,
    /// Why core stopped instead of reviving: `overflowed_twice` (the revival's own session
    /// overflowed too), `revival_limit` (the hourly allowance of not-counted revivals was
    /// spent), or `overflowed` (no fresh session could be prepared).
    pub cause: &'static str,
}

/// The overflow stop record for the task's current session, if core stopped the worker for
/// a context overflow and has not moved it to another session since. A revival record (one
/// naming the fresh session core opened) is not a stop: the task then runs in, or ended in,
/// that fresh session, which did not overflow.
pub fn broca_context_overflow_stop(task: &ManagerTaskRecord) -> Option<BrocaContextOverflowStop> {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    broca_context_overflow_stop_from(task, progress.as_ref())
}

pub fn broca_context_overflow_stop_from(
    task: &ManagerTaskRecord,
    progress: Option<&Value>,
) -> Option<BrocaContextOverflowStop> {
    if !runs_on_llm_runner(task) {
        return None;
    }
    let record = overflow_stop_record(progress?, task.session_id.as_deref())?;
    Some(BrocaContextOverflowStop {
        handoff: record.get("handoff")?.as_str()?.to_owned(),
        run_id: record
            .get("runId")
            .and_then(Value::as_str)
            .unwrap_or("(run id not recorded)")
            .to_owned(),
        unpreserved_worktree: record.get("retainWorktreeForRecovery") == Some(&Value::Bool(true)),
        worktree_path: record
            .get("worktreePath")
            .and_then(Value::as_str)
            .map(str::to_owned),
        cause: if record.get("failure").and_then(Value::as_str) == Some("context overflow twice") {
            "overflowed_twice"
        } else if task.terminal_reason.as_deref() == Some("context_overflow") {
            "revival_limit"
        } else {
            "overflowed"
        },
    })
}

pub fn overflow_stop_record<'a>(progress: &'a Value, session: Option<&str>) -> Option<&'a Value> {
    let record = progress.get(BROCA_CONTEXT_REVIVAL_KEY)?;
    // Older stops without a session apply until a revival replaces the record.
    if record.get("newSession").is_some()
        || record
            .get("overflowedSession")
            .and_then(Value::as_str)
            .is_some_and(|stopped| session != Some(stopped))
    {
        return None;
    }
    record.get("handoff")?.as_str()?;
    Some(record)
}

pub fn route_decision_id_for_task(task: &ManagerTaskRecord) -> Option<String> {
    task.routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|routing| {
            routing
                .get("decisionID")
                .or_else(|| routing.get("decisionId"))
                .and_then(Value::as_str)
                .filter(|decision_id| !decision_id.trim().is_empty())
                .map(str::to_owned)
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrocaContextRevival {
    pub run_id: String,
    pub old_session: String,
    pub new_session: String,
    pub effect_id: String,
    pub handoff: String,
    pub cause: BrocaResumeCause,
    pub delivery_pending: bool,
    /// Gitignored paths the revival's preservation could not read and skipped, each with the
    /// chmod command that restores access. Kept outside the handoff so work show lists them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable_ignored_skipped: Vec<String>,
}

pub fn broca_context_revival(progress_json: Option<&str>) -> Option<BrocaContextRevival> {
    let progress: Value = serde_json::from_str(progress_json?).ok()?;
    serde_json::from_value(progress.get(BROCA_CONTEXT_REVIVAL_KEY)?.clone()).ok()
}
