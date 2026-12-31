//! The operator app's paged, read-only view of one agent's delegated work.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use prefrontal_core_store::{
    agent_details::WorkRow, agent_move::DelegatedWorkItem, agent_registry::AgentRow,
    payload_archive::BriefOf, AlfonsoCoreStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
};

use crate::task_lifecycle::failure_reason::app_failure_state;
use crate::{catalog_install::InstalledPackages, op_error::ManagerOpError};

mod execution_cache;
pub use execution_cache::ExecutionCache;

/// What the runtime keeps between two `agent.details` replies.
#[derive(Clone, Default)]
pub struct Caches {
    pub runner_harnesses: std::sync::Arc<RunnerHarnessCache>,
    pub executions: ExecutionCache,
}

pub const OP: &str = "agent.details";
pub const OPEN_WORK_OP: &str = "agent.open_work";
pub const WORK_ROW_OP: &str = "work.row";

pub fn handles(method: &str) -> bool {
    matches!(
        method,
        OP | OPEN_WORK_OP | WORK_ROW_OP | crate::agent_persona::CHOICES_OP
    )
}

pub type RunnerHarnesses = BTreeMap<String, BTreeSet<String>>;

pub fn runner_harnesses_from_catalog(catalog: &[Value]) -> RunnerHarnesses {
    catalog
        .iter()
        .filter_map(|module| {
            let runner = module["module_id"].as_str()?;
            let harnesses =
                module["role_declarations"]["routing/v1"]["runner"]["harnesses"].as_array()?;
            Some((
                runner.to_owned(),
                harnesses
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            ))
        })
        .collect()
}

struct RunnerHarnessReading {
    read_at_ms: i64,
    harnesses: RunnerHarnesses,
}

// Frequent app reads share only routing declarations, not the full daemon catalog.
#[derive(Default)]
pub struct RunnerHarnessCache {
    reading: tokio::sync::Mutex<Option<RunnerHarnessReading>>,
    generation: AtomicU64,
}

impl RunnerHarnessCache {
    pub async fn get(
        &self,
        clock: impl Fn() -> i64,
        read: impl Future<Output = Result<Vec<Value>, ManagerOpError>>,
    ) -> RunnerHarnesses {
        const REFRESH_MS: i64 = 60_000;
        const STALE_MS: i64 = 600_000;

        let generation = self.generation.load(Ordering::Acquire);
        let mut reading = self.reading.lock().await;
        let due = reading
            .as_ref()
            .is_none_or(|reading| clock().saturating_sub(reading.read_at_ms) >= REFRESH_MS);
        // Callers waiting on the same refresh share its outcome, including a failure.
        if due && generation == self.generation.load(Ordering::Acquire) {
            if let Ok(catalog) = read.await {
                *reading = Some(RunnerHarnessReading {
                    read_at_ms: clock(),
                    harnesses: runner_harnesses_from_catalog(&catalog),
                });
            }
            self.generation.fetch_add(1, Ordering::Release);
        }
        reading
            .as_ref()
            .filter(|reading| clock().saturating_sub(reading.read_at_ms) < STALE_MS)
            .map(|reading| reading.harnesses.clone())
            .unwrap_or_default()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    agent_id: String,
    kinds: Option<Vec<String>>,
    omit: Option<Vec<String>>,
    work_cursor: Option<String>,
    asks_cursor: Option<String>,
    timeline_cursor: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct Cursor(
    u8,
    String,
    String,
    i64,
    String,
    String,
    #[serde(default, skip_serializing_if = "Option::is_none")] Option<Vec<String>>,
);

const TIMELINE_BOARD_CURSOR: &str = "board";

fn timeline_before(
    value: Option<&str>,
    agent: &str,
) -> Result<Option<(i64, usize)>, ManagerOpError> {
    let Some(cursor) = decode(value, agent, "timeline", None)? else {
        return Ok(None);
    };
    let ordinal = cursor
        .5
        .parse::<usize>()
        .ok()
        .filter(|_| cursor.3 > 0 || (cursor.3 < 0 && cursor.4 == TIMELINE_BOARD_CURSOR))
        .ok_or_else(|| ManagerOpError::invalid("invalid timeline cursor"))?;
    match cursor.4.as_str() {
        TIMELINE_BOARD_CURSOR => Ok(Some((cursor.3, ordinal))),
        // Room cursors can point at a different board operation after import.
        "" => Ok(None),
        _ => Err(ManagerOpError::invalid("invalid timeline cursor")),
    }
}

fn decode(
    value: Option<&str>,
    agent: &str,
    collection: &str,
    kinds: Option<&[String]>,
) -> Result<Option<Cursor>, ManagerOpError> {
    let Some(value) = value else { return Ok(None) };
    let cursor: Cursor = URL_SAFE_NO_PAD
        .decode(value)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or_else(|| ManagerOpError::invalid("invalid agent.details cursor"))?;
    if cursor.0 != 1 || cursor.1 != agent || cursor.2 != collection {
        return Err(ManagerOpError::invalid(
            "cursor belongs to another agent or collection",
        ));
    }
    if cursor.6.as_deref() != kinds {
        return Err(ManagerOpError::invalid(
            "cursor belongs to another kinds filter",
        ));
    }
    Ok(Some(cursor))
}

fn encode(
    agent: &str,
    collection: &str,
    at: i64,
    kind: &str,
    id: &str,
    kinds: Option<&[String]>,
) -> String {
    URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&Cursor(
            1,
            agent.into(),
            collection.into(),
            at,
            kind.into(),
            id.into(),
            kinds.map(<[String]>::to_vec),
        ))
        .unwrap(),
    )
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct Session {
    runner: String,
    harness: String,
    session: String,
}

fn model_parts(raw: &str) -> (Option<String>, Option<String>) {
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return (None, None);
    };
    if let Some(label) = value.as_str().filter(|s| !s.is_empty()) {
        return (Some(label.to_owned()), None);
    }
    let provider = value
        .get("providerID")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let model = value
        .get("modelID")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let Some((provider, model)) = provider.zip(model) else {
        return (None, None);
    };
    let variant = value
        .get("variant")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    (Some(format!("{provider}/{model}")), variant)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Work {
    kind: String,
    id: String,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<WorkParent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt: Option<String>,
    status: String,
    /// Why the worker failed, for a person. Absent for every other state.
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    causes: Option<prefrontal_core::causes::Causes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    activity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_state: Option<crate::work_run_state::RunState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paused_total_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    broca_run_ended: Option<crate::llm_runner_consumer::EndedRun>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spend_move: Option<SpendMove>,
    #[serde(skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    demand: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    started_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ended_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paused_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paused_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spend_limit: Option<cortexkit_role_budget::SpendLimitReached>,
    #[serde(skip_serializing_if = "Option::is_none")]
    score: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session: Option<Session>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    executions: Vec<Execution>,
    /// The agent that delegated the work, for links opened outside a chat.
    /// Absent when a module or the operator launched it with no agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_agent_id: Option<String>,
    #[serde(skip)]
    launch_wait: Option<crate::routing_wait::LaunchRoutingWait>,
}

#[derive(Serialize)]
struct WaitingWork<'a> {
    #[serde(flatten)]
    work: &'a Work,
    wait: Wait,
}

#[derive(Serialize)]
struct Wait {
    since_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_try_at_ms: Option<i64>,
    causes: prefrontal_core::causes::Causes,
}

/// Why this work runs on another model than the one that was chosen for it first.
#[derive(Serialize)]
struct SpendMove {
    causes: prefrontal_core::causes::Causes,
}

fn spend_move(task: &prefrontal_core::manager::ManagerTaskRecord) -> Option<SpendMove> {
    let progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    (progress["spendMoveNotice"]["other_model"] == true).then_some(())?;
    let cause = prefrontal_core::causes::task::task_goes_on_without_extra_cost();
    let causes = prefrontal_ground::cause_answer::for_answer([cause])?;
    Some(SpendMove { causes })
}

fn waiting_work(work: &Work) -> Option<WaitingWork<'_>> {
    use prefrontal_core::causes::{task, Causes};
    let wait = work.launch_wait.as_ref()?;
    let cause =
        prefrontal_ground::cause_answer::for_answer([task::task_waits_for_model(&wait.reason)])?;
    let routing = wait
        .evidence
        .as_deref()
        .and_then(crate::routing_cooldown::v1_select_refusal)
        .and_then(|refusal| Causes::from_object(&refusal.detail.into()));
    Some(WaitingWork {
        work,
        wait: Wait {
            since_ms: wait.since_ms,
            next_try_at_ms: wait.next_try_at_ms,
            causes: Causes::pass_on(
                cause.first().clone(),
                routing.as_ref(),
                prefrontal_ground::routing_target::ROUTING_MODULE_ID,
            ),
        },
    })
}

#[derive(Serialize, Clone)]
struct WorkParent {
    id: String,
    kind: String,
    title: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Execution {
    runner: String,
    harness: String,
    session: Option<String>,
    raw_session: String,
    execution_id: Option<String>,
    run_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route: Option<prefrontal_core_store::agent_details::SidekickExecutionRoute>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    released: bool,
}

fn work_session(
    store: &AlfonsoCoreStore,
    row: &WorkRow,
) -> Result<Option<Session>, ManagerOpError> {
    session_ref(store, row.task_id.as_deref(), row.broca_session.as_deref())
}

pub fn slice_demand(store: &AlfonsoCoreStore, item: &str) -> Result<Option<Value>, ManagerOpError> {
    Ok(store.slice_owner_demand(item).map_err(ManagerOpError::store)?.map(|demand| {
        let mut value = json!({"iq": demand.iq.unwrap_or(SPEC_SLICE_WORKER_IQ), "eq": demand.eq.unwrap_or(0)});
        if let Some(model) = demand.model { value["model"] = json!(model); }
        value
    }))
}

/// The most rows the first work page lists under `running`. A phone shows the
/// first few; the cap keeps an agent with many concurrent workers from turning
/// one reply into a very large page.
const RUNNING_LIMIT: usize = 50;

fn work_entry(
    store: &AlfonsoCoreStore,
    row: WorkRow,
    executions: Vec<Execution>,
    parent: Option<WorkParent>,
    title: Option<String>,
    now: i64,
) -> Result<Work, ManagerOpError> {
    let session = if row.kind == "sidekick" {
        match executions.as_slice() {
            [execution] => execution.session.as_ref().map(|session| Session {
                runner: execution.runner.clone(),
                harness: execution.harness.clone(),
                session: session.clone(),
            }),
            _ => None,
        }
    } else {
        work_session(store, &row)?
    };
    let title = match title {
        Some(title) => title,
        None => work_title(store, &row)?,
    };
    let demand = slice_demand(store, &row.id)?;
    let task = row
        .task_id
        .as_deref()
        .map(|id| store.details_task_run_summary(id))
        .transpose()
        .map_err(|error| ManagerOpError::store(error.to_string()))?
        .flatten();
    let moving_for_spend = task.as_ref().is_some_and(|task| {
        task.terminal_reason.as_deref() == Some("quota_model_move")
            && store
                .latest_spend_model_move(&task.background_task_id, false)
                .ok()
                .flatten()
                .is_some()
    });
    let (failure, causes) = task
        .as_ref()
        .filter(|_| !moving_for_spend && matches!(row.status.as_str(), "error" | "interrupt"))
        .map(|task| {
            let (failure, causes) = app_failure_state(
                task.terminal_reason.as_deref(),
                task.last_error.as_deref(),
                task.progress_json.as_deref(),
            );
            (Some(failure), causes)
        })
        .unwrap_or_default();
    let ended = task
        .as_ref()
        .and_then(crate::llm_runner_consumer::ended_run::for_task);
    let spend_limit = task
        .as_ref()
        .and_then(crate::task_lifecycle::runner_wait::spend_limit_for_task);
    let (run_state, paused_total_ms) = match task.as_ref() {
        Some(task) => {
            let (state, total) =
                crate::work_run_state::for_task(store, task, row.paused_at_ms, now)?;
            (state, Some(total))
        }
        None => (None, None),
    };
    let spending_wait = run_state
        .as_ref()
        .and_then(|state| state.waiting_on.as_deref())
        .and_then(crate::llm_runner_consumer::SpendingWait::from_reason);
    let prompt = row.prompt.filter(|prompt| !prompt.trim().is_empty());
    // The stored model id can itself contain slashes, so the variant stays a
    // separate field instead of a third path segment.
    let (model, variant) = row
        .model_json
        .as_deref()
        .map(model_parts)
        .unwrap_or((None, None));
    Ok(Work {
        kind: row.kind,
        id: row.id,
        title,
        parent,
        prompt,
        status: if moving_for_spend {
            "running".into()
        } else {
            row.status
        },
        failure,
        causes,
        activity: ended.as_ref().map(|ended| ended.activity(now)),
        run_state,
        paused_total_ms,
        broca_run_ended: ended,
        model,
        spend_move: task.as_ref().and_then(spend_move),
        variant,
        demand,
        started_at_ms: row.started_at_ms,
        ended_at_ms: row.ended_at_ms,
        paused_at_ms: row.paused_at_ms,
        paused_reason: row
            .paused_reason
            .filter(|reason| !reason.trim().is_empty())
            .map(|reason| reason.chars().take(200).collect())
            .or_else(|| {
                spend_limit
                    .as_ref()
                    .map(|_| crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL.to_owned())
            })
            .or_else(|| {
                spending_wait.map(|wait| {
                    crate::llm_runner_consumer::spending_wait_pause_label(wait).to_owned()
                })
            }),
        spend_limit: spend_limit.and_then(|pause| pause.detail),
        score: row.score,
        session,
        executions,
        owner_agent_id: None,
        launch_wait: task
            .as_ref()
            .and_then(crate::routing_wait::launch_routing_wait),
    })
}

fn work_entries(
    store: &AlfonsoCoreStore,
    agent: &str,
    mut rows: Vec<WorkRow>,
    now: i64,
    cache: Option<&ExecutionCache>,
) -> Result<(Vec<Work>, Vec<Work>), ManagerOpError> {
    let visible = rows.len();
    let key = |row: &WorkRow| (row.kind.clone(), row.id.clone());
    let mut known: std::collections::HashSet<_> = rows.iter().map(&key).collect();
    let mut links = std::collections::HashMap::new();
    let mut titles = std::collections::HashMap::new();
    let mut start = 0;
    // Each level is one page-wide read, including the parent rows and their
    // stored title documents. The known set also bounds cyclic historical links.
    loop {
        let parents = store
            .agent_details_parents(agent, &rows[start..])
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let mut next = Vec::new();
        for (child, parent) in rows[start..].iter().zip(parents) {
            if let Some(parent) = parent {
                if key(child) == key(&parent.row) {
                    continue;
                }
                let title = work_title_from_documents(&parent.row, &parent.documents);
                links.insert(
                    key(child),
                    WorkParent {
                        id: parent.row.id.clone(),
                        kind: parent.row.kind.clone(),
                        title: title.clone(),
                    },
                );
                titles.insert(key(&parent.row), title);
                if known.insert(key(&parent.row)) {
                    next.push(parent.row);
                }
            }
        }
        if next.is_empty() {
            break;
        }
        start = rows.len();
        rows.extend(next);
    }
    let executions = match cache {
        Some(cache) => cache.read(store, agent, &rows),
        None => store.agent_details_executions(&rows),
    }
    .map_err(|e| ManagerOpError::store(e.to_string()))?;
    let mut entries = rows
        .into_iter()
        .zip(executions)
        .map(|(row, executions)| {
            let parent = links.get(&key(&row)).cloned();
            let title = titles.get(&key(&row)).cloned();
            let sidekick = row.kind == "sidekick";
            let executions = executions
                .into_iter()
                .map(|execution| {
                    let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
                        &execution.runner,
                        Some(&execution.harness),
                    );
                    let session = if matches!(execution.runner.as_str(), "opencode" | "pi") {
                        execution.raw_session.clone()
                    } else {
                        crate::entorhinal_session_sync::bind_session(&execution.raw_session)
                    };
                    let session = if sidekick {
                        registered_session(store, placement, session)?
                            .map(|reference| reference.session)
                    } else {
                        Some(session)
                    };
                    Ok(Execution {
                        label: sidekick
                            .then(|| sidekick_execution_label(&row, execution.task_position)),
                        session,
                        runner: execution.runner,
                        harness: execution.harness,
                        raw_session: execution.raw_session,
                        execution_id: execution.execution_id,
                        run_ids: execution.run_ids,
                        task: execution.task_position,
                        route: execution.route,
                        released: execution.released,
                    })
                })
                .collect::<Result<Vec<_>, ManagerOpError>>()?;
            work_entry(store, row, executions, parent, title, now)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let parents = entries.split_off(visible);
    Ok((entries, parents))
}

fn sidekick_execution_label(row: &WorkRow, task_position: Option<u32>) -> String {
    const LIMIT: usize = 300;
    let request = row.prompt.as_deref().unwrap_or(&row.title);
    // Lane positions refer to the caller's stored task array, not to retry or
    // review-group order. Older single-session requests stored plain text.
    let tasks: Option<Value> = task_position.and_then(|_| serde_json::from_str(request).ok());
    let text = match task_position {
        Some(position) => tasks
            .as_ref()
            .and_then(|tasks| tasks.get(position.saturating_sub(1) as usize))
            .and_then(|task| {
                task.get("explore")
                    .or_else(|| task.get("map"))
                    .or_else(|| task.get("review"))
            })
            .and_then(Value::as_str)
            .unwrap_or_default(),
        None => request,
    };
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() > LIMIT {
        format!("{}…", line.chars().take(LIMIT - 1).collect::<String>())
    } else {
        line
    }
}

/// The identity the operator app opens for a worker, either by task id or by
/// the session id of a consult or sidekick. Return it only after Entorhinal
/// confirms registration so the app can join the stored session.
pub fn session_ref(
    store: &AlfonsoCoreStore,
    task_id: Option<&str>,
    broca_session: Option<&str>,
) -> Result<Option<Session>, ManagerOpError> {
    if let Some(task_id) = task_id {
        // Only the session and placement columns matter here, so the task's
        // run document is not read.
        let task = store
            .task_session_placement(task_id)
            .map_err(ManagerOpError::store)?
            .filter(|task| !matches!(task.substrate.as_deref(), Some("pi" | "opencode")));
        if let Some(task) = task {
            if let Some(session) = task.session_id.as_deref().filter(|s| !s.is_empty()) {
                let placement = prefrontal_core::manager::substrate::WorkerPlacement::for_task(
                    task.model_json.as_deref(),
                    task.substrate.as_deref(),
                );
                return registered_session(
                    store,
                    placement,
                    crate::entorhinal_session_sync::bind_session(session),
                );
            }
        }
    } else if let Some(raw) = broca_session {
        let bound = crate::entorhinal_session_sync::bind_session(raw);
        if store
            .agent_details_ephemeral_registered(&bound)
            .map_err(ManagerOpError::store)?
        {
            return bound_session_ref(store, raw);
        }
    }
    Ok(None)
}

/// The ref for a runner-local session known only by its raw string (such as a
/// consult attempt or repository reader). It uses the same bound
/// session string and returns a ref only when that session has a work-session
/// or ephemeral-session registration receipt. Unlike [`session_ref`]'s
/// raw-session path, it does not first require an ephemeral-session row, so
/// sessions core registered as ordinary work sessions are found too.
pub fn bound_session_ref(
    store: &AlfonsoCoreStore,
    raw: &str,
) -> Result<Option<Session>, ManagerOpError> {
    let native = crate::llm_runner_consumer::unwrap_broca_session(raw);
    let placement = match store
        .task_placement_for_session(native)
        .map_err(ManagerOpError::store)?
    {
        Some(placement) => placement,
        None => store
            .transient_worker_placement(native)
            .map_err(ManagerOpError::store)?
            .unwrap_or_default(),
    };
    registered_session(
        store,
        placement,
        crate::entorhinal_session_sync::bind_session(raw),
    )
}

fn registered_session(
    store: &AlfonsoCoreStore,
    placement: prefrontal_core::manager::substrate::WorkerPlacement,
    session: String,
) -> Result<Option<Session>, ManagerOpError> {
    let registered = store
        .agent_work_session_registered(&session)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
        || store
            .agent_details_ephemeral_registered(&session)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
    Ok(registered.then_some(Session {
        runner: placement.module,
        harness: placement.harness,
        session,
    }))
}

/// The name shown for a work entry when nothing it stored yields a title.
fn kind_name(source: &str) -> &'static str {
    match source {
        "work_item" => "Mason work",
        "task" => "Delegated task",
        "sidekick" | "sidekick_legacy" => crate::sidekick::SIDEKICK_KIND_NAME,
        "verdict" => "Athena consult",
        "campaign" => "Athena campaign",
        "spec" => "Spec campaign",
        _ => "Delegated work",
    }
}

/// The title `work(action="run")` stores when its caller gives none: the
/// brief's first six words. Such a title was not chosen by the caller, so the
/// read derives a better one from the brief.
fn run_fallback_title(prompt: &str) -> String {
    let words = prompt.split_whitespace().take(6).collect::<Vec<_>>();
    if words.is_empty() {
        "Delegated work".into()
    } else {
        words.join(" ")
    }
}

/// Computes the entry's title when it is read, so rows stored before titles
/// were derived get the same treatment as new ones.
pub(crate) fn work_title(
    store: &AlfonsoCoreStore,
    row: &WorkRow,
) -> Result<String, ManagerOpError> {
    let documents = store
        .agent_details_campaign_documents(&row.source, &row.id)
        .map_err(|e| ManagerOpError::store(e.to_string()))?;
    Ok(work_title_from_documents(row, &documents))
}

/// Whether the stored title is only text of the brief, so that a better one is
/// derived from the brief.
fn taken_from_brief(source: &str, given: &str, brief: &str) -> bool {
    match source {
        "work_item" => given.trim() == run_fallback_title(brief),
        "task" => given.trim() == brief.trim(),
        _ => false,
    }
}

/// The title to store when a finished worker's brief is deleted: the one the
/// brief gave until then. `None` when the stored title stands on its own.
pub fn title_for_deleted_brief(of: BriefOf, stored: Option<&str>, brief: &str) -> Option<String> {
    let source = match of {
        BriefOf::Task => "task",
        BriefOf::WorkItem => "work_item",
    };
    let given =
        stored.filter(|title| !title.trim().is_empty() && !taken_from_brief(source, title, brief));
    // Storing a title that repeats the whole brief would keep the brief, so it
    // is replaced by the shortened form that readers display.
    let own = given.is_some_and(|title| title.trim() != brief.trim());
    (!own).then(|| {
        crate::work_title::work_title(crate::work_title::TitleSources {
            given,
            drafts: &[],
            request: Some(brief),
            kind_name: kind_name(source),
        })
    })
}

fn work_title_from_documents(row: &WorkRow, documents: &[Vec<u8>]) -> String {
    let prompt = row.prompt.as_deref().filter(|p| !p.trim().is_empty());
    if row.source == "sidekick"
        && prompt.is_some_and(|request| request.trim_start().starts_with(['[', '{']))
    {
        return prefrontal_core_store::sidekick_title::sidekick_title(
            row.given_title.as_deref(),
            prompt,
        );
    }
    let given = row
        .given_title
        .as_deref()
        .filter(|given| prompt.is_none_or(|prompt| !taken_from_brief(&row.source, given, prompt)));
    // Older sidekick rows kept only a display title, which was either the
    // caller's or the start of the request; it is the only request text left.
    let request = match row.source.as_str() {
        "sidekick_legacy" => Some(row.title.as_str()),
        _ => prompt,
    };
    let documents: Vec<String> = documents
        .iter()
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .collect();
    let drafts: Vec<&str> = documents.iter().map(String::as_str).collect();
    crate::work_title::work_title(crate::work_title::TitleSources {
        given,
        drafts: &drafts,
        request,
        kind_name: kind_name(&row.source),
    })
}

pub fn build_work_row(
    store: &AlfonsoCoreStore,
    params: Value,
    now: i64,
) -> Result<Value, ManagerOpError> {
    let id = params
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| ManagerOpError::invalid("work.row needs an id: a work item (wi_), an execution (bg_), a sidekick request (sk_) or a consult id"))?;
    let (row, agent) = store
        .agent_details_work_row(id)
        .map_err(ManagerOpError::store)?
        .ok_or_else(|| ManagerOpError {
            code: "not_found",
            message: "no delegated work matches this id; it may never have existed here, or its record has been removed".into(),
        })?;
    let owner_agent_id = store
        .agent_details_work_row_owner(&row)
        .map_err(ManagerOpError::store)?;
    let agent = agent.as_deref().unwrap_or("");
    let (mut entries, _) = work_entries(store, agent, vec![row], now, None)?;
    entries[0].owner_agent_id = owner_agent_id;
    Ok(json!(entries[0]))
}

fn require_agent(store: &AlfonsoCoreStore, agent_id: &str) -> Result<AgentRow, ManagerOpError> {
    store
        .get_agent_row(agent_id)
        .map_err(ManagerOpError::store)?
        .ok_or_else(|| ManagerOpError {
            code: "agent_not_found",
            message: "No agent has this id on this computer.".into(),
        })
}

pub fn build_open_work(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ManagerOpError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct OpenWorkRequest {
        agent_id: String,
    }

    let request: OpenWorkRequest = serde_json::from_value(params)
        .map_err(|e| ManagerOpError::invalid(format!("invalid agent.open_work request: {e}")))?;
    require_agent(store, &request.agent_id)?;
    let work = store
        .agent_move_delegated_work(&request.agent_id)
        .map_err(ManagerOpError::store)?;
    let open_work: Vec<_> = work.items.iter().map(open_work_item).collect();
    Ok(json!({"open_work": open_work, "total": work.total}))
}

pub fn open_work_item(item: &DelegatedWorkItem) -> Value {
    json!({"kind": item.kind.as_str(), "id": item.id, "title": item.title, "state": item.state})
}

pub fn build(
    store: &AlfonsoCoreStore,
    params: Value,
    now: i64,
    runner_harnesses: &RunnerHarnesses,
    installed: &InstalledPackages,
) -> Result<Value, ManagerOpError> {
    build_inner(store, params, now, runner_harnesses, installed, None)
}

pub fn build_retained(
    store: &AlfonsoCoreStore,
    params: Value,
    now: i64,
    runner_harnesses: &RunnerHarnesses,
    installed: &InstalledPackages,
    cache: &ExecutionCache,
) -> Result<Value, ManagerOpError> {
    build_inner(store, params, now, runner_harnesses, installed, Some(cache))
}

fn build_inner(
    store: &AlfonsoCoreStore,
    params: Value,
    now: i64,
    runner_harnesses: &RunnerHarnesses,
    installed: &InstalledPackages,
    cache: Option<&ExecutionCache>,
) -> Result<Value, ManagerOpError> {
    let mut request: Request = serde_json::from_value(params)
        .map_err(|e| ManagerOpError::invalid(format!("invalid agent.details request: {e}")))?;
    if let Some(kinds) = request.kinds.as_mut() {
        if kinds.is_empty() {
            return Err(ManagerOpError::invalid("kinds must be non-empty"));
        }
        for kind in kinds.iter() {
            if !matches!(
                kind.as_str(),
                "mason" | "sidekick" | "consult" | "spec_campaign"
            ) {
                return Err(ManagerOpError::invalid(format!(
                    "unknown work kind: {kind}"
                )));
            }
        }
        kinds.sort();
        if kinds.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(ManagerOpError::invalid("kinds must be distinct"));
        }
    }
    if let Some(omit) = request.omit.as_deref() {
        if omit.is_empty() {
            return Err(ManagerOpError::invalid("omit must be non-empty"));
        }
        let mut seen = BTreeSet::new();
        for value in omit {
            if value != "prompt" {
                return Err(ManagerOpError::invalid(format!(
                    "unknown omit value: {value}"
                )));
            }
            if !seen.insert(value.as_str()) {
                return Err(ManagerOpError::invalid(format!(
                    "omit values must be distinct: {value}"
                )));
            }
        }
    }
    let omit_prompt = request.omit.is_some();
    let kinds = request.kinds.as_deref();
    let limit = request.limit.unwrap_or(20);
    if !(1..=50).contains(&limit) {
        return Err(ManagerOpError::invalid("limit must be 1-50"));
    }
    let agent = require_agent(store, &request.agent_id)?;
    let work_cursor = decode(
        request.work_cursor.as_deref(),
        &request.agent_id,
        "work",
        kinds,
    )?;
    let asks_cursor = decode(
        request.asks_cursor.as_deref(),
        &request.agent_id,
        "asks",
        None,
    )?;
    let timeline_before = timeline_before(request.timeline_cursor.as_deref(), &request.agent_id)?;
    let mut timeline = store
        .agent_timeline(&request.agent_id, timeline_before, limit + 1)
        .map_err(|e| ManagerOpError::store(e.to_string()))?;
    let more_timeline = timeline.len() > limit;
    timeline.truncate(limit);
    let next_timeline = more_timeline.then(|| {
        let row = timeline.last().unwrap();
        encode(
            &request.agent_id,
            "timeline",
            row.seq,
            TIMELINE_BOARD_CURSOR,
            &row.ordinal.to_string(),
            None,
        )
    });
    let timeline_events: Vec<_> = timeline
        .into_iter()
        .map(|row| {
            let mut event = row.event;
            event["id"] = Value::String(row.id);
            event
        })
        .collect();
    let mut work = store
        .agent_details_work_filtered(
            &request.agent_id,
            kinds,
            work_cursor
                .as_ref()
                .map(|c| (c.3, c.4.as_str(), c.5.as_str())),
            limit + 1,
        )
        .map_err(|e| ManagerOpError::store(e.to_string()))?;
    let more_work = work.len() > limit;
    work.truncate(limit);
    let next_work = more_work
        .then(|| {
            work.last()
                .map(|r| encode(&request.agent_id, "work", r.sort_at, &r.kind, &r.id, kinds))
        })
        .flatten();
    let work_len = work.len();
    let running_truncated = if work_cursor.is_none() {
        let mut running = store
            .agent_details_running_work(&request.agent_id, kinds, RUNNING_LIMIT + 1)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let truncated = running.len() > RUNNING_LIMIT;
        running.truncate(RUNNING_LIMIT);
        work.extend(running);
        Some(truncated)
    } else {
        None
    };
    let running_len = work.len() - work_len;
    let paused_truncated = if work_cursor.is_none() {
        let mut paused = store
            .agent_details_paused_work(&request.agent_id, kinds, RUNNING_LIMIT + 1)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let truncated = paused.len() > RUNNING_LIMIT;
        paused.truncate(RUNNING_LIMIT);
        work.extend(paused);
        Some(truncated)
    } else {
        None
    };
    let waiting_start = work.len();
    let waiting_truncated = if work_cursor.is_none() {
        let mut waiting = store
            .agent_details_waiting_work(&request.agent_id, kinds, RUNNING_LIMIT + 1)
            .map_err(ManagerOpError::store)?;
        let truncated = waiting.len() > RUNNING_LIMIT;
        waiting.truncate(RUNNING_LIMIT);
        work.extend(waiting);
        truncated
    } else {
        false
    };
    let (mut work, parents) = work_entries(store, &request.agent_id, work, now, cache)?;
    if omit_prompt {
        // Drop prompts after titles and execution labels have been derived from them.
        for row in work.iter_mut() {
            row.prompt = None;
        }
    }
    let waiting = work.split_off(waiting_start);
    let paused = work.split_off(work_len + running_len);
    let running = work.split_off(work_len);
    let mut asks = store
        .agent_details_closed_asks(
            &request.agent_id,
            asks_cursor.as_ref().map(|c| (c.3, c.5.as_str())),
            limit + 1,
        )
        .map_err(|e| ManagerOpError::store(e.to_string()))?;
    let more_asks = asks.len() > limit;
    asks.truncate(limit);
    let next_asks = more_asks
        .then(|| {
            asks.last().map(|r| {
                encode(
                    &request.agent_id,
                    "asks",
                    r.closed_at_ms,
                    "",
                    &r.ask_id,
                    None,
                )
            })
        })
        .flatten();
    let asks: Vec<Value> = asks.into_iter().map(|row| {
        let mut value=serde_json::json!({"askId":row.ask_id,"question":row.question,"outcome":row.outcome,"closedAtMs":row.closed_at_ms});
        if let Some(answer)=row.answer { value["answer"]=Value::String(answer); }
        if let Some(question)=row.question_words { value["words"]=serde_json::json!({"question":question}); }
        value["revision"] = row.revision.into();
        if let Some(reason) = row.reopen_blocked {
            value["reopen_blocked"] = reason.into();
        } else {
            value["reopenable"] = true.into();
        }
        value
    }).collect();
    let statuses: Vec<Value> = store
        .agent_status_history(&request.agent_id, now)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
        .into_iter()
        .map(|row| {
            let mut value = serde_json::json!({"atMs":row.at_ms});
            if let Some(text) = row.text {
                value["text"] = Value::String(text);
            }
            if let Some(state) = row.state {
                value["state"] = Value::String(state);
            }
            value
        })
        .collect();
    let mut reply = serde_json::json!({"work":work,"closedAsks":asks,"statusHistory":statuses,"timeline":{"events":timeline_events}});
    if let Some(status) = store
        .app_start_status(&request.agent_id)
        .map_err(|error| ManagerOpError::store(error.to_string()))?
    {
        reply["status"] = crate::agent_hire::start_status::app_value(&status);
    }
    if let Some((import_id, row)) = store
        .stopped_import_for_agent(&request.agent_id)
        .map_err(|error| ManagerOpError::store(error.to_string()))?
    {
        crate::agent_hire::start_status::add_import_status(&mut reply["status"], &import_id, &row);
    }
    if store
        .runner_head_is_probe(&request.agent_id)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
    {
        reply["probe"] = json!(true);
    }
    if let Some(pause) = store
        .fonso_turn_pause(&request.agent_id)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
    {
        // `paused` is the list of the paused work here.
        reply["turn_paused"] = json!(pause);
    }
    if let Some(release) = store
        .released_here(&request.agent_id)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
    {
        reply["releasedHere"] = json!(release);
    }
    if let Some(computer) = store
        .entorhinal_residence(&request.agent_id)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
        .and_then(|claim| claim.holding_computer())
    {
        reply["computer"] = json!(computer);
    }
    if let Some((id, name, roots, working_root)) = store
        .agent_project_information(&request.agent_id)
        .map_err(|e| ManagerOpError::store(e.to_string()))?
    {
        reply["project"] = crate::project_information::value(
            Some(&id),
            name.as_deref(),
            &roots,
            working_root.as_deref(),
        );
    }
    if !parents.is_empty() {
        reply["parents"] = serde_json::to_value(parents).unwrap();
    }
    if let Some(binding) = store
        .runner_head_binding(&request.agent_id)
        .map_err(|_| ManagerOpError::store("Core couldn't read this head's model."))?
    {
        let model = crate::runner_head::binding_model(&binding).map_err(|_| {
            ManagerOpError::store(
                "The model recorded for this head isn't a valid choice. Set the head's model again.",
            )
        })?;
        reply["runnerHeadModel"] = model.selection();
        // Model pickers pass this filter to route.head_choices, which only accepts
        // harnesses in the runner's routing declaration. Without a usable catalog
        // reading, leave it absent: guessing could hide runner-wide choices.
        if runner_harnesses
            .get(&binding.runner_module)
            .is_some_and(|harnesses| harnesses.contains(&binding.harness))
        {
            reply["runnerHarness"] = Value::String(binding.harness.clone());
        }
        reply["runnerModule"] = Value::String(binding.runner_module.clone());
        let (count, since, applied_model) =
            crate::runner_head_refresh::pending_model_changes(store, &binding).map_err(|_| {
                ManagerOpError::store("Core couldn't read this head's pending plan changes.")
            })?;
        reply["pendingPlanChanges"] = json!(count);
        if let Some(model) = applied_model {
            reply["appliedRunnerHeadModel"] = model.selection();
        }
        if let Some(since) = since {
            reply["pendingPlanChangesSince"] = json!(since);
        }
    }
    if work_cursor.is_none() {
        reply["workCounts"] = serde_json::to_value(
            store
                .agent_details_work_counts(&request.agent_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
        )
        .unwrap();
        reply["activeCounts"] = serde_json::to_value(
            store
                .agent_details_active_counts(&request.agent_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
        )
        .unwrap();
        reply["runningCounts"] = serde_json::to_value(
            store
                .agent_details_running_counts(&request.agent_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
        )
        .unwrap();
        reply["running"] = serde_json::to_value(running).unwrap();
        reply["pausedCounts"] = serde_json::to_value(
            store
                .agent_details_paused_counts(&request.agent_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?,
        )
        .unwrap();
        reply["paused"] = serde_json::to_value(paused).unwrap();
        let waiting = waiting.iter().filter_map(waiting_work).collect::<Vec<_>>();
        if !waiting.is_empty() {
            reply["waiting"] = json!(waiting);
        }
        let counts = store
            .agent_details_waiting_counts(&request.agent_id)
            .map_err(ManagerOpError::store)?;
        if !counts.is_empty() {
            reply["waitingCounts"] = json!(counts);
        }
        if waiting_truncated {
            reply["waitingTruncated"] = Value::Bool(true);
        }
        if paused_truncated == Some(true) {
            reply["pausedTruncated"] = Value::Bool(true);
        }
        if running_truncated == Some(true) {
            reply["runningTruncated"] = Value::Bool(true);
        }
    }
    if let Some(cursor) = next_timeline {
        reply["timeline"]["nextCursor"] = Value::String(cursor);
    }
    if let Some(cursor) = next_work {
        reply["workCursor"] = Value::String(cursor);
    }
    if let Some(cursor) = next_asks {
        reply["asksCursor"] = Value::String(cursor);
    }
    crate::agent_persona::add_details(&mut reply, store, &agent, installed)?;
    if agent.role == prefrontal_core_store::agent_registry::AgentRole::WorkspaceHead {
        reply["seat"] = json!("workspace_head");
        if let Some(id) = agent.workspace_id.as_deref() {
            let name = store.workspace_name(id).map_err(ManagerOpError::store)?;
            reply["workspace"] = json!({"id": id, "name": name});
        }
    }
    let metadata = store
        .agent_hire_metadata(&agent.agent_id)
        .map_err(ManagerOpError::store)?;
    if let Some(purpose) = metadata.purpose {
        reply["purpose"] = Value::String(purpose);
    }
    if let Some(folder) = store
        .agent_hire_start_folder(&agent.agent_id)
        .map_err(ManagerOpError::store)?
    {
        reply["start_folder"] = Value::String(folder);
    }
    if agent.role == prefrontal_core_store::agent_registry::AgentRole::Hiree {
        if let Some(supervisor) = metadata.supervisor_agent_id {
            reply["supervisorAgentId"] = Value::String(supervisor);
        }
    } else if store.is_agent_identity_cut()
        && matches!(
            agent.role,
            prefrontal_core_store::agent_registry::AgentRole::Head
                | prefrontal_core_store::agent_registry::AgentRole::WorkspaceHead
        )
    {
        let tree = store
            .head_reporting_tree(&agent.agent_id)
            .map_err(ManagerOpError::store)?;
        if let Some(supervisor) = tree.reports_to {
            reply["reports_to"] = json!(supervisor);
        }
        reply["reports"] = json!(tree.reports);
    }
    Ok(reply)
}

#[cfg(test)]
#[path = "agent_details/execution_cache_tests.rs"]
mod execution_cache_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn timeline_cursor_from_before_board_cutover_restarts_at_the_newest_page() {
        let old = super::encode("agent_a", "timeline", 3, "", "1", None);
        assert_eq!(super::timeline_before(Some(&old), "agent_a").unwrap(), None);
        assert!(super::timeline_before(Some(&old), "agent_b").is_err());
        let new = super::encode(
            "agent_a",
            "timeline",
            3,
            super::TIMELINE_BOARD_CURSOR,
            "1",
            None,
        );
        assert_eq!(
            super::timeline_before(Some(&new), "agent_a").unwrap(),
            Some((3, 1))
        );
    }

    #[test]
    fn timeline_cursor_accepts_a_negative_board_sequence_only_in_the_board_namespace() {
        let board = super::encode(
            "agent_a",
            "timeline",
            -5,
            super::TIMELINE_BOARD_CURSOR,
            "2",
            None,
        );
        assert_eq!(
            super::timeline_before(Some(&board), "agent_a").unwrap(),
            Some((-5, 2))
        );
        let room = super::encode("agent_a", "timeline", -5, "", "2", None);
        assert!(super::timeline_before(Some(&room), "agent_a").is_err());
    }
    use super::*;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use serde_json::json;

    fn build(store: &AlfonsoCoreStore, params: Value, now: i64) -> Result<Value, ManagerOpError> {
        super::build(
            store,
            params,
            now,
            &RunnerHarnesses::new(),
            &InstalledPackages::default(),
        )
    }

    fn fixture() -> (prefrontal_test_support::ScratchDir, AlfonsoCoreStore) {
        let dir = prefrontal_test_support::ScratchDir::new("agent-details");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "agent-details",
                dir.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        prefrontal_core_store::agent_details_fixtures::seed(&store).unwrap();
        (dir, store)
    }

    #[test]
    fn a_failed_worker_names_the_cause_but_not_the_run() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_failed(&store).unwrap();
        let shown = || {
            let reply = build(&store, json!({"agentId":"agent_99999999"}), 1_000).unwrap();
            let row = reply["work"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == "wi_bg_f_refused")
                .unwrap()
                .clone();
            row["failure"].clone()
        };
        let expected = "The model's provider refused the request under its usage rules. provider openai: cyber_policy";
        assert_eq!(shown(), expected);
        // A finalized task is read without its whole progress.
        store.mark_finalized("bg_f_refused", 900).unwrap();
        assert_eq!(shown(), expected);
    }

    #[test]
    fn agent_details_shows_hiree_purpose_and_supervisor_from_replica() {
        let dir = prefrontal_test_support::ScratchDir::new("agent-details-hiree");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "agent-details-hiree",
            dir.path().join("store.db").to_string_lossy(),
        );
        let store = prefrontal_core_store::open_cut_migrated_for_tests(&descriptor).unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute_batch(
                    "INSERT INTO agent_identity_replica_agent (
                         agent_id, name, name_version, name_normalization_version, tag, labels_json,
                         role, project_id, workspace_id, supervisor_agent_id,
                         created_at_ms, updated_at_ms, generation, row_json
                     ) VALUES
                         ('agent_aaaaaaaa', 'Supervisor', 1, 1, 'fixture', '[]',
                          'head', 'project', NULL, NULL, 1, 1, 1, '{}'),
                         ('agent_bbbbbbbb', 'Specialist', 1, 1, 'fixture', '[]',
                          'hiree', 'project', NULL, 'agent_aaaaaaaa', 1, 1, 1, '{}'),
                         ('agent_cccccccc', 'Technical lead', 1, 1, 'fixture', '[]',
                          'workspace_head', NULL, 'workspace', 'agent_dddddddd', 1, 1, 1, '{}'),
                         ('agent_dddddddd', 'Workspace lead', 1, 1, 'fixture', '[]',
                          'workspace_head', NULL, 'workspace', NULL, 1, 1, 1, '{}');",
                )
            })
            .unwrap();

        let hiree = "agent_bbbbbbbb";
        let success = crate::agent_purpose::set(
            &store,
            json!({"agent_id": hiree, "purpose": "  Triage issues  "}),
        )
        .unwrap();
        assert_eq!(success["purpose"], "Triage issues");
        for clear in [Value::Null, json!(""), json!("\u{2003}\n")] {
            let refusal =
                crate::agent_purpose::set(&store, json!({"agent_id": hiree, "purpose": clear}))
                    .unwrap_err();
            assert_eq!(refusal.code, "purpose_required");
        }
        let details = build(&store, json!({"agentId": hiree}), 100).unwrap();
        assert_eq!(details["purpose"], "Triage issues");
        assert_eq!(details["supervisorAgentId"], "agent_aaaaaaaa");

        let workspace_head = "agent_cccccccc";
        store
            .set_agent_purpose(workspace_head, Some("Technical direction"))
            .unwrap();
        store.set_agent_purpose(workspace_head, None).unwrap();
        let metadata = store.agent_hire_metadata(workspace_head).unwrap();
        assert!(metadata.purpose.is_none());
        assert_eq!(
            metadata.supervisor_agent_id.as_deref(),
            Some("agent_dddddddd")
        );
        let details = build(&store, json!({"agentId": workspace_head}), 100).unwrap();
        assert_eq!(details["seat"], "workspace_head");
        assert_eq!(details["workspace"], json!({"id":"workspace", "name":null}));
        assert!(details.get("purpose").is_none());
        assert!(details.get("supervisorAgentId").is_none());

        store
            .with_board_write_for_test(|conn| conn.execute_batch("DROP TABLE agent_purpose"))
            .unwrap();
        drop(store);
        let breaker_store = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
        let details = build(&breaker_store, json!({"agentId": hiree}), 100).unwrap();
        assert!(details.get("purpose").is_none());
        assert_eq!(details["supervisorAgentId"], "agent_aaaaaaaa");
    }

    #[tokio::test]
    async fn agent_details_runner_harness_cache_coalesces_successful_and_failed_refreshes() {
        use std::sync::atomic::{AtomicI64, AtomicUsize};

        for fail in [false, true] {
            let cache = RunnerHarnessCache::default();
            let now = AtomicI64::new(1_000);
            let reads = AtomicUsize::new(0);
            let clock = || now.load(Ordering::Relaxed);
            let old =
                RunnerHarnesses::from([("runner".into(), BTreeSet::from(["opencode2".into()]))]);
            assert_eq!(
                cache
                    .get(clock, async {
                        reads.fetch_add(1, Ordering::Relaxed);
                        Ok(vec![json!({"module_id":"runner","role_declarations":{
                            "routing/v1":{"runner":{"harnesses":["opencode2"]}}
                        }})])
                    })
                    .await,
                old
            );
            now.store(61_000, Ordering::Relaxed);
            let (release, wait) = tokio::sync::oneshot::channel();
            let first = cache.get(clock, async {
                reads.fetch_add(1, Ordering::Relaxed);
                wait.await.unwrap();
                if fail {
                    Err(ManagerOpError {
                        code: "catalog_unavailable",
                        message: "catalog unavailable".into(),
                    })
                } else {
                    Ok(vec![json!({"module_id":"runner","role_declarations":{
                        "routing/v1":{"runner":{"harnesses":["pi"]}}
                    }})])
                }
            });
            let second = cache.get(clock, async {
                panic!("a caller waiting on a refresh must not read the catalog again")
            });
            let (first, second, ()) = tokio::join!(
                biased;
                first,
                second,
                async { release.send(()).unwrap() },
            );
            let expected = if fail {
                old
            } else {
                RunnerHarnesses::from([("runner".into(), BTreeSet::from(["pi".into()]))])
            };
            assert_eq!(first, expected);
            assert_eq!(second, expected);
            assert_eq!(reads.load(Ordering::Relaxed), 2);
        }
    }

    #[test]
    fn agent_details_runner_harness_requires_matching_catalog_declaration() {
        let (_dir, store) = fixture();
        let thalamus: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/agent-details-runner-harness-v1/catalog-entry-roles.json"
        ))
        .unwrap();
        let broca = json!({
            "module_id":"broca",
            "role_declarations":{"routing/v1":{"runner":{"starts_sessions":true}}}
        });
        for (runner, harness, catalog, expected) in [
            ("broca", "broca", vec![broca], None),
            (
                "thalamus-harness",
                "opencode2",
                vec![thalamus.clone()],
                Some("opencode2"),
            ),
            (
                "thalamus-harness",
                "claude-code",
                vec![thalamus.clone()],
                Some("claude-code"),
            ),
            ("thalamus-harness", "pi", vec![thalamus.clone()], Some("pi")),
            ("thalamus-harness", "opencode2", vec![], None),
            ("thalamus-harness", "unknown", vec![thalamus.clone()], None),
            ("another-runner", "opencode2", vec![thalamus], None),
            (
                "broca",
                "broca",
                vec![json!({"module_id":"broca","harnesses":{"broca":{}}})],
                None,
            ),
            (
                "broca",
                "broca",
                vec![json!({"module_id":"broca","role_declarations":{
                    "routing/v1":{"runner":{"harnesses":[]}}
                }})],
                None,
            ),
        ] {
            store
                .record_runner_head_plan(
                    &prefrontal_core_store::runner_head::RunnerHeadBinding {
                        agent_id: "agent_aaaaaaaa".into(),
                        runner_module: runner.into(),
                        harness: harness.into(),
                        native_session: "ses_head_a".into(),
                        project_root: "/fixture".into(),
                        model: json!({"provider":"anthropic","model":"claude-opus-5-5"}),
                        plan: json!({}),
                        plan_identity: "harness-filter-plan".into(),
                        host_started_at_ms: None,
                        adopted_at_ms: None,
                    },
                    1,
                )
                .unwrap();
            let reply = super::build(
                &store,
                json!({"agentId":"agent_aaaaaaaa"}),
                1_000,
                &runner_harnesses_from_catalog(&catalog),
                &InstalledPackages::default(),
            )
            .unwrap();
            assert_eq!(
                reply.get("runnerHarness").and_then(Value::as_str),
                expected,
                "{runner}/{harness} with catalog {catalog:?}"
            );
            assert_eq!(reply["runnerModule"], runner);
            assert_eq!(reply["runnerHeadModel"]["model"], "claude-opus-5-5");
        }
    }

    #[test]
    fn agent_details_parent_rows_preserve_page_filters_titles_and_retry_identity() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_tree(&store).unwrap();
        let all = build(&store, json!({"agentId":"agent_tree"}), 500).unwrap();
        let work = all["work"].as_array().unwrap();
        let find = |id: &str| work.iter().find(|row| row["id"] == id).unwrap();
        let parent = |id: &str| {
            let row = find(id);
            json!({"id":row["id"],"kind":row["kind"],"title":row["title"]})
        };
        assert_eq!(find("tree-slice-a")["parent"], parent("ct_tree"));
        assert_eq!(find("tree-slice-b")["parent"], parent("ct_tree"));
        assert_eq!(find("tree-ledger")["parent"], parent("tree-mason"));
        assert_eq!(find("tree-detached")["parent"], parent("tree-mason"));
        assert!(find("ct_tree").get("parent").is_none());
        assert!(find("tree-mason").get("parent").is_none());
        assert_eq!(
            find("tree-slice-a")["executions"].as_array().unwrap().len(),
            2
        );
        assert!(all.get("parents").is_none());
        let page = build(
            &store,
            json!({"agentId":"agent_tree","kinds":["mason"],"limit":1}),
            500,
        )
        .unwrap();
        assert_eq!(page["work"].as_array().unwrap().len(), 1);
        assert_eq!(page["work"][0]["id"], "tree-slice-b");
        assert_eq!(page["parents"], json!([find("ct_tree")]));
        assert_eq!(page["running"].as_array().unwrap().len(), 3);
        let next = build(&store, json!({"agentId":"agent_tree","kinds":["mason"],"limit":1,"workCursor":page["workCursor"]}), 500).unwrap();
        assert_eq!(next["work"][0]["id"], "tree-slice-a");
        assert_eq!(next["parents"], json!([find("ct_tree")]));
        assert!(next.get("running").is_none());
        let c = rusqlite::Connection::open(_dir.path().join("store.db")).unwrap();
        c.execute(
            "UPDATE consult SET caller_session='session-tree-worker' WHERE consult_id='ct_tree'",
            [],
        )
        .unwrap();
        let nested = build(&store, json!({"agentId":"agent_tree","kinds":["mason"],"limit":1,"workCursor":page["workCursor"]}), 500).unwrap();
        assert_eq!(nested["parents"].as_array().unwrap().len(), 2);
        assert_eq!(nested["parents"][0]["id"], "ct_tree");
        assert_eq!(nested["parents"][0]["parent"], parent("tree-mason"));
        assert_eq!(nested["parents"][1], *find("tree-mason"));
    }

    #[test]
    fn agent_details_parent_rows_reject_foreign_unlisted_and_unknown_callers() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_tree(&store).unwrap();
        let c = rusqlite::Connection::open(_dir.path().join("store.db")).unwrap();
        c.execute("UPDATE worker_tool_call SET session_id='session-bg_foreign' WHERE request_id='tree-ledger'", []).unwrap();
        c.execute(
            "UPDATE work_items SET type='epic' WHERE id='tree-mason'",
            [],
        )
        .unwrap();
        c.execute(
            "UPDATE consult SET caller_session='session-bg_broca' WHERE consult_id='ct_athena'",
            [],
        )
        .unwrap();
        let tree = build(
            &store,
            json!({"agentId":"agent_tree","kinds":["sidekick"]}),
            500,
        )
        .unwrap();
        assert!(tree["work"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row.get("parent").is_none()));
        assert!(tree.get("parents").is_none());
        let consult = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"]}),
            500,
        )
        .unwrap();
        assert_eq!(
            consult["work"][0]["parent"],
            json!({"id":"wi_bg_broca","kind":"mason","title":"Fix retry handling"})
        );
        assert_eq!(consult["parents"][0]["id"], "wi_bg_broca");
        assert!(consult["parents"][0]["session"].is_object());
    }

    #[test]
    fn agent_details_revived_worker_keeps_each_session_and_live_registered_ref() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_revived(&store).unwrap();
        let task = store.get_task("bg_revived").unwrap().unwrap();
        let state: crate::llm_runner_consumer::LlmRunnerRunState =
            serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        store
            .set_task_substrate_run_json(
                "bg_revived",
                Some(&serde_json::to_string(&state).unwrap()),
                600,
            )
            .unwrap();
        let expected = json!([
            {"runner":"broca","harness":"broca","session":"alfonso:bg_revived","rawSession":"bg_revived","executionId":"bg_revived","runIds":["run-sid-before-1","run-sid-before-2"]},
            {"runner":"broca","harness":"broca","session":"alfonso:bg_revived-context-revival-run-sid-before-2","rawSession":"bg_revived-context-revival-run-sid-before-2","executionId":"bg_revived","runIds":["run-sid-after-1","run-sid-after-2"]}
        ]);
        let reply = build(&store, json!({"agentId":"agent_ffffffff"}), 1_000).unwrap();
        for section in ["work", "running"] {
            let row = &reply[section][0];
            assert_eq!(row["status"], "running");
            assert_eq!(row["executions"], expected);
            assert_eq!(row["runState"], json!({"state":"running","sinceMs":500}));
            assert!(
                row.get("session").is_none(),
                "the old receipt cannot open the live session"
            );
        }
        store
            .record_agent_work_session("alfonso:bg_revived-context-revival-run-sid-before-2", 600)
            .unwrap();
        let reply = build(&store, json!({"agentId":"agent_ffffffff"}), 1_000).unwrap();
        for section in ["work", "running"] {
            let row = &reply[section][0];
            assert_eq!(row["executions"], expected);
            assert_eq!(
                row["session"],
                json!({"runner":"broca","harness":"broca","session":expected[1]["session"]})
            );
        }
    }

    #[test]
    fn agent_details_ended_broca_work_adds_activity_without_changing_lifecycle_status() {
        let (_dir, store) = fixture();
        for state in ["interrupted", "completed", "failed"] {
            store
                .set_task_substrate_run_json(
                    "bg_broca",
                    Some(
                        &json!({
                            "latest_run_id":"run-old", "active_run_id":null,
                            "ended_run":{"runId":"run-old", "state":state, "sinceMs":1_000,
                                "heldSinceMs":1_000, "holdReason":"pending delivery"}
                        })
                        .to_string(),
                    ),
                    1_000,
                )
                .unwrap();
            let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 11_701_000).unwrap();
            for section in ["work", "running"] {
                let row = reply[section]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["id"] == "wi_bg_broca")
                    .unwrap();
                assert_eq!(row["status"], "running");
                assert_eq!(
                    row["activity"],
                    format!("idle 3h 15m, run ended ({state}) and held: pending delivery")
                );
                assert_eq!(row["brocaRunEnded"]["runId"], "run-old");
                assert_eq!(row["brocaRunEnded"]["sinceMs"], 1_000);
            }
        }
        store
            .set_task_substrate_run_json(
                "bg_broca",
                Some(
                    &json!({
                        "latest_run_id":"run-new", "active_run_id":"run-new",
                        "ended_run":{"runId":"run-old", "state":"interrupted", "sinceMs":1_000}
                    })
                    .to_string(),
                ),
                2_000,
            )
            .unwrap();
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 11_701_000).unwrap();
        for section in ["work", "running"] {
            let row = reply[section]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == "wi_bg_broca")
                .unwrap();
            assert!(row.get("activity").is_none() && row.get("brocaRunEnded").is_none());
        }
    }

    #[test]
    fn agent_details_run_state_live_run_and_old_reader() {
        let (_dir, store) = fixture();
        store
            .set_task_substrate_run_json(
                "bg_broca",
                Some(r#"{"active_run_id":"run-live","latest_run_id":"run-live"}"#),
                400,
            )
            .unwrap();
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        #[derive(Deserialize)]
        struct OldWork {
            id: String,
            status: String,
            activity: Option<String>,
        }
        for section in ["work", "running"] {
            let row = reply[section]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == "wi_bg_broca")
                .unwrap();
            assert_eq!(row["runState"], json!({"state":"running","sinceMs":300}));
            assert_eq!(row["pausedTotalMs"], 0);
            let old: OldWork = serde_json::from_value(row.clone()).unwrap();
            assert_eq!(old.id, "wi_bg_broca");
            assert_eq!(old.status, "running");
            assert!(old.activity.is_none());
        }
    }

    #[test]
    fn agent_details_run_state_waiting_research_and_answer() {
        let (_dir, store) = fixture();
        for reason in ["research", "answer"] {
            prefrontal_core_store::agent_details_fixtures::seed_run_state(
                &store, "bg_broca", reason, 600,
            )
            .unwrap();
            let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
            for section in ["work", "running"] {
                let row = reply[section]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["id"] == "wi_bg_broca")
                    .unwrap();
                assert_eq!(row["status"], "running");
                assert_eq!(
                    row["runState"],
                    json!({"state":"waiting","sinceMs":600,"waitingOn":reason})
                );
                assert_eq!(row["activity"], "idle 0m, run ended (completed)");
                assert_eq!(row["pausedTotalMs"], 0);
            }
        }
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &store, "bg_broca", "waiting", 600,
        )
        .unwrap();
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 2_000).unwrap();
        let row = reply["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(row["runState"], json!({"state":"waiting","sinceMs":600}));
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &store, "bg_broca", "running", 900,
        )
        .unwrap();
        let live = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 2_000).unwrap();
        let row = live["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(row["runState"], json!({"state":"running","sinceMs":900}));
        prefrontal_core_store::agent_details_fixtures::seed_tree(&store).unwrap();
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &store,
            "tree-worker",
            "research",
            700,
        )
        .unwrap();
        let adjacent = build(
            &store,
            json!({"agentId":"agent_tree","kinds":["sidekick"],"limit":1}),
            2_000,
        )
        .unwrap();
        let parent = adjacent["parents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "tree-mason")
            .unwrap();
        assert_eq!(
            parent["runState"],
            json!({"state":"waiting","sinceMs":700,"waitingOn":"research"})
        );
    }

    #[test]
    fn agent_details_run_state_paused_sums_two_episodes() {
        let (_dir, store) = fixture();
        assert!(store
            .record_task_pause("bg_broca", "head-a", "First hold", None, 500)
            .unwrap());
        store.complete_task_resume("bg_broca", 600).unwrap();
        assert!(store
            .record_task_pause("bg_broca", "head-a", "Second hold", None, 800)
            .unwrap());
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        for section in ["work", "paused"] {
            let row = reply[section]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == "wi_bg_broca")
                .unwrap();
            assert_eq!(row["runState"], json!({"state":"paused","sinceMs":800}));
            assert_eq!(row["pausedTotalMs"], 300);
            assert_eq!(row["pausedAtMs"], 800);
            assert_eq!(row["pausedReason"], "Second hold");
        }
        store.complete_task_resume("bg_broca", 1_100).unwrap();
        let resumed = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 2_000).unwrap();
        let row = resumed["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(row["pausedTotalMs"], 400);
        assert!(row["runState"].get("waitingOn").is_none());
    }

    #[test]
    fn agent_details_executions_keep_raw_retry_sessions_and_run_order() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_executions(&store).unwrap();
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        let mason = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(
            mason["session"],
            json!({"runner":"broca","harness":"broca","session":"alfonso:session-bg_broca"})
        );
        assert_eq!(
            mason["executions"],
            json!([
                {"runner":"broca","harness":"broca","session":"alfonso:bg_broca_first","rawSession":"bg_broca_first","executionId":"bg_broca_first","runIds":["run-sid-first-1","run-sid-first-2"]},
                {"runner":"broca","harness":"broca","session":"alfonso:session-bg_broca","rawSession":"session-bg_broca","executionId":"bg_broca","runIds":["run-sid-current-1","run-sid-current-2","run-sid-current-3"]}
            ])
        );
        let running = reply["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(running, mason);
        let sidekick = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "sk_research")
            .unwrap();
        assert_eq!(
            sidekick["executions"],
            json!([
                {"runner":"broca","harness":"broca","session":"alfonso:sidekick-lead","rawSession":"sidekick-lead","executionId":null,"runIds":[],"label":"Repository worktree: /fixture/repo Find the design constraints for the agent page. Cite the files you read."}
            ])
        );
        let native = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_native")
            .unwrap();
        assert_eq!(
            native["executions"],
            json!([
                {"runner":"opencode","harness":"opencode","session":"session-bg_native","rawSession":"session-bg_native","executionId":"bg_native","runIds":[]}
            ])
        );
    }

    #[test]
    fn work_row_sidekick_execution_tasks_identify_retries() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_sidekick_lanes(&store).unwrap();
        let row = build_work_row(&store, json!({"id":"sk_lane_executions"}), 1_000).unwrap();
        let tasks: Vec<_> = row["executions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|execution| execution["task"].clone())
            .collect();
        assert_eq!(tasks, [json!(1), json!(1), json!(2)]);

        let row = build_work_row(&store, json!({"id":"bg_native"}), 1_000).unwrap();
        let executions = row["executions"].as_array().unwrap();
        assert!(!executions.is_empty());
        assert!(executions
            .iter()
            .all(|execution| execution.get("task").is_none()));
    }

    #[test]
    fn work_row_marks_only_durable_release_of_the_matching_session() {
        use prefrontal_core::manager::substrate::WorkerPlacement;
        use prefrontal_core_store::runner_session_release::reason;

        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_sidekick_lanes(&store).unwrap();
        let read = || build_work_row(&store, json!({"id":"sk_lane_executions"}), 1_000).unwrap();
        let first = "sidekick-map-z-first";
        let retry = "sidekick-map-a-retry";
        let explore = "sidekick-explore-first";
        for session in [first, retry] {
            store
                .save_sidekick_lane_journal(
                    "sk_lane_executions",
                    session,
                    r#"{"root":"/lane"}"#,
                    false,
                )
                .unwrap();
        }
        store
            .record_placed_runner_session_releases(
                &[
                    ("/lane".into(), first.into(), WorkerPlacement::default()),
                    (
                        "/elsewhere".into(),
                        retry.into(),
                        WorkerPlacement::default(),
                    ),
                    (
                        "/lane".into(),
                        retry.into(),
                        WorkerPlacement::new("opencode", None),
                    ),
                    ("/lane".into(), explore.into(), WorkerPlacement::default()),
                ],
                reason::REQUEST_FINISHED,
                800,
            )
            .unwrap();
        for (root, session, outcome) in [
            ("/elsewhere", retry, "deleted"),
            ("/lane", retry, "deleted"),
            ("/lane", explore, "expired"),
        ] {
            assert!(store
                .finish_runner_session_release(root, session, outcome, 900)
                .unwrap());
        }
        store.with_board_write_for_test(|conn| {
            conn.execute("INSERT INTO runner_session_release
                (project_root,session_id,run_id,reason,requested_at_ms,next_attempt_at_ms,finished_at_ms,outcome)
                VALUES('/lane',?1,'run-only','request_finished',800,800,900,'absent')", [explore])?;
            Ok(())
        }).unwrap();
        assert!(read()["executions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|execution| execution.get("released").is_none()));

        assert!(store
            .finish_runner_session_release("/lane", first, "pending", 900)
            .unwrap());
        let row = read();
        assert_eq!(row["executions"][0]["released"], true);
        assert!(row["executions"][1].get("released").is_none());
        assert!(row["executions"][2].get("released").is_none());
    }

    #[test]
    fn work_row_release_tracks_a_retired_worker_session_not_its_replacement() {
        let (_dir, store) = fixture();
        store.with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET parent_directory='/worker',substrate_run_json=?1 WHERE background_task_id='bg_broca'",
                [r#"{"session_executions":[{"raw_session":"retired-worker","run_ids":[]}]}"#],
            )?;
            Ok(())
        }).unwrap();
        store
            .record_runner_session_release("/worker", "retired-worker", "fixture", 800)
            .unwrap();
        assert!(store
            .finish_runner_session_release("/worker", "retired-worker", "absent", 900)
            .unwrap());

        let row = build_work_row(&store, json!({"id":"bg_broca"}), 1_000).unwrap();
        assert_eq!(row["executions"][0]["rawSession"], "retired-worker");
        assert_eq!(row["executions"][0]["released"], true);
        assert_eq!(row["executions"][1]["rawSession"], "session-bg_broca");
        assert!(row["executions"][1].get("released").is_none());
    }

    #[test]
    fn agent_details_sidekick_lanes_offer_only_registered_sessions_and_task_labels() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_sidekick_lanes(&store).unwrap();
        let reply = build(&store, json!({"agentId":"agent_eeeeeeee"}), 1_000).unwrap();
        for section in ["work", "running"] {
            let rows = reply[section].as_array().unwrap();
            let single = rows
                .iter()
                .find(|row| row["id"] == "sk_lane_single")
                .unwrap();
            assert_eq!(
                single["session"],
                json!({"runner":"broca","harness":"broca","session":"alfonso:sidekick-review-single"})
            );
            assert_eq!(
                single["executions"],
                json!([
                    {"runner":"broca","harness":"broca","session":"alfonso:sidekick-review-single","rawSession":"sidekick-review-single","executionId":null,"runIds":[],"label":"staged","task":1}
                ])
            );
            let multiple = rows
                .iter()
                .find(|row| row["id"] == "sk_lane_executions")
                .unwrap();
            assert!(multiple.get("session").is_none());
            assert_eq!(
                multiple["executions"],
                json!([
                    {"runner":"broca","harness":"broca","session":"alfonso:sidekick-map-z-first","rawSession":"sidekick-map-z-first","executionId":null,"runIds":[],"label":"Map the reader.","task":1},
                    {"runner":"broca","harness":"broca","session":"alfonso:sidekick-map-a-retry","rawSession":"sidekick-map-a-retry","executionId":null,"runIds":[],"label":"Map the reader.","task":1},
                    {"runner":"broca","harness":"broca","session":null,"rawSession":"sidekick-explore-first","executionId":null,"runIds":[],"label":"Explore its retry policy.","task":2}
                ])
            );
        }
    }

    #[test]
    fn agent_details_sidekick_single_session_waits_for_a_real_receipt() {
        let (_dir, store) = fixture();
        store
            .record_agent_sidekick_request(
                "sk_waiting",
                "agent_aaaaaaaa",
                "Read",
                None,
                r#"[{"explore":"Read the receipt path."}]"#,
                500,
            )
            .unwrap();
        let read = || {
            let reply = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","kinds":["sidekick"]}),
                1_000,
            )
            .unwrap();
            reply["work"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == "sk_waiting")
                .unwrap()
                .clone()
        };
        let waiting = read();
        assert!(waiting.get("session").is_none());
        assert!(waiting.get("executions").is_none());
        store
            .bind_agent_sidekick_task_session("sk_waiting", 1, "sidekick-waiting", "null")
            .unwrap();
        store
            .record_entorhinal_ephemeral_session(
                "alfonso:sidekick-waiting",
                prefrontal_core_store::entorhinal_session_sync::EphemeralSessionKind::Sidekick,
                "backfill",
                500,
            )
            .unwrap();
        let waiting = read();
        assert!(waiting.get("session").is_none());
        assert_eq!(
            waiting["executions"],
            json!([
                {"runner":"broca","harness":"broca","session":null,"rawSession":"sidekick-waiting","executionId":null,"runIds":[],"label":"Read the receipt path.","task":1}
            ])
        );
        store
            .record_agent_work_session("alfonso:sidekick-waiting-other", 600)
            .unwrap();
        assert!(read().get("session").is_none());
        store
            .record_agent_work_session("alfonso:sidekick-waiting", 600)
            .unwrap();
        let registered = read();
        assert_eq!(
            registered["session"],
            json!({"runner":"broca","harness":"broca","session":"alfonso:sidekick-waiting"})
        );
        assert_eq!(
            registered["executions"][0]["session"],
            "alfonso:sidekick-waiting"
        );
        store
            .bind_agent_sidekick_task_session("sk_waiting", 1, "sidekick-retry", "null")
            .unwrap();
        assert!(read().get("session").is_none());
    }

    #[test]
    fn agent_details_sidekick_labels_use_stored_task_text_on_one_line_with_300_scalars() {
        let (_dir, store) = fixture();
        let request = json!([
            {"explore":format!(" \n{}\t tail", "é".repeat(301))},
            {"map":"  Map\n the\treader.  "},
            {"review":" HEAD~1..HEAD "},
            {"explore":"é".repeat(300)}
        ])
        .to_string();
        store
            .record_agent_sidekick_request(
                "sk_labels",
                "agent_aaaaaaaa",
                "Caller title is not task text",
                None,
                &request,
                500,
            )
            .unwrap();
        for (position, raw) in [
            (1, "long"),
            (2, "map"),
            (3, "review"),
            (3, "review-group"),
            (4, "exact"),
        ] {
            store
                .bind_agent_sidekick_task_session("sk_labels", position, raw, "null")
                .unwrap();
        }
        let reply = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["sidekick"]}),
            1_000,
        )
        .unwrap();
        let row = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "sk_labels")
            .unwrap();
        let labels = row["executions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|execution| execution["label"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            labels,
            [
                format!("{}…", "é".repeat(299)).as_str(),
                "Map the reader.",
                "HEAD~1..HEAD",
                "HEAD~1..HEAD",
                "é".repeat(300).as_str(),
            ]
        );
        assert_eq!(labels[0].chars().count(), 300);
    }

    #[test]
    fn agent_details_executions_list_every_consult_attempt_session() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_executions(&store).unwrap();
        let reply = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"]}),
            1_000,
        )
        .unwrap();
        let consult = &reply["work"][0];
        assert_eq!(consult["id"], "ct_athena");
        assert_eq!(
            consult["executions"],
            json!([
                {"runner":"broca","harness":"broca","session":"alfonso:consult-athena-classify","rawSession":"consult-athena-classify","executionId":null,"runIds":["run-sid-consult-classify"]},
                {"runner":"broca","harness":"broca","session":"alfonso:consult-athena-seat-1","rawSession":"consult-athena-seat-1","executionId":null,"runIds":["run-sid-consult-seat"]},
                {"runner":"broca","harness":"broca","session":"alfonso:consult-athena-seat-2","rawSession":"consult-athena-seat-2","executionId":null,"runIds":[]}
            ])
        );
        assert!(consult.get("session").is_none());
        assert_eq!(reply["running"][0], *consult);
    }

    #[test]
    fn agent_details_execution_labels_share_the_registration_rule() {
        use crate::entorhinal_sessions::{registered_session_id, Registration};
        for runner in ["broca", "opencode", "pi", "thalamus-harness"] {
            let expected = if runner == "broca" {
                "alfonso:bg_example"
            } else {
                "bg_example"
            };
            assert_eq!(registered_session_id(runner, "bg_example"), expected);
            // A head registers its session exactly as core sends on it; only
            // worker executions carry Broca's bind label.
            assert_eq!(
                Registration::head("agent", runner, "/fixture", "bg_example").session_id,
                "bg_example"
            );
        }
        assert_eq!(
            crate::entorhinal_session_sync::bind_session("bg_example"),
            "alfonso:bg_example"
        );
        assert_eq!(
            crate::entorhinal_session_sync::bind_session("alfonso:bg_example"),
            "alfonso:bg_example"
        );
    }

    #[test]
    fn sidekick_default_title_comes_from_the_first_task_not_json() {
        let (_dir, store) = fixture();
        let request = r#"[{"explore":"Where is retry handled?"},{"map":"Ignore this task"}]"#;
        store
            .record_agent_sidekick_request(
                "sk_tasks",
                "agent_aaaaaaaa",
                request,
                None,
                request,
                240,
            )
            .unwrap();
        let reply = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":50}),
            1_000,
        )
        .unwrap();
        let row = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "sk_tasks")
            .unwrap();
        assert_eq!(row["title"], "Where is retry handled?");
        assert_eq!(row["prompt"], request);
    }

    /// Every work kind derives its title with the shared rule when the entry is
    /// read, and carries the full stored request apart from the title.
    #[test]
    fn a_title_reads_the_same_after_its_brief_is_deleted() {
        let long = "Teach the parser to skip comments and blank lines everywhere it reads a file";
        let brief = format!("{long}. Then report.");
        let words = run_fallback_title(&brief);
        for (of, source) in [(BriefOf::Task, "task"), (BriefOf::WorkItem, "work_item")] {
            for brief in [brief.as_str(), long, "---", "Fix it"] {
                for stored in [None, Some(""), Some("My title"), Some(&words), Some(brief)] {
                    let mut row = WorkRow {
                        kind: "mason".into(),
                        id: "id".into(),
                        title: stored.unwrap_or("id").into(),
                        status: "done".into(),
                        model_json: None,
                        started_at_ms: None,
                        ended_at_ms: None,
                        score: None,
                        task_id: None,
                        broca_session: None,
                        sort_at: 1,
                        given_title: stored.map(str::to_owned),
                        prompt: Some(brief.into()),
                        source: source.into(),
                        paused_at_ms: None,
                        paused_reason: None,
                    };
                    let shown = work_title_from_documents(&row, &[]);
                    let title = title_for_deleted_brief(of, stored, brief);
                    row.given_title = title.clone().or(row.given_title);
                    row.prompt = None;
                    let case = format!("{source} {stored:?} {brief:?}");
                    assert_eq!(work_title_from_documents(&row, &[]), shown, "{case}");
                    assert!(!shown.is_empty(), "{case}");
                    if stored == Some("My title") {
                        assert_eq!(title, None, "{case}");
                    }
                    if brief == long {
                        assert_ne!(row.given_title.as_deref(), Some(long), "{case}");
                    }
                }
            }
        }
    }

    #[test]
    fn agent_details_titles_follow_one_rule_and_keep_the_full_prompt() {
        let (dir, store) = fixture();
        let raw = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        (|c: &rusqlite::Connection| -> rusqlite::Result<()> {
            // A background task without a work item whose title repeats its prompt.
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,prompt,substrate,task_state,status_snapshot,time_created,time_updated,started_at)
              VALUES('bg_lone','head-a','session-bg_lone',?1,?1,'opencode','running','running',120,120,120)",
              ["Read /var/log/app/today.log and summarise it. Then stop."])?;
            for (id, kind, prompt) in [
                ("ct_spec_bare", "spec", json!({"prompt":"draft: Plan the second refire. Then wait."})),
                ("ct_empty", "verdict", json!({})),
            ] {
                c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                  VALUES(?1,?2,'primary','head-a','/fixture',?3,'{}','classify',0,-1,90,90,'/fixture','project_fixture',0)",
                  rusqlite::params![id, kind, prompt.to_string()])?;
            }
            Ok(())
        })(&raw)
        .unwrap();
        store
            .record_agent_sidekick_request(
                "sk_titled",
                "agent_aaaaaaaa",
                "Caller title",
                Some("Caller title"),
                "Find every caller of the retry helper.",
                240,
            )
            .unwrap();
        // Rows recorded before the request was stored kept only a display title.
        store
            .record_agent_sidekick_work(
                "sk_legacy",
                "agent_aaaaaaaa",
                "Repository worktree: /Users/example/wt/bg_9. Explain how retries are scheduled across providers today",
                230,
            )
            .unwrap();
        let reply = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":50}),
            1_000,
        )
        .unwrap();
        let work = reply["work"].as_array().unwrap();
        let entry = |id: &str| {
            work.iter()
                .find(|r| r["id"] == id)
                .unwrap_or_else(|| panic!("{id} missing"))
        };
        for (id, title, prompt) in [
            // (a) the caller's title.
            ("wi_bg_broca", "Fix retry handling", Some("Fix retry handling in the provider client. Keep the public API unchanged.")),
            ("sk_titled", "Caller title", Some("Find every caller of the retry helper.")),
            // (c) a work run whose stored title is the brief's first six words.
            ("wi_bg_native", "Port the timeline cursor tests to the shared scratch root.",
                Some("Repository worktree: /fixture/worktrees/bg_native\nPort the timeline cursor tests to the shared scratch root. Keep the test names.")),
            ("bg_lone", "Read today.log and summarise it.", Some("Read /var/log/app/today.log and summarise it. Then stop.")),
            ("sk_research", "Find the design constraints for the agent page.",
                Some("Repository worktree: /fixture/repo\nFind the design constraints for the agent page. Cite the files you read.")),
            ("sk_legacy", "Explain how retries are scheduled across providers today", None),
            ("ct_athena", "Design review of the rich UI design note…",
                Some("Design review of the rich UI design note (docs/example-design.md). Focus on the phone layout.")),
            // (b) a campaign's stored draft or pre-draft, else (c).
            ("ct_spec", "Example library refire", Some("draft: /fixture/specs/example.md")),
            ("ct_spec_bare", "Plan the second refire.", Some("draft: Plan the second refire. Then wait.")),
            // (d) the kind's name.
            ("ct_empty", "Athena consult", None),
        ] {
            let row = entry(id);
            assert_eq!(row["title"], title, "{id}");
            assert_eq!(row.get("prompt").and_then(Value::as_str), prompt, "{id}");
        }
        assert!(work
            .iter()
            .all(|row| row["title"].as_str().unwrap().chars().count()
                <= crate::work_title::MAX_TITLE_CHARS));
    }

    #[test]
    fn agent_details_work_entries_send_variant_as_its_own_field() {
        assert_eq!(
            super::model_parts(
                r#"{"providerID":"fixture","modelID":"@cf/meta/llama-3.1-8b-instruct","variant":"high"}"#
            ),
            (
                Some("fixture/@cf/meta/llama-3.1-8b-instruct".into()),
                Some("high".into())
            )
        );
        assert_eq!(
            super::model_parts(r#"{"providerID":"fixture","modelID":"worker"}"#),
            (Some("fixture/worker".into()), None)
        );
        assert_eq!(
            super::model_parts(r#"{"providerID":"fixture","modelID":"worker","variant":""}"#),
            (Some("fixture/worker".into()), None)
        );
        assert_eq!(
            super::model_parts(r#""fixture/reader""#),
            (Some("fixture/reader".into()), None)
        );
        let (_dir, store) = fixture();
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE manager_task SET model_json=?1 WHERE background_task_id='bg_broca'",
                    [r#"{"providerID":"fixture","modelID":"accounts/fireworks/models/deepseek-v3","variant":"high"}"#],
                )
            })
            .unwrap();
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        let row = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(
            row["model"],
            "fixture/accounts/fireworks/models/deepseek-v3"
        );
        assert_eq!(row["variant"], "high");
        let native = reply["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_native")
            .unwrap();
        assert_eq!(native["model"], "fixture/worker");
        assert!(native.get("variant").is_none());
    }

    #[test]
    fn agent_details_pending_slice_rows_show_effective_owner_demand() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_running(&store).unwrap();
        assert!(store
            .amend_slice_owner(
                "wi_c_s1",
                "head-c",
                "",
                Some(88),
                None,
                Some("provider/model"),
                400
            )
            .unwrap());
        let reply = build(&store, json!({"agentId":"agent_cccccccc"}), 1_000).unwrap();
        let rows = reply["work"].as_array().unwrap();
        let slice = rows.iter().find(|row| row["id"] == "wi_c_s1").unwrap();
        assert_eq!(
            slice["demand"],
            json!({"iq":88,"eq":0,"model":"provider/model"})
        );
        let verifier = rows.iter().find(|row| row["id"] == "wi_c_s1v").unwrap();
        assert!(verifier.get("demand").is_none());
    }

    #[test]
    fn agent_details_running_slice_rows_keep_effective_owner_demand() {
        let (dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_running(&store).unwrap();
        assert!(store
            .amend_slice_owner(
                "wi_c_s1",
                "head-c",
                "",
                Some(88),
                None,
                Some("provider/model"),
                400
            )
            .unwrap());
        let raw = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        raw.execute("UPDATE work_item_executions SET work_item_id='wi_c_s1' WHERE background_task_id='bg_c_running'", []).unwrap();
        let reply = build(&store, json!({"agentId":"agent_cccccccc"}), 1_000).unwrap();
        let running = reply["running"].as_array().unwrap();
        let slice = running.iter().find(|row| row["id"] == "wi_c_s1").unwrap();
        assert_eq!(
            slice["demand"],
            json!({"iq":88,"eq":0,"model":"provider/model"})
        );
        assert_eq!(reply["runningCounts"]["mason"], 2);
    }

    #[test]
    fn agent_details_work_session_joins_exact_entorhinal_registration() {
        let (_dir, store) = fixture();
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        let work = reply["work"].as_array().unwrap();
        let broca = work.iter().find(|r| r["id"] == "wi_bg_broca").unwrap();
        let identity = crate::llm_runner_consumer::bind_identity(
            std::path::Path::new("/fixture"),
            "session-bg_broca",
        );
        let registration = crate::entorhinal_sessions::Registration::broca(
            "agent_aaaaaaaa",
            &identity.harness,
            "/fixture",
            &identity.session,
        );
        let entorhinal_row = json!({"runner":registration.runner,"harness":registration.harness,"session":registration.session_id});
        assert_eq!(
            broca["session"],
            json!({"runner":"broca","harness":"broca","session":"alfonso:session-bg_broca"})
        );
        assert_eq!(
            broca["session"], entorhinal_row,
            "the app must be able to join on both keys"
        );
        assert!(work
            .iter()
            .find(|r| r["id"] == "wi_bg_native")
            .unwrap()
            .get("session")
            .is_none());
        assert_eq!(
            work.iter().find(|r| r["id"] == "sk_research").unwrap()["session"],
            json!({"runner":"broca","harness":"broca","session":"alfonso:sidekick-lead"})
        );
        assert!(work
            .iter()
            .find(|r| r["id"] == "ct_athena")
            .unwrap()
            .get("session")
            .is_none());
        assert!(!work.iter().any(|r| r["id"] == "wi_bg_foreign"));
    }

    #[test]
    fn worker_placement_details_joins_non_broca_registration() {
        use prefrontal_core::manager::task_record::RecordTaskInput;
        let (_dir, store) = fixture();
        let id = "bg_placed_details";
        let session = "session-placed-details";
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
            "thalamus-harness",
            Some("pi"),
        );
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    substrate: Some("broca".into()),
                    model_json: Some(json!({"runner":placement}).to_string()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_session(id, session, task.row_version, 2)
            .unwrap();
        assert_eq!(session_ref(&store, Some(id), None).unwrap(), None);
        store
            .record_agent_work_session("alfonso:session-placed-details", 3)
            .unwrap();
        let expected = json!({"runner":"thalamus-harness","harness":"pi","session":"alfonso:session-placed-details"});
        assert_eq!(
            json!(session_ref(&store, Some(id), None).unwrap()),
            expected
        );
        assert_eq!(json!(bound_session_ref(&store, session).unwrap()), expected);
    }

    #[test]
    fn agent_details_filters_work_in_sql_and_binds_cursor_to_kinds() {
        let (_dir, store) = fixture();
        let consults = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"],"limit":1}),
            1_000,
        )
        .unwrap();
        assert_eq!(consults["work"].as_array().unwrap().len(), 1);
        assert_eq!(consults["work"][0]["kind"], "consult");
        assert_eq!(consults["work"][0]["id"], "ct_athena");
        assert!(consults.get("workCursor").is_none());
        for (kind, expected) in [
            ("mason", vec!["wi_bg_broca", "wi_bg_native"]),
            ("sidekick", vec!["sk_research"]),
            ("spec_campaign", vec!["ct_spec"]),
        ] {
            let page = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","kinds":[kind]}),
                1_000,
            )
            .unwrap();
            let work = page["work"].as_array().unwrap();
            assert!(work.iter().all(|row| row["kind"] == kind));
            assert_eq!(
                work.iter()
                    .map(|row| row["id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
        }
        let first = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult","mason"],"limit":1}),
            1_000,
        )
        .unwrap();
        assert_eq!(first["work"][0]["id"], "wi_bg_broca");
        let mut cursor = first["workCursor"].clone();
        for id in ["wi_bg_native", "ct_athena"] {
            let page = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","kinds":["mason","consult"],"workCursor":cursor,"limit":1}),
                1_000,
            ).unwrap();
            assert_eq!(page["work"][0]["id"], id);
            assert!(page.get("workCounts").is_none());
            cursor = page.get("workCursor").cloned().unwrap_or(Value::Null);
        }
        assert!(cursor.is_null());
        for kinds in [
            Value::Null,
            json!(["consult"]),
            json!(["sidekick", "mason"]),
        ] {
            let error = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","kinds":kinds,"workCursor":first["workCursor"]}),
                1_000,
            )
            .unwrap_err();
            assert_eq!(error.code, "invalid_request");
            assert!(error.message.contains("filter"));
        }
        let unfiltered =
            build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        assert_eq!(build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["mason"],"workCursor":unfiltered["workCursor"]}),
            1_000,
        ).unwrap_err().code, "invalid_request");
        let asks = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"],"asksCursor":first["asksCursor"]}),
            1_000,
        ).unwrap();
        assert_eq!(asks["closedAsks"][0]["askId"], "ask_answered");
    }

    #[test]
    fn agent_details_counts_all_time_kinds_only_on_work_first_page() {
        let (_dir, store) = fixture();
        for i in 0..55 {
            store
                .record_agent_sidekick_work(
                    &format!("sk_old_{i}"),
                    "agent_aaaaaaaa",
                    "Old work",
                    -10_000_000_000,
                )
                .unwrap();
        }
        let counts = json!({"mason":2,"sidekick":56,"consult":1,"spec_campaign":1});
        let first = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        assert_eq!(first["workCounts"], counts);
        let filtered = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"],"asksCursor":first["asksCursor"]}),
            1_000,
        ).unwrap();
        assert_eq!(filtered["workCounts"], counts);
        let next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","workCursor":first["workCursor"]}),
            1_000,
        )
        .unwrap();
        assert!(next.get("workCounts").is_none());
        let other = build(&store, json!({"agentId":"agent_bbbbbbbb"}), 1_000).unwrap();
        assert_eq!(other["workCounts"], json!({"mason":1}));
    }

    #[test]
    fn agent_details_paused_work_is_separate_and_resumes_with_session() {
        let (_dir, store) = fixture();
        let before = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        let reason = "Review the routing switch before continuing";
        assert!(store
            .record_task_pause("bg_broca", "head-a", reason, None, 700)
            .unwrap());
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        let paused = &reply["paused"][0];
        assert_eq!(paused["id"], "wi_bg_broca");
        assert_eq!(paused["status"], "paused");
        assert_eq!(paused["pausedAtMs"], 700);
        assert_eq!(paused["pausedReason"], reason);
        assert!(paused["session"]["session"].is_string());
        assert_eq!(reply["pausedCounts"], json!({"mason":1}));
        assert_eq!(reply["runningCounts"]["mason"], 1);
        assert_eq!(reply["activeCounts"], before["activeCounts"]);
        assert_eq!(reply["workCounts"], before["workCounts"]);
        assert!(!reply["running"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == paused["id"]));
        assert!(reply["running"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row.get("pausedAtMs").is_none() && row.get("pausedReason").is_none()));
        let all = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        let history = all["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == paused["id"])
            .unwrap();
        assert_eq!(history, paused);
        let filtered = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["sidekick"]}),
            1_000,
        )
        .unwrap();
        assert_eq!(filtered["paused"], json!([]));
        assert_eq!(filtered["pausedCounts"], json!({"mason":1}));
        let other = build(&store, json!({"agentId":"agent_bbbbbbbb"}), 1_000).unwrap();
        assert_eq!(other["paused"], json!([]));
        assert_eq!(other["pausedCounts"], json!({}));
        let next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","workCursor":reply["workCursor"]}),
            1_000,
        )
        .unwrap();
        for field in [
            "running",
            "runningCounts",
            "paused",
            "pausedCounts",
            "pausedTruncated",
        ] {
            assert!(next.get(field).is_none(), "{field}");
        }
        store.complete_task_resume("bg_broca", 800).unwrap();
        let resumed = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        assert_eq!(resumed["paused"], json!([]));
        assert_eq!(resumed["pausedCounts"], json!({}));
        assert_eq!(resumed["runningCounts"], before["runningCounts"]);
        let row = resumed["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == paused["id"])
            .unwrap();
        assert_eq!(row["status"], "running");
        assert_eq!(row["session"], paused["session"]);
        assert!(row.get("pausedAtMs").is_none());
        assert!(row.get("pausedReason").is_none());
        for reason in ["", &"界".repeat(201)] {
            assert!(store
                .record_task_pause("bg_broca", "head-a", reason, None, 900)
                .unwrap());
            let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
            let row = &reply["paused"][0];
            assert_eq!(row["pausedAtMs"], 900);
            if reason.is_empty() {
                assert!(row.get("pausedReason").is_none());
            } else {
                assert_eq!(row["pausedReason"], "界".repeat(200));
            }
            store.complete_task_resume("bg_broca", 950).unwrap();
        }
        prefrontal_core_store::agent_details_fixtures::seed_busy(&store).unwrap();
        assert!(store
            .record_task_pause("bg_d_running_0", "head-d", reason, None, 4_000)
            .unwrap());
        let busy = build(&store, json!({"agentId":"agent_dddddddd"}), 5_000).unwrap();
        assert!(busy["work"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["kind"] == "sidekick"));
        assert_eq!(busy["paused"][0]["id"], "wi_bg_d_running_0");
        assert_eq!(busy["pausedCounts"], json!({"mason":1}));
        assert_eq!(busy["runningCounts"]["mason"], 2);
    }

    #[test]
    fn agent_details_paused_consults_and_campaigns_have_their_own_kinds() {
        let (_dir, store) = fixture();
        let before = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        for id in ["ct_athena", "ct_spec"] {
            assert!(store
                .record_consult_pause(
                    id,
                    &format!("pause-{id}"),
                    "head-a",
                    "fixture consult hold",
                    700
                )
                .unwrap());
        }
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        assert_eq!(
            reply["pausedCounts"],
            json!({"consult":1,"spec_campaign":1})
        );
        let paused = reply["paused"].as_array().unwrap();
        assert_eq!(paused.len(), 2);
        for (id, kind) in [("ct_athena", "consult"), ("ct_spec", "spec_campaign")] {
            let row = paused.iter().find(|row| row["id"] == id).unwrap();
            assert_eq!(row["kind"], kind);
            assert_eq!(row["status"], "paused");
            assert_eq!(row["pausedAtMs"], 700);
            assert_eq!(row["pausedReason"], "fixture consult hold");
            assert!(!reply["running"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["id"] == id));
        }
        assert_eq!(reply["workCounts"], before["workCounts"]);
        assert_eq!(reply["activeCounts"], before["activeCounts"]);
        for id in ["ct_athena", "ct_spec"] {
            store
                .complete_consult_resume(&format!("pause-{id}"), &[], 900)
                .unwrap();
        }
        let resumed = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        assert_eq!(resumed["pausedCounts"], json!({}));
        assert_eq!(resumed["runningCounts"], before["runningCounts"]);
    }

    #[test]
    fn agent_details_active_counts_are_unfiltered_and_only_on_work_first_page() {
        let (_dir, store) = fixture();
        let counts = json!({"mason":2,"consult":1,"spec_campaign":1});
        let first = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        assert_eq!(first["activeCounts"], counts);
        assert_eq!(first["runningCounts"], counts);
        let filtered = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["sidekick"],"asksCursor":first["asksCursor"]}),
            1_000,
        )
        .unwrap();
        assert_eq!(filtered["activeCounts"], counts);
        assert_eq!(filtered["runningCounts"], counts);
        let next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","workCursor":first["workCursor"]}),
            1_000,
        )
        .unwrap();
        assert!(next.get("activeCounts").is_none());
        assert!(next.get("runningCounts").is_none());
        let other = build(&store, json!({"agentId":"agent_bbbbbbbb"}), 1_000).unwrap();
        assert_eq!(other["activeCounts"], json!({"mason":1}));
        assert_eq!(other["runningCounts"], json!({"mason":1}));
        // Unstarted, queued and owner-parked work is active but not running.
        prefrontal_core_store::agent_details_fixtures::seed_running(&store).unwrap();
        let waiting = build(
            &store,
            json!({"agentId":"agent_cccccccc","kinds":["consult"],"limit":1}),
            1_000,
        )
        .unwrap();
        assert_eq!(
            waiting["activeCounts"],
            json!({"mason":5,"sidekick":1,"spec_campaign":1})
        );
        assert_eq!(
            waiting["runningCounts"],
            json!({"mason":2,"sidekick":1,"spec_campaign":1})
        );
    }

    #[test]
    fn agent_details_running_list_follows_running_counts_on_the_first_work_page() {
        let (_dir, store) = fixture();
        // Twenty newer sidekick requests are already answered, so the default page
        // holds only finished work while the two masons keep running behind it.
        for i in 0..20 {
            let id = format!("sk_short_{i:02}");
            store
                .record_agent_sidekick_work(&id, "agent_aaaaaaaa", "Review a comment", 2_000 + i)
                .unwrap();
            store
                .finish_agent_sidekick_work(&id, "answered", 3_000 + i)
                .unwrap();
        }
        let first = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        assert!(first["work"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["status"] == "answered"));
        assert_eq!(
            first["runningCounts"],
            json!({"mason":2,"consult":1,"spec_campaign":1})
        );
        let running = first["running"].as_array().unwrap();
        assert_eq!(
            running
                .iter()
                .map(|row| row["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["wi_bg_broca", "wi_bg_native", "ct_athena", "ct_spec"]
        );
        // Each entry keeps the shape of a work row, including its derived title.
        let broca = &running[0];
        assert_eq!(broca["kind"], "mason");
        assert_eq!(broca["title"], "Fix retry handling");
        assert_eq!(broca["status"], "running");
        assert_eq!(broca["model"], "fixture/worker");
        assert_eq!(broca["startedAtMs"], 300);
        assert_eq!(running[2]["kind"], "consult");
        assert_eq!(running[3]["title"], "Example library refire");
        assert!(first.get("runningTruncated").is_none());
        // A kinds filter narrows the list; the running counts stay unfiltered and
        // still agree with the unfiltered list.
        let masons = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["mason"]}),
            1_000,
        )
        .unwrap();
        assert_eq!(masons["running"].as_array().unwrap().len(), 2);
        assert_eq!(masons["runningCounts"], first["runningCounts"]);
        let consults = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"]}),
            1_000,
        )
        .unwrap();
        assert_eq!(consults["running"].as_array().unwrap().len(), 1);
        assert_eq!(consults["runningCounts"], first["runningCounts"]);
        // Later work pages carry no running list.
        let next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","workCursor":first["workCursor"]}),
            1_000,
        )
        .unwrap();
        assert!(next.get("running").is_none());
        assert!(next.get("runningTruncated").is_none());
        // An agent runs its own work even when nothing has finished yet.
        let other = build(&store, json!({"agentId":"agent_bbbbbbbb"}), 1_000).unwrap();
        assert_eq!(other["runningCounts"], json!({"mason":1}));
        assert_eq!(other["running"].as_array().unwrap().len(), 1);
        assert_eq!(other["running"][0]["id"], "wi_bg_foreign");
    }

    #[test]
    fn agent_details_running_list_stops_at_fifty_rows() {
        let (_dir, store) = fixture();
        for i in 0..51 {
            store
                .record_agent_sidekick_work(
                    &format!("sk_many_{i:02}"),
                    "agent_aaaaaaaa",
                    "Long review",
                    2_000 + i,
                )
                .unwrap();
        }
        let reply = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        assert_eq!(reply["runningCounts"]["sidekick"], 51);
        assert_eq!(reply["running"].as_array().unwrap().len(), 50);
        assert_eq!(reply["running"][0]["id"], "sk_many_50");
        assert_eq!(reply["runningTruncated"], json!(true));
    }

    #[test]
    fn agent_details_refuses_unknown_empty_or_duplicate_kinds() {
        let (_dir, store) = fixture();
        for (kinds, message) in [
            (json!(["athena"]), "unknown work kind: athena"),
            (json!([]), "kinds must be non-empty"),
            (json!(["consult", "consult"]), "kinds must be distinct"),
        ] {
            let error = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","kinds":kinds}),
                1_000,
            )
            .unwrap_err();
            assert_eq!(error.code, "invalid_request");
            assert_eq!(error.message, message);
        }
    }

    #[test]
    fn agent_details_omit_prompt_strips_only_prompt_from_list_rows() {
        let (_dir, store) = fixture();
        assert!(store
            .record_task_pause("bg_broca", "head-a", "Review before continuing", None, 700)
            .unwrap());
        let plain = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":2}), 1_000).unwrap();
        let omitted = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":2,"omit":["prompt"]}),
            1_000,
        )
        .unwrap();

        for section in ["work", "running", "paused"] {
            let plain_rows = plain[section].as_array().unwrap();
            assert!(
                plain_rows.iter().any(|row| row.get("prompt").is_some()),
                "{section} fixture must carry prompts"
            );
            assert!(
                omitted[section]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|row| row.get("prompt").is_none()),
                "{section} must omit prompt"
            );
        }
        let mut expected = plain.clone();
        for section in ["work", "running", "paused"] {
            for row in expected[section].as_array_mut().unwrap() {
                row.as_object_mut().unwrap().remove("prompt");
            }
        }
        assert_eq!(omitted, expected);
        let sidekick = omitted["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "sk_research")
            .unwrap();
        assert_eq!(
            sidekick["title"],
            "Find the design constraints for the agent page."
        );
        assert!(sidekick.get("prompt").is_none());
    }

    #[test]
    fn agent_details_work_cursor_is_not_bound_to_omit() {
        let (_dir, store) = fixture();
        let plain_first =
            build(&store, json!({"agentId":"agent_aaaaaaaa","limit":1}), 1_000).unwrap();
        let plain_cursor = plain_first["workCursor"].clone();
        assert!(plain_cursor.is_string());

        // A cursor issued without omit is accepted with omit.
        let omitted_next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":1,"workCursor":plain_cursor,"omit":["prompt"]}),
            1_000,
        )
        .unwrap();
        assert!(omitted_next["work"][0].get("prompt").is_none());

        // And a cursor issued with omit is accepted without it.
        let omitted_first = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":1,"omit":["prompt"]}),
            1_000,
        )
        .unwrap();
        let plain_next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":1,"workCursor":omitted_first["workCursor"]}),
            1_000,
        )
        .unwrap();
        assert!(plain_next["work"][0].get("prompt").is_some());
        assert_eq!(omitted_next["work"][0]["id"], plain_next["work"][0]["id"]);
        assert_eq!(omitted_next["workCursor"], plain_next["workCursor"]);

        let mut expected_next = plain_next.clone();
        for row in expected_next["work"].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("prompt");
        }
        assert_eq!(omitted_next, expected_next);
    }

    #[test]
    fn agent_details_refuses_empty_duplicate_or_unknown_omit() {
        let (_dir, store) = fixture();
        for (omit, message) in [
            (json!([]), "omit must be non-empty"),
            (
                json!(["prompt", "prompt"]),
                "omit values must be distinct: prompt",
            ),
            (json!(["title"]), "unknown omit value: title"),
            (json!(["title", "title"]), "unknown omit value: title"),
        ] {
            let error = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","omit":omit}),
                1_000,
            )
            .unwrap_err();
            assert_eq!(error.code, "invalid_request");
            assert_eq!(error.message, message);
        }
        for omit in [json!("prompt"), json!(["prompt", 1])] {
            let error = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","omit":omit}),
                1_000,
            )
            .unwrap_err();
            assert_eq!(error.code, "invalid_request");
        }
    }

    #[test]
    fn agent_details_paging_is_stable_scoped_and_independent() {
        let (_dir, store) = fixture();
        let first = build(&store, json!({"agentId":"agent_aaaaaaaa","limit":2}), 1_000).unwrap();
        assert_eq!(first["work"][0]["id"], "wi_bg_broca");
        assert_eq!(first["work"][1]["id"], "sk_research");
        assert_eq!(first["closedAsks"][0]["askId"], "ask_text");
        assert_eq!(first["closedAsks"][1]["askId"], "ask_answered");
        assert_eq!(first["closedAsks"][1]["answer"], "Ship it");
        let second=build(&store,json!({"agentId":"agent_aaaaaaaa","limit":2,"workCursor":first["workCursor"],"asksCursor":first["asksCursor"]}),1_000).unwrap();
        assert_eq!(second["work"][0]["id"], "wi_bg_native");
        assert_eq!(second["work"][1]["id"], "ct_athena");
        assert_eq!(second["closedAsks"][0]["outcome"], "dismissed");
        assert_eq!(second["closedAsks"][1]["outcome"], "expired");
        assert!(second.get("asksCursor").is_none());
        let last = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":2,"workCursor":second["workCursor"]}),
            1_000,
        )
        .unwrap();
        assert_eq!(last["work"].as_array().unwrap().len(), 1);
        assert_eq!(last["work"][0]["id"], "ct_spec");
        assert!(last.get("workCursor").is_none());
        assert_eq!(last["closedAsks"], first["closedAsks"]);
        for bad in [
            json!({"agentId":"agent_bbbbbbbb","workCursor":first["workCursor"]}),
            json!({"agentId":"agent_aaaaaaaa","asksCursor":first["workCursor"]}),
            json!({"agentId":"agent_aaaaaaaa","limit":0}),
            json!({"agentId":"agent_aaaaaaaa","limit":51}),
            json!({"agentId":"agent_aaaaaaaa","workCursor":"invalid"}),
        ] {
            assert_eq!(
                build(&store, bad, 1_000).unwrap_err().code,
                "invalid_request"
            );
        }
        for i in 0..24 {
            store
                .record_agent_sidekick_work(
                    &format!("sk_tie_{i:02}"),
                    "agent_aaaaaaaa",
                    "Earlier work",
                    0,
                )
                .unwrap();
        }
        let default = build(&store, json!({"agentId":"agent_aaaaaaaa"}), 1_000).unwrap();
        assert_eq!(default["work"].as_array().unwrap().len(), 20);
        let maximum = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":50}),
            1_000,
        )
        .unwrap();
        assert_eq!(maximum["work"].as_array().unwrap().len(), 29);
        let mut ids = Vec::new();
        let mut cursor = None;
        loop {
            let page = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","limit":7,"workCursor":cursor}),
                1_000,
            )
            .unwrap();
            ids.extend(
                page["work"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r["id"].as_str().unwrap().to_owned()),
            );
            cursor = page.get("workCursor").cloned();
            if cursor.is_none() {
                break;
            }
            assert!(
                ids.len() <= 29,
                "cursor must advance even across equal timestamps"
            );
        }
        assert_eq!(
            ids,
            maximum["work"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        );
    }

    /// Timeline entries are merged by `id` on the phone, so the id must identify
    /// an entry (not just its board operation) and survive a page read again.
    #[test]
    fn agent_details_timeline_entries_carry_stable_unique_ids() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_timeline(&store, 20_000_000_000)
            .unwrap();
        let owner = prefrontal_core::rooms::types::RoomIdentity::new("opencode", "head-a");
        let mut statuses = Vec::new();
        for send_id in ["same-ms-a", "same-ms-b"] {
            let outcome = store
                .board_owner_post(
                    &owner,
                    &prefrontal_core::rooms::types::BoardPostInput {
                        lane: prefrontal_core::rooms::BoardWriteLane::Status,
                        block_type: Some("status".into()),
                        rev: None,
                        props: Some(json!({"text":"Identical words","state":"working"})),
                        text: None,
                        block_id: Some("status.main".into()),
                        send_id: send_id.into(),
                        now: Some(20_000_000_000),
                    },
                )
                .unwrap();
            statuses.push(outcome["seq"].as_i64().unwrap());
        }
        // One board event that changes two items: one lane snapshot, two entries.
        let update = store
            .board_owner_update(
                &owner,
                &prefrontal_core::rooms::types::BoardUpdateInput {
                    ops: vec![json!({"op":"lane","lane":{"title":"Paged lane","status":"Working","items":[{"text":"First","state":"active"},{"text":"Second","state":"active"}]}})],
                    now: Some(20_000_000_050),
                },
            )
            .unwrap();
        assert_eq!(update.refused_count, 0);
        let first = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":6}),
            20_000_000_000,
        )
        .unwrap();
        let page: Vec<String> = first["timeline"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| {
                event["id"]
                    .as_str()
                    .expect("every entry has an id")
                    .to_owned()
            })
            .collect();
        assert_eq!(page.len(), 6);
        let mut split = page.clone();
        split.sort();
        split.dedup();
        assert_eq!(
            split.len(),
            page.len(),
            "ids collide within a page: {page:?}"
        );
        let cursor = first["timeline"]["nextCursor"].clone();
        let next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":6,"timelineCursor":cursor}),
            20_000_000_000,
        )
        .unwrap();
        let mut merged = page;
        for event in next["timeline"]["events"].as_array().unwrap() {
            let id = event["id"].as_str().expect("every entry has an id");
            assert!(
                !merged.iter().any(|seen| seen == id),
                "{id} repeats on the next page"
            );
            merged.push(id.to_owned());
        }
        assert!(merged.len() > 6);
        let reread = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":50}),
            20_000_000_000,
        )
        .unwrap();
        let reread: Vec<_> = reread["timeline"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["id"].as_str().unwrap().to_owned())
            .collect();
        assert!(merged.iter().all(|id| reread.contains(id)));
        let same: Vec<_> = reread
            .iter()
            .zip(reread_events(&store))
            .filter(|(_, event)| event["text"] == "Identical words")
            .map(|(id, event)| (id.clone(), event["atMs"].clone()))
            .collect();
        assert_eq!(same.len(), 2);
        assert_eq!(same[0].1, same[1].1, "both posts share a clock");
        assert_ne!(same[0].0, same[1].0);
        // The timeline is newest first, so each stored seq appears reversed here.
        let expected: Vec<String> = {
            let mut seqs = statuses.clone();
            seqs.reverse();
            seqs.into_iter().map(|seq| format!("b{seq}.0")).collect()
        };
        let actual: Vec<String> = same.iter().map(|(id, _)| id.clone()).collect();
        assert_eq!(actual, expected);
    }

    fn reread_events(store: &AlfonsoCoreStore) -> Vec<Value> {
        build(
            store,
            json!({"agentId":"agent_aaaaaaaa","limit":50}),
            20_000_000_000,
        )
        .unwrap()["timeline"]["events"]
            .as_array()
            .unwrap()
            .clone()
    }

    #[test]
    fn agent_details_timeline_cursor_is_scoped_and_independent() {
        let (_dir, store) = fixture();
        prefrontal_core_store::agent_details_fixtures::seed_timeline(&store, 20_000_000_000)
            .unwrap();
        let first = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":10}),
            20_000_000_000,
        )
        .unwrap();
        assert_eq!(first["timeline"]["events"].as_array().unwrap().len(), 10);
        let cursor = first["timeline"]["nextCursor"].clone();
        let next = build(
            &store,
            json!({"agentId":"agent_aaaaaaaa","limit":10,"timelineCursor":cursor}),
            20_000_000_000,
        )
        .unwrap();
        assert_eq!(next["timeline"]["events"].as_array().unwrap().len(), 1);
        assert_eq!(next["timeline"]["events"][0]["kind"], "status");
        assert_eq!(
            next["timeline"]["events"][0]["text"],
            "An early status post"
        );
        assert!(next["timeline"].get("nextCursor").is_none());
        assert_eq!(next["work"], first["work"]);
        assert_eq!(next["closedAsks"], first["closedAsks"]);
        assert_eq!(next["statusHistory"], first["statusHistory"]);
        assert_eq!(
            next["statusHistory"],
            json!([{"atMs":19_999_999_800_i64,"state":"working","text":"Starting the next release"}])
        );
        for (timeline_cursor, expected) in [(Value::Null, &first), (cursor.clone(), &next)] {
            let filtered = build(
                &store,
                json!({"agentId":"agent_aaaaaaaa","kinds":["consult"],"limit":10,"timelineCursor":timeline_cursor}),
                20_000_000_000,
            ).unwrap();
            assert_eq!(filtered["timeline"], expected["timeline"]);
            assert_eq!(filtered["workCounts"], first["workCounts"]);
            assert_eq!(filtered["work"].as_array().unwrap().len(), 1);
            assert_eq!(filtered["work"][0]["kind"], "consult");
        }
        for bad in [
            json!({"agentId":"agent_bbbbbbbb","timelineCursor":cursor}),
            json!({"agentId":"agent_aaaaaaaa","workCursor":cursor}),
            json!({"agentId":"agent_aaaaaaaa","timelineCursor":"invalid"}),
            json!({"agentId":"agent_aaaaaaaa","timelineCursor":encode("agent_aaaaaaaa","timeline",100,"","not-an-ordinal",None)}),
        ] {
            assert_eq!(
                build(&store, bad, 20_000_000_000).unwrap_err().code,
                "invalid_request"
            );
        }
    }
}

pub use prefrontal_core::work_graph::types::SPEC_SLICE_WORKER_IQ;
