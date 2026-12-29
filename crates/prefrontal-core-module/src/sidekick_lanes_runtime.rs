//! Production sessions and routing for `crate::sidekick::lanes`.
//! Sessions retain transcripts across turns. The stop guard revokes tools
//! and cancels active turns when the caller cancels.

use crate::llm_runner_consumer::SpendingWait;
use prefrontal_base::task_lifecycle::runner_wait::RunnerRecovery;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};

use super::sidekick_tool::{
    module_call::ModuleResearch, SidekickCall, SidekickEngine, SidekickProgress,
};
use super::{
    gather_wire_session, llm_finished_send_error, mint_uuid_like, now_ms,
    short_call_status_outcome, AbandonedSendGuard, ManagerOpError, ManagerRuntime,
};
use crate::changed_text::CaptureLimits;
use crate::llm_runner_consumer::{
    bounded_runner_observation, observe_turn_reply, run_state_has_ended, EphemeralRoutes,
    LlmRunnerLineageRunState, LlmRunnerReadPage, LlmRunnerSendResponse, LlmRunnerStatusSnapshot,
};
use crate::routing_cooldown::{CompletionKind, RouteSelectInput};
use crate::routing_wire::RouteOutcome;
use crate::sidekick::lanes::web_search::WebSearchBudget;
#[cfg(test)]
use crate::sidekick::lanes::READ_TOOLS;
use crate::sidekick::lanes::{account_refusal, transient_failure};
use crate::sidekick::lanes::{
    run_lanes, Admission, AdmissionRefusal, CheckoutResolver, Lane, LaneBackend, LaneSession,
    LeadLimits, LeadOutcome, ResearchModel, RosterEntry, RouteChoice, RouteSettlement,
    SessionProgress, SessionSpec, Slot, SourceRead, StageError, TaskContext, TaskResult,
};
use crate::sidekick::worker_role;
use crate::sidekick_lane_plan::{self as lane_plan, select_reader_tools};
use crate::tool_result_pages::ReaderOutcome;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, StopReason};

/// Owner-supplied limits of one production call. The kept-hunk budget is
/// about 60k tokens (`est_tokens` is kept bytes ÷ 4); a handoff opens at most
/// four review groups.
pub const LEAD_LIMITS: LeadLimits = LeadLimits {
    capture: CaptureLimits {
        per_file_bytes: 512 * 1024,
        total_bytes: 16 * 1024 * 1024,
    },
    hunk_budget_tokens: 60_000,
    max_groups: 4,
    map_inline_tokens: None,
};

/// Rows of the newest transcript page one wait reads.
const TURN_READ_LIMIT: u64 = 500;
/// Bound a single local read of the runner, not the turn it observes.
const TURN_POLL_TIMEOUT: Duration = Duration::from_secs(10);
/// Allow persisted receipts to catch up after an end event, but never wait indefinitely.
const ENDED_RUN_GRACE: Duration = Duration::from_secs(180);
/// How long admission may be pending before core logs it once.
const SLOW_SEND_LOG: Duration = Duration::from_secs(60);
/// How long a session turn may stay unsettled before core logs its state once.
const SLOW_TURN_LOG: Duration = Duration::from_secs(120);
/// Page size of the from-the-start transcript read that collects a
/// session's reads for the citation check.
const TRANSCRIPT_PAGE: u64 = 256;
/// Longest wait for the project registry before admitting tasks without
/// the workspace's registered checkouts.
const ROSTER_TIMEOUT: Duration = Duration::from_secs(3);
const SETUP_TIMEOUT: Duration = Duration::from_secs(30);
const SESSION_READS_TIMEOUT: Duration = Duration::from_secs(30);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
struct StageEnd<'a> {
    progress: &'a SidekickProgress,
    stage: &'static str,
    session: &'a str,
    scope: String,
    result: &'static str,
    error: Option<StageError>,
}

impl Drop for StageEnd<'_> {
    fn drop(&mut self) {
        if let Some(error) = &self.error {
            self.progress.failed_stage(
                self.stage,
                self.session,
                &self.scope,
                &stage_failure(error),
            );
        } else {
            self.progress
                .stage(self.stage, self.session, &self.scope, self.result);
        }
    }
}

// ---------------------------------------------------------------------------
// Core-served tools

/// One live session's admitted root and what its core-served tools keep
/// between calls.
pub(crate) struct SessionTools {
    root: PathBuf,
    launch_granted: bool,
    lane: Lane,
    /// The request and task position the session belongs to, so a core-served
    /// `submit` can check citations against this task's own reads.
    request_id: String,
    task: usize,
    /// Whether a map `submit` in this session already returned one rejection.
    /// The next submit is always accepted with remaining invalid items dropped.
    map_rejected: std::sync::atomic::AtomicBool,
    /// Whether an explore `submit` in this session already returned one
    /// rejection. The next submit is always accepted with remaining failures
    /// added as the caller note.
    explore_rejected: std::sync::atomic::AtomicBool,
    /// Shared with the call's record of the session, which outlives these tools.
    explore_evidence: Arc<explore_evidence::Memo>,
    /// The frozen catalog answer for a session opened from a fetch plan.
    /// Absent when the session still declares its tools inline.
    plan_fetch: Mutex<Option<lane_plan::LanePlanFetch>>,
    /// The arguments of the session's latest `submit` call to core, not yet
    /// handed to the lane. See [`SessionTools::take_submitted`].
    submitted: Mutex<Option<Value>>,
}

impl SessionTools {
    /// A session on a fetch plan calls core's `submit` as a provider tool, so
    /// its answer reaches core's handler instead of becoming the run's final
    /// text. The lane reads a turn's reply text, so the turn hands it these
    /// arguments instead, once, and the lane checks them exactly as it checks
    /// a submit written as text.
    fn take_submitted(&self) -> Option<Value> {
        self.submitted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

impl Drop for SessionTools {
    fn drop(&mut self) {
        explore_evidence::release_reads(&self.explore_evidence);
    }
}

/// The core-served tools of every live task session, by the
/// session id core minted for it. Core's tool route looks a call's Broca
/// session up here; a session that is not registered is refused.
#[derive(Default)]
pub struct SidekickToolRegistry {
    sessions: Mutex<HashMap<String, Arc<SessionTools>>>,
    held_requests: held_lanes::HeldRequests,
}

impl SidekickToolRegistry {
    fn bind(
        self: &Arc<Self>,
        session: String,
        root: impl Into<ReaderRoot>,
        lane: Lane,
        request_id: String,
        task: usize,
    ) -> (ToolBinding, Arc<SessionTools>) {
        let root = root.into();
        let tools = Arc::new(SessionTools {
            root: root.path,
            launch_granted: root.launch_granted,
            lane,
            request_id,
            task,
            map_rejected: std::sync::atomic::AtomicBool::new(false),
            explore_rejected: std::sync::atomic::AtomicBool::new(false),
            explore_evidence: Arc::default(),
            plan_fetch: Mutex::new(None),
            submitted: Mutex::new(None),
        });
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(session.clone(), tools.clone());
        (
            ToolBinding {
                registry: self.clone(),
                session,
            },
            tools,
        )
    }

    fn get(&self, session: &str) -> Option<Arc<SessionTools>> {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .cloned()
    }
}

/// Removes a session's registration when the session is dropped, so a late
/// tool call from a finished session is refused.
struct ToolBinding {
    registry: Arc<SidekickToolRegistry>,
    session: String,
}

impl Drop for ToolBinding {
    fn drop(&mut self) {
        self.registry
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.session);
    }
}

#[path = "sidekick_lanes_runtime/tool_bindings.rs"]
mod tool_bindings;
use tool_bindings::{CallToolBindings, ReaderRoot};

#[path = "sidekick_lanes_runtime/reader_calls.rs"]
mod reader_calls;

#[path = "sidekick_lanes_runtime/explore_evidence.rs"]
mod explore_evidence;

impl ManagerRuntime {
    pub fn sidekick_submit_catalog_tool(
        &self,
        route_session: &str,
    ) -> Option<cortexkit_role_tool_provider::catalog::CatalogTool> {
        let session = crate::llm_runner_consumer::unwrap_broca_session(route_session);
        let tools = self.sidekick_tools.get(session)?;
        lane_plan::submit_catalog_tool(tools.lane).ok()
    }

    /// Serve one explore `submit` call, reached through
    /// [`Self::sidekick_map_submit_call`]. The citation check runs here,
    /// against the submitting task's own transcript reads plus the reads its
    /// programs made through the relay. Reads by a sibling task never count.
    /// The first failing submit gets its failures back as the tool result in
    /// the same run; the next submit is always accepted with remaining
    /// failures added as the caller note.
    async fn sidekick_explore_submit_call(
        &self,
        session: &str,
        tools: &SessionTools,
        arguments: Value,
    ) -> Result<String, String> {
        use crate::sidekick::lanes::explore as explore_lane;
        let root = tools.root.clone();
        let answer = explore_lane::decode_submit(&arguments)
            .map_err(|reason| format!("invalid submit: {reason}"))?;
        let already_rejected = tools
            .explore_rejected
            .swap(true, std::sync::atomic::Ordering::SeqCst);
        let reads = self.sidekick_explore_reads(tools, session).await;
        if !already_rejected {
            match explore_lane::handle_first_submit(&root, &reads, &answer) {
                explore_lane::FirstSubmit::Accepted { answer } => Ok(answer),
                explore_lane::FirstSubmit::Rejected { feedback, .. } => Err(feedback),
            }
        } else {
            let (answer, _) = explore_lane::handle_second_submit(&root, &reads, &answer);
            Ok(answer)
        }
    }

    /// The citation evidence of one explore task: its session's transcript
    /// reads plus the reads its programs made through the relay. A sibling
    /// task's reads never count, and neither do an earlier request's.
    async fn sidekick_explore_reads(
        &self,
        tools: &SessionTools,
        broca_session: &str,
    ) -> Vec<SourceRead> {
        let mut reads = match tokio::time::timeout(
            SESSION_READS_TIMEOUT,
            self.sidekick_citation_transcript(
                &tools.root,
                broca_session,
                Some(&tools.explore_evidence),
            ),
        )
        .await
        {
            Ok(Ok(reads)) => reads,
            outcome => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick session={broca_session}: explore transcript reads failed: {outcome:?}"
                );
                Vec::new()
            }
        };
        reads.extend(self.sidekick_explore_relay_reads(&tools.request_id, tools.task));
        reads.sort();
        reads.dedup();
        reads
    }

    /// Read only the session's transcript; the two callers add their own relay evidence.
    async fn sidekick_citation_transcript(
        &self,
        root: &Path,
        session: &str,
        memo: Option<&explore_evidence::Memo>,
    ) -> Result<Vec<SourceRead>, StageError> {
        let consumer = self
            .work
            .llm_runner_consumer_for_session(session)
            .await
            .map_err(|error| StageError {
                code: error.code.into(),
                message: error.message,
                transient: None,
                detail: None,
            })?;
        explore_evidence::read(
            root,
            memo,
            |from| {
                crate::bus::broca_run_events::read_as(
                    "sidekick_evidence",
                    consumer.read_page(root, session, Some(from), TRANSCRIPT_PAGE),
                )
            },
            async {
                tokio::time::timeout(TURN_POLL_TIMEOUT, consumer.session_head(root, session))
                    .await
                    .ok()
                    .and_then(Result::ok)
            },
        )
        .await
        .map_err(|error| consumer_stage_error("read_failed", error))
    }

    /// The lines the task's codemode programs read through core's relay, in
    /// the `SourceRead` form the citation check compares against.
    fn sidekick_explore_relay_reads(&self, request_id: &str, task: usize) -> Vec<SourceRead> {
        let Ok(position) = u32::try_from(task) else {
            return Vec::new();
        };
        match self.store.sidekick_relay_reads(request_id, position) {
            Ok(rows) => rows
                .iter()
                .filter_map(|row| serde_json::from_str::<Vec<SourceRead>>(row).ok())
                .flatten()
                .collect(),
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick request={request_id} task={task}: relay_reads_failed: {error}"
                );
                Vec::new()
            }
        }
    }

    /// Only a roster miss needs registry diagnostics. Other failures already
    /// carry the admission check's reason and must not become register advice.
    async fn sidekick_root_refusal(
        &self,
        caller_repository: &Path,
        root: &Path,
        reason: AdmissionRefusal,
    ) -> TaskResult {
        if !matches!(reason, AdmissionRefusal::NotInRoster { .. }) {
            return TaskResult::refused(
                reason.code(),
                root_refusal_text(root, caller_repository, &[], &reason),
            );
        }
        match tokio::time::timeout(ROSTER_TIMEOUT, self.projects_consumer().enumerate()).await {
            Ok(Ok(enumeration)) => TaskResult::refused(
                reason.code(),
                root_refusal_text(root, caller_repository, &enumeration.projects, &reason),
            ),
            Ok(Err(cause)) => registry_root_refusal(format!("{cause:?}")),
            Err(cause) => registry_root_refusal(format!("{cause}")),
        }
    }
}

#[path = "sidekick_lanes_runtime/roots.rs"]
mod roots;
use roots::registry_root_refusal;

#[path = "sidekick_root_refusal.rs"]
mod sidekick_root_refusal;
use sidekick_root_refusal::root_refusal_text;

/// What the task's codemode programs read through core's relay, which core
/// recorded as each read succeeded. Only this task's: a sibling task's or an
/// earlier request's programs never count.
fn relay_reads(shared: &Shared, task: usize) -> Vec<SourceRead> {
    let Ok(position) = u32::try_from(task) else {
        return Vec::new();
    };
    match shared
        .manager
        .store
        .sidekick_relay_reads(&shared.request_id, position)
    {
        Ok(rows) => rows
            .iter()
            .filter_map(|row| serde_json::from_str::<Vec<SourceRead>>(row).ok())
            .flatten()
            .collect(),
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] sidekick request={} task={task}: relay_reads_failed: {error}",
                shared.request_id
            );
            Vec::new()
        }
    }
}

/// Basal's `codemode` tool, declared as a session tool, when a provider in
/// the catalog serves it.
fn codemode_declaration(modules: &[Value]) -> Option<Value> {
    modules.iter().find_map(|module| {
        let module_id = module["module_id"].as_str().filter(|id| !id.is_empty())?;
        module["roles"]
            .as_array()?
            .iter()
            .filter(|role| role["role"] == "tool_provider")
            .flat_map(|role| role["tools"].as_array().into_iter().flatten())
            .find(|tool| tool["name"] == "codemode")
            .and_then(|tool| {
                let schema = tool
                    .get("schema")
                    .or_else(|| tool.get("input_schema"))
                    .filter(|schema| schema.is_object())?;
                Some(json!({
                    "name": "codemode",
                    "module": module_id,
                    "description": tool["description"].as_str().unwrap_or_default(),
                    "input_schema": schema,
                }))
            })
    })
}

/// The absolute paths this session's tools refused to read, from its
/// transcript. An unreadable transcript yields none.
async fn session_refusals(
    shared: &Shared,
    root: &Path,
    session: &str,
    evidence: &explore_evidence::Memo,
) -> Vec<PathBuf> {
    let result = shared
        .wait(
            "session_refusals_timeout",
            session,
            SESSION_READS_TIMEOUT,
            async {
                let consumer = shared
                    .manager
                    .work
                    .llm_runner_consumer_for_session(session)
                    .await
                    .map_err(|error| error.message)?;
                explore_evidence::refused(
                    root,
                    evidence,
                    |from| {
                        crate::bus::broca_run_events::read_as(
                            "sidekick_evidence",
                            consumer.read_page(root, session, Some(from), TRANSCRIPT_PAGE),
                        )
                    },
                    async {
                        tokio::time::timeout(
                            TURN_POLL_TIMEOUT,
                            consumer.session_head(root, session),
                        )
                        .await
                        .ok()
                        .and_then(Result::ok)
                    },
                )
                .await
                .map_err(|error| error.to_string())
            },
        )
        .await;
    match result {
        Ok(Ok(paths)) => paths,
        result => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] sidekick request={} session={session}: session_refusals_failed: {result:?}", shared.request_id);
            Vec::new()
        }
    }
}

/// Collect only the transcript reads of this session for citation checking.
async fn session_reads(shared: &Shared, root: &Path, session: &str) -> Vec<SourceRead> {
    shared
        .progress
        .stage("session_reads_start", session, session, "");
    let mut end = StageEnd {
        progress: &shared.progress,
        stage: "session_reads_end",
        session,
        scope: session.into(),
        result: "cancelled or dropped",
        error: None,
    };
    let tools = shared.manager.sidekick_tools.get(session);
    let memo = tools
        .as_ref()
        .filter(|tools| tools.lane == Lane::Explore)
        .map(|tools| &*tools.explore_evidence);
    let result = shared
        .wait(
            "session_reads_timeout",
            session,
            SESSION_READS_TIMEOUT,
            shared
                .manager
                .sidekick_citation_transcript(root, session, memo),
        )
        .await;
    match result {
        Ok(Ok(reads)) => {
            end.result = "ok";
            reads
        }
        Ok(Err(error)) | Err(error) => {
            end.error = Some(error);
            Vec::new()
        }
    }
}

// ---------------------------------------------------------------------------
// Routing

#[cfg(test)]
#[path = "sidekick_lanes_tests.rs"]
mod lane_tests;

#[path = "sidekick_session_scope.rs"]
mod session_scope;

#[path = "sidekick_lane_resume.rs"]
mod lane_resume;

#[path = "sidekick_lanes_runtime/allowed_modules.rs"]
mod allowed_modules;
#[path = "sidekick_lanes_runtime/catalog_role.rs"]
mod catalog_role;

#[path = "sidekick_lanes_runtime/catalog_hold.rs"]
mod catalog_hold;
use catalog_hold::{CatalogRead, CatalogStop, TurnStart};
#[path = "sidekick_lanes_runtime/held_lanes.rs"]
mod held_lanes;
#[path = "sidekick_lanes_runtime/held_memory.rs"]
mod held_memory;

#[path = "sidekick_lanes_runtime/recovery_read.rs"]
mod recovery_read;

#[path = "sidekick_lanes_runtime/provider_retry.rs"]
mod provider_retry;

#[path = "sidekick_lanes_runtime/review_plan.rs"]
mod review_plan;

#[path = "sidekick_lanes_runtime/silent_run.rs"]
mod silent_run;

fn provider_preflight_scope(
    row: &prefrontal_core_store::session_scope::SessionScopeRow,
) -> Result<crate::flow_relay::HeadScope, String> {
    let bound = row
        .bound_session
        .as_deref()
        .ok_or("provider_preflight_session_unavailable")?;
    let (harness, session) = match row.kind {
        prefrontal_core_store::session_scope::SessionScopeKind::Head => bound
            .split_once(':')
            .ok_or("provider_preflight_head_session_invalid")?,
        prefrontal_core_store::session_scope::SessionScopeKind::Worker => (
            match row.harness.as_str() {
                "broca" => crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS,
                harness => harness,
            },
            bound,
        ),
    };
    Ok(crate::flow_relay::HeadScope {
        agent_id: String::new(),
        session_id: session.into(),
        harness: harness.into(),
        scope_ref: row.scope_ref.clone(),
        scope_epoch: row.scope_epoch,
        attributes: crate::scope_owner::scope_record(row, prefrontal_core::MODULE_ID).attributes,
    })
}

/// The selection one sidekick session asks routing for: its lane's consumer
/// under `prefrontal-core.sidekick`,
/// the lane's workload and minimum intelligence score (`iq`), on Broca, with
/// the routes the slot already used withheld. Routing's own exclusions apply on top.
/// `request_id` keys the routing task: every session of one sidekick request
/// in this lane counts toward one task's token profile.
/// Whether map and explore sessions run under their own scope. A scope is what
/// lets them offer codemode: core tells one task's program runs apart from
/// another's by that scope. Broca refuses inline tools on a scoped session, so
/// a scoped lane sends a fetch plan instead.
fn route_input(
    request_id: &str,
    project_root: &Path,
    lane: Lane,
    exclude_route_keys: Vec<String>,
) -> RouteSelectInput {
    RouteSelectInput {
        cost: None,
        // A worker's sidekick runs in the worker's temporary checkout. Routing
        // reads project and workspace settings (service tiers among them) from
        // the primary checkout, so name that one.
        project_root: Some(
            crate::remote_workspaces::settings_root(project_root)
                .to_string_lossy()
                .into_owned(),
        ),
        tier_consumer: None,
        service_tier: None,
        target_agent: "explore".to_string(),
        consumer: Some(
            match lane {
                Lane::Explore => prefrontal_core::module_name!(".sidekick.explore"),
                Lane::Map => prefrontal_core::module_name!(".sidekick.map"),
                Lane::Review => prefrontal_core::module_name!(".sidekick.review"),
            }
            .to_string(),
        ),
        executor: Some(prefrontal_core::manager::substrate::WorkerSubstrate::Broca),
        workload: Some(lane.workload().to_string()),
        completion: Some(match lane {
            Lane::Explore | Lane::Map => CompletionKind::SubmitTool,
            Lane::Review => CompletionKind::FinalText,
        }),
        pin: None,
        pin_origin: None,
        pin_fallback: None,
        requirements: json!({ "iq": lane.iq(), "eq": 0 }),
        available_models: Vec::new(),
        substrate: Some(prefrontal_core::manager::substrate::WorkerSubstrate::Broca),
        exclude_route_keys,
        required_capabilities: None,
        subscription_keys: Vec::new(),
        // Sessions are multi-turn: a later turn re-sends the whole
        // transcript, so a route that keeps the provider's prompt cache is cheaper.
        prefer_prompt_cache: true,
        task_id: None,
        parent_session_id: None,
        send_id: None,
        // Sidekick sessions are not admitted through manager.launch slots.
        concurrency_slots: None,
        task_ref: Some(request_id.to_string()),
    }
}

fn cancelled_error() -> StageError {
    StageError {
        detail: None,
        code: "cancelled".into(),
        message: "the sidekick call was cancelled by its caller".into(),
        transient: None,
    }
}

fn is_cancelled(cancellation: &tokio::sync::watch::Receiver<bool>) -> bool {
    *cancellation.borrow()
}

async fn until_cancelled(cancellation: &mut tokio::sync::watch::Receiver<bool>) {
    while !*cancellation.borrow_and_update() {
        if cancellation.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

// ---------------------------------------------------------------------------
// The backend

/// Where sessions find the repository tool providers.
#[derive(Clone)]
pub(crate) enum ToolModules {
    /// The daemon's `catalog.list`, read once per call.
    Daemon,
    /// A fixed module list, for tests that run without a daemon. No public
    /// search provider is discovered. Only this library's own tests make one.
    #[cfg(any(test, feature = "test-support"))]
    #[cfg_attr(not(test), allow(dead_code))]
    Fixed(Vec<Value>),
}

/// The tool declarations of each session kind in one call.
struct CallTools {
    reader: Vec<Value>,
    map: Vec<Value>,
    /// Map's direct tools plus web and code search through the call's shared
    /// allowance, and the explore `submit` holding the research answer.
    explore: Vec<Value>,
    /// Basal's `codemode` declaration, offered to a map or explore session
    /// that runs under its own scope.
    codemode: Option<Value>,
    providers: Vec<crate::fetch_plan::capability::ProviderCatalog>,
}

#[derive(Clone, Copy)]
struct SessionKind {
    slot: Slot,
    attempt: usize,
}

impl SessionKind {
    fn role(&self) -> &'static str {
        self.slot.lane.role()
    }
    fn workload(&self) -> &'static str {
        self.slot.lane.workload()
    }
    fn label(&self) -> String {
        self.slot.label()
    }
}

/// One opened session, as the call's trace records it.
struct OpenedSession {
    placement: prefrontal_core::manager::substrate::WorkerPlacement,
    task: usize,
    label: String,
    role: &'static str,
    attempt: Option<usize>,
    /// Initial and follow-up turns started in this session, not route attempts.
    turns: Arc<AtomicU64>,
    session: String,
    root: PathBuf,
    route: String,
    question: Option<String>,
    started_at_ms: i64,
    /// When the session ended; 0 while it runs.
    ended_at_ms: Arc<AtomicI64>,
    outcome: Arc<Mutex<Option<String>>>,
    /// What the session's citation checks read; empty in a session without one.
    evidence: Arc<explore_evidence::Memo>,
}

pub(crate) struct Shared {
    manager: Arc<ManagerRuntime>,
    routes: EphemeralRoutes,
    tool_bindings: Arc<CallToolBindings>,
    call_id: String,
    request_id: String,
    suspension: Arc<std::sync::atomic::AtomicBool>,
    recovery: Result<lane_resume::Recovery, String>,
    spend: Mutex<spend_retry::Snapshot>,
    original_routes: Mutex<HashMap<String, RouteChoice>>,
    recovering_detached: bool,
    #[cfg(any(test, feature = "test-support"))]
    preflight_probe: Option<Arc<recovery_read::PreflightProbe>>,
    progress: Arc<SidekickProgress>,
    initiating_agent: Option<String>,
    module: Option<ModuleResearch>,
    review_inputs: super::sidekick_tool::review_inputs::ReviewInputs,
    /// The session the call came from; a map or explore session's scope is
    /// parented to this session's scope.
    caller_session: String,
    /// Fires when every session must stop: the caller cancelled or the call ended.
    cancellation: tokio::sync::watch::Receiver<bool>,
    caller_directory: PathBuf,
    modules: ToolModules,
    tools: tokio::sync::OnceCell<Result<CallTools, StageError>>,
    checkouts: Arc<Mutex<CheckoutResolver>>,
    web_search_budget: Arc<WebSearchBudget>,
    opened: Mutex<Vec<OpenedSession>>,
    /// The provider quota wall a session's run ended on, keyed by the routing
    /// decision that chose the session's route. The route's settlement takes it,
    /// so routing hears the exhausted account and its reset with the outcome.
    quota_walls: Mutex<HashMap<String, crate::llm_runner_consumer::BrocaQuotaExhaustion>>,
    /// The provider's permanent refusal of the credential a session's run was
    /// frozen on, keyed like `quota_walls`, so the route's settlement reports
    /// it and routing stops choosing the provider through that credential.
    credential_refusals: Mutex<HashMap<String, crate::routing_wire::ProviderOutcome>>,
    open_refusals: Mutex<HashMap<String, String>>,
    provider_retry_reroutes: Mutex<HashMap<usize, usize>>,
    held: catalog_hold::HeldReaders,
}

impl Shared {
    fn wait<'a, T: Send + 'a>(
        &'a self,
        code: &'static str,
        session: &'a str,
        limit: Duration,
        future: impl std::future::Future<Output = T> + Send + 'a,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, StageError>> + Send + 'a>>
    {
        let future = Box::pin(future);
        Box::pin(async move {
            let mut cancellation = self.cancellation.clone();
            tokio::select! {
                result = self.progress.wait(code, session,
                    tokio::time::Instant::now() + limit, future) => result,
                () = until_cancelled(&mut cancellation) => Err(cancelled_error()),
            }
        })
    }
}

/// Routing and Broca sessions for one sidekick call.
pub(crate) struct BrocaLanesBackend {
    shared: Arc<Shared>,
    routing_root: Option<PathBuf>,
}

impl BrocaLanesBackend {
    #[cfg(test)]
    fn new(
        manager: Arc<ManagerRuntime>,
        call: &SidekickCall,
        call_id: String,
        modules: ToolModules,
        stop: Arc<tokio::sync::watch::Sender<bool>>,
    ) -> Self {
        Self::with_recovery(manager, call, call_id, modules, stop, false)
    }

    fn with_recovery(
        manager: Arc<ManagerRuntime>,
        call: &SidekickCall,
        call_id: String,
        modules: ToolModules,
        stop: Arc<tokio::sync::watch::Sender<bool>>,
        recovering_detached: bool,
    ) -> Self {
        let initiating_agent = if call.module.is_none() {
            worker_role::reader_agent(manager.store.as_ref(), &call.caller_session)
        } else {
            None
        };
        let recovery = lane_resume::Recovery::load(&manager.store, &call.request_id);
        let spend = spend_retry::Snapshot::recover(recovery.as_ref().ok());
        let original_routes = recovery
            .as_ref()
            .map(lane_resume::Recovery::original_routes)
            .unwrap_or_default();
        let suspension = if call.module.is_none() {
            manager.sidekick_inflight.suspension(&call.request_id)
        } else {
            Arc::default()
        };
        Self {
            routing_root: None,
            shared: Arc::new(Shared {
                tool_bindings: Arc::new(CallToolBindings::new(manager.sidekick_tools.clone())),
                manager,
                held: catalog_hold::HeldReaders::from_recovery(&recovery),
                recovery,
                spend: Mutex::new(spend),
                original_routes: Mutex::new(original_routes),
                recovering_detached,
                #[cfg(any(test, feature = "test-support"))]
                preflight_probe: None,
                suspension,
                routes: EphemeralRoutes::default(),
                call_id,
                request_id: call.request_id.clone(),
                progress: call.progress.clone(),
                initiating_agent,
                module: call.module.clone(),
                review_inputs: call.review_inputs.clone(),
                caller_session: call.caller_session.clone(),
                cancellation: stop.subscribe(),
                caller_directory: call.request.caller_directory.clone(),
                modules,
                tools: tokio::sync::OnceCell::new(),
                checkouts: Arc::default(),
                web_search_budget: Arc::new(WebSearchBudget::default()),
                opened: Mutex::default(),
                quota_walls: Mutex::default(),
                credential_refusals: Mutex::default(),
                open_refusals: Mutex::default(),
                provider_retry_reroutes: Mutex::default(),
            }),
        }
    }

    /// Every session kind's tool declarations, discovered once per call.
    async fn tools(&self) -> Result<&CallTools, StageError> {
        let shared = &self.shared;
        shared
            .wait(
                "tools_timeout",
                "tools",
                SETUP_TIMEOUT,
                shared.tools.get_or_init(|| async {
                    let stage = |error: super::ManagerOpError| StageError {
                        detail: None,
                        code: error.code.into(),
                        message: error.message,
                        transient: None,
                    };
                    let modules = match &shared.modules {
                        ToolModules::Daemon => retry_catalog(|| {
                            super::read_daemon_catalog_modules(
                                &shared.manager.core_ctx.connection_file,
                                &shared.manager.core_ctx.catalog_consumer,
                            )
                        })
                        .await
                        .map_err(stage)?,
                        #[cfg(any(test, feature = "test-support"))]
                        ToolModules::Fixed(modules) => modules.clone(),
                    };
                    let providers = match &shared.modules {
                        ToolModules::Daemon if shared.module.is_some() => {
                            let machine_id = shared
                                .manager
                                .store
                                .get_local_machine_binding()
                                .ok()
                                .flatten()
                                .map(|binding| binding.machine_id)
                                .unwrap_or_default();
                            let preflighter = crate::fetch_plan::production::shared_preflighter(
                                &shared.manager.core_ctx.connection_file,
                                &machine_id,
                            );
                            let providers = crate::fetch_plan::capability::discover_relayed_search(
                                preflighter.as_ref(),
                                &modules,
                                &shared.caller_directory,
                                crate::fetch_plan::plan::SessionKind::Worker.role_preset(),
                                &crate::fetch_plan::capability::SEARCH_GRANT_CAPABILITIES,
                                false,
                            )
                            .await;
                            if providers.is_empty() {
                                shared.progress.caller_stage(
                                    "search_discovery_empty",
                                    "continuing with repository readers",
                                );
                            }
                            providers
                        }
                        ToolModules::Daemon => {
                            let machine_id = shared
                                .manager
                                .store
                                .get_local_machine_binding()
                                .ok()
                                .flatten()
                                .map(|binding| binding.machine_id)
                                .unwrap_or_default();
                            let row = session_scope::caller_scope(
                                &shared.manager.store,
                                &shared.caller_session,
                            )
                            .ok_or_else(|| StageError {
                                detail: None,
                                code: "search_preflight_scope_unavailable".into(),
                                message:
                                    "search discovery requires the calling session's live scope"
                                        .into(),
                                transient: None,
                            })?;
                            let scope =
                                provider_preflight_scope(&row).map_err(|message| StageError {
                                    detail: None,
                                    code: "search_preflight_scope_unavailable".into(),
                                    message,
                                    transient: None,
                                })?;
                            let preflighter = crate::fetch_plan::production::head_preflighter(
                                &shared.manager.core_ctx.connection_file,
                                &machine_id,
                                scope,
                            );
                            crate::fetch_plan::capability::discover_relayed_search(
                                &preflighter,
                                &modules,
                                &shared.caller_directory,
                                crate::fetch_plan::plan::SessionKind::Worker.role_preset(),
                                &crate::fetch_plan::capability::SEARCH_GRANT_CAPABILITIES,
                                false,
                            )
                            .await
                        }
                        #[cfg(any(test, feature = "test-support"))]
                        ToolModules::Fixed(_) => Vec::new(),
                    };
                    let reader = tools_with_search(
                        select_reader_tools(&modules).map_err(stage)?,
                        &providers,
                    );
                    let mut map = select_reader_tools(&modules).map_err(stage)?;
                    map.retain(|tool| {
                        tool["name"] != "web_search" && tool["name"] != "code_search"
                    });
                    map.push(crate::sidekick::lanes::map::submit_tool_declaration());
                    let mut explore = reader.clone();
                    explore.push(crate::sidekick::lanes::explore::submit_tool_declaration());
                    Ok(CallTools {
                        reader,
                        map,
                        explore,
                        // Program runs need a head or task owner; module lanes
                        // read through their own scoped repository tools.
                        codemode: shared
                            .module
                            .is_none()
                            .then(|| codemode_declaration(&modules))
                            .flatten(),
                        providers,
                    })
                }),
            )
            .await?
            .as_ref()
            .map_err(Clone::clone)
    }

    async fn route(
        &self,
        lane: Lane,
        exclude_route_keys: Vec<String>,
    ) -> Result<RouteChoice, String> {
        let cost = self
            .shared
            .spend
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cost(spend_retry::now());
        self.route_with_cost(lane, exclude_route_keys, cost).await
    }

    async fn route_with_cost(
        &self,
        lane: Lane,
        exclude_route_keys: Vec<String>,
        cost: Option<cortexkit_role_routing::cost::Cost>,
    ) -> Result<RouteChoice, String> {
        self.select_lane_route(lane, exclude_route_keys, cost, None)
            .await
    }

    async fn select_lane_route(
        &self,
        lane: Lane,
        exclude_route_keys: Vec<String>,
        cost: Option<cortexkit_role_routing::cost::Cost>,
        pin: Option<String>,
    ) -> Result<RouteChoice, String> {
        if is_cancelled(&self.shared.cancellation) {
            return Err("the sidekick call was cancelled".into());
        }
        let workload = lane.workload();
        let recorder = &self.shared.manager.core_ctx.route_cooldown_recorder;
        let mut input = route_input(
            &self.shared.request_id,
            self.routing_root
                .as_deref()
                .unwrap_or(&self.shared.caller_directory),
            lane,
            exclude_route_keys,
        );
        input.cost = cost;
        input.pin = pin.map(Value::String);
        let selected = self
            .shared
            .wait("route_selection_timeout", workload, SETUP_TIMEOUT, async {
                prefrontal_base::routing_wait::retry_selection_outage(
                    tokio::time::Instant::now() + SETUP_TIMEOUT,
                    || recorder.select_route(input.clone()),
                )
                .await
            })
            .await
            .map_err(|error| format!("{}: {}", error.code, error.message))??;
        let Some((provider, model, variant)) = super::selected_route_model(&selected.selected)
        else {
            let _ = self
                .shared
                .wait("route_report_timeout", workload, CLEANUP_TIMEOUT, async {
                    if crate::routing_report::enqueue_outcome(
                        &self.shared.manager.store,
                        &selected.decision_id,
                        &format!("unstarted:{}", self.shared.request_id),
                        &self.shared.request_id,
                        RouteOutcome::Interrupted,
                        None,
                        None,
                        now_ms(),
                        false,
                    )? {
                        Ok(())
                    } else {
                        recorder
                            .set_decision_outcome(
                                &selected.decision_id,
                                RouteOutcome::Interrupted,
                                Some("sidekick: selection named no model".into()),
                            )
                            .await
                    }
                })
                .await;
            return Err(format!(
                "routing chose {}, which names no model",
                selected.selected.route_key
            ));
        };
        let family = match self
            .shared
            .wait(
                "model_fact_timeout",
                workload,
                SETUP_TIMEOUT,
                recorder.model_fact(&provider, &model),
            )
            .await
        {
            Ok(fact) => fact.ok().and_then(|fact| fact.family),
            Err(error) => {
                let cause = format!("{}: {}", error.code, error.message);
                let _ = self
                    .shared
                    .wait("route_report_timeout", workload, CLEANUP_TIMEOUT, async {
                        if crate::routing_report::enqueue_outcome(
                            &self.shared.manager.store,
                            &selected.decision_id,
                            &format!("unstarted:{}", self.shared.request_id),
                            &self.shared.request_id,
                            RouteOutcome::Interrupted,
                            None,
                            None,
                            now_ms(),
                            false,
                        )? {
                            Ok(())
                        } else {
                            recorder
                                .set_decision_outcome(
                                    &selected.decision_id,
                                    RouteOutcome::Interrupted,
                                    Some(cause.clone()),
                                )
                                .await
                        }
                    })
                    .await;
                return Err(cause);
            }
        };
        let choice = RouteChoice {
            spend: if cost.is_some() {
                crate::sidekick::lanes::SpendMode::Restricted
            } else if selected.selected.prompt_params["pin_outcome"] == "pinned" {
                crate::sidekick::lanes::SpendMode::Pinned
            } else {
                crate::sidekick::lanes::SpendMode::Automatic
            },
            service_tier: selected
                .selected
                .prompt_params
                .get("service_tier_chosen")
                .and_then(Value::as_str)
                .map(str::to_owned),
            model: ResearchModel {
                provider,
                model,
                variant,
            },
            family,
            runner: selected
                .selected
                .prompt_params
                .get("runner")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| {
                    format!("Routing's runner settings for this sidekick didn't decode ({error}). Core and routing likely run different contract versions.")
                })?,
            account_route: selected
                .selected
                .route_key
                .split_once('/')
                .map(|(provider, model)| {
                    cortexkit_role_llm_runner::send::AccountRoute::new(provider, model)
                }),
            decision_id: Some(selected.decision_id),
            decision_expires_at_ms: selected.selected.prompt_params["expires_at_ms"].as_u64(),
        };
        if cost.is_some() && !self.restricted_runner(&choice).await {
            let error = spend_retry::unconfirmed_runner();
            self.settle_route(&choice, RouteSettlement::NotReached(error.clone()));
            return Err(error.code);
        }
        Ok(choice)
    }

    /// Open one session of `kind` on `route`, bound at `root`.
    async fn open(
        &self,
        kind: SessionKind,
        route: &RouteChoice,
        root: PathBuf,
    ) -> Result<BrocaSession, StageError> {
        let shared = &self.shared;
        if is_cancelled(&shared.cancellation) {
            return Err(cancelled_error());
        }
        let catalog = worker_role::launch_for_call(
            &shared.manager.persona,
            shared.initiating_agent.as_deref(),
            &shared.call_id,
        )
        .map_err(catalog_role::refusal)?;
        let saved = shared
            .recovery
            .as_ref()
            .map_err(lane_resume::store_error)?
            .journals
            .iter()
            .find(|(_, journal)| {
                journal.slot == kind.slot.label() && journal.attempt == kind.attempt
            });
        let session_id = saved
            .map(|(session, _)| session.clone())
            .unwrap_or_else(|| format!("sidekick-{}", mint_uuid_like()));
        let journal = saved
            .map(|(_, journal)| journal.clone())
            .unwrap_or_else(|| lane_resume::Journal {
                slot: kind.slot.label(),
                attempt: kind.attempt,
                root: root.clone(),
                route: route.clone(),
                turns: Vec::new(),
                submitted: None,
                submit_count: 0,
            });
        if journal.root != root {
            return Err(lane_resume::store_error(
                "the lane's checkout changed during restart",
            ));
        }
        let placement = journal
            .route
            .runner
            .as_ref()
            .map(|runner| runner.placement())
            .unwrap_or_default();
        let resumed = allowed_modules::FirstSend::of(&journal);
        let allowed = if journal.turns.is_empty() {
            self.allowed_modules().await?
        } else {
            None
        };
        let allowed = allowed.as_ref();
        let built_in_review = kind.slot.lane == Lane::Review && catalog.is_none();
        let needs = if built_in_review && allowed.is_none() {
            crate::llm_runner_consumer::WorkerNeeds::FinalText
        } else {
            crate::llm_runner_consumer::WorkerNeeds::ReaderLane
        };
        let consumer = shared
            .wait("runner_unavailable", &session_id, SETUP_TIMEOUT, async {
                let consumer = shared
                    .manager
                    .work
                    .llm_runner_consumer_for_placement(&placement)
                    .await
                    .map_err(|error| runner_admission_unavailable(&error.message))?;
                if saved.is_none() {
                    check_lane_runner(&consumer, &placement, &root, &session_id, needs).await?;
                }
                Ok(consumer)
            })
            .await??;
        let submit_contract = match kind.slot.lane {
            Lane::Review => None,
            lane => {
                // A resumed session must fetch the same tools as when it opened.
                let offered = if let Some((_, journal)) = saved {
                    journal
                        .turns
                        .first()
                        .is_some_and(lane_resume::Turn::uses_submit_tool)
                } else {
                    shared
                        .wait(
                            "runner_unavailable",
                            &session_id,
                            SETUP_TIMEOUT,
                            consumer.submit_tool_advertised(),
                        )
                        .await?
                };
                offered.then(|| match lane {
                    Lane::Map => crate::sidekick::lanes::map::CONTRACT,
                    Lane::Explore => crate::sidekick::lanes::explore::CONTRACT,
                    Lane::Review => unreachable!(),
                })
            }
        };
        let (tools, network, scope, plan, catalog_material) = match (catalog, kind.slot.lane) {
            (Some(role), _) => {
                self.open_catalog_role(
                    kind,
                    &journal.route,
                    &root,
                    &session_id,
                    &placement,
                    &consumer,
                    &role,
                    submit_contract.is_some(),
                    allowed,
                )
                .await?
            }
            (None, Lane::Review) => {
                // The journal fixes the route once the first send is recorded.
                let scoped = journal.turns.is_empty() || resumed.scoped;
                let scope = if scoped {
                    Some(
                        self.session_scope(&session_id, kind, &root, &[], &placement)
                            .await?,
                    )
                } else {
                    None
                };
                let plan = match resumed.needs_plan {
                    true => Some(allowed_modules::resumed_review_plan()?),
                    false => {
                        self.review_plan(&consumer, allowed, scope.as_ref(), &session_id, &root)
                            .await?
                    }
                };
                (
                    Vec::new(),
                    crate::entorhinal_sessions::Network::No,
                    scope,
                    plan,
                    None,
                )
            }
            (None, lane) => {
                let call_tools = self.tools().await?;
                let mut tools = if lane == Lane::Map {
                    call_tools.map.clone()
                } else if lane == Lane::Explore {
                    call_tools.explore.clone()
                } else {
                    call_tools.reader.clone()
                };
                if submit_contract.is_some() {
                    tools.retain(|tool| {
                        tool["name"] != crate::sidekick::lanes::map::SUBMIT_TOOL_NAME
                    });
                }
                // Repository tools require a scoped route. Scoped sessions use
                // fetch plans, never the legacy inline-tool fallback.
                let scope = Some(
                    self.session_scope(&session_id, kind, &root, &tools, &placement)
                        .await?,
                );
                // A journaled turn may still fetch its tools while Core is
                // coming back. Keep the same scope held while restoring them.
                let recovering = shared.recovering_detached
                    && saved.is_some_and(|(_, journal)| !journal.turns.is_empty());
                let compose = |deadline| {
                    self.compose_lane_plan(
                        lane,
                        call_tools,
                        &root,
                        scope.as_ref().expect("repository session scope"),
                        &consumer,
                        submit_contract.is_none(),
                        deadline,
                    )
                };
                let draft = if recovering {
                    shared
                        .wait(
                            "lane_plan_unavailable",
                            &session_id,
                            SETUP_TIMEOUT,
                            compose(Some(tokio::time::Instant::now() + SETUP_TIMEOUT)),
                        )
                        .await??
                } else {
                    compose(None).await?
                };
                let (draft, provider, catalog) = draft;
                let mut plan = self
                    .build_lane(
                        draft,
                        &consumer,
                        allowed,
                        scope.as_ref(),
                        &session_id,
                        &root,
                    )
                    .await?;
                lane_plan::freeze_program_tools(&mut plan, &provider, &catalog)
                    .map_err(allowed_modules::unavailable)?;
                let plan = Some(plan);
                if let (Some(_), Some(codemode)) = (&scope, &call_tools.codemode) {
                    tools.push(codemode.clone());
                }
                let network = match &plan {
                    Some(composed) => {
                        crate::entorhinal_sessions::network_for_plan(Some(&composed.plan.value))
                    }
                    None => declared_network(&tools, &call_tools.providers),
                };
                (tools, network, scope, plan, None)
            }
        };
        let mut names: Vec<String> = match &plan {
            Some(composed) => composed.plan.tool_names.clone(),
            None => tools
                .iter()
                .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                .collect(),
        };
        if submit_contract.is_some() {
            // Listed so the map and explore role bases render their `submit_result` instructions.
            names.push(crate::structured_output::SUBMIT_RESULT_TOOL.to_owned());
        }
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let review_plan_is_optional =
            built_in_review && plan.is_some() && allowed.is_none() && !resumed.needs_plan;
        let model = route.model.clone();
        let material = if let Some(material) = catalog_material {
            material
        } else {
            shared
                .manager
                .resolve_role_material_for_dispatch(
                    kind.role(),
                    kind.workload(),
                    &model.provider,
                    &model.model,
                    model.variant.as_deref(),
                    &name_refs,
                    &root,
                    &format!("call:{}", shared.call_id),
                    kind.slot.lane.iq(),
                    0,
                )
                .map_err(|error| StageError {
                    detail: None,
                    code: error.code.into(),
                    message: error.message,
                    transient: None,
                })?
        };
        shared
            .manager
            .store
            .bind_agent_sidekick_task_session(
                &shared.request_id,
                kind.slot.task as u32,
                &session_id,
                &json!({"routeKey": model.route_key(), "route": model, "runner": placement})
                    .to_string(),
            )
            .map_err(|error| StageError {
                detail: None,
                code: "session_binding_failed".into(),
                message: error.to_string(),
                transient: None,
            })?;
        let (binding, registered_tools) = shared.tool_bindings.bind(
            session_id.clone(),
            root.clone(),
            kind.slot.lane,
            shared.request_id.clone(),
            kind.slot.task,
        )?;
        *registered_tools
            .submitted
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = journal.submitted.clone();
        registered_tools
            .map_rejected
            .store(journal.submit_count > 0, Ordering::SeqCst);
        registered_tools
            .explore_rejected
            .store(journal.submit_count > 0, Ordering::SeqCst);
        if let Some(composed) = &plan {
            let mut fetch = composed.fetch.clone();
            fetch.role_text = material.fixed_prefix().to_string();
            fetch.role_source = json!({
                "source_revision_hash": material.source_revision_hash(),
                "context_hash": material.context_hash(),
            });
            *registered_tools
                .plan_fetch
                .lock()
                .unwrap_or_else(|error| error.into_inner()) = Some(fetch);
        }
        // Only explore sessions use the call's paid search allowance.
        let web_search = (kind.slot.lane == Lane::Explore).then(|| {
            shared.manager.sidekick_web_search.bind(
                gather_wire_session(&session_id),
                shared.web_search_budget.clone(),
            )
        });
        let ended_at_ms = Arc::new(AtomicI64::new(0));
        let outcome = Arc::new(Mutex::new(None));
        let turns = Arc::new(AtomicU64::new(0));
        let title = format!("sidekick: {}", kind.label());
        shared
            .opened
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(OpenedSession {
                placement: placement.clone(),
                task: kind.slot.task,
                label: kind.label(),
                role: kind.role(),
                attempt: Some(kind.attempt),
                turns: turns.clone(),
                session: session_id.clone(),
                root: root.clone(),
                route: model.route_key(),
                question: None,
                started_at_ms: now_ms(),
                ended_at_ms: ended_at_ms.clone(),
                outcome: outcome.clone(),
                evidence: registered_tools.explore_evidence.clone(),
            });
        let mut scope = scope;
        if let Some(scope) = &mut scope {
            scope.preserve_on_shutdown(shared.suspension.clone());
        }
        Ok(BrocaSession {
            slot: kind.slot,
            route_exclusions: Vec::new(),
            silent_reroute_allowed: false,
            journal,
            consumer,
            placement,
            service_tier: route.service_tier.clone(),
            shared: shared.clone(),
            decision_id: route.decision_id.clone(),
            routing_root: self.routing_root.clone(),
            root,
            session_id,
            model,
            system: material.fixed_prefix().to_string(),
            title,
            tools,
            network,
            review: kind.slot.lane == Lane::Review,
            review_plan_is_optional,
            submit_contract,
            turns,
            progress: SessionProgress::default(),
            ended_at_ms,
            outcome,
            _binding: Some(binding),
            _web_search: web_search,
            scope,
            plan: plan.map(|composed| composed.plan),
            admission_resends: 0,
            catalog: Default::default(),
        })
    }

    /// Register the worker scope a sidekick session runs under,
    /// parented to the caller's scope. It ends after the session drops and its
    /// run's cancel is answered.
    async fn session_scope(
        &self,
        session_id: &str,
        kind: SessionKind,
        root: &Path,
        tools: &[Value],
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Result<session_scope::SessionScope, StageError> {
        let shared = &self.shared;
        let now = now_ms();
        let request = session_scope::ScopeRequest {
            caller_session: &shared.caller_session,
            module_call: shared.module.is_some(),
            session: session_id,
            request_id: &shared.request_id,
            task_position: kind.slot.task,
            root,
            tools,
            placement: Some(placement),
        };
        let resume = shared.recovery.as_ref().is_ok_and(|recovery| {
            recovery
                .journals
                .iter()
                .any(|(session, _)| session == session_id)
        });
        let registration = async {
            if resume {
                session_scope::reattach(
                    shared.manager.store.clone(),
                    request,
                    now,
                    shared.suspension.clone(),
                )
                .await
            } else {
                session_scope::register(shared.manager.store.clone(), request, now).await
            }
        };
        shared
            .wait("session_scope_timeout", session_id, SETUP_TIMEOUT, registration)
            .await
            .and_then(|scope| scope.map_err(|refusal| match refusal {
                session_scope::ScopeRefusal::FolderChanging => StageError {
                    code: "project_folder_changing".into(), message: prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT.into(),
                    detail: Some(json!({"group":"wait","retryable":true})), transient: None,
                },
                session_scope::ScopeRefusal::Unavailable => StageError { detail: None, code: "session_scope_unavailable".into(),
                    message: "Core couldn't register this reader's session scope with the daemon, so the reader didn't start.".into(),
                    transient: None,
                },
            }))
    }

    /// The reader fetch plan for one map or explore session, with the repository
    /// provider and its tool definitions. Those come from a preflight when a daemon
    /// catalog is available, and from the fixed module list in tests.
    async fn compose_lane_plan(
        &self,
        lane: Lane,
        call_tools: &CallTools,
        root: &Path,
        scope: &session_scope::SessionScope,
        consumer: &crate::llm_runner_consumer::LlmRunnerConsumer,
        legacy_submit: bool,
        startup_deadline: Option<tokio::time::Instant>,
    ) -> Result<(lane_plan::LaneDraft, String, Vec<Value>), StageError> {
        let stage = allowed_modules::unavailable;
        let modules = self
            .lane_modules()
            .await
            .map_err(|error| stage(error.message))?;
        let delivery_order = consumer
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER)
            .await;
        let (aft_provider, aft_tools, aft_catalog, aft_notice_templates) =
            if matches!(&self.shared.modules, ToolModules::Daemon) {
                let (provider, manifest) = self
                    .preflight_repository(&modules, root, scope, delivery_order, startup_deadline)
                    .await
                    .map_err(stage)?;
                (
                    provider,
                    manifest.tools,
                    manifest.catalog_tools,
                    manifest.notice_templates,
                )
            } else {
                let (provider, tools) =
                    lane_plan::aft_tools_from_modules(&modules).map_err(stage)?;
                let catalog = lane_plan::select_reader_tools(&modules)
                    .map_err(|error| stage(error.message))?
                    .iter()
                    .filter(|tool| tool["module"] == provider)
                    .map(|tool| {
                        lane_plan::catalog_tool(tool, &[]).and_then(|tool| {
                            serde_json::to_value(tool).map_err(|error| error.to_string())
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(stage)?;
                (provider, tools, catalog, Vec::new())
            };
        let optional = consumer.optional_tools_advertised().await;
        let runner = crate::fetch_plan::plan::RunnerCapabilities {
            declares_call_yield: consumer.mode3_feature_advertised("call_yield").await,
            declares_user_commands: consumer
                .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::USER_COMMANDS)
                .await,
            declares_optional_tools: optional,
            declares_delivery_order: delivery_order,
            declares_app_readers: consumer.app_readers_advertised().await,
            declares_template_datetime: consumer
                .mode3_feature_advertised(
                    cortexkit_role_llm_runner::capabilities::TEMPLATE_DATETIME,
                )
                .await,
            declares_rich_ui_stamp: consumer
                .mode3_feature_advertised(crate::fetch_plan::plan::RICH_UI_STAMP)
                .await,
            ..allowed_modules::hook_capabilities(consumer).await
        };
        let relay_web_search =
            lane == Lane::Explore && lane_plan::modules_serve_web_search(&modules);
        let (search, codemode) = match &self.shared.modules {
            ToolModules::Daemon => {
                let preflighter = self
                    .lane_preflighter(scope, startup_deadline)
                    .await
                    .map_err(stage)?;
                lane_plan::provider_items(
                    &preflighter,
                    &modules,
                    root,
                    lane == Lane::Explore,
                    call_tools.codemode.as_ref(),
                    optional,
                )
                .await
            }
            #[cfg(any(test, feature = "test-support"))]
            ToolModules::Fixed(_) => {
                lane_plan::provider_items(
                    &crate::test_runtime::sidekick_lanes::lane_catalog_preflighter(),
                    &modules,
                    root,
                    lane == Lane::Explore,
                    call_tools.codemode.as_ref(),
                    optional,
                )
                .await
            }
        }
        .map_err(stage)?;
        let draft = lane_plan::compose(
            lane,
            &aft_provider,
            aft_tools,
            &aft_notice_templates,
            &modules,
            search,
            codemode,
            runner,
            relay_web_search,
            legacy_submit,
        )
        .map_err(stage)?;
        Ok((draft, aft_provider, aft_catalog))
    }

    async fn lane_modules(&self) -> Result<Vec<Value>, ManagerOpError> {
        match &self.shared.modules {
            ToolModules::Daemon => {
                retry_catalog(|| {
                    super::read_daemon_catalog_modules(
                        &self.shared.manager.core_ctx.connection_file,
                        &self.shared.manager.core_ctx.catalog_consumer,
                    )
                })
                .await
            }
            #[cfg(any(test, feature = "test-support"))]
            ToolModules::Fixed(modules) => Ok(modules.clone()),
        }
    }

    async fn preflight_repository(
        &self,
        modules: &[Value],
        root: &Path,
        scope: &session_scope::SessionScope,
        delivery_order: bool,
        startup_deadline: Option<tokio::time::Instant>,
    ) -> Result<(String, crate::fetch_plan::preflight::Manifest), String> {
        let (provider, _) = lane_plan::aft_tools_from_modules(modules)?;
        let row = self
            .lane_preflight_scope_row(scope, startup_deadline)
            .await?
            .ok_or("session_scope_unavailable")?;
        let port = self.lane_preflight_port(startup_deadline).with_head_scope(
            crate::flow_relay::HeadScope {
                agent_id: String::new(),
                session_id: row.bound_session.clone().unwrap_or_default(),
                harness: crate::llm_runner_consumer::tool_route_harness(row.harness.as_str())
                    .into(),
                scope_ref: row.scope_ref.clone(),
                scope_epoch: row.scope_epoch,
                attributes: crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                    .attributes,
            },
        );
        let notice_templates = delivery_order
            && provider == crate::fetch_plan::plan::AFT_PROVIDER
            && crate::fetch_plan::capability::aft_notice_templates_verified(modules);
        let manifest =
            super::repository_session::repository_catalog(&port, &provider, root, notice_templates)
                .await?;
        Ok((provider, manifest))
    }

    /// The call has ended (answered, failed or cancelled), so no session it
    /// opened is used again: record release intents if sidekick retention is off.
    fn record_session_releases(&self) {
        if self.shared.suspension.load(Ordering::SeqCst) {
            return;
        }
        let sessions: Vec<_> = self
            .shared
            .opened
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|s| {
                (
                    s.root.to_string_lossy().into_owned(),
                    s.session.clone(),
                    s.placement.clone(),
                )
            })
            .collect();
        if let Err(error) = crate::runner_session_release::record_placed_releases(
            &self.shared.manager.store,
            &sessions,
            prefrontal_core_store::runner_session_release::reason::REQUEST_FINISHED,
            now_ms(),
        ) {
            tracing::warn!(%error, "sidekick session release not recorded");
        }
    }

    /// What the call's trace records: every session opened, its role,
    /// where it was bound, its route, and when it started and ended.
    fn sessions_trace(&self) -> Value {
        let opened = self.shared.opened.lock().unwrap_or_else(|e| e.into_inner());
        Value::Array(
            opened
                .iter()
                .map(|s| {
                    let ended = s.ended_at_ms.load(Ordering::SeqCst);
                    json!({
                        "taskPosition": s.task,
                        "slot": s.label,
                        "role": s.role,
                        "attempt": s.attempt,
                        "turns": s.turns.load(Ordering::SeqCst),
                        "session": s.session,
                        "root": s.root,
                        "route": s.route,
                        "question": s.question,
                        "startedAtMs": s.started_at_ms,
                        "endedAtMs": (ended != 0).then_some(ended),
                        "outcome": s.outcome.lock().unwrap_or_else(|e| e.into_inner()).clone(),
                    })
                })
                .collect(),
        )
    }
}

#[path = "sidekick_lanes_runtime/outage.rs"]
mod outage;
use outage::{check_lane_runner, checked_runner_error, runner_admission_unavailable};

#[async_trait]
impl LaneBackend for BrocaLanesBackend {
    fn checkout_resolver(&self) -> Arc<Mutex<CheckoutResolver>> {
        self.shared.checkouts.clone()
    }

    fn request_id(&self) -> &str {
        &self.shared.request_id
    }

    async fn ready(&self) -> Result<(), String> {
        self.shared.recovery.as_ref().map_err(Clone::clone)?;
        Ok(())
    }

    async fn select_route(
        &self,
        slot: Slot,
        exclude_route_keys: Vec<String>,
    ) -> Result<RouteChoice, String> {
        if self
            .shared
            .module_request()
            .is_some_and(|request| request.is_stopped(slot.task))
        {
            return Err(crate::sidekick_module_stop::STOPPED_ERROR.into());
        }
        if let Some(route) = self
            .shared
            .recovery
            .as_ref()
            .map_err(Clone::clone)?
            .route(slot)
        {
            return Ok(route);
        }
        if let Some(error) = self.shared.held.closed_slot(slot) {
            return Err(format!("{}: {}", error.code, error.message));
        }
        self.route(slot.lane, exclude_route_keys).await
    }

    fn settle_route(&self, choice: &RouteChoice, settlement: RouteSettlement) {
        let Some(decision_id) = choice.decision_id.clone() else {
            return;
        };
        if self.shared.held.keeps_route(&decision_id) {
            return;
        }
        // A run the caller cancelled, one stopped at the call's ceiling, or
        // one this side never delivered says nothing about the route.
        let cancelled = is_cancelled(&self.shared.cancellation);
        // The provider quota wall the route's run ended on, if it ended on one.
        let quota = self
            .shared
            .quota_walls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&decision_id);
        // The provider's refusal of the run's credential, if the run ended on one.
        let refusal = self
            .shared
            .credential_refusals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&decision_id);
        let open_refusal = self
            .shared
            .open_refusals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&decision_id);
        let (outcome, last_error) = match settlement {
            _ if open_refusal.is_some() => (RouteOutcome::LaunchFailed, None),
            _ if cancelled => (
                RouteOutcome::Interrupted,
                Some("sidekick: the call was cancelled".to_string()),
            ),
            RouteSettlement::Answered => (RouteOutcome::Completed, None),
            RouteSettlement::ModelFailed(error) if error.code == "interrupted" => (
                RouteOutcome::Interrupted,
                Some(format!("{}: {}", error.code, error.message)),
            ),
            RouteSettlement::ModelFailed(error) => (
                quota
                    .as_ref()
                    .and_then(|quota| quota_wall_outcome(quota, now_ms()))
                    .unwrap_or(RouteOutcome::Error),
                Some(format!("{}: {}", error.code, error.message)),
            ),
            RouteSettlement::NotReached(error) => (
                RouteOutcome::Interrupted,
                Some(format!("{}: {}", error.code, error.message)),
            ),
        };
        let recorder = Arc::clone(&self.shared.manager.core_ctx.route_cooldown_recorder);
        // The exhausted account and its reset travel with the outcome, as a
        // worker's do, so routing fences this model for the sidekick consumer
        // until the provider's reset. A billing wall names no reset and sends none.
        let provider = open_refusal
            .map(|code| crate::routing_wire::ProviderOutcome {
                provider_code: Some(code),
                ..Default::default()
            })
            .or_else(|| quota.and_then(|quota| quota.provider_outcome()).or(refusal));
        let manager = Arc::clone(&self.shared.manager);
        let request_id = self.shared.request_id.clone();
        let progress = self.shared.progress.clone();
        // Capture whether the runner owns provider back-off reporting before
        // retention drops the turn records that say who selected the account.
        let runner_reports =
            if provider.is_some() || matches!(outcome, RouteOutcome::QuotaExhausted { .. }) {
                sidekick_route_reports_admissions(&manager.store, &request_id, &decision_id)
            } else {
                false
            };
        tokio::spawn(async move {
            let (outcome, provider) =
                crate::routing_report::caller_outcome(runner_reports, outcome, provider);
            let modern = crate::routing_report::enqueue_outcome(
                &manager.store,
                &decision_id,
                &format!("settlement:{request_id}"),
                &request_id,
                outcome,
                provider.as_ref(),
                None,
                now_ms(),
                false,
            );
            let modern = match modern {
                Ok(modern) => modern,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: sidekick report persistence: {error}"
                    );
                    return;
                }
            };
            let result = progress
                .wait(
                    "route_report_timeout",
                    &decision_id,
                    tokio::time::Instant::now() + CLEANUP_TIMEOUT,
                    async {
                        let report = if modern
                            && !crate::routing_report::legacy_evidence_required(
                                outcome,
                                provider.as_ref(),
                            ) {
                            Ok(())
                        } else {
                            match provider {
                                Some(provider) => {
                                    recorder
                                        .set_decision_outcome_with_provider(
                                            &decision_id,
                                            outcome,
                                            last_error,
                                            provider,
                                        )
                                        .await
                                }
                                None => {
                                    recorder
                                        .set_decision_outcome(&decision_id, outcome, last_error)
                                        .await
                                }
                            }
                        };
                        report
                    },
                )
                .await;
            if let Ok(Err(error)) = result {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick: reporting route decision {decision_id} failed: {error}"
                );
            }
            if let Err(error) = crate::routing_report::sweep(
                &manager.store,
                &manager.core_ctx.route_cooldown_recorder,
                now_ms(),
            )
            .await
            {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: sidekick route.report sweep: {error}");
            }
        });
    }

    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        if let Some(request) = self.shared.module_request() {
            if request.is_stopped(spec.slot.task) {
                return Err(cancelled_error());
            }
            let model = &spec.route.model;
            request.model(
                spec.slot.task,
                format!("{}/{}", model.provider, model.model),
                false,
            );
        }
        self.shared
            .recovery
            .as_ref()
            .map_err(lane_resume::store_error)?
            .opened(spec.slot, spec.attempt);
        if let Some((session, journal)) = self
            .shared
            .recovery
            .as_ref()
            .map_err(lane_resume::store_error)?
            .journals
            .iter()
            .find(|(_, journal)| {
                journal.slot == spec.slot.label() && journal.attempt == spec.attempt
            })
        {
            if let Some(index) = journal.turns.iter().position(|turn| {
                turn.spend
                    .as_ref()
                    .is_some_and(spend_retry::TurnState::is_selecting)
            }) {
                // The old send has ended. Pick its successor without reopening the old session's tool access.
                let mut journal = journal.clone();
                Box::pin(self.resolve_spend_selection(spec.slot, session, &mut journal, index))
                    .await?;
                return Ok(Box::new(lane_resume::ReplaySession::new(
                    journal.turns,
                    true,
                )));
            }
            let rerouted = journal
                .turns
                .last()
                .is_some_and(lane_resume::Turn::rerouted);
            let answered_spend_review = spec.slot.lane == Lane::Review
                && matches!(
                    journal.route.spend,
                    crate::sidekick::lanes::SpendMode::Restricted
                        | crate::sidekick::lanes::SpendMode::Wait
                        | crate::sidekick::lanes::SpendMode::WaitRestricted
                )
                && journal
                    .turns
                    .last()
                    .and_then(|turn| turn.reply.as_ref())
                    .and_then(|reply| reply.as_ref().ok())
                    .is_some_and(|text| {
                        crate::sidekick::lanes::review::CONTRACT.reply_parses(text)
                    });
            if !journal.turns.is_empty()
                && journal.turns.iter().all(|turn| turn.reply.is_some())
                && (rerouted
                    || answered_spend_review
                    || (spec.slot.lane != Lane::Review
                        && !self
                            .shared
                            .manager
                            .store
                            .sidekick_session_scope_is_live(session)
                            .map_err(lane_resume::store_error)?))
            {
                return Ok(Box::new(lane_resume::ReplaySession::new(
                    journal.turns.clone(),
                    rerouted,
                )));
            }
        } else if let Some(error) = self.shared.held.closed_slot(spec.slot) {
            return Err(error);
        }
        let kind = SessionKind {
            slot: spec.slot,
            attempt: spec.attempt,
        };
        let opened = self.open(kind, &spec.route, spec.binding);
        let mut session = match opened.await {
            Ok(session) => session,
            Err(error) => {
                self.held_session_not_opened(kind.slot, kind.attempt, &error)
                    .await;
                return Err(error);
            }
        };
        session.route_exclusions = spec.route_exclusions;
        Ok(Box::new(session))
    }

    async fn reads(&self, task: usize) -> Vec<SourceRead> {
        let sessions: Vec<(PathBuf, String)> = self
            .shared
            .opened
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|s| s.task == task)
            .map(|s| (s.root.clone(), s.session.clone()))
            .collect();
        let mut reads = Vec::new();
        for (root, session) in sessions {
            reads.extend(session_reads(&self.shared, &root, &session).await);
        }
        reads.extend(relay_reads(&self.shared, task));
        reads
    }

    fn completed_review_extra_parts(&self, tasks: &[crate::sidekick::lanes::Task]) -> usize {
        tasks
            .iter()
            .enumerate()
            .filter(|(_, task)| task.lane() == Lane::Review)
            .filter_map(|(index, _)| {
                self.shared
                    .manager
                    .store
                    .sidekick_lane_answer(&self.shared.request_id, (index + 1) as u32)
                    .ok()?
            })
            .filter_map(|raw| lane_resume::decode_answer(&raw).ok())
            .map(|result| result.report.review_extra_parts)
            .sum()
    }

    async fn run_task(&self, context: TaskContext) -> TaskResult {
        self.run_reader(context).await
    }
}

#[path = "sidekick_lanes_runtime/module_reader.rs"]
mod module_reader;

impl BrocaLanesBackend {
    /// The note for a task with no explicit root whose reader was refused
    /// paths in another registered checkout of the caller's workspace.
    async fn sibling_root_hint(&self, task: usize, binding: &Path) -> Option<String> {
        // Another module's call never gets the note, so don't read its transcripts.
        if self.shared.module.is_some() {
            return None;
        }
        let sessions: Vec<_> = self
            .shared
            .opened
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|s| s.task == task)
            .map(|s| (s.root.clone(), s.session.clone(), s.evidence.clone()))
            .collect();
        let mut refused = Vec::new();
        for (root, session, evidence) in sessions {
            refused.extend(session_refusals(&self.shared, &root, &session, &evidence).await);
        }
        self.root_hint(binding, &refused).await
    }
}

// ---------------------------------------------------------------------------
// One session

/// A Broca session that keeps its transcript across turns: the first send
/// opens it with the role material and tool declarations, later sends inherit
/// both, so a re-prompt continues the same conversation.
struct BrocaSession {
    slot: Slot,
    route_exclusions: Vec<String>,
    silent_reroute_allowed: bool,
    consumer: Arc<crate::llm_runner_consumer::LlmRunnerConsumer>,
    placement: prefrontal_core::manager::substrate::WorkerPlacement,
    journal: lane_resume::Journal,
    service_tier: Option<String>,
    shared: Arc<Shared>,
    /// The routing decision that chose this session's route, when routing
    /// recorded one.
    decision_id: Option<String>,
    routing_root: Option<PathBuf>,
    root: PathBuf,
    session_id: String,
    model: ResearchModel,
    system: String,
    title: String,
    tools: Vec<Value>,
    /// The network reach of `tools`, registered with Entorhinal.
    network: crate::entorhinal_sessions::Network,
    review: bool,
    review_plan_is_optional: bool,
    submit_contract: Option<crate::structured_output::OneshotContract>,
    turns: Arc<AtomicU64>,
    progress: SessionProgress,
    ended_at_ms: Arc<AtomicI64>,
    outcome: Arc<Mutex<Option<String>>>,
    _binding: Option<ToolBinding>,
    _web_search: Option<ReaderWebSearchBinding>,
    /// The session's own scope, when it runs under one; its sends go under it.
    scope: Option<session_scope::SessionScope>,
    /// The fetch plan the first send carries, if one was composed.
    plan: Option<crate::fetch_plan::plan::FetchPlan>,
    /// How many sends of this session the runner refused before starting a
    /// run. Each resend of the refused turn carries this count in its send id:
    /// the runner may keep a terminal receipt for the refused id, and would
    /// replay the refusal for a send under the same id.
    admission_resends: u32,
    catalog: catalog_hold::SessionHold,
}

impl BrocaSession {
    fn save_journal(&self, completed_turn: bool) -> Result<(), StageError> {
        self.journal
            .save(&self.shared, &self.session_id, completed_turn)
    }

    fn record_run(&mut self, turn: usize, run: &str) -> Result<(), StageError> {
        self.observe_module_usage(run, None);
        if self.journal.turns[turn].run_id != run {
            self.journal.turns[turn].run_id = run.to_owned();
            self.save_journal(false)?;
        }
        Ok(())
    }

    /// Record how the session ended, for the call's trace.
    fn finish(&self, outcome: String) {
        *self.outcome.lock().unwrap_or_else(|e| e.into_inner()) = Some(outcome);
    }
}

impl Drop for BrocaSession {
    fn drop(&mut self) {
        if self.shared.suspension.load(Ordering::SeqCst) || self.catalog.deferred {
            if let Err(error) = self
                .shared
                .manager
                .store
                .flush_sidekick_session_progress(&self.shared.request_id, &self.session_id)
            {
                eprintln!("[sidekick] progress persistence: {error}");
            }
            return;
        }
        if let Err(error) = self
            .shared
            .manager
            .store
            .clear_sidekick_session_step(&self.shared.request_id, &self.session_id)
        {
            eprintln!("[sidekick] clearing finished session progress: {error}");
        }
        let now = now_ms();
        self.ended_at_ms.store(now, Ordering::SeqCst);
        if let Err(error) = crate::runner_session_release::record_placed_releases(
            &self.shared.manager.store,
            &[(
                self.root.to_string_lossy().into_owned(),
                self.session_id.clone(),
                self.placement.clone(),
            )],
            prefrontal_core_store::runner_session_release::reason::REQUEST_FINISHED,
            now,
        ) {
            tracing::warn!(%error, "could not record cleanup for a finished sidekick reader's session; its run may stay open on the runner");
        }
        // Nothing sends to this session again, so its Entorhinal binding may
        // end; the session sync sends the end. Without an initiating agent the
        // session was never registered and there is nothing to end.
        if self.shared.initiating_agent.is_some() {
            crate::entorhinal_session_sync::mark_run_finished(
                self.shared.manager.store.as_ref(),
                &self.session_id,
                now,
            );
        }
    }
}

/// The last assistant message written for the newest prompt, not any earlier
/// text that a resumed or reprompted session still has in its history.
fn turn_assistant(messages: &[CanonicalMessage]) -> Option<&CanonicalMessage> {
    let start = messages
        .iter()
        .rposition(|message| message.role == "user" && !message.notice)
        .map_or(0, |index| index + 1);
    messages[start..]
        .iter()
        .rev()
        .find(|message| message.role == "assistant")
}

fn assistant_text(message: &CanonicalMessage) -> String {
    message
        .parts
        .iter()
        .filter_map(|part| match part {
            CanonicalPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

/// A turn whose last message still calls a tool has no final text answer.
fn turn_answer(messages: &[CanonicalMessage]) -> Result<String, StageError> {
    let Some(last) = turn_assistant(messages) else {
        return Err(StageError {
            detail: None,
            code: "no_output".into(),
            message: "the turn wrote no assistant message".into(),
            transient: None,
        });
    };
    if last
        .parts
        .iter()
        .any(|part| matches!(part, CanonicalPart::ToolCall { .. }))
    {
        return Err(StageError {
            detail: None,
            code: "max_steps".into(),
            message: "the turn stopped at its step limit while still calling tools".into(),
            transient: None,
        });
    }
    let text = assistant_text(last);
    if text.trim().is_empty() {
        return Err(StageError {
            detail: None,
            code: "no_output".into(),
            message: "the turn's last assistant message has no text".into(),
            transient: None,
        });
    }
    Ok(text)
}

/// `runner_error` is the run's own typed error, when the runner reported one;
/// its message and body are kept so the reader sees the runner's account too.
fn output_limit_error(text: Option<&str>, runner_error: Option<&Value>) -> StageError {
    let runner_message = runner_error
        .and_then(|error| error["message"].as_str())
        .filter(|message| !message.trim().is_empty());
    let message = match runner_message {
        Some(said) => format!(
            "The reply hit the model's output limit and was cut off before it finished. The runner reported: {said}"
        ),
        None => "The reply hit the model's output limit and was cut off before it finished.".to_owned(),
    };
    let mut cut = StageError::incomplete_reply("output_limit", &message, text);
    cut.detail = runner_error.cloned();
    cut
}

fn stream_cut_error(error: &Value, text: Option<&str>) -> StageError {
    let mut cut = StageError::incomplete_reply(
        "provider_stream_cut",
        "The provider's stream ended before the reply finished.",
        text,
    );
    cut.detail = Some(error.clone());
    cut.transient = Some(crate::sidekick::lanes::Transient {
        same_route: true,
        ..Default::default()
    });
    cut
}

fn raw_output_limit(finish: Option<&str>) -> bool {
    // Broca normally normalizes this provider spelling to `length`.
    finish.is_some_and(|finish| finish.trim().eq_ignore_ascii_case("max_tokens"))
}

fn assistant_step_unfinished(message: &CanonicalMessage) -> bool {
    message.completed_at.is_none()
        && !message
            .parts
            .iter()
            .any(|part| matches!(part, CanonicalPart::TurnEnd { .. }))
}

/// A completed run can still contain only a prefix of the reply. Check the
/// stop evidence before accepting text or a structured submit from that run.
fn cut_turn(
    status: &LlmRunnerStatusSnapshot,
    run_error: Option<&Value>,
    messages: &[CanonicalMessage],
) -> Option<StageError> {
    let assistant = turn_assistant(messages);
    let end = assistant.and_then(|message| {
        message.parts.iter().rev().find_map(|part| match part {
            CanonicalPart::TurnEnd { stop_reason } => Some(*stop_reason),
            _ => None,
        })
    });
    let text = || assistant.map(assistant_text);
    if status.cut_at_output_limit()
        || raw_output_limit(status.final_step_finish_reason.as_deref())
        || run_error.and_then(|error| error["provider_code"].as_str())
            == Some(cortexkit_role_llm_runner::errors::provider_codes::OUTPUT_LIMIT)
        || end == Some(StopReason::Length)
    {
        return Some(output_limit_error(text().as_deref(), run_error));
    }
    let unfinished_step = assistant.is_some_and(assistant_step_unfinished);
    run_error
        .filter(|error| crate::llm_runner_consumer::broca_stream_cut(error, unfinished_step))
        .map(|error| stream_cut_error(error, text().as_deref()))
}

fn session_progress(
    messages: &[CanonicalMessage],
    complete: bool,
    status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
) -> SessionProgress {
    let last_text = messages
        .iter()
        .rev()
        .find(|message| message.role == "assistant")
        .map(|message| {
            message
                .parts
                .iter()
                .filter_map(|part| match part {
                    CanonicalPart::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<String>()
        });
    let ending = if status.state == Some(LlmRunnerLineageRunState::MaxSteps) {
        "the turn reached its step limit"
    } else if status.state == Some(LlmRunnerLineageRunState::ContextCeiling)
        || (status.state == Some(LlmRunnerLineageRunState::Error)
            && status
                .error
                .as_ref()
                .and_then(|error| error.get("class"))
                .and_then(Value::as_str)
                == Some("context_overflow"))
    {
        "the model's context filled up"
    } else if status.cut_at_output_limit()
        || raw_output_limit(status.final_step_finish_reason.as_deref())
    {
        "the reply hit its output limit"
    } else if last_text.as_ref().is_none_or(|text| text.trim().is_empty()) {
        "it wrote no reply"
    } else {
        "the model stopped without calling submit"
    };
    SessionProgress {
        tool_calls: complete.then(|| {
            messages
                .iter()
                .flat_map(|message| &message.parts)
                .filter(|part| matches!(part, CanonicalPart::ToolCall { .. }))
                .count()
        }),
        last_text,
        ending: Some(ending),
    }
}

struct SidekickReadWindow {
    first: Option<u64>,
    next: Option<u64>,
    incarnation: Option<String>,
    history_version: Option<u64>,
}

impl SidekickReadWindow {
    fn from_page(page: &crate::llm_runner_consumer::LlmRunnerReadPage) -> Self {
        Self {
            first: page.messages.first().map(|message| message.ordinal),
            next: page.next_from_ordinal,
            incarnation: page.incarnation.clone(),
            history_version: page.history_version,
        }
    }

    fn starts_at_beginning(&self) -> bool {
        self.first.is_none_or(|first| first == 1)
    }

    fn complete(&self, head: Option<&Value>) -> bool {
        let Some(head) = head else { return false };
        self.next.is_none()
            && self.starts_at_beginning()
            && self.incarnation.is_some()
            && self.incarnation.as_deref() == head.get("incarnation").and_then(Value::as_str)
            && self.history_version.is_some()
            && self.history_version == head.get("history_version").and_then(Value::as_u64)
            && (self.first.is_some() || head.get("last_ordinal").is_none_or(Value::is_null))
    }
}

#[cfg(test)]
#[path = "sidekick_lanes_runtime/session_progress_tests.rs"]
mod session_progress_tests;

fn stage_error(error: super::ShortCallError) -> StageError {
    StageError {
        detail: None,
        code: error.code,
        message: error.message,
        transient: None,
    }
}

fn consumer_stage_error(
    code: &str,
    error: crate::llm_runner_consumer::LlmRunnerConsumerError,
) -> StageError {
    let detail = match &error {
        crate::llm_runner_consumer::LlmRunnerConsumerError::Module { detail, .. } => detail.clone(),
        _ => None,
    };
    let session_gone = crate::llm_runner_consumer::session_read_gone(&error);
    let stage = StageError {
        detail,
        code: if session_gone || crate::llm_runner_consumer::runner_read_unavailable(&error) {
            "runner_unavailable".into()
        } else {
            code.into()
        },
        message: error.to_string(),
        transient: None,
    };
    if session_gone {
        stage.with_run_lost()
    } else {
        stage
    }
}

pub(super) fn stage_failure(error: &StageError) -> String {
    use prefrontal_base::text_bounds::truncate_utf8_bytes;
    let code = error.code.replace(['\r', '\n'], " ");
    let message = error.log_message().replace(['\r', '\n'], " ");
    let mut line = format!(
        "code={} message={:?}",
        truncate_utf8_bytes(&code, 80),
        truncate_utf8_bytes(&message, 350)
    );
    if let Some(detail) = &error.detail {
        let json = detail.to_string();
        let bounded = truncate_utf8_bytes(&json, 480);
        if bounded.len() < json.len() {
            if let Some(problem) = detail.get("problem").and_then(Value::as_str) {
                line.push_str(&format!(" problem={:?}", truncate_utf8_bytes(problem, 80)));
            }
        }
        line.push_str(&format!(
            " detail={bounded}{}",
            if bounded.len() < json.len() {
                "…"
            } else {
                ""
            }
        ));
    }
    line
}

fn send_account_refusal(error: &crate::llm_runner_consumer::LlmRunnerConsumerError) -> bool {
    match error {
        crate::llm_runner_consumer::LlmRunnerConsumerError::Module { code, detail, .. } => {
            account_refusal(code, detail.as_ref(), now_ms())
        }
        _ => false,
    }
}

fn send_refusal_ends_attempt(error: &crate::llm_runner_consumer::LlmRunnerConsumerError) -> bool {
    // A failed fetch can leave this runner unable to admit any retry for
    // the lane. Give routing the refusal instead of waiting on this runner.
    matches!(error, crate::llm_runner_consumer::LlmRunnerConsumerError::Module { method, code, .. }
        if method == cortexkit_role_llm_runner::ops::SESSION_SEND
            && code == cortexkit_role_llm_runner::errors::FETCH_UNAVAILABLE)
        || send_account_refusal(error)
        || session_send::direct_admission_refusal(error).is_some()
}

/// Only recover an unconfirmed send from its deterministic run and a persisted
/// user message written after the send began. Canonical reads synthesize missing
/// timestamps, so this check must use the wire page, not canonical messages.
fn recoverable_turn_run(page: &LlmRunnerReadPage, expected: &str, sent_at: i64) -> bool {
    page.lineage_state.last_run_id.as_deref() == Some(expected)
        && run_state_has_ended(page.lineage_state.state)
        && page
            .messages
            .iter()
            .rev()
            .find(|message| message.person_message_count() != 0)
            .and_then(|message| message.created_at_ms)
            .is_some_and(|at| at >= sent_at)
}

fn sidekick_route_reports_admissions(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    request: &str,
    decision: &str,
) -> bool {
    let Ok(rows) = store.sidekick_lane_journals(request) else {
        return false;
    };
    let mut holders = rows
        .iter()
        .filter_map(|(_, raw)| serde_json::from_str::<lane_resume::Journal>(raw).ok())
        .filter(|journal| journal.route.decision_id.as_deref() == Some(decision))
        .map(|journal| {
            journal
                .turns
                .last()
                .and_then(|turn| turn.admission.as_ref())
                .is_some_and(crate::llm_runner_consumer::AdmissionSend::reports_admissions)
        });
    // Shared decisions must not hide back-off evidence for turns whose account
    // core selected and whose admission it must therefore report.
    holders.next() == Some(true) && holders.all(|reports| reports)
}

#[path = "sidekick_lanes_runtime/account_pause.rs"]
mod account_pause;
use account_pause::quota_wall_outcome;

#[path = "sidekick_lanes_runtime/turn_poll.rs"]
mod turn_poll;
use turn_poll::TurnPolls;

impl BrocaSession {
    /// Record the provider quota wall a failed run ended on, or the provider's
    /// refusal of the credential Broca froze for it (`auth_selection`), against
    /// this session's routing decision, for the route's settlement to report.
    fn remember_quota_wall(&self, run_error: Option<&Value>, auth_selection: Option<&str>) {
        let (Some(decision_id), Some(error)) = (self.decision_id.as_ref(), run_error) else {
            return;
        };
        if let Some(refusal) =
            crate::llm_runner_consumer::credential_refusal::credential_refusal_outcome(
                error,
                auth_selection,
                &self.model.provider,
            )
        {
            self.shared
                .credential_refusals
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(decision_id.clone(), refusal);
        }
        if let Some(quota) = crate::llm_runner_consumer::broca_quota_exhaustion(error, now_ms()) {
            self.shared
                .quota_walls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(decision_id.clone(), quota);
        }
    }

    fn payload(&self, message: String, first: bool) -> Value {
        let mut payload = json!({
            "prompt": message,
            "title": self.title,
            "model": { "provider": self.model.provider, "model": self.model.model },
            "session_class": crate::llm_runner_consumer::BrocaSessionClass::Sidekick.as_str(),
        });
        if let Some(runner) = &self.journal.route.runner {
            payload["model"]["runner"] = json!(runner);
        }
        if let Some(decision) = &self.decision_id {
            if let Some(route) = &self.journal.route.account_route {
                crate::llm_runner_consumer::attach_routing_send(
                    &mut payload,
                    decision,
                    &route.provider,
                    &route.model,
                );
            } else {
                payload["route_decision_id"] = json!(decision);
            }
        }
        // Routing's variant is sent as chosen, on every turn.
        if let Some(tier) = &self.service_tier {
            payload["service_tier"] = json!(tier);
        }
        if let Some(variant) = self.model.variant.as_deref() {
            payload["model"]["variant"] = json!(variant);
        }
        if first && self.plan.is_none() {
            payload["system"] = json!(self.system);
        }
        if self.review {
            crate::structured_output::attach_to_send(
                &crate::sidekick::lanes::review::CONTRACT,
                &mut payload,
            )
            .expect("review sessions do not declare submit_result");
        }
        if let Some(contract) = &self.submit_contract {
            crate::structured_output::attach_to_send(contract, &mut payload)
                .expect("reader sessions use a scoped tool plan");
        }
        payload
    }

    async fn turn(&mut self, message: String) -> Result<String, StageError> {
        if self
            .shared
            .module_request()
            .is_some_and(|request| request.is_stopped(self.slot.task))
        {
            return Err(cancelled_error());
        }
        self.note_module_running();
        let shared = self.shared.clone();
        let mut cancellation = shared.cancellation.clone();
        if is_cancelled(&cancellation) {
            return Err(cancelled_error());
        }
        let manager = &shared.manager;
        let consumer = self.consumer.clone();
        let index = self.turns.load(Ordering::SeqCst) as usize;
        let start = self.start_catalog_turn(index).await?;
        if start == TurnStart::Answered {
            self.turns.fetch_add(1, Ordering::SeqCst);
            return Ok(String::new());
        }
        let turn = self.turns.fetch_add(1, Ordering::SeqCst) + 1;
        let first = turn == 1;
        let root = self.root.clone();
        let session_id = self.session_id.clone();
        // Each turn needs its own send id, or Broca replays the first. A turn
        // resent after an admission refusal adds the resend count, and a turn
        // resumed from the journal keeps the id it was sent under.
        let send_id = match self.journal.turns.get(index) {
            Some(saved) => saved.latest_send_id().to_owned(),
            None => {
                let send_id = if first {
                    format!("send-{session_id}")
                } else {
                    format!("send-{session_id}-turn-{turn}")
                };
                match self.admission_resends {
                    0 => send_id,
                    resends => format!("{send_id}-admission-{resends}"),
                }
            }
        };
        if first {
            consumer.set_session_initiator(
                &session_id,
                "sidekick",
                shared.initiating_agent.clone(),
            );
            consumer.declare_session_network(&session_id, self.network);
        }
        // The lease keeps the session's route open across turns; the call
        // closes every route it opened when it ends.
        let lease = shared
            .routes
            .hold(consumer.clone(), &root, &session_id)
            .ok_or_else(cancelled_error)?;
        let mut abandon =
            AbandonedSendGuard::new(consumer.clone(), &root, &session_id, &send_id, lease);
        abandon.preserve_on_shutdown = Some(shared.suspension.clone());
        abandon.scope_hold = self
            .scope
            .as_ref()
            .map(session_scope::SessionScope::cancel_hold);
        let mut payload = self.payload(message, first);
        if first {
            crate::llm_runner_consumer::mark_raw_session_opening(&mut payload);
        }
        if first {
            if let Some(plan) = &self.plan {
                payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({
                    "plan": plan.value,
                    "identity": plan.identity,
                    "composition_digest": plan.composition_digest,
                });
            }
        }
        // A planned first send declares no inline tools. Later sends inherit
        // the plan's tools either way.
        let tools = if self.plan.is_some() && first {
            Value::Array(Vec::new())
        } else {
            Value::Array(self.tools.clone())
        };
        let scope = self.scope.as_ref().map(|scope| scope.selector.clone());
        // Registered before the send so no event of the run it starts is missed.
        let run_events = manager.core_ctx.broca_run_events.register(
            crate::bus::broca_run_events::worker_session_ref(&self.placement, &root, &session_id),
        );
        let saved = self.journal.turns.get(index).cloned();
        if self.has_pending_spend_selection(index) {
            abandon.disarm();
            return Box::pin(self.resume_spend_selection(index)).await;
        }
        let resumed = saved
            .as_ref()
            .filter(|_| start != TurnStart::SendReleased)
            .cloned();
        let mut spend_option = saved
            .as_ref()
            .and_then(lane_resume::Turn::latest_request)
            .and_then(|admission| {
                (admission.recorded.request
                    [crate::llm_runner_consumer::spend_limit::ON_SPEND_LIMIT_FIELD]
                    == "refuse")
                    .then_some(crate::llm_runner_consumer::spend_limit::OnSpendLimit::Refuse)
            });
        let mut admission = if let Some(saved) = &saved {
            saved.latest_request().cloned()
        } else {
            spend_option = self.spend_send_option().await?;
            Some(
                consumer
                    .prepare_short_admission_send_in(
                        &root,
                        &session_id,
                        &send_id,
                        payload.clone(),
                        first.then_some(tools),
                        crate::short_model_calls::SIDEKICK_READER,
                        scope.as_ref(),
                        spend_option,
                    )
                    .await
                    .map_err(|error| {
                        checked_runner_error(
                            &consumer,
                            error.is_daemon_refusal(),
                            consumer_stage_error("send_failed", error),
                        )
                    })?,
            )
        };
        let send_fence = abandon.send_fence.clone();
        let call_send = |send: &crate::llm_runner_consumer::AdmissionSend| {
            let consumer = consumer.clone();
            let send = send.clone();
            let (root, session_id) = (root.clone(), session_id.clone());
            let fence = send_fence.clone();
            async move {
                fence
                    .send(async move {
                        consumer
                            .send_short_admission_receipt(
                                &root,
                                &session_id,
                                &send,
                                crate::short_model_calls::SIDEKICK_READER,
                            )
                            .await
                    })
                    .await
            }
        };
        let sent_at = saved
            .as_ref()
            .map_or_else(now_ms, lane_resume::Turn::latest_sent_at);
        let mut expected_run = crate::llm_runner_consumer::deterministic_run_id_for_send(
            scope.as_ref().map(|_| root.as_path()),
            &session_id,
            &send_id,
        );
        if let Some(saved) = &saved {
            expected_run = saved.run_id.clone();
        } else {
            self.journal.turns.push(lane_resume::Turn {
                send_id: send_id.clone(),
                run_id: expected_run.clone(),
                sent_at_ms: sent_at,
                reply: None,
                admission: admission.clone(),
                runner_wait_receipt: None,
                provider_retry_route: None,
                silent_run_route: None,
                spend: None,
                catalog: None,
            });
            self.save_journal(false)?;
            self.note_first_route();
        }
        let handles_spend_limit = self.handles_spend_limit(index);
        let uses_submit_tool = self.journal.turns[index].uses_submit_tool();
        shared
            .progress
            .stage("task_turn_sent", &session_id, "request", "");
        let deadline = crate::routing_wait::admission_deadline();
        let provider = self.model.provider.clone();
        let wait_for_send = async |send: &crate::llm_runner_consumer::AdmissionSend,
                                   cancellation: &mut tokio::sync::watch::Receiver<bool>,
                                   abandon: &mut AbandonedSendGuard| {
            let last_send_refusal = Mutex::new(None);
            let mut send_future = Box::pin(crate::routing_wait::retry_send_routed(
                deadline,
                Some(manager.core_ctx.route_cooldown_recorder.as_ref()),
                &provider,
                || async {
                    match call_send(send).await {
                        // Return refusals the lane can route around as values, so the
                        // shared retry loop yields them instead of waiting on this route.
                        Err(error)
                            if send_refusal_ends_attempt(&error)
                                || (handles_spend_limit
                                    && !matches!(
                                        spend_retry::refusal_evidence(&error),
                                        spend_retry::SpendLimitEvidence::NoLimit
                                    )) =>
                        {
                            Ok(Err(error))
                        }
                        Err(error) => {
                            if let crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
                                code,
                                ..
                            } = &error
                            {
                                *last_send_refusal.lock().unwrap() = Some(code.clone());
                            }
                            Err(error)
                        }
                        Ok(response) => Ok(Ok(response)),
                    }
                },
            ));
            // Log a slow send without interrupting admission.
            let slow_send = tokio::time::sleep(SLOW_SEND_LOG);
            tokio::pin!(slow_send);
            let mut slow_send_logged = false;
            let sent = loop {
                tokio::select! {
                    result = &mut send_future => break result.and_then(|result| result),
                    () = &mut slow_send, if !slow_send_logged => {
                        slow_send_logged = true;
                        if let Some(code) = last_send_refusal.lock().unwrap().as_deref() {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: sidekick turn: session={session_id} send={send_id}: the runner refused session.send with {code} and the send is still retrying after {}s",
                                SLOW_SEND_LOG.as_secs()
                            );
                        } else {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: sidekick turn: session={session_id} send={send_id}: the runner has not answered session.send after {}s",
                                SLOW_SEND_LOG.as_secs()
                            );
                        }
                    }
                    () = until_cancelled(cancellation) => {
                        let _ = shared.progress.wait("turn_abort_timeout", &session_id, tokio::time::Instant::now() + CLEANUP_TIMEOUT, abandon.abort()).await;
                        return Err(cancelled_error());
                    }
                }
            };
            drop(send_future);
            if slow_send_logged {
                let note = if last_send_refusal.lock().unwrap().is_some() {
                    "session.send settled after retried refusals in"
                } else {
                    "session.send answered after"
                };
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: sidekick turn: session={session_id} send={send_id}: {note} {}s: {}",
                    (now_ms() - sent_at) / 1000,
                    bounded_runner_observation(&format!("{sent:?}"))
                );
            }
            Ok(sent)
        };
        let mut receipt_limit = spend_retry::SpendLimitEvidence::NoLimit;
        let sent = if start == TurnStart::AskFirst {
            Ok(LlmRunnerSendResponse::Pending {
                submission_id: None,
                send_awaits: None,
            })
        } else if let Some(resumed) = &resumed {
            Ok(resumed.runner_wait_receipt.clone().unwrap_or_else(|| {
                LlmRunnerSendResponse::Active {
                    run_id: expected_run.clone(),
                }
            }))
        } else {
            let mut sent = wait_for_send(
                admission
                    .as_ref()
                    .expect("only a new turn dispatches a send"),
                &mut cancellation,
                &mut abandon,
            )
            .await?;
            if let Some(code) = sent
                .as_ref()
                .err()
                .and_then(review_plan::refused)
                .filter(|_| {
                    first && self.review_plan_is_optional && !self.sends_continuation(index)
                })
            {
                tracing::warn!(session = %session_id, send = %send_id, code,
                    "runner refused the sidekick review's read grant; retrying without a plan");
                payload
                    .as_object_mut()
                    .expect("send payload object")
                    .remove(crate::llm_runner_consumer::SEND_PLAN_KEY);
                payload["system"] = json!(self.system);
                let fallback = consumer
                    .prepare_short_admission_send_in(
                        &root,
                        &session_id,
                        &send_id,
                        payload,
                        Some(json!([])),
                        crate::short_model_calls::SIDEKICK_READER,
                        scope.as_ref(),
                        spend_option,
                    )
                    .await
                    .map_err(|error| {
                        checked_runner_error(
                            &consumer,
                            error.is_daemon_refusal(),
                            consumer_stage_error("send_failed", error),
                        )
                    })?;
                // Recovery must replay the fallback, not the refused plan.
                admission = Some(fallback.clone());
                self.journal.turns[index].replace_request(fallback.clone());
                self.save_journal(false)?;
                sent = wait_for_send(&fallback, &mut cancellation, &mut abandon).await?;
            }
            sent.map(|reply| {
                receipt_limit = spend_retry::SpendLimitEvidence::from_receipt(&reply);
                reply.response
            })
        };
        if let Err(error) = &sent {
            if let Some(held) = self.hold_failed_send(index, error)? {
                abandon.disarm();
                return Err(held);
            }
        }
        let (mut active_run, mut queued, mut finished_run, mut finished_reason) =
            (None::<String>, false, None::<String>, None::<String>);
        let pending_admission = matches!(
            &sent,
            Ok(LlmRunnerSendResponse::Pending {
                send_awaits: None,
                ..
            })
        );
        let mut runner_wait = sent
            .as_ref()
            .ok()
            .and_then(|reply| reply.runner_wait())
            .cloned();
        let mut restart_deadline = runner_wait
            .as_ref()
            // The sidekick's own deadline still applies. The runner's wait
            // deadline is not proof the message was never delivered.
            .filter(|wait| !wait.is_spending_wait())
            .and_then(|wait| wait.monotonic_deadline());
        if runner_wait.is_some() {
            super::sidekick_task_progress::record_send_wait(
                manager,
                &shared.request_id,
                &session_id,
                runner_wait.as_ref(),
            );
        }
        let mut silence = silent_run::RunSilence::default();
        match sent {
            Ok(response) => {
                abandon.admitted(&response);
                self.record_runner_wait(index, &response)?;
                match response {
                    LlmRunnerSendResponse::NotDelivered { reason } => {
                        if let Some(result) =
                            Box::pin(self.spend_limit_ended(index, receipt_limit, &mut abandon))
                                .await
                        {
                            return result;
                        }
                        if let Some(kind) = SpendingWait::from_code(&reason) {
                            abandon.disarm();
                            return Err(session_send::spending_wait_error(kind, true));
                        }
                        if !self.note_catalog_refusal(&reason) {
                            abandon.disarm();
                            return Err(catalog_hold::not_delivered(reason));
                        }
                        queued = true;
                    }
                    LlmRunnerSendResponse::Unknown => {
                        abandon.disarm();
                        self.note_unknown_outcome(index)?;
                        return Err(catalog_hold::unknown_outcome());
                    }
                    LlmRunnerSendResponse::Finished { run_id, reason } => {
                        finished_run = Some(run_id);
                        finished_reason = Some(reason);
                    }
                    LlmRunnerSendResponse::Active { run_id } => {
                        if self.silent_reroute_allowed && resumed.is_none() {
                            silence.admitted();
                        }
                        active_run = Some(run_id);
                    }
                    LlmRunnerSendResponse::Paused { run_id, .. } => active_run = Some(run_id),
                    LlmRunnerSendResponse::Pending { .. } => queued = true,
                    LlmRunnerSendResponse::DeliveredStepWithoutRun => return turn_answer(&[]),
                }
            }
            Err(error) if error.is_final_send_unknown() => {
                abandon.disarm();
                return Err(self.outcome_unknown(index)?);
            }
            Err(error) if consumer.recovery_for(&error) == Some(RunnerRecovery::Gone) => {
                abandon.disarm();
                return Err(outage::runner_gone());
            }
            Err(error)
                if !error.is_daemon_refusal()
                    && matches!(
                        error,
                        crate::llm_runner_consumer::LlmRunnerConsumerError::Unavailable(_)
                    ) =>
            {
                // The send may have reached the runner. Ask for the status of
                // the original send through the outage instead of sending again.
                queued = true;
            }
            Err(error) => {
                if let Some(result) = Box::pin(self.spend_limit_ended(
                    index,
                    spend_retry::refusal_evidence(&error),
                    &mut abandon,
                ))
                .await
                {
                    return result;
                }
                if let Some(refusal) = session_send::direct_admission_refusal(&error) {
                    // This refusal creates neither a run nor a receipt to cancel.
                    abandon.disarm();
                    return Err(refusal);
                }
                if first {
                    if let (Some(decision), Some(code)) = (
                        self.decision_id.as_ref(),
                        crate::llm_runner_consumer::permanent_open_refusal_code(&error),
                    ) {
                        shared
                            .open_refusals
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(decision.clone(), code.to_owned());
                    }
                }
                // An errored send may still have been admitted; stop it by its
                // deterministic id rather than leave it running unobserved.
                let _ = shared
                    .progress
                    .wait(
                        "turn_abort_timeout",
                        &session_id,
                        tokio::time::Instant::now() + CLEANUP_TIMEOUT,
                        abandon.abort(),
                    )
                    .await;
                let code = catalog_hold::refusal_code(&error);
                return Err(checked_runner_error(
                    &consumer,
                    error.is_daemon_refusal(),
                    consumer_stage_error(&code, error),
                ));
            }
        }
        if let Some(run) = finished_run.as_deref().or(active_run.as_deref()) {
            self.record_run(index, run)?;
        }
        run_events.set_run(finished_run.as_deref().or(active_run.as_deref()));
        // A queued admission can be refused without starting a run, so there
        // may be no event to wake us. Check its receipt before the event backstop
        // when the runner can answer without replaying the send.
        let mut check_now = resumed.is_some()
            || self.catalog_send_open(index)
            || finished_run.is_some()
            || run_events.check_immediately()
            || (pending_admission
                && consumer
                    .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::SEND_STATUS)
                    .await);
        let mut polls = TurnPolls::default();
        // The session head, kept while the runner reports the same lineage and
        // history version, so a poll doesn't ask for it again.
        let mut head_cache: Option<(Option<String>, u64, Value)> = None;
        let mut subscription = None;
        let mut subscribed_run = None;
        let mut slow_turn_logged = false;
        let mut checked_provider_retry = None;
        loop {
            if is_cancelled(&cancellation) {
                let _ = shared
                    .progress
                    .wait(
                        "turn_abort_timeout",
                        &session_id,
                        tokio::time::Instant::now() + CLEANUP_TIMEOUT,
                        abandon.abort(),
                    )
                    .await;
                return Err(cancelled_error());
            }
            if let Some(wait) = &runner_wait {
                if restart_deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
                {
                    abandon.abandon("runner_unavailable");
                    return Err(consumer_stage_error(
                        "runner_unavailable",
                        wait.not_started_error(),
                    ));
                }
            } else if let Err(error) = polls.check() {
                abandon.abandon(&error.code);
                return Err(error);
            }
            if !slow_turn_logged && now_ms() - sent_at > SLOW_TURN_LOG.as_millis() as i64 {
                slow_turn_logged = true;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: sidekick turn: session={session_id} send={send_id}: unsettled after {}s: queued={queued:?} active={active_run:?} finished={finished_run:?} ended={:?}",
                    SLOW_TURN_LOG.as_secs(),
                    polls.ended_log
                );
            }
            if !std::mem::take(&mut check_now) {
                use crate::bus::broca_run_events::WakeReason;
                if self.placement.module != crate::llm_runner_consumer::MODULE_ID
                    && finished_run.is_none()
                    && active_run.as_deref() != subscribed_run.as_deref()
                {
                    subscribed_run = active_run.clone();
                    subscription = active_run.clone().map(|run| {
                        let (consumer, root, session) =
                            (consumer.clone(), root.clone(), session_id.clone());
                        Box::pin(async move {
                            if !consumer
                                .wait_for_subscribed_run_end(&root, &session, &run)
                                .await
                            {
                                std::future::pending::<()>().await;
                            }
                        })
                    });
                }
                let mut stream_ended = false;
                let wake = tokio::select! {
                    wake = async {
                        let normal = restart_deadline.or_else(|| silence.deadline());
                        let spend = self.spend_retry_deadline(index);
                        let deadline = normal.into_iter().chain(spend).min();
                        match deadline {
                            Some(deadline) => run_events.wait(deadline).await,
                            None => run_events.wait_for_event().await,
                        }
                    } => wake,
                    () = async {
                        match &mut subscription {
                            Some(subscription) => subscription.as_mut().await,
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        subscription = None;
                        stream_ended = true;
                        WakeReason::Ended
                    }
                    () = async {
                        if let Some(at) = polls.ended_at {
                            tokio::time::sleep_until(at + ENDED_RUN_GRACE).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => continue,
                    () = until_cancelled(&mut cancellation) => continue,
                };
                if wake == WakeReason::LockTimeout && runner_wait.is_none() {
                    let error = StageError {
                        detail: None,
                        code: "run_events_lock_timeout".into(),
                        message: "run event hub or waiter mutex remained busy for one second"
                            .into(),
                        transient: None,
                    };
                    shared.progress.failed_stage(
                        "run_events_lock_timeout",
                        &session_id,
                        &session_id,
                        &stage_failure(&error),
                    );
                    return Err(error);
                }
                if wake == WakeReason::Ended && runner_wait.is_none() {
                    let observed = if stream_ended {
                        subscribed_run.clone()
                    } else {
                        run_events.observed_run()
                    };
                    let wanted = finished_run
                        .as_deref()
                        .or(active_run.as_deref())
                        .unwrap_or(&expected_run);
                    if observed.as_deref() == Some(wanted) {
                        polls.ended(format!("run end event: {observed:?}"));
                    }
                }
            }
            if self.catalog_send_open(index) {
                let mut read = self.read_catalog_send(index).await;
                if matches!(read, Ok(CatalogRead::Repeat)) {
                    let request = admission.as_ref().expect("a held turn has its request");
                    let sent = wait_for_send(request, &mut cancellation, &mut abandon).await?;
                    let evidence = match &sent {
                        Ok(reply) => spend_retry::SpendLimitEvidence::from_receipt(reply),
                        Err(error) => spend_retry::refusal_evidence(error),
                    };
                    if let Some(result) =
                        Box::pin(self.spend_limit_ended(index, evidence, &mut abandon)).await
                    {
                        return result;
                    }
                    check_now = sent.is_ok();
                    read = self.repeated_catalog_send(index, sent.map(|reply| reply.response));
                }
                let CatalogRead::Response(response) = read.inspect_err(|_| abandon.disarm())?
                else {
                    polls = TurnPolls::default();
                    continue;
                };
                abandon.admitted(&response);
                let mut finished = (finished_run.take(), finished_reason.take());
                self.follow_catalog_response(index, response, &mut active_run, &mut finished)?;
                (finished_run, finished_reason) = finished;
                queued = false;
                run_events.set_run(finished_run.as_deref().or(active_run.as_deref()));
            }
            let poll_deadline = polls.poll_deadline();
            if queued {
                let event_run = run_events.observed_run();
                let recorded = admission.as_ref().map(|send| &send.recorded);
                let follow = async {
                    if runner_wait.is_some() {
                        consumer
                            .follow_runner_owned_send_with_receipt(
                                &root,
                                &session_id,
                                &send_id,
                                recorded.and_then(|send| send.scope.as_ref()),
                            )
                            .await
                    } else {
                        consumer
                            .follow_send_with_receipt(
                                &root,
                                &session_id,
                                &send_id,
                                recorded,
                                event_run.as_deref(),
                            )
                            .await
                    }
                    .map(|reply| {
                        (
                            spend_retry::SpendLimitEvidence::from_receipt(&reply),
                            reply.response,
                        )
                    })
                };
                let (response, reply) = tokio::select! {
                    result = observe_turn_reply(tokio::time::timeout_at(restart_deadline.map_or(poll_deadline, |deadline| deadline.min(poll_deadline)), crate::bus::broca_run_events::read_as("sidekick_turn", follow))) => result,
                    () = until_cancelled(&mut cancellation) => continue,
                };
                if matches!(&response, Ok(Err(error)) if error.is_final_send_unknown()) {
                    abandon.disarm();
                    return Err(self.outcome_unknown(index)?);
                }
                if let Ok(Ok((_, reply))) = &response {
                    if !matches!(reply, LlmRunnerSendResponse::Unknown) {
                        abandon.admitted(reply);
                    }
                    self.record_runner_wait(index, reply)?;
                    let next_wait = reply.runner_wait();
                    if runner_wait.as_ref() != next_wait {
                        let next_ms = next_wait.map(|wait| wait.deadline_ms);
                        if runner_wait.as_ref().map(|wait| wait.deadline_ms) != next_ms {
                            restart_deadline = next_wait
                                .filter(|wait| !wait.is_spending_wait())
                                .and_then(|wait| wait.monotonic_deadline());
                        }
                        runner_wait = next_wait.cloned();
                        super::sidekick_task_progress::record_send_wait(
                            manager,
                            &shared.request_id,
                            &session_id,
                            runner_wait.as_ref(),
                        );
                    }
                }
                if runner_wait.is_some() {
                    // A stored send has no run yet. Session history and end events
                    // for an older run must not start the unsettled-run timer.
                    polls = TurnPolls::default();
                    continue;
                }
                let mut receipt_limit = spend_retry::SpendLimitEvidence::NoLimit;
                match response.map(|follow| {
                    follow.map(|(evidence, reply)| {
                        receipt_limit = evidence;
                        reply
                    })
                }) {
                    Ok(Ok(LlmRunnerSendResponse::Active { run_id })) => {
                        if self.silent_reroute_allowed {
                            silence.admitted();
                        }
                        active_run = Some(run_id);
                    }
                    Ok(Ok(LlmRunnerSendResponse::Paused { run_id, .. })) => {
                        active_run = Some(run_id)
                    }
                    Ok(Ok(LlmRunnerSendResponse::Finished { run_id, reason })) => {
                        finished_run = Some(run_id);
                        finished_reason = Some(reason);
                    }
                    Ok(Ok(LlmRunnerSendResponse::Unknown)) => {
                        polls.warn_once(
                            &session_id,
                            &send_id,
                            "send_unknown",
                            reply.as_deref().unwrap_or("Unknown"),
                        );
                    }
                    Ok(Ok(LlmRunnerSendResponse::NotDelivered { reason })) => {
                        if let Some(result) =
                            Box::pin(self.spend_limit_ended(index, receipt_limit, &mut abandon))
                                .await
                        {
                            return result;
                        }
                        if let Some(kind) = SpendingWait::from_code(&reason) {
                            abandon.disarm();
                            return Err(session_send::spending_wait_error(kind, true));
                        }
                        if self.note_catalog_refusal(&reason) {
                            check_now = true;
                            continue;
                        }
                        abandon.disarm();
                        return Err(catalog_hold::not_delivered(reason));
                    }
                    Ok(Ok(response @ LlmRunnerSendResponse::Pending { .. })) => {
                        polls.warn_once(
                            &session_id,
                            &send_id,
                            "send_pending",
                            reply.as_deref().unwrap_or(&format!("{response:?}")),
                        );
                    }
                    Ok(Ok(LlmRunnerSendResponse::DeliveredStepWithoutRun)) => {
                        return turn_answer(&[])
                    }
                    Ok(Err(error)) => {
                        if let Some(result) = Box::pin(self.spend_limit_ended(
                            index,
                            spend_retry::refusal_evidence(&error),
                            &mut abandon,
                        ))
                        .await
                        {
                            return result;
                        }
                        // An older runner is followed by sending the same request again.
                        if let Some(held) = self.hold_failed_send(index, &error)? {
                            abandon.disarm();
                            return Err(held);
                        }
                        if consumer.recovery_for(&error) == Some(RunnerRecovery::Gone) {
                            abandon.disarm();
                            return Err(outage::runner_gone());
                        }
                        polls.warn_once(
                            &session_id,
                            &send_id,
                            "send_follow_failed",
                            &error.to_string(),
                        );
                    }
                    Err(error) => {
                        polls.warn_once(
                            &session_id,
                            &send_id,
                            "send_follow_timeout",
                            &error.to_string(),
                        );
                    }
                }
                if active_run.is_some() || finished_run.is_some() {
                    queued = false;
                    self.record_run(
                        index,
                        finished_run
                            .as_deref()
                            .or(active_run.as_deref())
                            .expect("observed run"),
                    )?;
                }
                run_events.set_run(finished_run.as_deref().or(active_run.as_deref()));
            }
            if finished_run.is_some() {
                polls.ended(format!(
                    "finished send: {finished_run:?}, reason: {finished_reason:?}"
                ));
            }
            let poll_deadline = polls.poll_deadline();
            let page = tokio::select! {
                page = tokio::time::timeout_at(
                    poll_deadline,
                    crate::bus::broca_run_events::read_as("sidekick_turn", consumer.read_page(&root, &session_id, None, TURN_READ_LIMIT)),
                ) => page,
                () = until_cancelled(&mut cancellation) => continue,
            };
            let page = match page {
                Ok(Ok(page)) => page,
                Ok(Err(error)) => {
                    polls.consumer_failed(
                        &consumer,
                        &mut abandon,
                        &session_id,
                        &send_id,
                        "read_failed",
                        error,
                    )?;
                    continue;
                }
                Err(error) => {
                    polls.warn_once(&session_id, &send_id, "read_timeout", &error.to_string());
                    continue;
                }
            };
            let can_recover = recoverable_turn_run(&page, &expected_run, sent_at);
            let wanted = finished_run
                .as_deref()
                .or(active_run.as_deref())
                .unwrap_or(&expected_run);
            if run_state_has_ended(page.lineage_state.state)
                && page.lineage_state.last_run_id.as_deref() == Some(wanted)
            {
                polls.ended(format!("session.read lineage: {:?}", page.lineage_state));
            }
            let window = SidekickReadWindow::from_page(&page);
            let read = super::sidekick_task_progress::read_snapshot(page);
            // Broca's own error for the run, which a settled failure's code and
            // message do not keep. The per-run status's error wins when the
            // status is read; otherwise the session lineage's error is used.
            let mut run_error = read
                .lineage_state
                .error
                .as_ref()
                .filter(|_| {
                    read.lineage_state
                        .last_run_id
                        .as_deref()
                        .is_none_or(|run| run == wanted)
                })
                .and_then(|error| serde_json::to_value(error).ok());
            // The credential Broca froze for the run, from the per-run status.
            let run = finished_run.as_deref().or(active_run.as_deref());
            // llm-runner 0.8 reads expose the whole active path from ordinal 1,
            // including entries before a compaction cut. A head's first_ordinal
            // only limits what the model is given, not what a read returns, so it
            // cannot make a tail page into complete session history.
            let need_head = window.next.is_none() && !window.starts_at_beginning();
            let cached_head = head_cache
                .as_ref()
                .filter(|(incarnation, version, _)| {
                    need_head
                        && *incarnation == window.incarnation
                        && Some(*version) == window.history_version
                })
                .map(|(_, _, head)| head.clone());
            let fetch_head = need_head && cached_head.is_none();
            let ((status, mut status_reply), head) = tokio::select! {
                replies = async { tokio::join!(
                    observe_turn_reply(tokio::time::timeout_at(poll_deadline, crate::bus::broca_run_events::read_as("sidekick_turn", consumer.status_snapshot(&root, &session_id, run)))),
                    async {
                        if fetch_head {
                            tokio::time::timeout_at(poll_deadline, consumer.session_head(&root, &session_id))
                                .await
                                .ok()
                                .and_then(Result::ok)
                        } else {
                            None
                        }
                    }
                ) } => replies,
                () = until_cancelled(&mut cancellation) => continue,
            };
            if let (Some(fetched), Some(version)) = (&head, window.history_version) {
                head_cache = Some((window.incarnation.clone(), version, fetched.clone()));
            }
            let complete = window.next.is_none()
                && (window.starts_at_beginning()
                    || window.complete(cached_head.as_ref().or(head.as_ref())));
            let mut status = match status {
                Ok(Ok(status)) => status,
                Ok(Err(error)) => {
                    polls.consumer_failed(
                        &consumer,
                        &mut abandon,
                        &session_id,
                        &send_id,
                        "status_failed",
                        error,
                    )?;
                    continue;
                }
                Err(error) => {
                    polls.warn_once(&session_id, &send_id, "status_timeout", &error.to_string());
                    continue;
                }
            };
            // An idle session alone proves nothing about a queued send. Sidekick
            // owns this session exclusively; the exact run id and fresh persisted
            // prompt together let us recover when the receipt cannot be decoded.
            if run.is_none()
                && status.state == Some(LlmRunnerLineageRunState::Idle)
                && status
                    .run_id
                    .as_deref()
                    .is_none_or(|run| run == expected_run)
                && can_recover
            {
                active_run = Some(expected_run.clone());
                queued = false;
                run_events.set_run(active_run.as_deref());
                let (recovered_status, recovered_reply) = tokio::select! {
                    status = observe_turn_reply(tokio::time::timeout_at(poll_deadline, crate::bus::broca_run_events::read_as("sidekick_turn", consumer.status_snapshot(&root, &session_id, active_run.as_deref())))) => status,
                    () = until_cancelled(&mut cancellation) => continue,
                };
                status_reply = recovered_reply;
                status = match recovered_status {
                    Ok(Ok(status)) => status,
                    Ok(Err(error)) => {
                        polls.consumer_failed(
                            &consumer,
                            &mut abandon,
                            &session_id,
                            &send_id,
                            "status_failed",
                            error,
                        )?;
                        continue;
                    }
                    Err(error) => {
                        polls.warn_once(
                            &session_id,
                            &send_id,
                            "status_timeout",
                            &error.to_string(),
                        );
                        continue;
                    }
                };
            }
            if let (Some(wanted), Some(observed)) = (
                finished_run.as_deref().or(active_run.as_deref()),
                status.run_id.as_deref(),
            ) {
                if wanted != observed {
                    return Err(StageError {
                        detail: None,
                        code: "status_run_mismatch".into(),
                        message: format!(
                            "requested run {wanted}, but the runner reported run {observed}"
                        ),
                        transient: None,
                    });
                }
            }
            if status.error.is_some() {
                run_error = status.error.clone();
            }
            if let Some(run) = finished_run.as_deref().or(active_run.as_deref()) {
                if let Some(choice) =
                    Box::pin(self.observe_spend_wait(index, run, &status, &mut check_now)).await?
                {
                    abandon.disarm();
                    return self.save_spend_replacement(index, choice);
                }
            }
            let spend_evidence = spend_retry::SpendLimitEvidence::from_run_end(
                status.state.unwrap_or(LlmRunnerLineageRunState::Unknown),
                status.error.as_ref(),
            );
            let ended_at_limit = self.handles_spend_limit(index)
                && !matches!(spend_evidence, spend_retry::SpendLimitEvidence::NoLimit);
            let spending_wait = run_error.as_ref().and_then(SpendingWait::from_run_error);
            let admission_refusal = (finished_run.is_some() || active_run.is_some())
                .then(|| session_send::ordered_admission_refusal(&status))
                .flatten();
            let reroute = if finished_run.is_none()
                && admission_refusal.is_none()
                && spending_wait.is_none()
                && !status.is_spending_wait_pause()
            {
                self.try_provider_retry(&status, active_run.as_deref(), &mut checked_provider_retry)
                    .await
            } else {
                None
            };
            let route_progress = reroute.as_ref().map(|route| {
                prefrontal_core_store::sidekick_progress::SidekickReroute {
                    from: self.model.route_key(),
                    to: route.model.route_key(),
                }
            });
            self.note_module_usage(
                finished_run.as_deref().or(active_run.as_deref()),
                &read,
                &status,
            );
            self.record_progress(&read.messages, complete, &status, route_progress);
            if let Some(run) = finished_run.as_deref().or(active_run.as_deref()) {
                let stop = self.stopped_by_catalog(index, run, &status).await;
                match stop.inspect_err(|_| abandon.disarm())? {
                    CatalogStop::Other => {}
                    CatalogStop::Answered(reply) => {
                        abandon.disarm();
                        return reply;
                    }
                    CatalogStop::Unresolved => {
                        polls = TurnPolls::default();
                        continue;
                    }
                }
            }
            if let Some(refusal) = admission_refusal {
                abandon.disarm();
                return Err(refusal);
            }
            if let Some(replacement) = reroute {
                abandon.disarm();
                self.journal.turns[index].provider_retry_route = Some(replacement);
                return Err(provider_retry::rerouted());
            }
            if let Some(run) = active_run.as_deref().filter(|_| {
                self.silent_reroute_allowed
                    && finished_run.is_none()
                    && spending_wait.is_none()
                    && !status.is_spending_wait_pause()
            }) {
                if let Some(quiet) = silence.observe(&status, &read.messages) {
                    if let Some(replacement) = self.try_silent_reroute(run, quiet).await {
                        abandon.disarm();
                        self.journal.turns[index].silent_run_route = Some(replacement);
                        return Err(silent_run::rerouted(quiet));
                    }
                }
            }
            if resumed.is_some() && status.state == Some(LlmRunnerLineageRunState::Unknown) {
                abandon.disarm();
                return Err(StageError {
                    detail: None,
                    code: "run_missing".into(),
                    message: "The runner no longer has the interrupted lane's run".into(),
                    transient: None,
                });
            }
            let run_auth_selection = status.auth_selection.clone();
            if matches!(
                status.state,
                Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
            ) && status.run_id.as_deref()
                == finished_run
                    .as_deref()
                    .or(active_run.as_deref())
                    .or(Some(expected_run.as_str()))
            {
                // The exact run's live status takes precedence over the older
                // session page. A paused run must not use terminal-read grace.
                polls.ended_at = None;
                polls.ended_observation.clear();
                polls.ended_log.clear();
            } else if run_state_has_ended(status.state)
                || status.state == Some(LlmRunnerLineageRunState::Idle)
            {
                polls.ended_status(&status, status_reply.as_deref());
            }
            if matches!(
                status.state,
                None | Some(LlmRunnerLineageRunState::Unrecognized)
            ) && polls.ended_at.is_none()
            {
                return Err(polls.failed(
                    &session_id,
                    &send_id,
                    "status_unrecognized",
                    &status,
                    status_reply.as_deref(),
                ));
            }
            if queued && status.state == Some(LlmRunnerLineageRunState::Unknown) {
                return Err(polls.failed(
                    &session_id,
                    &send_id,
                    "outcome_unknown",
                    &status,
                    status_reply.as_deref(),
                ));
            }
            let submit_run = finished_run
                .as_deref()
                .or(active_run.as_deref())
                .filter(|_| {
                    uses_submit_tool && status.state == Some(LlmRunnerLineageRunState::Completed)
                });
            let settled = if !queued {
                short_call_status_outcome(&self.model.provider, &read, &status).map(|result| {
                    match result {
                        // The runner ends at a tool call, so there need not be assistant text.
                        Err(error) if submit_run.is_some() && error.code == "no_output" => {
                            Ok(String::new())
                        }
                        result => result,
                    }
                })
            } else {
                None
            };
            let settled = settled.or_else(|| {
                finished_reason
                    .as_deref()
                    .map(|reason| Err(llm_finished_send_error(&self.model.provider, reason)))
            });
            let Some(settled) = settled else {
                polls.status_unsettled(&session_id, &send_id, &status, status_reply.as_deref());
                if polls.ended_at.is_some() {
                    let observation = polls.ended_log.clone();
                    polls.warn_once(&session_id, &send_id, "ended_run_unsettled", &observation);
                }
                continue;
            };
            let resume_refused = run_error.as_ref().is_some_and(
                crate::llm_runner_consumer::provider_message::is_runner_resume_refusal,
            );
            let terminal_interruption =
                status.state == Some(LlmRunnerLineageRunState::Interrupted) || resume_refused;
            let runner_interrupted = terminal_interruption
                || crate::task_lifecycle::broca_resume::broca_previous_process_ended_cause(
                    run_error.as_ref(),
                )
                .is_some()
                || (status.reason.is_some()
                    && crate::task_lifecycle::broca_resume::broca_runner_interruption_cause(
                        status.reason.as_deref(),
                        &consumer.advertised_groups().await,
                    )
                    .is_some());
            let cut = spending_wait
                .is_none()
                .then(|| cut_turn(&status, run_error.as_ref(), &read.messages))
                .flatten();
            // A terminal status can arrive after the page that still lacks its
            // answer. Do not settle routing until the final reply is resolved.
            abandon.disarm();
            let missing_text = matches!(
                status.state,
                Some(LlmRunnerLineageRunState::Completed | LlmRunnerLineageRunState::Idle)
            ) && settled
                .as_ref()
                .is_err_and(|error| error.code == "no_output");
            self.progress = session_progress(&read.messages, complete, &status);
            let text_reply =
                if cut.is_none() && submit_run.is_none() && (settled.is_ok() || missing_text) {
                    let structured = if self.review {
                        status
                            .structured_output
                            .as_ref()
                            .filter(|report| {
                                report
                                    .mode
                                    .as_deref()
                                    .is_none_or(|mode| mode == "final_text")
                            })
                            .and_then(crate::structured_output::RunReport::submitted_reply)
                    } else {
                        None
                    };
                    Some(match structured {
                        Some(reply) => Ok(reply),
                        None => self.finished_turn_text(&status, &mut cancellation).await,
                    })
                } else {
                    None
                };
            if let (Some(decision), Some(run)) = (
                self.decision_id.as_deref(),
                finished_run.as_deref().or(active_run.as_deref()),
            ) {
                let counters = status
                    .usage
                    .as_ref()
                    .and_then(|usage| {
                        crate::llm_runner_consumer::broca_usage_from_value(Some(usage))
                    })
                    .or_else(|| super::lineage_usage(&read));
                let provider_error = run_error
                    .as_ref()
                    .filter(|_| !resume_refused && spending_wait.is_none() && !ended_at_limit);
                let quota = provider_error.and_then(|error| {
                    crate::llm_runner_consumer::broca_quota_exhaustion(error, now_ms())
                });
                let contract_missing = self.review
                    && status.state == Some(LlmRunnerLineageRunState::Completed)
                    && matches!(&text_reply, Some(Err(error)) if error.code == "no_output");
                let outcome = if cut
                    .as_ref()
                    .is_some_and(|error| error.code == "provider_stream_cut")
                {
                    RouteOutcome::Interrupted
                } else if cut.is_some() {
                    RouteOutcome::Error
                } else if contract_missing {
                    RouteOutcome::ContractError
                } else if settled.is_ok() || text_reply.as_ref().is_some_and(Result::is_ok) {
                    RouteOutcome::Completed
                } else if runner_interrupted || spending_wait.is_some() || ended_at_limit {
                    RouteOutcome::Interrupted
                } else {
                    quota
                        .as_ref()
                        .and_then(|quota| quota_wall_outcome(quota, now_ms()))
                        .unwrap_or(RouteOutcome::Error)
                };
                let provider = provider_error
                    .and_then(|error| {
                        crate::llm_runner_consumer::credential_refusal::credential_refusal_outcome(
                            error,
                            run_auth_selection.as_deref(),
                            &self.model.provider,
                        )
                    })
                    .or_else(|| quota.and_then(|quota| quota.provider_outcome()));
                let (outcome, provider) = crate::routing_report::caller_outcome(
                    self.journal
                        .turns
                        .get(index)
                        .filter(|turn| turn.run_id == run)
                        .and_then(|turn| turn.admission.as_ref())
                        .is_some_and(crate::llm_runner_consumer::AdmissionSend::reports_admissions),
                    outcome,
                    provider,
                );
                if let Err(error) = crate::routing_report::enqueue_outcome(
                    &self.shared.manager.store,
                    decision,
                    run,
                    &session_id,
                    outcome,
                    provider.as_ref(),
                    counters.as_ref(),
                    now_ms(),
                    true,
                ) {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: sidekick per-run report persistence: {error}");
                }
            }
            if let (Some(run_id), Some(state), Some(usage)) = (
                finished_run.as_deref().or(active_run.as_deref()),
                status.state,
                status.usage.as_ref(),
            ) {
                // Sidekicks have no manager task row; the shared timing relay only
                // needs the selected model to resolve Broca's generation entries.
                let task = prefrontal_core::manager::task_record::ManagerTaskRecord {
                    agent: Some("sidekick".into()),
                    model_json: Some(
                        json!({
                            "providerID": self.model.provider,
                            "modelID": self.model.model,
                            "variant": self.model.variant,
                        })
                        .to_string(),
                    ),
                    ..Default::default()
                };
                crate::llm_runner_consumer::spawn_broca_run_generation(
                    Arc::clone(&self.shared.manager.core_ctx.route_cooldown_recorder),
                    &task,
                    run_id,
                    state,
                    usage,
                    now_ms(),
                );
            }
            if uses_submit_tool
                && (cut.is_some() || settled.is_err())
                && run_state_has_ended(status.state)
                && status.run_id.as_deref().is_some_and(|run| {
                    finished_run.as_deref().or(active_run.as_deref()) == Some(run)
                })
            {
                if let Some(reply) = reported_tool_submit(status.structured_output.as_ref()) {
                    return self.save_submit_reply(reply);
                }
            }
            if let Some(result) =
                Box::pin(self.spend_limit_ended(index, spend_evidence, &mut abandon)).await
            {
                return result;
            }
            if let Some(error) = cut {
                return Err(error);
            }
            if let Some(reply) = text_reply {
                return reply;
            }
            if let Some(kind) = spending_wait.filter(|_| settled.is_err()) {
                return Err(session_send::spending_wait_error(kind, false));
            }
            if settled.is_err() && !resume_refused {
                self.remember_quota_wall(run_error.as_ref(), run_auth_selection.as_deref());
            }
            settled.map_err(|error| {
                let mut error = stage_error(error);
                if terminal_interruption {
                    error.code = "interrupted".into();
                    return error;
                }
                if runner_interrupted || error.code == "interrupted" {
                    error.code = "runner_unavailable".into();
                    return error.with_run_lost();
                }
                if let Some(detail) = run_error.as_ref() {
                    if crate::routing_wait::terminal_account_limit(detail) {
                        // Keep the quota clock and codes without copying the provider's raw error
                        // into sidekick diagnostics. The clock describes the refused account,
                        // not a delay before trying another route.
                        error.detail = Some(json!({
                            "class": detail["class"].as_str(),
                            "provider_code": detail["provider_code"].as_str(),
                            "provider_detail_code": detail["provider_detail_code"].as_str(),
                            "limit_window": detail["limit_window"].as_str(),
                            "resets_at_ms": detail["resets_at_ms"].as_i64(),
                        }));
                    }
                    if account_refusal(&error.code, Some(detail), now_ms()) {
                        if let Some(code) = detail.get("routing_code").and_then(Value::as_str) {
                            error.code = code.into();
                        }
                    }
                }
                error.transient = run_error
                    .as_ref()
                    .and_then(|run_error| transient_failure(run_error, now_ms()));
                error
            })?;
            let run = submit_run.expect("successful non-submit turns already resolved their text");
            return self
                .submit_reply(run, turn_assistant(&read.messages), &mut cancellation)
                .await;
        }
    }

    async fn finished_turn_text(
        &mut self,
        status: &LlmRunnerStatusSnapshot,
        cancellation: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<String, StageError> {
        // Earlier turns' text is not this turn's answer. Read after the terminal
        // status and take only the text written after this turn's prompt.
        let fresh = tokio::select! {
            result = tokio::time::timeout(TURN_POLL_TIMEOUT, crate::bus::broca_run_events::read_as(
                "sidekick_turn", self.consumer.read_page(&self.root, &self.session_id, None, crate::llm_runner_consumer::READ_LIMIT),
            )) => result,
            () = until_cancelled(cancellation) => return Err(cancelled_error()),
        }
        .map_err(|_| StageError {
            detail: None,
            code: "read_failed".into(),
            message: "the runner did not answer the read for the finished turn".into(),
            transient: None,
        })?
        .map_err(|error| consumer_stage_error("read_failed", error))?;
        let fresh = super::sidekick_task_progress::read_snapshot(fresh);
        self.progress = session_progress(&fresh.messages, true, status);
        self.record_progress(&fresh.messages, true, status, None);
        if let Some(error) = cut_turn(status, status.error.as_ref(), &fresh.messages) {
            return Err(error);
        }
        turn_answer(&fresh.messages)
    }

    async fn submit_reply(
        &self,
        run: &str,
        assistant: Option<&CanonicalMessage>,
        cancellation: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<String, StageError> {
        use crate::structured_output::{ContractReply, RunReport};
        use cortexkit_role_llm_runner::structured_output::Mode;
        let result = tokio::select! {
            result = tokio::time::timeout(TURN_POLL_TIMEOUT, crate::bus::broca_run_events::read_as(
                "sidekick_turn", self.consumer.run_result(&self.root, &self.session_id, run),
            )) => result,
            () = until_cancelled(cancellation) => return Err(cancelled_error()),
        }
        .map_err(|error| StageError {
            detail: None,
            code: "read_timeout".into(),
            message: error.to_string(),
            transient: None,
        })?
        .map_err(|error| consumer_stage_error("read_failed", error))?;
        let report = RunReport::from_status_member(result.structured_output.as_ref());
        if result.run_id == run {
            self.observe_module_usage(run, result.usage.as_ref());
            if let Some(reply) = reported_tool_submit(report.as_ref()) {
                return self.save_submit_reply(reply);
            }
            let stream_cut = result.error.as_ref().filter(|error| {
                crate::llm_runner_consumer::broca_stream_cut(
                    error,
                    assistant.is_some_and(assistant_step_unfinished),
                )
            });
            let output_limit = result.cut_at_output_limit()
                || raw_output_limit(result.finish_member.as_ref().and_then(Value::as_str));
            if output_limit || stream_cut.is_some() {
                let text = result
                    .final_message
                    .as_ref()
                    .map(|message| message.text.as_str());
                let fallback = (text.is_none())
                    .then(|| assistant.map(assistant_text))
                    .flatten();
                let text = text.or(fallback.as_deref());
                return Err(if output_limit {
                    output_limit_error(text, result.error.as_ref())
                } else {
                    stream_cut_error(stream_cut.expect("a cut stream carries its error"), text)
                });
            }
        }
        if result.run_id != run || result.state != LlmRunnerLineageRunState::Completed {
            return Err(StageError {
                detail: None,
                code: "read_failed".into(),
                message: format!("run.result did not report the completed run {run}"),
                transient: None,
            });
        }
        match ContractReply::from_report(report.as_ref(), Mode::SubmitTool) {
            ContractReply::Submitted(reply) => self.save_submit_reply(reply),
            ContractReply::Absent | ContractReply::Text => result
                .final_message
                .map(|message| message.text)
                .filter(|text| !text.trim().is_empty())
                .map_or_else(|| turn_answer(&[]), Ok),
            ContractReply::Invalid(_) => turn_answer(&[]),
        }
    }

    fn save_submit_reply(&self, reply: String) -> Result<String, StageError> {
        // A restart between saving the input and saving the turn can harvest it again.
        if self
            .journal
            .submitted
            .as_ref()
            .is_none_or(|saved| saved.to_string() != reply)
        {
            self.shared
                .manager
                .store
                .save_sidekick_lane_submit(&self.session_id, &reply)
                .map_err(lane_resume::store_error)?;
        }
        Ok(reply)
    }
}

#[path = "sidekick_lanes_runtime/session_send.rs"]
mod session_send;
#[path = "sidekick_lanes_runtime/spend_retry.rs"]
mod spend_retry;

fn reported_tool_submit(report: Option<&crate::structured_output::RunReport>) -> Option<String> {
    report
        .filter(|report| {
            report
                .mode
                .as_deref()
                .is_none_or(|mode| mode == "submit_tool")
        })?
        .submitted_reply()
}

/// A `submit` received by core completes the answer. Anything the runner does
/// after that, including a failed closing step, cannot replace it.
fn turn_reply(
    result: Result<String, StageError>,
    submitted: Option<Value>,
) -> Result<String, StageError> {
    submitted.map_or_else(|| result, |arguments| Ok(arguments.to_string()))
}

#[cfg(test)]
#[path = "sidekick_lanes_runtime/turn_reply_tests.rs"]
mod turn_reply_tests;

// ---------------------------------------------------------------------------
// The engine

/// Answers explicit sidekick tasks under one call lifecycle.
pub(crate) struct LanesEngine {
    runtime: Arc<ManagerRuntime>,
    limits: LeadLimits,
    modules: ToolModules,
    recovering_detached: bool,
}

fn trace_lanes(
    tasks: &[crate::sidekick::lanes::Task],
    outcome: &LeadOutcome,
    sessions: &Value,
) -> Value {
    Value::Array(tasks.iter().enumerate().map(|(index, task)| {
        let result = outcome.report().lanes.get(index);
        let empty = crate::sidekick::lanes::TaskReport::default();
        let report = result.map(|result| &result.report).unwrap_or(&empty);
        json!({
            "taskPosition": index + 1,
            "kind": task.lane(),
            "answered": result.is_some_and(|result| result.answered),
            "timedOut": result.is_some_and(|result| result.timed_out),
            "sessionsOpened": report.sessions_opened,
            "routes": report.routes.iter().map(|route| json!({"slot": route.slot.label(), "route": route.route})).collect::<Vec<_>>(),
            "failures": report.failures.iter().map(|failure| json!({"slot": failure.slot.label(), "route": failure.route, "cause": failure.cause})).collect::<Vec<_>>(),
            "captureId": report.capture_id,
            "groups": report.groups,
            "coverage": report.coverage.iter().map(|entry| json!({"path": entry.path, "state": entry.state.to_string()})).collect::<Vec<_>>(),
            "commits": report.commits.iter().map(|entry| json!({"revision": entry.revision, "reviewed": entry.reviewed})).collect::<Vec<_>>(),
            "flags": report.flags.len(),
            "subjectDrift": report.subject_drift,
            "citationFailures": report.citation_failures.iter().map(|round| round.iter().map(|failure| json!({"citation": failure.citation, "reason": failure.reason.as_str()})).collect::<Vec<_>>()).collect::<Vec<_>>(),
            "sessions": sessions.as_array().into_iter().flatten().filter(|session| session["taskPosition"] == index + 1).collect::<Vec<_>>(),
        })
    }).collect())
}

impl LanesEngine {
    pub(crate) fn new(runtime: Arc<ManagerRuntime>) -> Self {
        Self {
            runtime,
            limits: LEAD_LIMITS,
            modules: ToolModules::Daemon,
            recovering_detached: false,
        }
    }

    pub(crate) fn for_detached_recovery(runtime: Arc<ManagerRuntime>) -> Self {
        Self {
            recovering_detached: true,
            ..Self::new(runtime)
        }
    }

    #[cfg(test)]
    fn for_test(runtime: Arc<ManagerRuntime>, limits: LeadLimits, modules: Vec<Value>) -> Self {
        Self {
            runtime,
            limits,
            modules: ToolModules::Fixed(modules),
            recovering_detached: false,
        }
    }
}

#[path = "sidekick_lanes_runtime/map_submit.rs"]
mod map_submit;
#[path = "sidekick_lanes_runtime/termination.rs"]
pub(super) mod termination;
use termination::StopOnDrop;

#[async_trait]
impl SidekickEngine for LanesEngine {
    async fn run(&self, call: SidekickCall) -> LeadOutcome {
        let limits = LeadLimits { ..self.limits };
        static CALL_SEQ: AtomicU64 = AtomicU64::new(1);
        let call_id = format!(
            "call_sidekick_{}_{}",
            now_ms(),
            CALL_SEQ.fetch_add(1, Ordering::Relaxed)
        );
        // Role material resolved under this id stays pinned until the call ends.
        let _pin = crate::sidekick::task_role_pin::CallPinGuard::new(call_id.clone());
        let (stop, _stopped) = tokio::sync::watch::channel(false);
        let stop = Arc::new(stop);
        let forward = {
            let stop = stop.clone();
            let mut cancellation = call.cancellation.clone();
            tokio::spawn(async move {
                until_cancelled(&mut cancellation).await;
                let _ = stop.send(true);
            })
        };
        let backend = BrocaLanesBackend::with_recovery(
            Arc::clone(&self.runtime),
            &call,
            call_id,
            self.modules.clone(),
            stop.clone(),
            self.recovering_detached,
        );
        let stop_on_drop = StopOnDrop {
            stop,
            forward,
            tool_bindings: backend.shared.tool_bindings.clone(),
        };
        let started = tokio::time::Instant::now();
        let outcome = termination::run_lanes_until_caller_ends(
            &self.runtime.store,
            &call,
            Box::pin(async {
                let admission = worker_role::admit(
                    &self.runtime.persona,
                    &self.runtime.store,
                    backend.shared.initiating_agent.as_deref(),
                    &_pin,
                );
                let admitted = if let Some(request) = backend.shared.module_request() {
                    tokio::select! {
                        biased;
                        () = request.until_all_stopped() => return module_reader::stopped_outcome(),
                        admitted = admission => admitted,
                    }
                } else {
                    admission.await
                };
                if let Err(error) = admitted {
                    return LeadOutcome::Refused {
                        error,
                        report: Default::default(),
                    };
                }
                run_lanes(&backend, call.request.clone(), limits).await
            }),
        )
        .await;
        // A held turn suspends the request. A cancelled one, or one whose caller ended,
        // is over, and the held-turn pass retires what it left.
        let caller_ended = matches!(&outcome, LeadOutcome::Error { cause, .. } if cause == termination::CALLER_ENDED);
        let held = backend.shared.held.any() && !caller_ended && !is_cancelled(&call.cancellation);
        if held {
            backend.shared.suspension.store(true, Ordering::SeqCst);
        }
        // Whatever ended the call, no session outlives it.
        drop(stop_on_drop);
        let _ = call
            .progress
            .wait(
                "route_close_timeout",
                &call.caller_session,
                tokio::time::Instant::now() + CLEANUP_TIMEOUT,
                backend.shared.routes.close(),
            )
            .await;
        backend.record_session_releases();
        if held {
            return outcome;
        }
        let trace = json!({
            "lanes": trace_lanes(&call.request.tasks, &outcome, &backend.sessions_trace()),
            "webSearch": backend.shared.web_search_budget.counts(),
            "wallMs": started.elapsed().as_millis() as u64,
        });
        let runtime = self.runtime.clone();
        let request_id = call.request_id.clone();
        let request = serde_json::to_string(&call.request.tasks).expect("tasks serialize");
        match call
            .progress
            .wait(
                "trace_write_timeout",
                &call.caller_session,
                tokio::time::Instant::now() + CLEANUP_TIMEOUT,
                tokio::task::spawn_blocking(move || {
                    runtime.record_sidekick_trace(&request_id, &request, &trace)
                }),
            )
            .await
        {
            Ok(Ok(())) => call
                .progress
                .caller_stage("trace_written", "write attempt returned"),
            Ok(Err(error)) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] sidekick request={}: trace_write_failed: {error}",
                call.request_id
            ),
            Err(_) => {}
        }
        outcome
    }
}
/// The lanes engine on [`BrocaLanesBackend`], with the Broca model runner
/// replaced by a scripted fake at the llm_runner consumer's transport and
/// routing by a scripted recorder. Everything between them (sessions, sends,
/// run waits, cancels and route reports) is the production code.
#[cfg(test)]
#[path = "sidekick_turn_tests.rs"]
mod turn_tests;

/// The public search declarations explore sessions get: web search
/// relayed through core's per-call allowance, and code search as the provider
/// declares it.
pub(super) fn search_tools(
    providers: &[crate::fetch_plan::capability::ProviderCatalog],
) -> Vec<Value> {
    use crate::fetch_plan::{capability, plan::CORE_PROVIDER};
    let mut tools = Vec::new();
    for provider in providers {
        // Preserve the search provider's name, description and schema, but send
        // paid web searches through core's relay. The relay admits at most six
        // searches across all explore tasks in one call.
        tools.extend(provider.declarations(capability::WEB_SEARCH, Some(CORE_PROVIDER)));
        tools.extend(provider.declarations(capability::PUBLIC_CODE_SEARCH, None));
    }
    tools
}

/// `tools` with the search declarations of `providers` added. A tagged
/// provider's definition replaces an untagged, older registration of the same
/// name; either way paid searches go through core's per-call allowance.
pub(super) fn tools_with_search(
    mut tools: Vec<Value>,
    providers: &[crate::fetch_plan::capability::ProviderCatalog],
) -> Vec<Value> {
    let searches = search_tools(providers);
    tools.retain(|tool| !searches.iter().any(|search| search["name"] == tool["name"]));
    let mut names: std::collections::HashSet<_> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect();
    tools.extend(searches.into_iter().filter(|tool| {
        tool["name"]
            .as_str()
            .is_some_and(|name| names.insert(name.to_owned()))
    }));
    tools
}

/// The network reach of a sidekick session's declared tools. Declarations
/// carry no capability tags on the wire, so each declared name takes the tags
/// its search provider's manifest gives that tool. Core relays every declared
/// `web_search` through its own web search relay, so that tool is a web
/// search (`web.search/v1`) even when a legacy registration left it untagged.
/// The file-reading tools and core's reader tools carry no network tag.
pub(super) fn declared_network(
    tools: &[Value],
    providers: &[crate::fetch_plan::capability::ProviderCatalog],
) -> crate::entorhinal_sessions::Network {
    let tags = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .flat_map(|name| {
            let relayed = (name == crate::web_search_relay::WEB_SEARCH_TOOL_NAME)
                .then_some(crate::fetch_plan::capability::WEB_SEARCH);
            providers
                .iter()
                .flat_map(|provider| provider.manifest.tools.iter())
                .filter(move |tool| tool.name == name)
                .flat_map(|tool| tool.capabilities.iter().map(String::as_str))
                .chain(relayed)
        });
    crate::entorhinal_sessions::network_for_capabilities(tags)
}

#[derive(Default)]
pub(super) struct ReaderWebSearchRegistry {
    sessions: Mutex<std::collections::HashMap<String, Arc<WebSearchBudget>>>,
}

impl ReaderWebSearchRegistry {
    pub(super) fn bind(
        self: &Arc<Self>,
        session: String,
        budget: Arc<WebSearchBudget>,
    ) -> ReaderWebSearchBinding {
        self.sessions
            .lock()
            .expect("reader search sessions")
            .insert(session.clone(), budget);
        ReaderWebSearchBinding {
            registry: self.clone(),
            session,
        }
    }

    pub(super) fn get(&self, session: &str) -> Option<Arc<WebSearchBudget>> {
        self.sessions
            .lock()
            .expect("reader search sessions")
            .get(session)
            .cloned()
    }
}

pub(super) struct ReaderWebSearchBinding {
    registry: Arc<ReaderWebSearchRegistry>,
    session: String,
}

impl Drop for ReaderWebSearchBinding {
    fn drop(&mut self) {
        self.registry
            .sessions
            .lock()
            .expect("reader search sessions")
            .remove(&self.session);
    }
}

pub(super) async fn retry_catalog<F, Fut>(mut read: F) -> Result<Vec<Value>, ManagerOpError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<Value>, ManagerOpError>>,
{
    const ATTEMPTS: usize = 3;
    for attempt in 1..=ATTEMPTS {
        match read().await {
            Ok(modules) => return Ok(modules),
            Err(error) => {
                let message = error.message.to_ascii_lowercase();
                let transient = message.starts_with("connect subc catalog socket:")
                    || message == "subc catalog socket closed"
                    || message.contains("timed out")
                    || ((message.starts_with("authenticate subc catalog socket:")
                        || message.starts_with("read catalog.list frame:")
                        || message.starts_with("write catalog.list frame:"))
                        && [
                            "ended early",
                            "connection reset",
                            "broken pipe",
                            "unexpected eof",
                        ]
                        .iter()
                        .any(|cue| message.contains(cue)));
                if transient && attempt < ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(100 * attempt as u64)).await;
                    continue;
                }
                return Err(ManagerOpError {
                    code: if transient {
                        "transient_catalog_connection"
                    } else {
                        "catalog_unavailable"
                    },
                    message: format!(
                        "{} after {attempt} attempt(s): {}",
                        if transient {
                            "Transient catalog connection failure"
                        } else {
                            "Catalog discovery failed"
                        },
                        error.message
                    ),
                });
            }
        }
    }
    unreachable!("bounded catalog retry returns on its final attempt")
}

impl ManagerRuntime {
    /// Core's `tool.catalog` answer for a sidekick's fetch plan. Other callers
    /// use the ordinary catalog path.
    pub fn sidekick_lane_catalog(
        &self,
        session: &str,
        arguments: &Value,
    ) -> Option<Result<Value, subc_protocol::ErrorBody>> {
        let tools = self.sidekick_tools.get(session)?;
        let fetch = tools
            .plan_fetch
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()?;
        Some(lane_plan::answer_catalog(arguments, &fetch))
    }

    /// Only an explore session bound to a live call can reach this relay. It uses
    /// core's provider grant, not a reader-supplied head identity or assertion.
    pub(super) async fn sidekick_reader_web_search_call(
        &self,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        params: &Value,
        budget: &WebSearchBudget,
    ) -> Result<Value, crate::web_search_relay::WebSearchRelayError> {
        use crate::web_search_relay::{WebSearchRelayError, MALFORMED_SEARCH_REPLY};
        let error = |code, message: String| WebSearchRelayError { code, message };
        crate::outbound_scope::check_stamp(scope, "plexus").map_err(|e| {
            error(
                crate::outbound_scope::FLOW_SCOPE_NOT_CARRIED_BY_CORE,
                e.message(),
            )
        })?;
        let session = params["callerSession"]
            .as_str()
            .expect("registered reader session");
        let arguments = params["arguments"].as_object().ok_or_else(|| {
            error(
                "invalid_request",
                "web_search requires an arguments object".into(),
            )
        })?;
        let mut frame = crate::web_search_relay::search_request(arguments);
        budget.admit()?;
        let root = Path::new(params["callerDirectory"].as_str().unwrap_or("."));
        let context =
            crate::relay_custody::context(&self.store, params, session, "broca", root, Value::Null)
                .map_err(|e| error("relay_record_unavailable", e))?;
        crate::outbound_scope::check_relay_context(&context, "plexus")
            .map_err(|e| error("invalid_relay_scope", e.message))?;
        let (record, fresh) = self
            .store
            .begin_relay("plexus", "web_search", &context, &frame, now_ms())
            .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
        if !fresh {
            if record.result_cleared {
                return Ok(
                    json!({"outcome":"refused", "code":prefrontal_core_store::relay_record::RESULT_NO_LONGER_HELD, "text":"result no longer held"}),
                );
            }
            return record.result.ok_or_else(|| {
                error(
                    "web_search_outcome_unknown",
                    "the relayed call may or may not have run; it will not be re-sent".into(),
                )
            });
        }
        frame["call_key"] = json!(record.call_key());
        crate::relay_custody::stamp_provider_origin(&mut frame, &context);
        let may_have_sent = std::sync::atomic::AtomicBool::new(false);
        let reply = tokio::time::timeout(
            crate::web_search_relay::WEB_SEARCH_DEADLINE,
            crate::outbound_scope::core_plexus_call_scoped(
                self.web_search_plexus.as_ref(),
                serde_json::to_vec(&frame).expect("web search frame"),
                &context,
                Some(&may_have_sent),
            ),
        )
        .await;
        let reply = match reply {
            Ok(Ok(reply)) => reply,
            _ => {
                let sent = may_have_sent.load(Ordering::SeqCst);
                let (code, message) = if sent {
                    (
                        "web_search_outcome_unknown",
                        "the relayed call may or may not have run; it will not be re-sent",
                    )
                } else {
                    (
                        "web_search_not_sent",
                        "web_search was not sent: the search provider can't be reached right now. Retry in a minute.",
                    )
                };
                if !sent {
                    self.store
                        .finish_relay(
                            &record.id,
                            "not_sent",
                            &json!({"code":code,"message":message,"outcome":"not_sent"}),
                            false,
                        )
                        .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
                }
                return Err(error(code, message.into()));
            }
        };
        use crate::web_search_relay::{web_search_reply, WebSearchReply};
        let rendered = match web_search_reply(&reply) {
            Some(WebSearchReply::Results(result)) => {
                json!({"outcome":"results", "text":crate::web_search_relay::render_results(result)})
            }
            Some(WebSearchReply::Refused(refusal)) => refusal.web_search_result(),
            None => {
                return Err(error(
                    "web_search_unavailable",
                    MALFORMED_SEARCH_REPLY.into(),
                ));
            }
        };
        self.store
            .finish_relay(&record.id, "completed", &rendered, false)
            .and_then(|_| self.store.mark_relay_delivered(&record.id))
            .map_err(|e| error("relay_record_unavailable", e.to_string()))?;
        Ok(rendered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn sidekick_session_network_follows_its_declared_tools_capability_tags() {
        use crate::entorhinal_sessions::Network;
        use crate::fetch_plan::{capability::ProviderCatalog, plan::ComposedTool};
        let provider = |tools: Vec<ComposedTool>| ProviderCatalog {
            module: "search-module".into(),
            preset: None,
            manifest: crate::fetch_plan::preflight::Manifest {
                tools,
                catalog_tools: Vec::new(),
                catalog_digest: None,
                generation: None,
                presets: Vec::new(),
                system_text: None,
                notice_templates: Vec::new(),
                capability_guides: Default::default(),
                omitted: Vec::new(),
            },
        };
        let declared = |names: &[&str]| -> Vec<Value> {
            names
                .iter()
                .map(|name| json!({"name":name,"module":"any","input_schema":{"type":"object"}}))
                .collect()
        };
        let searches = [provider(vec![
            ComposedTool::new("web_search", &["plexus:web.search/v1"]),
            ComposedTool::new("code_search", &["code.search.public/v1"]),
        ])];
        // A reader that only reads files reaches no network.
        let reader = declared(&["read", "grep", "git_history", "read_json"]);
        assert_eq!(declared_network(&reader, &searches), Network::No);
        // Public code search alone is not one of the network capabilities.
        let code = declared(&["read", "code_search"]);
        assert_eq!(declared_network(&code, &searches), Network::No);
        // Web search, tagged by its provider or relayed from a legacy
        // registration without tags, reaches the network.
        let web = declared(&["read", "web_search"]);
        assert_eq!(declared_network(&web, &searches), Network::Yes);
        assert_eq!(declared_network(&web, &[]), Network::Yes);
        // A tag reaches the network whatever the tool is called.
        let fetch = [provider(vec![ComposedTool::new(
            "fetch_page",
            &["browser.use/v1"],
        )])];
        assert_eq!(
            declared_network(&declared(&["read", "fetch_page"]), &fetch),
            Network::Yes
        );
    }

    #[tokio::test(start_paused = true)]
    async fn sidekick_catalog_retries_are_bounded_and_do_not_claim_missing_read_provider() {
        let mut attempts = 0;
        let error = retry_catalog(|| {
            attempts += 1;
            std::future::ready(Err(ManagerOpError::executor(
                "authenticate subc catalog socket: auth ServerProof timed out after 2s",
            )))
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, 3);
        assert_eq!(error.code, "transient_catalog_connection");
        assert!(error
            .message
            .starts_with("Transient catalog connection failure after 3 attempt(s)"));
        assert!(!error.message.contains("no tool provider"));
        let mut attempts = 0;
        let error = retry_catalog(|| {
            attempts += 1;
            std::future::ready(Err(ManagerOpError::executor(
                "authenticate subc catalog socket: invalid server proof",
            )))
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(error.code, "catalog_unavailable");
        assert!(!error.message.contains("Transient"));
    }

    struct CountingSearch(std::sync::atomic::AtomicU64);

    impl crate::web_search_relay::PlexusToolCall for CountingSearch {
        fn call(
            &self,
            frame: Vec<u8>,
        ) -> crate::web_search_relay::BoxFuture<
            '_,
            Result<Value, crate::web_search_relay::PlexusCallFailure>,
        > {
            Box::pin(async move {
                let frame: Value = serde_json::from_slice(&frame).unwrap();
                assert_eq!(frame["name"], "web_search");
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"result":{"results":[]}}))
            })
        }
    }

    struct FixtureSearch(Value, std::sync::Mutex<Vec<Value>>);

    impl crate::web_search_relay::PlexusToolCall for FixtureSearch {
        fn call(
            &self,
            frame: Vec<u8>,
        ) -> crate::web_search_relay::BoxFuture<
            '_,
            Result<Value, crate::web_search_relay::PlexusCallFailure>,
        > {
            self.1
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&frame).unwrap());
            Box::pin(async { Ok(self.0.clone()) })
        }
    }

    #[tokio::test]
    async fn sidekick_web_search_tool_result_v1_fixtures_render_like_legacy_replies() {
        use crate::sidekick::lanes::web_search::WebSearchBudget;
        use crate::web_search_relay::fixtures;

        let mut result_text = None;
        for (name, bytes) in fixtures::REPLIES {
            let reply: Value = serde_json::from_str(bytes).unwrap();
            let mut rendered_replies = Vec::new();
            for wire_reply in [reply.clone(), fixtures::legacy_reply(&reply)] {
                let mut manager = super::super::tests::runtime();
                Arc::get_mut(&mut manager).unwrap().web_search_plexus =
                    Arc::new(FixtureSearch(wire_reply, Default::default()));
                let _binding = manager.sidekick_web_search.bind(
                    "alfonso:fixture-reader".into(),
                    Arc::new(WebSearchBudget::default()),
                );
                let mut request = json!({
                    "callerSession": "alfonso:fixture-reader",
                    "arguments": {"query": "fixture probe"}
                });
                crate::relay_custody::stamp_origin(
                    &mut request,
                    Some(&subc_protocol::Principal::Reserved {
                        module_id: "broca".into(),
                    }),
                    Some("fixture-reader-search"),
                );
                let rendered = manager
                    .web_search_call(request)
                    .await
                    .unwrap_or_else(|error| panic!("{name}: {error:?}"));
                fixtures::assert_rendered(name, &rendered);
                rendered_replies.push(rendered);
            }
            assert_eq!(rendered_replies[0], rendered_replies[1], "{name}");
            if name == "result.json" {
                result_text = Some(rendered_replies[0].clone());
            } else if name == "legacy-result.json" {
                assert_eq!(Some(&rendered_replies[0]), result_text.as_ref());
            }
        }
    }

    #[tokio::test]
    async fn sidekick_search_fences_clean_arguments_and_redacts_provider_refusals() {
        const ASSERTION: &str = "fixture-probe-sidekick-assertion-7s5Yb";
        const REFUSAL: &str = "fixture-probe-sidekick-refusal-7s5Yb";
        let plexus = Arc::new(FixtureSearch(
            json!({"error":{"code":REFUSAL,"message":REFUSAL}}),
            Default::default(),
        ));
        let mut manager = super::super::tests::runtime();
        Arc::get_mut(&mut manager).unwrap().web_search_plexus = plexus.clone();
        let _binding = manager.sidekick_web_search.bind(
            "alfonso:redaction-reader".into(),
            Arc::new(WebSearchBudget::default()),
        );
        let mut request = json!({"callerSession":"alfonso:redaction-reader",
            "arguments":{"query":"retention", "agent_assertion":ASSERTION}});
        crate::relay_custody::stamp_origin(
            &mut request,
            Some(&subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            }),
            Some("redaction-reader-search"),
        );
        let result = manager.web_search_call(request.clone()).await.unwrap();
        assert_eq!(result["code"], "unknown");
        assert!(!result.to_string().contains(REFUSAL));
        request["arguments"]["agent_assertion"] = json!("fixture-probe-different-assertion");
        assert_eq!(manager.web_search_call(request).await.unwrap(), result);
        let frames = plexus.1.lock().unwrap();
        assert_eq!(frames.len(), 1);
        let id = frames[0]["call_key"]
            .as_str()
            .unwrap()
            .strip_prefix("pf:")
            .unwrap();
        let record = manager.store.relay_record(id).unwrap().unwrap();
        assert_eq!(record.request["arguments"], json!({"query":"retention"}));
        assert_eq!(frames[0]["arguments"], record.request["arguments"]);
        assert!(!record.request.to_string().contains(ASSERTION));
        assert_eq!(record.result, Some(result));
    }

    #[tokio::test]
    async fn sidekick_cleared_search_replay_returns_visible_refusal_without_resending() {
        use crate::sidekick::lanes::web_search::WebSearchBudget;
        let plexus = Arc::new(CountingSearch(AtomicU64::new(0)));
        let mut manager = super::super::tests::runtime();
        Arc::get_mut(&mut manager).unwrap().web_search_plexus = plexus.clone();
        let budget = Arc::new(WebSearchBudget::default());
        let _binding = manager
            .sidekick_web_search
            .bind("alfonso:retained".into(), budget);
        let mut request =
            json!({"callerSession":"alfonso:retained", "arguments":{"query":"retention"}});
        crate::relay_custody::stamp_origin(
            &mut request,
            Some(&subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            }),
            Some("retained-reader-search"),
        );
        let first = manager.web_search_call(request.clone()).await.unwrap();
        assert_eq!(
            manager.web_search_call(request.clone()).await.unwrap(),
            first
        );
        assert_eq!(
            manager
                .store
                .sweep_relay_results(
                    now_ms()
                        + prefrontal_core_store::relay_record::RELAY_RESULT_REPLAY_WINDOW_MS
                        + 1000
                )
                .unwrap(),
            1
        );
        assert_eq!(
            manager.web_search_call(request).await.unwrap(),
            json!({"outcome":"refused", "code":"result_no_longer_held", "text":"result no longer held"})
        );
        assert_eq!(plexus.0.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn sidekick_web_search_seventh_call_across_sessions_is_refused_before_plexus() {
        use crate::sidekick::lanes::web_search::{WebSearchBudget, WebSearchCounts};
        let plexus = Arc::new(CountingSearch(AtomicU64::new(0)));
        let mut manager = super::super::tests::runtime();
        Arc::get_mut(&mut manager).unwrap().web_search_plexus = plexus.clone();
        let budget = Arc::new(WebSearchBudget::default());
        let registry = &manager.sidekick_web_search;
        let part1 = registry.bind("alfonso:part1".into(), budget.clone());
        let part2 = registry.bind("alfonso:part2".into(), budget.clone());
        let provider = crate::fetch_plan::capability::search_fixture();
        let declarations = search_tools(&[provider]);
        assert_eq!(
            declarations
                .iter()
                .find(|tool| tool["name"] == "web_search")
                .unwrap()["module"],
            crate::fetch_plan::plan::CORE_PROVIDER
        );
        assert_eq!(
            declarations
                .iter()
                .find(|tool| tool["name"] == "code_search")
                .unwrap()["module"],
            "public-search-provider"
        );
        let params = |part, query| json!({"callerSession":part,"arguments":{"query":query}});
        let mut calls = Vec::new();
        for i in 0..6 {
            let manager = manager.clone();
            let session = if i % 2 == 0 {
                "alfonso:part1"
            } else {
                "alfonso:part2"
            };
            let args = params(session, format!("documentation {i}"));
            calls.push(tokio::spawn(
                async move { manager.web_search_call(args).await },
            ));
        }
        for call in calls {
            assert!(call.await.unwrap().is_ok());
        }
        assert_eq!(plexus.0.load(Ordering::SeqCst), 6);
        let refusal = manager
            .web_search_call(params("alfonso:part2", "seventh".into()))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "web_search_budget_exhausted");
        assert!(refusal.message.contains("repository tools"));
        assert!(refusal
            .message
            .contains("~/.cargo/registry/src/*/<crate>-<version>/"));
        assert_eq!(
            plexus.0.load(Ordering::SeqCst),
            6,
            "refused calls must not reach Plexus"
        );
        assert_eq!(
            budget.counts(),
            WebSearchCounts {
                calls: 7,
                admitted: 6,
                refused: 1
            }
        );
        drop(part2);
        let continuation = registry.bind("alfonso:part2".into(), budget.clone());
        assert_eq!(
            manager
                .web_search_call(params("alfonso:part2", "continuation".into()))
                .await
                .unwrap_err()
                .code,
            "web_search_budget_exhausted"
        );
        let independent = Arc::new(WebSearchBudget::default());
        let other = registry.bind("alfonso:other-request".into(), independent.clone());
        assert!(manager
            .web_search_call(params("alfonso:other-request", "new request".into()))
            .await
            .is_ok());
        assert_eq!(independent.counts().admitted, 1);
        drop((part1, continuation, other));
        assert!(registry.get("alfonso:part1").is_none());
        assert!(manager
            .web_search_call(params("alfonso:part1", "expired".into()))
            .await
            .is_err());
        assert_eq!(plexus.0.load(Ordering::SeqCst), 7);
    }

    #[test]
    fn reader_search_definitions_are_selected_by_tag_and_keep_provider_bytes() {
        use crate::fetch_plan::capability::{search_fixture, ProviderCatalog};
        let provider = search_fixture();
        let untagged = ProviderCatalog {
            module: "plexus".into(),
            preset: None,
            manifest: crate::fetch_plan::preflight::manifest_from_answer(
                "plexus",
                &json!({"tools":[{"name":"code_search"},{"name":"github_write"}]}),
            )
            .unwrap(),
        };
        {
            let declarations = search_tools(&[provider.clone(), untagged.clone()]);
            assert_eq!(declarations.len(), 2);
            for declaration in declarations {
                let source = provider
                    .manifest
                    .catalog_tools
                    .iter()
                    .find(|tool| tool["name"] == declaration["name"])
                    .unwrap();
                let definition = json!({"name":declaration["name"],"description":declaration["description"],"schema":declaration["input_schema"]});
                let expected = json!({"name":source["name"],"description":source["description"],"schema":source["input_schema"]});
                assert_eq!(
                    crate::fetch_plan::plan::jcs_digest(&definition).unwrap(),
                    crate::fetch_plan::plan::jcs_digest(&expected).unwrap()
                );
                assert_eq!(
                    declaration["module"],
                    if source["name"] == "web_search" {
                        crate::fetch_plan::plan::CORE_PROVIDER
                    } else {
                        "public-search-provider"
                    }
                );
            }
        }
        assert!(search_tools(&[]).is_empty());
    }
}

#[cfg(test)]
#[path = "sidekick_lanes_runtime/core_reader_tests.rs"]
mod core_reader_tests;
