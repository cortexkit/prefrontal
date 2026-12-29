use crate::llm_runner_consumer::service_items::json_status_code;
use crate::routing_wire::RouteOutcome;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry;
use crate::task_lifecycle::work_session_items::sanitize_broca_text;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::worker_liveness::service_items::TRANSPORT_AUTO_RESUME_MAX;
use prefrontal_core::failure_detail::render_failure_detail;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::json;
use serde_json::Value;

/// Phrases providers emit when a model cannot accept work right now (not quota,
/// not a generic failure). Matched case-insensitively as substrings.
pub const CAPACITY_CLASS_PHRASES: &[&str] = &[
    "at capacity",
    "overloaded",
    "try again in a few minutes",
    "temporarily unavailable",
    "service unavailable",
];

const BROCA_PROVIDER_RETRY_DELAYS_MS: [i64; 4] = [15_000, 60_000, 240_000, 600_000];
/// How many quick retries a short disturbance gets. After them the provider counts as out, and
/// the worker goes on at the outage's slower pace.
pub const BROCA_PROVIDER_RETRY_MAX: u32 = BROCA_PROVIDER_RETRY_DELAYS_MS.len() as u32;
/// The waits during an outage. The last one repeats.
const BROCA_PROVIDER_OUTAGE_DELAYS_MS: [i64; 3] = [10 * 60_000, 20 * 60_000, 30 * 60_000];
/// How long a worker outlives an outage, counted from its first failed run and without the time
/// that the computer slept.
pub const BROCA_PROVIDER_OUTAGE_LIMIT_MS: i64 = 6 * 60 * 60_000;

pub(super) const MODEL_DEPRECATED: &str = "ModelDeprecated";

/// Provider codes that mean the vendor refused the request or withdrew the model.
/// Account and quota conditions (`account_limit_exhausted`, the account-wait
/// codes, billing walls) are deliberately absent: they say nothing about
/// whether the route can serve the request once an account is free.
pub const MODEL_REFUSAL_PROVIDER_CODES: &[&str] =
    &["request_invalid", "invalid_request", MODEL_DEPRECATED];

/// Identify a permanent model-side refusal. HTTP 410 identifies a withdrawn
/// model only when the provider did not send a code.
pub fn model_side_refusal_code(error: &Value) -> Option<&str> {
    if error.get("class").and_then(Value::as_str) != Some("permanent") {
        return None;
    }
    let status = error.get("status").and_then(Value::as_u64);
    match error
        .get("provider_code")
        .or_else(|| error.get("providerCode"))
    {
        Some(code) if !code.is_null() => code.as_str().filter(|code| {
            MODEL_REFUSAL_PROVIDER_CODES.contains(code)
                || (*code == "provider_error" && status == Some(400))
        }),
        _ if status == Some(410) => Some(MODEL_DEPRECATED),
        _ => None,
    }
}

/// The route an ended execution's last run was refused on, when the execution
/// failed on that refusal. An execution that was cancelled, or revived and then
/// ended some other way, reports none.
pub fn model_refusal_route(task: &ManagerTaskRecord) -> Option<String> {
    if task.terminal_reason.as_deref() != Some("session_error") {
        return None;
    }
    let refusal = broca_provider_retry(task).terminal_model_refusal?;
    (parse_llm_runner_run_state(task).status_run_id() == Some(refusal.run_id.as_str()))
        .then_some(refusal.route_key)
}

pub fn broca_provider_retry_delay_ms(error: &Value, retries_already_scheduled: u32) -> i64 {
    let hinted_secs = error["retry_after_secs"].as_f64();
    let outage_step = retries_already_scheduled.checked_sub(BROCA_PROVIDER_RETRY_MAX);
    // A transient routing refusal happens before any request reaches a provider.
    // Honor Broca's explicit immediate retry without applying provider backoff, but only while
    // the retries are few: repeated for hours, it would be a busy loop.
    if outage_step.is_none()
        && hinted_secs == Some(0.0)
        && error["provider_code"].as_str() == Some("routing_unavailable")
        && error["class"].as_str() == Some("transient")
    {
        return 0;
    }
    let scheduled = match outage_step {
        None => BROCA_PROVIDER_RETRY_DELAYS_MS[retries_already_scheduled as usize],
        Some(step) => {
            BROCA_PROVIDER_OUTAGE_DELAYS_MS
                [(step as usize).min(BROCA_PROVIDER_OUTAGE_DELAYS_MS.len() - 1)]
        }
    };
    let hinted = hinted_secs
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
        .map(|seconds| (seconds * 1_000.0).ceil() as i64)
        .unwrap_or_default();
    scheduled.max(hinted)
}

pub fn broca_provider_error_message(task: &ManagerTaskRecord, run: &str, error: &Value) -> String {
    crate::task_lifecycle::broca_provider_retry::BrocaProviderError::from_wire(error)
        .message(task, run)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryableSessionErrorClass {
    Capacity,
    TransportTransient,
    /// OpenAI ended the response stream after part of it was shown; see
    /// [`OPENAI_STREAM_CUT_SESSION_ERROR`].
    StreamCut,
}

impl RetryableSessionErrorClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Capacity => "capacity",
            Self::TransportTransient => "transport-transient",
            Self::StreamCut => "openai-stream-cut",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        match value {
            "capacity" => Some(Self::Capacity),
            "transport-transient" => Some(Self::TransportTransient),
            "openai-stream-cut" => Some(Self::StreamCut),
            _ => None,
        }
    }

    pub fn max_auto_resumes(self) -> i64 {
        match self {
            Self::Capacity => CAPACITY_AUTO_RESUME_MAX,
            Self::TransportTransient => TRANSPORT_AUTO_RESUME_MAX,
            Self::StreamCut => STREAM_CUT_AUTO_RESUME_MAX,
        }
    }

    pub fn prompt_reason(self) -> &'static str {
        match self {
            Self::Capacity => "capacity-resume",
            Self::TransportTransient => "transport-resume",
            Self::StreamCut => "stream-cut-resume",
        }
    }
}

/// These producer spellings identify transport-transient failures (case aside):
/// `WebSocket closed before response.completed (code 1006:
/// socket closed)`, `idle timeout waiting for websocket`, `stream reset`,
/// `unexpected EOF`, `Connection refused (os error 61)`, and `ECONNREFUSED`.
/// Keep this list narrow: unmatched text is a deterministic failure, not a retry candidate.
pub const TRANSPORT_TRANSIENT_PHRASES: &[&str] = &[
    "idle timeout waiting for websocket",
    "stream reset",
    "unexpected eof",
    "eof before response.completed",
    "connection refused",
    "econnrefused",
    // The daemon replacing a module under a worker's tool call, in the shapes the
    // subc client prints: `module endpoint for route channel N is reloading`,
    // `module_id 'x' is reloading`, `route closed by subc (GOODBYE)`. A core
    // deploy produced the first one and a healthy worker terminalized as
    // session_error before any revival arm read it.
    "is reloading",
    "module_reloading",
    "module_warming",
    "route closed by subc (goodbye)",
    // A host auth plugin's state-file lease lapsing under SessionPrompt.getModel
    // (antigravity-auth: `FileLockOwnershipError: file lock ... has expired`),
    // raised on a session whose model is not even that provider's because the
    // plugin's hook runs for every model resolution. The next resolution takes
    // a fresh lease, so a healthy worker must not end on it.
    "filelockownershiperror",
    // An OpenAI gateway reply, "The access_programs parameter is not enabled
    // for this organization", that names a parameter nothing here sends. It
    // reads like a permission refusal but is transient: the same request goes
    // through when it is sent again. The retry budget bounds it like the rest.
    "access_programs parameter is not enabled",
];

/// Retry-safe WebSocket closure codes: peer departure, absent close frame, abnormal
/// close, server fault/restart/overload, and bad gateway. Protocol, policy, payload,
/// and message-size close codes deliberately fail through.
pub const TRANSPORT_TRANSIENT_WEBSOCKET_CLOSE_CODES: &[&str] =
    &["1001", "1005", "1006", "1011", "1012", "1013", "1014"];

/// Deterministic producer vocabulary overrides transport-looking substrings. For example,
/// a schema refusal that quotes `unexpected EOF` must remain a visible failure.
pub const DETERMINISTIC_SESSION_ERROR_PHRASES: &[&str] = &[
    "access to model denied",
    "entitlement",
    "permission denied",
    "not permitted",
    "not authorized",
    "unauthorized",
    "forbidden",
    "schema",
    "harness",
];

/// How many times `update_progress_with_retry` re-reads a task row after losing its
/// compare-and-set to a concurrent writer before giving up.
pub const PROGRESS_CAS_ATTEMPTS: usize = 3;

/// What one fresh read of a task row decides for `update_progress_with_retry`.
pub enum ProgressEdit<T> {
    /// Compare-and-set this update against the row just read; on success return `T`.
    Write(TaskStateUpdate, T),
    /// Write nothing and return `T`.
    Done(T),
}

impl<T> ProgressEdit<T> {
    /// The common case: replace only `progress_json`.
    pub fn progress(progress: String, value: T) -> Self {
        Self::Write(
            TaskStateUpdate {
                progress_json: Some(progress),
                ..Default::default()
            },
            value,
        )
    }
}

/// How a retryable session error's resume schedule was settled against the latest task row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryableResumeWrite {
    /// This drain recorded the schedule.
    Scheduled,
    /// A concurrent drain had already scheduled this same error.
    AlreadyHandled,
    /// Concurrent resumes used up this class's budget, so the task fails instead.
    Exhausted,
}

/// The terminal error for a task whose retryable session errors used up their auto-resumes.
pub fn retryable_session_error_exhausted_message(
    class: RetryableSessionErrorClass,
    error_text: &str,
) -> String {
    match class {
        RetryableSessionErrorClass::Capacity => {
            let marker = capacity_auto_resume_exhausted_marker(class.max_auto_resumes());
            format!("{error_text} {marker}")
        }
        RetryableSessionErrorClass::TransportTransient => format!(
            "auto-resumed {TRANSPORT_AUTO_RESUME_MAX}x on transport errors before failing (last: {error_text})"
        ),
        RetryableSessionErrorClass::StreamCut => format!(
            "stream_cut_resume_limit: auto-resumed {STREAM_CUT_AUTO_RESUME_MAX}x in this run after the provider cut the response stream before failing (last: {error_text})"
        ),
    }
}

/// Durable retry bookkeeping stored on the task row under
/// `progress_json.sessionErrorAutoResume`. The reader migrates the short-lived
/// `capacityClass` shape so an upgrade cannot reset an in-flight capacity bound.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionErrorAutoResumeState {
    pub capacity_auto_resumes: i64,
    pub transport_auto_resumes: i64,
    /// Stream-cut resumes delivered in the run named by `stream_cut_run_anchor`. The cap is
    /// per run, so reviving the task into a new run starts the count again.
    pub stream_cut_auto_resumes: i64,
    /// The run anchor (`started_at`, else `time_created`) the stream-cut count belongs to.
    pub stream_cut_run_anchor: Option<i64>,
    /// When the latest stream-cut continuation prompt was delivered. A later cut with no
    /// worker output after this instant means the resume achieved nothing.
    pub stream_cut_resumed_at: Option<i64>,
    /// Worktree HEAD before the last continuation, so a new commit also counts as progress.
    pub stream_cut_resumed_head: Option<String>,
    pub resume_at: Option<i64>,
    pub landed_at: Option<i64>,
    pub handled_error: Option<String>,
    pub handled_at: Option<i64>,
    pub pending_runner_failure: Option<Value>,
    pub scheduled_class: Option<RetryableSessionErrorClass>,
    /// The scheduled continuation is for a named response deadline, not an ordinary cut.
    pub response_deadline: bool,
}

impl SessionErrorAutoResumeState {
    pub fn auto_resumes_for(&self, class: RetryableSessionErrorClass) -> i64 {
        match class {
            RetryableSessionErrorClass::Capacity => self.capacity_auto_resumes,
            RetryableSessionErrorClass::TransportTransient => self.transport_auto_resumes,
            RetryableSessionErrorClass::StreamCut => self.stream_cut_auto_resumes,
        }
    }

    pub fn increment_auto_resumes(&mut self, class: RetryableSessionErrorClass) -> i64 {
        let counter = match class {
            RetryableSessionErrorClass::Capacity => &mut self.capacity_auto_resumes,
            RetryableSessionErrorClass::TransportTransient => &mut self.transport_auto_resumes,
            RetryableSessionErrorClass::StreamCut => &mut self.stream_cut_auto_resumes,
        };
        *counter += 1;
        *counter
    }

    /// Forget stream-cut bookkeeping recorded for an earlier run of the task.
    pub fn scope_stream_cuts_to_run(&mut self, run_anchor: i64) {
        if self.stream_cut_run_anchor != Some(run_anchor) {
            self.stream_cut_auto_resumes = 0;
            self.stream_cut_resumed_at = None;
            self.stream_cut_resumed_head = None;
            self.stream_cut_run_anchor = Some(run_anchor);
        }
    }
}

/// Whether the worker produced anything after `since`: an assistant step that finished
/// without an error, a tool call that completed (even inside a step that was later cut),
/// or a tool result. The errored step of a stream cut alone is not progress.
pub fn worker_progressed_since(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    since: i64,
) -> bool {
    use prefrontal_core::manager::canonical::{CanonicalPart, ToolCallState};
    messages
        .iter()
        .filter(|message| !message.is_compaction && message.created_at > since)
        .any(|message| match message.role.as_str() {
            "assistant" => {
                (message.error.is_none() && !message.parts.is_empty())
                    || message.parts.iter().any(|part| {
                        matches!(
                            part,
                            CanonicalPart::ToolCall {
                                state: Some(ToolCallState::Completed),
                                ..
                            }
                        )
                    })
            }
            "tool" => !message.parts.is_empty(),
            _ => false,
        })
}

/// Text alone can repeat indefinitely after a cut. Only a finished tool or a tool result
/// proves the continuation performed work; commits are checked separately against Git.
pub fn worker_tool_progress_since(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    since: i64,
) -> bool {
    worker_executed_tool_call(
        &messages
            .iter()
            .filter(|message| message.created_at > since)
            .cloned()
            .collect::<Vec<_>>(),
    )
}

/// Whether `text` is a provider capacity refusal rather than a generic session error.
/// Conservative: only capacity-retry language and structured 503/529 markers. Rate-limit
/// and quota text stay on their own paths and must not auto-resume here.
pub fn is_capacity_class_error(text: &str) -> bool {
    let lower = text.to_lowercase();
    if CAPACITY_CLASS_PHRASES
        .iter()
        .any(|phrase| lower.contains(phrase))
    {
        return true;
    }
    if let Ok(value) = serde_json::from_str::<Value>(text) {
        if json_has_capacity_http_status(&value) {
            return true;
        }
    }
    contains_bounded_status_code(&lower, "503") || contains_bounded_status_code(&lower, "529")
}

pub fn is_deterministic_session_error(text: &str) -> bool {
    let lower = text.to_lowercase();
    DETERMINISTIC_SESSION_ERROR_PHRASES
        .iter()
        .any(|phrase| lower.contains(phrase))
}

pub fn is_transport_transient_session_error(text: &str) -> bool {
    let lower = text.to_lowercase();
    if is_deterministic_session_error(&lower) {
        return false;
    }

    if lower.contains("websocket closed before response.completed") {
        return TRANSPORT_TRANSIENT_WEBSOCKET_CLOSE_CODES
            .iter()
            .any(|code| contains_bounded_status_code(&lower, code));
    }

    TRANSPORT_TRANSIENT_PHRASES
        .iter()
        .any(|phrase| lower.contains(phrase))
}

/// How many times a launch may abandon a route the host could not resolve
/// before the task is failed. Each attempt excludes the route that just
/// failed and asks routing for the next candidate.
pub const MODEL_RESOLUTION_RESELECT_MAX: i64 = 3;

pub const UNRESOLVED_MODEL_CONTINUATION_PROMPT: &str = "The host could not resolve the model selected for this task before any work started. Continue the same task on the model named in this prompt.";

/// The prompt that restarts a Broca worker on the next route after the provider's quota ran
/// out before any tool call ran. The brief is already in the session's conversation, and
/// the send itself carries the new model.
pub const QUOTA_EXHAUSTED_CONTINUATION_PROMPT: &str = "The provider's quota ran out on the model first selected for this task before any tool call ran, so nothing has been done yet. Start the task from the brief above; this turn runs on a different model.";

/// The prompt that restarts a Broca worker on another provider after the first one's
/// account ran out of credit before any tool call ran.
pub const BILLING_WALL_CONTINUATION_PROMPT: &str = "The provider first selected for this task is out of credit, and that refusal came before any tool call ran, so nothing has been done yet. Start the task from the brief above; this turn runs on a different provider.";

/// The billing wall's bounded re-probe horizon in seconds, as routing's decision
/// outcome and the task's failure record carry it.
pub const BILLING_WALL_REPROBE_SECS: u64 =
    (prefrontal_core::manager::rate_limit::BILLING_WALL_REPROBE_MS / 1_000) as u64;

/// The provider code an item-scoped exclusion records for a billing wall, whichever
/// spelling Broca sent (`billing_exhausted` or the legacy `insufficient_quota`).
pub const BILLING_WALL_EXCLUSION_CODE: &str = crate::llm_runner_consumer::BILLING_EXHAUSTED;

/// Key in a task's routing record listing every launch-time route switch, oldest first:
/// `{from, to, reason, at, run?}`. The completion notice and `work show` render it.
pub const ROUTE_SWITCHES_KEY: &str = "routeSwitches";

/// progress_json key recording that a Broca worker failed on an exhausted provider quota
/// after it had started work, with the reset time, while its session stays resumable.
pub const BROCA_QUOTA_EXHAUSTED_KEY: &str = "brocaQuotaExhausted";

/// progress_json key naming the Broca run whose billing wall (account out of credit) was
/// already reported to routing, so a second observation of that run does not count it
/// again.
pub const BROCA_BILLING_WALL_KEY: &str = "brocaBillingWall";

/// What reading Broca's own account of a worker's session error decided.
pub enum BrocaSessionErrorOutcome {
    /// Not a Broca quota failure: continue down the generic path with this error text
    /// (Broca's class and message when the stream said only "run finished with reason").
    Continue {
        error: Option<String>,
        class: Option<RetryableSessionErrorClass>,
        response_deadline: bool,
        run_failure: Option<Box<super::run_failure::RunFailure>>,
    },
    /// Handled here: rerouted, or failed as resumable (`terminal` says which).
    Handled { terminal: bool },
}

/// One launch-time route refusal: what routing hears, what the next route is told, and how
/// the switch is recorded.
pub struct LaunchRouteRefusal {
    pub route_outcome: RouteOutcome,
    pub routing_summary: String,
    pub continuation_prompt: String,
    pub switch_reason: String,
    /// The Broca run abandoned by the switch, so a later observation of the same failed run
    /// is recognized as already handled.
    pub failed_run: Option<String>,
    pub prompt_id_prefix: &'static str,
    /// A provider the next selection must avoid for this task, as an exclusion spec next
    /// to the failed route key: set when the provider's account is out of credit, so no
    /// model on that provider can serve the switch.
    pub exclude_provider: Option<String>,
}

/// Every launch-time route switch recorded on the task's routing record.
pub fn route_switches(task: &ManagerTaskRecord) -> Vec<Value> {
    task.routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|routing| {
            routing
                .get(ROUTE_SWITCHES_KEY)
                .and_then(Value::as_array)
                .cloned()
        })
        .unwrap_or_default()
}

/// Whether a route switch already abandoned Broca run `run`.
pub fn route_switch_left_run(task: &ManagerTaskRecord, run: &str) -> bool {
    route_switches(task)
        .iter()
        .any(|switch| switch.get("run").and_then(Value::as_str) == Some(run))
}

/// One sentence per recorded route switch: "Route switched from A to B: <reason>."
pub fn route_switch_lines(task: &ManagerTaskRecord) -> Vec<String> {
    route_switches(task)
        .iter()
        .map(|switch| {
            let from = switch
                .get("from")
                .and_then(Value::as_str)
                .unwrap_or("an unrecorded route");
            let to = switch
                .get("to")
                .and_then(Value::as_str)
                .unwrap_or("an unrecorded route");
            match switch
                .get("reason")
                .and_then(Value::as_str)
                .filter(|r| !r.is_empty())
            {
                Some(reason) => format!("Route switched from {from} to {to}: {reason}."),
                None => format!("Route switched from {from} to {to}."),
            }
        })
        .collect()
}

/// Whether any tool call of the worker has executed: a tool result, or a tool call the
/// harness marked finished. A tool call the model only asked for has not run.
pub fn worker_executed_tool_call(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
) -> bool {
    use prefrontal_core::manager::canonical::CanonicalPart;
    messages
        .iter()
        .filter(|message| !message.is_compaction)
        .any(|message| {
            (message.role == "tool" && !message.parts.is_empty())
                || message.parts.iter().any(|part| match part {
                    CanonicalPart::ToolResult { .. } => true,
                    CanonicalPart::ToolCall {
                        state: Some(state), ..
                    } => state.is_finished(),
                    _ => false,
                })
        })
}

/// The resumable Broca quota failure recorded on the task, if any.
pub fn broca_quota_record(task: &ManagerTaskRecord) -> Option<Value> {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    broca_quota_record_from(task, progress.as_ref())
}

pub(crate) fn broca_quota_record_from(
    task: &ManagerTaskRecord,
    progress: Option<&Value>,
) -> Option<Value> {
    progress
        .and_then(|progress| progress.get(BROCA_QUOTA_EXHAUSTED_KEY).cloned())
        .filter(Value::is_object)
        .filter(|record| {
            !record["run"].as_str().is_some_and(|run| {
                parse_llm_runner_run_state(task)
                    .status_run_id()
                    .is_some_and(|latest| latest != run)
            })
        })
}

pub(crate) fn broca_quota_observation(task: &ManagerTaskRecord) -> Option<Value> {
    task.progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|progress| progress.get(BROCA_QUOTA_EXHAUSTED_KEY).cloned())
        .filter(Value::is_object)
}

/// The last error of a Broca worker that hit its provider's quota after starting work. The
/// reset time and the way back come first: agent-facing renderings cut long details.
pub fn broca_quota_last_error(
    run: &str,
    route: Option<&str>,
    quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
    now: i64,
) -> String {
    let route = route
        .map(|route| format!(" on {route}"))
        .unwrap_or_default();
    let mut text = format!(
        "provider quota exhausted{route} in runner run {run}; it resets {}; the session is kept and work(prompt) resumes it",
        quota.reset_phrase(now)
    );
    let detail = quota.describe();
    if !detail.is_empty() {
        text.push_str(&format!(" ({})", sanitize_broca_text(&detail)));
    }
    text
}

/// The last error of a Broca worker whose provider ran out of credit after it started
/// work. There is no reset to wait for, and resuming the session would ask the same
/// provider again, so the way forward is a retry of the work item, which excludes it.
pub fn broca_billing_wall_last_error(
    run: &str,
    route: Option<&str>,
    provider: Option<&str>,
    quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
) -> String {
    let route = route
        .map(|route| format!(" on {route}"))
        .unwrap_or_default();
    let provider = provider.unwrap_or("the provider");
    let mut text = format!(
        "provider out of credit (billing wall){route} in runner run {run}: {provider} has no credit left and no reset is coming; routing walls {provider}, and a retry of this work item runs on a different provider"
    );
    let detail = quota.describe();
    if !detail.is_empty() {
        text.push_str(&format!(" ({})", sanitize_broca_text(&detail)));
    }
    text
}

/// Recovery advice for a Broca worker whose quota ran out after it started: the session is
/// kept, so a follow-up prompt continues it rather than a relaunch starting over.
pub fn broca_quota_recovery_advice(record: &Value, last_error: Option<&str>) -> String {
    if let Some(advice) = super::pinned_quota::pinned_quota_advice(record) {
        return advice;
    }
    if record["billingWall"] == true {
        let provider = record["provider"].as_str().unwrap_or("the provider");
        return format!("{provider} is out of credit: a billing wall, not a quota reset, so waiting or resuming this session on it fails the same way. Routing walls {provider} and this work item excludes it; retry with work(action=\"run\") on the same item and the retry selects a different provider. Inspect the task branch with work(show) first; any commits on it are kept.");
    }
    let retained = "The worker's session, worktree and uncommitted progress are intact. Resume it with work(prompt) on this task, not a relaunch from scratch";
    if last_error.is_some_and(|error| error.starts_with("account continuations exhausted:")) {
        return format!("{retained}, after inspecting routing's account admissions. Core exhausted its shared hourly continuation allowance and stopped automatic retries; do not discard the progress or immediately relaunch into the same account loop.");
    }
    if last_error.is_some_and(|error| {
        error.contains("account_pool_exhausted") || error.contains("account_pool_reserve_limited")
    }) {
        return format!("{retained}, after routing's pool retry time shown in the error. Routing could not admit any eligible account; this is an all-accounts wall, not just the previous account's reset. The continuation keeps the same model and work done so far.");
    }
    if last_error.is_some_and(|error| error.contains("account_hold")) {
        return format!("{retained}, at routing's short-hold retry time shown in the error. The allocator requested a hold; this is not a provider-wide quota wall. The continuation keeps the same model and work done so far.");
    }
    if record["sameAccountRepeat"] == true {
        let account = record["accountRef"]
            .as_str()
            .unwrap_or("the previous run's account");
        return format!("{retained}, at the recorded account retry time. Routing admitted exhausted account {account} twice in a row, so core stopped immediate continuations and used routing's account reset or a bounded re-probe. This does not establish a provider-wide wall. The continuation keeps the same model and work done so far.");
    }
    if record["accountScoped"] == true {
        let account = record["accountRef"]
            .as_str()
            .unwrap_or("the previous run's account");
        return format!("{retained} now. Only account {account} was exhausted, not the provider or model. A fresh admission asks routing for a healthy sibling account; do not wait for this one account's reset. If routing refuses the entire pool, use its pool retry time instead. The continuation keeps the same model and work done so far.");
    }
    if record["routingWait"]["reason"] == "account_limit_exhausted" {
        return format!("{retained}, using the recorded account reset or bounded re-probe time in the error. The runner did not identify the exhausted account, so neither a healthy sibling nor a provider-wide wall has been established. The continuation keeps the same model and work done so far.");
    }
    let reset = record
        .get("resetsAt")
        .and_then(Value::as_str)
        .map(|at| format!(" at {at}, the earliest time the provider or routing allows another try"))
        .unwrap_or_else(|| " once the provider's quota has reset".to_string());
    format!(
        "{retained}{reset}; this is a provider-wide quota wall. It continues on the same model with the work done so far."
    )
}

/// True when a host session error is the model lookup failing, rather than a
/// later turn dying for some other reason. The interrupt wording is what
/// Cause.squash emits when the lookup fiber is interrupted with no typed
/// error; "Model not found" is the typed miss from the same lookup.
pub fn is_unresolved_model_session_error(text: &str) -> bool {
    let lookup_failed = text.contains("SessionPrompt.getModel")
        && (text.contains("All fibers interrupted without error")
            || text.contains("Model not found")
            || text.contains("ModelNotFound")
            || text.contains("ProviderModelNotFound"));
    lookup_failed || text.contains("Model not found:") || text.contains("no such model:")
}

pub fn model_resolution_reselect_attempts(task: &ManagerTaskRecord) -> i64 {
    task.routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|routing| routing.get("reselectAttempts").and_then(Value::as_i64))
        .unwrap_or(0)
}

/// A parent follow-up may ask routing for another model only while the stored
/// error is still an unresolved lookup and the exclusion budget remains.
pub fn unresolved_model_route_can_reselect(task: &ManagerTaskRecord) -> bool {
    task.last_error
        .as_deref()
        .is_some_and(is_unresolved_model_session_error)
        && model_resolution_reselect_attempts(task) < MODEL_RESOLUTION_RESELECT_MAX
}

/// First host frame that names a method, without the bunfs directory. Minified
/// single-token frames (`Gm`) are skipped so the wake names SessionPrompt.getModel
/// rather than the squash helper.
pub fn session_error_frame_locator(raw: &str) -> Option<String> {
    for line in raw.lines() {
        let Some(frame) = line.trim().strip_prefix("at ") else {
            continue;
        };
        let Some((name, rest)) = frame.split_once(" (") else {
            continue;
        };
        let name = name.trim();
        if name.is_empty() || name == "<anonymous>" || name == "native" || !name.contains('.') {
            continue;
        }
        let location = rest
            .trim_end_matches(')')
            .rsplit('/')
            .next()
            .unwrap_or(rest)
            .trim_end_matches(')');
        if location.is_empty() {
            return Some(name.to_string());
        }
        return Some(format!("{name} ({location})"));
    }
    None
}

/// Agent-facing failure text. Model-lookup failures keep the error sentence,
/// the lookup frame, and the route. Every other failure stays stack-stripped.
pub fn notice_failure_detail(raw: &str, route_key: Option<&str>) -> String {
    // Preparation failures are already bounded and redact command assignments at their source.
    // Preserve their exact text so the parent wake matches the launch reply instead of hiding its tail.
    if ["command `", "setup command "].iter().any(|step| {
        raw.strip_prefix("worktree_prepare_failed: ")
            .is_some_and(|rest| rest.starts_with(step))
    }) {
        return raw.to_string();
    }

    let mut rendered = render_failure_detail(raw);
    if is_unresolved_model_session_error(raw) {
        if let Some(locator) = session_error_frame_locator(raw) {
            if !rendered.contains("SessionPrompt.getModel") {
                rendered = format!("{rendered} at {locator}");
            }
        }
        if let Some(route) =
            route_key.filter(|route| !route.is_empty() && !rendered.contains(route))
        {
            rendered = format!("{rendered}; route {route}");
        }
    }
    if rendered.chars().count()
        <= prefrontal_core::failure_detail::MAX_RENDERED_FAILURE_DETAIL_CHARS
    {
        rendered
    } else {
        render_failure_detail(raw)
    }
}

pub fn classify_retryable_session_error(text: &str) -> Option<RetryableSessionErrorClass> {
    // Exact equality only: this is a fixed sentence, and loosening it to a substring would
    // start auto-resuming unrelated errors that merely quote part of it.
    if text == OPENAI_STREAM_CUT_SESSION_ERROR {
        return Some(RetryableSessionErrorClass::StreamCut);
    }
    if is_deterministic_session_error(text) {
        return None;
    }
    if is_capacity_class_error(text) {
        Some(RetryableSessionErrorClass::Capacity)
    } else if is_transport_transient_session_error(text) {
        Some(RetryableSessionErrorClass::TransportTransient)
    } else {
        None
    }
}

pub fn json_has_capacity_http_status(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            for key in [
                "status",
                "status_code",
                "statusCode",
                "http_status",
                "httpStatus",
            ] {
                if let Some(code) = map.get(key).and_then(json_status_code) {
                    if code == 503 || code == 529 {
                        return true;
                    }
                }
            }
            map.values().any(json_has_capacity_http_status)
        }
        Value::Array(items) => items.iter().any(json_has_capacity_http_status),
        _ => false,
    }
}

/// True when `code` appears as its own token (not as digits inside a larger number).
pub fn contains_bounded_status_code(text: &str, code: &str) -> bool {
    let mut rest = text;
    while let Some(idx) = rest.find(code) {
        let before_ok = rest[..idx]
            .chars()
            .last()
            .is_none_or(|c| !c.is_ascii_digit());
        let after_ok = rest[idx + code.len()..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_ascii_digit());
        if before_ok && after_ok {
            return true;
        }
        rest = &rest[idx + code.len()..];
    }
    false
}

pub fn session_error_auto_resume_backoff_ms(
    class: RetryableSessionErrorClass,
    task_id: &str,
    error: &str,
    auto_resumes_after: i64,
) -> i64 {
    match class {
        RetryableSessionErrorClass::Capacity => match auto_resumes_after {
            1 => CAPACITY_AUTO_RESUME_BACKOFF_MS[0],
            _ => CAPACITY_AUTO_RESUME_BACKOFF_MS[1],
        },
        RetryableSessionErrorClass::TransportTransient => {
            let seed = format!("{task_id}\0{auto_resumes_after}\0{error}");
            let digest = blake3::hash(seed.as_bytes());
            let mut bytes = [0_u8; 8];
            bytes.copy_from_slice(&digest.as_bytes()[..8]);
            let spread = (TRANSPORT_AUTO_RESUME_BACKOFF_MAX_MS
                - TRANSPORT_AUTO_RESUME_BACKOFF_MIN_MS
                + 1) as u64;
            TRANSPORT_AUTO_RESUME_BACKOFF_MIN_MS + (u64::from_le_bytes(bytes) % spread) as i64
        }
        RetryableSessionErrorClass::StreamCut => STREAM_CUT_AUTO_RESUME_BACKOFF_MS,
    }
}

pub fn session_error_auto_resume_state(progress_json: Option<&str>) -> SessionErrorAutoResumeState {
    let Some(raw) = progress_json.filter(|s| !s.is_empty()) else {
        return SessionErrorAutoResumeState::default();
    };
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return SessionErrorAutoResumeState::default();
    };
    if let Some(class) = value.get("sessionErrorAutoResume") {
        return SessionErrorAutoResumeState {
            capacity_auto_resumes: class
                .get("capacityAutoResumes")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            transport_auto_resumes: class
                .get("transportAutoResumes")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            stream_cut_auto_resumes: class
                .get("streamCutAutoResumes")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            stream_cut_run_anchor: class.get("streamCutRunAnchor").and_then(Value::as_i64),
            stream_cut_resumed_at: class.get("streamCutResumedAt").and_then(Value::as_i64),
            stream_cut_resumed_head: class
                .get("streamCutResumedHead")
                .and_then(Value::as_str)
                .map(str::to_string),
            response_deadline: class
                .get("responseDeadline")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            resume_at: class.get("resumeAt").and_then(Value::as_i64),
            landed_at: class.get("landedAt").and_then(Value::as_i64),
            handled_error: class
                .get("handledError")
                .and_then(Value::as_str)
                .map(str::to_string),
            handled_at: class.get("handledAt").and_then(Value::as_i64),
            pending_runner_failure: class.get("pendingRunnerFailure").cloned(),
            scheduled_class: class
                .get("scheduledClass")
                .and_then(Value::as_str)
                .and_then(RetryableSessionErrorClass::from_str),
        };
    }

    let Some(class) = value.get("capacityClass") else {
        return SessionErrorAutoResumeState::default();
    };
    let resume_at = class.get("resumeAt").and_then(Value::as_i64);
    SessionErrorAutoResumeState {
        capacity_auto_resumes: class
            .get("autoResumes")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        transport_auto_resumes: 0,
        stream_cut_auto_resumes: 0,
        stream_cut_run_anchor: None,
        stream_cut_resumed_at: None,
        stream_cut_resumed_head: None,
        resume_at,
        landed_at: None,
        handled_error: class
            .get("handledError")
            .and_then(Value::as_str)
            .map(str::to_string),
        handled_at: None,
        pending_runner_failure: None,
        scheduled_class: resume_at.map(|_| RetryableSessionErrorClass::Capacity),
        response_deadline: false,
    }
}

pub fn write_session_error_auto_resume_state(
    progress_json: Option<&str>,
    state: &SessionErrorAutoResumeState,
) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut class = serde_json::Map::new();
    class.insert(
        "capacityAutoResumes".into(),
        json!(state.capacity_auto_resumes),
    );
    class.insert(
        "transportAutoResumes".into(),
        json!(state.transport_auto_resumes),
    );
    if state.stream_cut_auto_resumes != 0 || state.stream_cut_run_anchor.is_some() {
        class.insert(
            "streamCutAutoResumes".into(),
            json!(state.stream_cut_auto_resumes),
        );
    }
    if let Some(anchor) = state.stream_cut_run_anchor {
        class.insert("streamCutRunAnchor".into(), json!(anchor));
    }
    if let Some(at) = state.stream_cut_resumed_at {
        class.insert("streamCutResumedAt".into(), json!(at));
    }
    if let Some(head) = state.stream_cut_resumed_head.as_deref() {
        class.insert("streamCutResumedHead".into(), json!(head));
    }
    if let Some(at) = state.resume_at {
        class.insert("resumeAt".into(), json!(at));
    }
    if let Some(at) = state.landed_at {
        class.insert("landedAt".into(), json!(at));
    }
    if let Some(error) = state.handled_error.as_deref() {
        class.insert("handledError".into(), json!(error));
    }
    if let Some(at) = state.handled_at {
        class.insert("handledAt".into(), json!(at));
    }
    if let Some(failure) = &state.pending_runner_failure {
        class.insert("pendingRunnerFailure".into(), failure.clone());
    }
    if let Some(scheduled_class) = state.scheduled_class {
        class.insert("scheduledClass".into(), json!(scheduled_class.as_str()));
    }
    if state.response_deadline {
        class.insert("responseDeadline".into(), json!(true));
    }
    root.remove("capacityClass");
    root.insert("sessionErrorAutoResume".into(), Value::Object(class));
    Value::Object(root).to_string()
}

/// A suspect provider must have held its route-strike suspicion this long before the suspect
/// re-home may move its work: a daemon/module reconnect blip can take 3 strikes in seconds, and
/// ownership must never shuffle on evidence that a healthy provider erases within a minute.

/// Minimum suspicion age for retiring a workless provider whose lease has expired.
/// The dead-owner pass only marks a corpse gone after moving work, so a workless
/// dead provider otherwise keeps getting probed indefinitely. A fresh lease always
/// prevents retirement: a host can recover from a long stall without registering
/// again, and even a host with no workers may serve pending head deliveries.

/// Short TTL for a provider-capacity refusal: other launches should skip this model
/// for a few minutes, but the same session can wait it out and continue.
pub const CAPACITY_ROUTE_COOLDOWN_MS: i64 = 5 * 60_000;

/// First and second capacity deaths wait this long before a continuation nudge.
pub const CAPACITY_AUTO_RESUME_BACKOFF_MS: [i64; 2] = [2 * 60_000, 5 * 60_000];

/// Auto-resume at most twice; the third capacity death terminalizes honestly.
pub const CAPACITY_AUTO_RESUME_MAX: i64 = 2;

/// The suffix a capacity failure's terminal error carries once its auto-resumes are spent,
/// rendered from the cap the exhaustion check compared against.
pub fn capacity_auto_resume_exhausted_marker(max_auto_resumes: i64) -> String {
    format!("({max_auto_resumes} auto-resumes exhausted)")
}

/// Transport drops retry quickly, but jitter avoids reconnecting every affected worker at once.
pub const TRANSPORT_AUTO_RESUME_BACKOFF_MIN_MS: i64 = 10_000;

pub const TRANSPORT_AUTO_RESUME_BACKOFF_MAX_MS: i64 = 30_000;

/// The exact session error openai-auth raises when OpenAI's response stream ends after part
/// of the reply was already shown. openai-auth does not resend such a response, because a
/// resend would duplicate the shown output and re-run tools. openai-auth's maintainers confirm
/// that when this error appears, the tool calls that had finished already ran and the
/// unfinished ones never ran, so a fresh continuation turn is safe. Matched by equality only;
/// the text is a fixed constant.
pub const OPENAI_STREAM_CUT_SESSION_ERROR: &str = "The response ended early after part of it had already been shown. It was not sent again, because repeating it would duplicate that output and re-run any tools it had started. The transport log records what ended it.";

/// Tells the resumed worker what the cut did and did not run, so it neither repeats a
/// finished tool call nor assumes an unfinished one happened.
pub const STREAM_CUT_CONTINUATION_PROMPT: &str = "Your previous response was cut off by a transport error before it finished. Tool calls that had completed already ran; unfinished ones did not. Continue from where you were.";
/// Broca names this cut `response_deadline`: ChatGPT's HTTPS transport ends any response at
/// about 900 s, whatever the reasoning effort. The worker resumes on the same session with the
/// same model and effort, so the prompt only says what happened and what already ran.
pub const RESPONSE_DEADLINE_CONTINUATION_PROMPT: &str = "ChatGPT ended your last response at its 900 s HTTPS limit; core resumed you on the same session with the same model. Tool calls that had completed already ran; unfinished ones did not. Continue from where you were.";
/// The parent's record of a resumed `response_deadline` cut.
pub const RESPONSE_DEADLINE_RESUME_NOTICE: &str =
    "ChatGPT ended the response at its 900 s HTTPS limit; resumed on the same session";

/// At most this many stream-cut resumes per run of a task; the next cut terminalizes.
pub const STREAM_CUT_AUTO_RESUME_MAX: i64 = 3;

/// A short pause before the continuation prompt, so the host has settled the errored turn
/// and reports the session idle when the prompt arrives.
pub const STREAM_CUT_AUTO_RESUME_BACKOFF_MS: i64 = 3_000;

/// Parent-question renudge: a parent with an unanswered ask is re-nudged no more often
/// than this. The slow sweep (30s) drives it; the debounce is the real cadence guard (a
/// child blocks until the parent answers, so the parent must be reminded, but not spammed).
/// The window is measured from the LAST notification the parent got about the question:
/// including the immediate ask-time wake, because a reminder 45-60s after the question,
/// while the parent is composing an answer or mid-way through other work, reads as spam.
/// One early path bypasses the window: the busy→idle transition check in the sweep, which
/// reminds a parent the moment it finishes the turn it was in when the question arrived.

/// Max DELIVERED parent renudges before giving up on a reachable-but-silent parent. At the 3m
/// min interval this is ~4h of unanswered reminders, but the effective wall-clock span is LONGER
/// under any outage (only DELIVERED nudges count, and the unsettled-renudge skip widens spacing).
/// The response deadline also bounds a delivered question even if reminders are suppressed.
pub const MAX_PARENT_RENUDGE_ATTEMPTS: i64 = 80;

/// Response window after the first confirmed delivery to the parent. A question
/// still waiting for a reachable route has no response deadline.
pub const MAX_PARENT_AWAIT_MS: i64 = 6 * 60 * 60_000;
/// What a parent has at least to answer once it can work again, however old the question is.
pub const PARENT_AWAIT_AFTER_HOLD_MS: i64 = 60 * 60_000;
