//! Consumer for the Broca worker substrate.
//!
//! The manager keeps the existing OpenCode host path intact and routes only explicitly
//! Broca-backed tasks through this consumer. The wire types live here so the seam is narrow.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::BTreeMap;
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cortexkit_role_llm_runner::wire::ReplyShapeError;
use prefrontal_core::effects::DispatchOutcome;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::{
    CanonicalEvent, CanonicalMessage, CanonicalMessageError, CanonicalPart, StopReason,
    ToolCallState,
};
use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind, WaitingOn};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::catalog_follower::CatalogConsumer;
use crate::harness_attach::map_llm_runner_lineage;
use crate::harness_display::DisplayPartType;
use crate::projects_consumer::{ProjectResolveVia, ProjectStampOutcome, SharedProjectsConsumer};

pub mod account_routing;
pub mod catalog_policy;
pub mod run_awaits;
pub use account_routing::attach_routing_send;
use run_awaits::LlmRunnerRunAwaits;
pub use run_awaits::LlmRunnerRunResultWithAwaits;

mod advertised;
mod lineage_end;
mod plan_wake;
use lineage_end::{append_turn_end, attach_lineage_error};
use plan_wake::has_confirmed_plan;
pub use plan_wake::mason_plan_wake_refusal;
mod read_page;
pub(crate) use read_page::{declares_sealed_history, gap_is_tolerable};
pub use read_page::{decode_read_page, read_complete_transcript_observed};
mod run_cause;
pub use run_cause::{LlmRunnerRunCause, MasonAnchorRepairCursor};
mod continuation_account;
pub mod send_size;

use send_delivery::{
    describe_advertises_steer, resolve_send_delivery, session_class_is_advertised,
    single_use_retention_seconds, RoleDescribeCacheCell, SendDeliveryGateCell,
};
pub use send_delivery::{
    request_steer, requested_send_delivery, BrocaSessionClass, SendDelivery,
    SEND_DELIVERY_REQUEST_KEY,
};
pub use send_policy::apply_keep_warm_for_purpose;
use send_policy::{supply_mason_workload, worker_send_is_mason, worker_send_purpose};

// This product identity must match the daemon catalog and every forwarded harness token.
pub const MODULE_ID: &str = "broca";
pub const THALAMUS_MODULE_ID: &str = "thalamus-harness";

#[derive(Clone, Copy)]
pub enum WorkerNeeds {
    FinalText,
    SubmitTool,
    ReaderLane,
    Mason,
}

impl WorkerNeeds {
    pub fn submit_tool(self) -> bool {
        // Reader lanes don't require the runner's structured-output group: on a
        // runner without it they submit through core's own `submit` tool.
        matches!(self, Self::SubmitTool | Self::Mason)
    }
}

#[derive(Debug)]
pub enum WorkerFitError {
    DescribeUnavailable(CallError),
    CapabilityMissing {
        capability: &'static str,
        message: String,
    },
}

impl std::fmt::Display for WorkerFitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DescribeUnavailable(error) => write!(formatter, "{error}"),
            Self::CapabilityMissing { message, .. } => formatter.write_str(message),
        }
    }
}

impl WorkerFitError {
    pub fn is_daemon_refusal(&self) -> bool {
        matches!(self, Self::DescribeUnavailable(error) if refusal_rule::daemon_call_refusal(error).is_some())
    }
}
/// Core's own module id: the owner of every scope a worker send goes under.
pub const CORE_MODULE_ID: &str = prefrontal_core::MODULE_ID;
pub const OP_SESSION_SEND: &str = "session.send";
pub const OP_SESSION_RETRACT: &str = "session.retract";
pub const OP_RUN_CANCEL: &str = "run.cancel";
pub const OP_RUN_STATUS: &str = "run.status";
pub const OP_SESSION_READ: &str = "session.read";
pub const OP_RUN_RESULT: &str = "run.result";
pub const OP_SESSION_SUBSCRIBE: &str = "session.subscribe";
pub const READ_LIMIT: u64 = 500;
/// The daemon's per-connection frame budget is 4 MiB, while the fleet rule is
/// below 3 MiB per frame. The runner counts message bytes, not envelope overhead,
/// so reserve headroom by limiting each read to 2 MiB of messages.
pub const SESSION_READ_MAX_BYTES: u64 = 2 * 1024 * 1024;
pub const CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// A silent stream warrants a cheap status read, never an inference that the run failed.
pub const TERMINAL_BACKSTOP_SILENCE_MS: i64 = 5 * 60_000;
/// Bound on role discovery before falling back to a plain queue.
const ROLE_DESCRIBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
/// A normal Broca restart takes about 40 seconds. Keep launch admission's retry window below
/// the 180 seconds a caller of `work(action="run")` waits.
pub const PLAN_ADMISSION_RETRY_BUDGET: Duration = Duration::from_secs(45);
const PLAN_ADMISSION_RETRY_BACKOFF: Duration = Duration::from_millis(250);

mod prompt_status_error;
use prompt_status_error::session_gone_code;
pub use prompt_status_error::{session_read_gone, PromptStatusReadError};

#[derive(Debug)]
pub enum LlmRunnerConsumerError {
    Message(String),
    /// The call received no runner reply, including a refused daemon route.
    Unavailable(String),
    HistoryChanged,
    Module {
        method: String,
        code: String,
        message: String,
        detail: Option<Value>,
    },
    RunPaused(RunPausedRefusal),
    Json(serde_json::Error),
}

impl std::fmt::Display for LlmRunnerConsumerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Message(m) | Self::Unavailable(m) => write!(f, "{m}"),
            Self::HistoryChanged => {
                write!(
                    f,
                    "the session's history changed while its transcript was being paged; read it again from the start"
                )
            }
            Self::Module {
                method,
                code,
                message,
                detail,
            } => {
                if let Some(reason) = wal_newer_writer_reason(code, detail.as_ref()) {
                    write!(f, "{reason}")
                } else if let Some(reason) = scope_refusal_reason(code, detail.as_ref()) {
                    write!(f, "{reason}")
                } else {
                    write!(f, "{method}: handler error {code}: {message}")
                }
            }
            Self::RunPaused(paused) => write!(
                f,
                "run_paused: run {} is paused ({})",
                paused.run_id, paused.reason
            ),
            Self::Json(e) => write!(f, "json: {e}"),
        }
    }
}

impl std::error::Error for LlmRunnerConsumerError {}

/// Only module-wide failures pause worker clocks: the daemon's codes for a module it
/// cannot reach, and the runner contract's `transient`, the runner's own word that it
/// cannot serve the request right now. Any other session refusal from a serving runner,
/// including an unknown session and an `open_failed` whatever its detail says, must
/// still mature its unreadable deadline.
pub fn runner_read_unavailable(error: &LlmRunnerConsumerError) -> bool {
    error.is_daemon_refusal()
        || matches!(error, LlmRunnerConsumerError::Unavailable(_))
        || matches!(error, LlmRunnerConsumerError::Module { code, .. }
            if code == cortexkit_role_llm_runner::errors::TRANSIENT)
}

mod outage;
mod readiness;

/// A new message refused by a paused run was not delivered and did not resume that run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunPausedRefusal {
    pub run_id: String,
    pub reason: String,
}

impl RunPausedRefusal {
    pub fn from_error(code: &str, detail: Option<&Value>) -> Option<Self> {
        if code != "run_paused" {
            return None;
        }
        Some(Self {
            run_id: detail
                .and_then(|d| d.get("run_id"))
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned(),
            reason: detail
                .and_then(|d| d.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlansAdmissionError {
    NotAdvertised,
    RunnerUnavailable(String),
}

impl PlansAdmissionError {
    #[cfg(any(test, feature = "test-support"))]
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotAdvertised => "plans_unadvertised",
            Self::RunnerUnavailable(_) => "runner_unavailable",
        }
    }

    fn runner_unavailable(last_error: &str) -> Self {
        Self::RunnerUnavailable(format!(
            "Broca is not answering (restarting or down); retry shortly; last role.describe read error: {last_error}"
        ))
    }
}

pub fn mapped_module_error(method: &str, body: subc_protocol::ErrorBody) -> LlmRunnerConsumerError {
    if let Some(paused) = RunPausedRefusal::from_error(&body.code, body.detail.as_ref()) {
        return LlmRunnerConsumerError::RunPaused(paused);
    }
    LlmRunnerConsumerError::Module {
        method: method.to_owned(),
        code: body.code,
        message: body.message,
        detail: body.detail,
    }
}

pub use outage::mapped_read_call_error;

/// [`mapped_module_error`] for a test outside this module that checks how a
/// refusal is classified.
#[cfg(any(test, feature = "test-support"))]
pub fn mapped_module_error_for_tests(
    method: &str,
    body: subc_protocol::ErrorBody,
) -> LlmRunnerConsumerError {
    mapped_module_error(method, body)
}

/// Identify the named owner-mismatch refusal without classifying it as a normal abort outcome.
pub fn is_scope_owner_mismatch_error(error: &LlmRunnerConsumerError) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == "scope_owner_mismatch")
}

/// Log a control refusal once with the identities Broca compared.
fn log_scope_owner_mismatch(method: &str, code: &str, detail: Option<&Value>) {
    if code != "scope_owner_mismatch" {
        return;
    }
    let principal = detail
        .and_then(|value| value.get("presented_principal"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    let owner = detail
        .and_then(|value| value.get("owner"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] ERROR: Broca {method} returned scope_owner_mismatch (presented_principal={principal}, owner={owner})"
    );
}

/// Choose scope refusal policy from `code`, not human-readable messages. Unknown `detail.kind`
/// strings retain the code's policy so a new Broca reason cannot accidentally enable retries.
pub fn scope_refusal_reason(code: &str, detail: Option<&Value>) -> Option<String> {
    let kind = detail
        .and_then(|d| d.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    match code {
        "scope_adoption_refused" => Some(scope_adoption_refusal_reason(kind)),
        "scope_freeze_busy" => Some(format!(
            "scope_freeze_busy: session did not become idle within 5 minutes (kind: {kind})"
        )),
        "scope_owner_mismatch" => {
            let presented = detail
                .and_then(|d| d.get("presented_principal"))
                .cloned()
                .unwrap_or(Value::Null);
            let owner = detail
                .and_then(|d| d.get("owner"))
                .cloned()
                .unwrap_or(Value::Null);
            let epoch = detail
                .and_then(|d| d.get("scope_epoch"))
                .cloned()
                .unwrap_or(Value::Null);
            Some(format!(
                "scope_owner_mismatch: presented_principal={presented}, owner={owner}, scope_epoch={epoch} (kind: {kind})"
            ))
        }
        _ => None,
    }
}

/// For the same owner and scope ref, a legacy Broca `scope_owner_mismatch` reports the frozen and
/// presented epochs. Current Broca can reopen an idle session at the later epoch and accept the
/// send; a fresh-session handoff is needed only when an older Broca still returns this typed
/// refusal. Other mismatches remain terminal.
pub fn scope_refusal_earlier_epoch(refusal: &Value) -> Option<(u64, u64)> {
    if refusal.get("code").and_then(Value::as_str) != Some("scope_owner_mismatch") {
        return None;
    }
    let detail = refusal.get("detail")?;
    if detail.get("kind").and_then(Value::as_str) != Some("scoped") {
        return None;
    }
    let owner = detail.get("owner").filter(|owner| !owner.is_null())?;
    let reference = detail.get("ref").and_then(Value::as_str)?;
    let frozen = detail.get("scope_epoch").and_then(Value::as_u64)?;
    let presented = detail.get("presented_scope")?;
    let presented_epoch = presented.get("scope_epoch").and_then(Value::as_u64)?;
    let matches_owner = |presented: Option<&Value>| {
        presented.is_some_and(|presented| {
            presented == owner
                || presented
                    .as_str()
                    .is_some_and(prefrontal_core::identity::is_self_principal)
                    && owner
                        .as_str()
                        .is_some_and(prefrontal_core::identity::is_self_principal)
        })
    };
    let same_owner =
        matches_owner(detail.get("presented_principal")) && matches_owner(presented.get("owner"));
    let same_ref = presented.get("ref").and_then(Value::as_str) == Some(reference);
    (same_owner && same_ref && presented_epoch > frozen).then_some((frozen, presented_epoch))
}

/// The client wraps route.bind refusals as NotSent, but preserves the daemon's error
/// body. Recognize Broca's codes there too, without interpreting transport error text.
fn normalize_scope_call_error(error: CallError) -> CallError {
    if let Some(body) = crate::route_open::refusal_body(&error) {
        if body.code == "wal_newer_writer"
            || scope_refusal_reason(&body.code, body.detail.as_ref()).is_some()
        {
            return CallError::Module(body.clone());
        }
    }
    error
}

// session.send is one unary subc request. The pinned protocol caps the opaque
// frame body, independently of the envelope header; splitting JSON here would
// produce invalid requests rather than transport-level chunking.
const MAX_SESSION_SEND_BODY_BYTES: usize = subc_protocol::MAX_FRAME_BODY_LEN as usize;
const SESSION_SEND_TOO_LARGE: &str = "session_send_too_large";

fn session_call_body(method: &str, params: Value) -> Result<Vec<u8>, CallError> {
    if method == OP_SESSION_SEND && params.get(send_size::REPLACED_PROMPT).is_some() {
        return Err(CallError::NotSent(
            "a measured oversized initial prompt must never reach transport".into(),
        ));
    }
    let body = crate::message_marks::wire_body(method, params)
        .map_err(|error| CallError::NotSent(Box::new(error)))?;
    if method == OP_SESSION_SEND && body.len() > MAX_SESSION_SEND_BODY_BYTES {
        return Err(CallError::Module(session_send_size_refusal(body.len())));
    }
    Ok(body)
}

fn session_send_size_refusal(body_bytes: usize) -> subc_protocol::ErrorBody {
    let mut refusal = subc_protocol::ErrorBody::new(SESSION_SEND_TOO_LARGE,
        format!("session.send body is {body_bytes} bytes; maximum is {} bytes; shorten the message or move material into named input files", MAX_SESSION_SEND_BODY_BYTES));
    refusal.detail = Some(
        json!({"class": "permanent", "body_bytes": body_bytes, "max_body_bytes": MAX_SESSION_SEND_BODY_BYTES}),
    );
    refusal
}

/// Broca's `scope_freeze_busy` admits no send. Retry it with unchanged bytes and send_id
/// so an eventual admission still refers to the caller's original durable send.
pub async fn call_with_scope_backoff<F, Fut>(mut call: F) -> Result<Vec<u8>, CallError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, CallError>>,
{
    let deadline = tokio::time::Instant::now() + send_restart::SCOPE_FREEZE_BUSY_BUDGET;
    let mut delay = Duration::from_millis(250);
    let mut result = call().await.map_err(normalize_scope_call_error);
    loop {
        let Err(CallError::Module(body)) = &result else {
            return result;
        };
        if body.code != "scope_freeze_busy" {
            return result;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining <= delay {
            return result;
        }
        tokio::time::sleep(delay).await;
        // Limit each retry call to the time remaining before the budget deadline.
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(remaining, async {
            call().await.map_err(normalize_scope_call_error)
        })
        .await
        {
            Ok(next @ Err(CallError::Module(_))) => {
                result = next;
            }
            Ok(result) => return result,
            Err(_) => return result,
        }
        delay = (delay * 2).min(Duration::from_secs(5));
    }
}

pub fn scope_adoption_refusal_kind(code: &str, detail: Option<&Value>) -> Option<String> {
    if code != "scope_adoption_refused" {
        return None;
    }
    // The kind is an open wire string: new reasons still require a fresh session.
    Some(
        detail
            .and_then(|d| d.get("kind"))
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned(),
    )
}

pub fn record_scope_adoption_refusal(
    state: &mut LlmRunnerRunState,
    code: &str,
    detail: Option<&Value>,
) -> Option<String> {
    let kind = scope_adoption_refusal_kind(code, detail)?;
    state.scope_adoption_refused = Some(kind.clone());
    Some(scope_adoption_refusal_reason(&kind))
}

pub fn scope_adoption_refusal_reason(kind: &str) -> String {
    format!("Broca refused to adopt this session: {kind}; relaunch with work run")
}

pub fn wal_newer_writer_reason(code: &str, detail: Option<&Value>) -> Option<String> {
    if code != "wal_newer_writer" {
        return None;
    }
    // `kind` describes the refusal and `missing` lists the unsupported WAL features.
    // Recognize the error code even when those values are unfamiliar: retries cannot
    // add support for a newer writer's features to this Broca build.
    let kind = detail
        .and_then(|d| d.get("kind"))
        .cloned()
        .unwrap_or(Value::Null);
    let missing = detail
        .and_then(|d| d.get("missing"))
        .cloned()
        .unwrap_or(Value::Null);
    let needs = match &missing {
        Value::Array(items) if !items.is_empty() => items
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| v.to_string())
            })
            .collect::<Vec<_>>()
            .join(", "),
        _ => format!("{missing} (kind: {kind})"),
    };
    Some(format!("Broca can't open this session: it was written by a newer Broca that needs {needs}; the session can't continue on this Broca build"))
}

pub fn record_session_open_refusal(
    state: &mut LlmRunnerRunState,
    code: &str,
    detail: Option<&Value>,
) -> Option<String> {
    if let Some(reason) = wal_newer_writer_reason(code, detail) {
        state.wal_newer_writer = Some(
            detail
                .cloned()
                .filter(|d| !d.is_null())
                .unwrap_or_else(|| json!({})),
        );
        return Some(reason);
    }
    if let Some(reason) = record_scope_adoption_refusal(state, code, detail) {
        return Some(reason);
    }
    let reason = scope_refusal_reason(code, detail)?;
    // Only a refusal that holds for the rest of the session is kept: a kept refusal makes
    // core refuse the session's later calls itself, without asking Broca.
    if scope_refusal_latches(code) {
        state.scope_send_refusal = Some(json!({"code": code, "detail": detail}));
    }
    Some(reason)
}

/// Whether a scope refusal holds for the rest of the session's life, so core may record it
/// and refuse the session's later calls without contacting Broca.
///
/// `scope_owner_mismatch` does: the session belongs to another sender (or, from an older
/// Broca, to an earlier scope epoch, which core answers with a fresh session).
/// `scope_freeze_busy` does not: Broca could not freeze the scope because the session was
/// still running or had queued sends, and a later send can succeed once it is idle.
pub fn scope_refusal_latches(code: &str) -> bool {
    code == LATCHED_SCOPE_REFUSAL_CODE
}

const LATCHED_SCOPE_REFUSAL_CODE: &str = "scope_owner_mismatch";

/// The run state's recorded scope refusal, when it is one that holds for the session's life.
/// Run state written before core stopped recording `scope_freeze_busy` may still hold one;
/// it is ignored, so that session can be called again.
pub fn latched_scope_send_refusal(state: &LlmRunnerRunState) -> Option<&Value> {
    state.scope_send_refusal.as_ref().filter(|refusal| {
        refusal
            .get("code")
            .and_then(Value::as_str)
            .is_some_and(scope_refusal_latches)
    })
}

fn wal_newer_writer_outcome(
    code: &str,
    detail: Option<&Value>,
) -> Option<(DispatchOutcome, Option<i64>)> {
    let reason = wal_newer_writer_reason(code, detail)?;
    Some((
        DispatchOutcome::Terminal {
            error_code: Some(code.into()),
            error_json: Some(json!({"message": reason}).to_string()),
        },
        None,
    ))
}

pub fn record_worker_open_error(
    store: Option<&AlfonsoCoreStore>,
    session: &str,
    error: &CallError,
) {
    let CallError::Module(body) = error else {
        return;
    };
    // Only refusals the run state keeps are worth a store write.
    if body.code != "wal_newer_writer"
        && body.code != "scope_adoption_refused"
        && !scope_refusal_latches(&body.code)
    {
        return;
    }
    let Some(store) = store else {
        return;
    };
    let Ok(Some(task)) = store.get_task_by_session(session) else {
        return;
    };
    let mut state = parse_run_state(&task);
    if record_session_open_refusal(&mut state, &body.code, body.detail.as_ref()).is_none() {
        return;
    }
    if let Ok(json) = serde_json::to_string(&state) {
        if let Err(error) =
            store.set_task_substrate_run_json(&task.background_task_id, Some(&json), now_ms())
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] cannot record Broca session open refusal: {error}");
        }
    }
}

pub fn msg(s: impl Into<String>) -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Message(s.into())
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Finish-reason classification, separate from `CanonicalStatus` so each row is unit-testable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinishReasonClass {
    Stop,
    Length,
    BudgetExhausted,
    ContextCeiling,
    /// A caller stopped the run with `run.cancel`. Broca reserves `Cancelled` for a caller's
    /// decision, so this is never a crash; `by_us` records whether this process issued it.
    Cancelled {
        by_us: bool,
    },
    /// Broca stopped the run because a tool dispatch came back ambiguous: its side effect may
    /// have happened. Neither a crash nor a clean cancel, whoever else was stopping the run.
    Interrupted,
    Error,
    Transient,
    /// The run is paused awaiting an outside action (today: re-authentication). Resumable
    /// under the same run id, so it is not finished, but it is not making progress either.
    Paused,
    /// Broca reported `unknown`, or a reason this build does not recognize. Never success.
    Unknown,
}

/// The operator-facing line for a run outcome someone has to act on or check, or `None`
/// for an outcome that needs no attention (a clean finish, or our own cancel landing).
pub fn run_outcome_report(outcome: &LlmRunnerRunOutcome) -> Option<String> {
    let run = outcome.run_id.as_deref().unwrap_or("(run id not reported)");
    let by = match outcome.cancel_origin {
        Some(LlmRunnerCancelOrigin::Ours) => " while this process was cancelling it",
        _ => "",
    };
    match outcome.state {
        LlmRunnerLineageRunState::Interrupted => Some(format!(
            "run {run} was interrupted on an ambiguous tool dispatch{by}; {}",
            match outcome.indeterminate_tool_calls.as_deref() {
                Some([]) => "no tool call was in doubt".to_string(),
                Some(calls) => format!(
                    "check these tool calls, their side effects may have happened: {}",
                    calls.join(", ")
                ),
                None => "Broca did not list the tool calls in doubt".to_string(),
            }
        )),
        LlmRunnerLineageRunState::Paused
            if matches!(
                outcome.pause_reason,
                Some(
                    LlmRunnerPauseReason::Restart
                        | LlmRunnerPauseReason::AccountLimit
                        | LlmRunnerPauseReason::SpendLimit
                        | LlmRunnerPauseReason::Other(_)
                )
            ) =>
        {
            None
        }
        LlmRunnerLineageRunState::Paused => Some(format!(
            "run {run} is paused, not working: {}",
            outcome
                .pause_reason
                .as_ref()
                .map(LlmRunnerPauseReason::operator_action)
                .unwrap_or_else(|| "Broca did not say why".to_string())
        )),
        LlmRunnerLineageRunState::Cancelled
            if outcome.cancel_origin == Some(LlmRunnerCancelOrigin::Foreign) =>
        {
            Some(format!("run {run} was cancelled by another Broca caller"))
        }
        LlmRunnerLineageRunState::Unknown => Some(format!(
            "run {run} finished in a state Broca could not name; its outcome is unknown"
        )),
        _ => None,
    }
}

/// Who stopped a cancelled run. Broca's `Cancelled` always means some caller decided; this
/// says whether that caller was this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRunnerCancelOrigin {
    /// This process issued the `run.cancel` (its abort path marked the run state).
    Ours,
    /// Another caller of Broca cancelled the run.
    Foreign,
}

mod pause;
use cortexkit_role_budget::SpendLimitReached;
use pause::decode_spend_limit;
pub use pause::{wire_pause_reason, LlmRunnerPauseReason, SPEND_LIMIT_PAUSE_LABEL};

/// How one Broca run ended (or why it is paused), with the details the bare lineage state
/// cannot carry. Renderers use this to name the tool calls a person has to check after an
/// interrupted run, and to tell "we stopped it" from "another caller stopped it".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmRunnerRunOutcome {
    pub run_id: Option<String>,
    pub state: LlmRunnerLineageRunState,
    /// Set for a cancelled run, and for an interrupted run while this process was cancelling it.
    pub cancel_origin: Option<LlmRunnerCancelOrigin>,
    /// Broca's `indeterminate_tool_calls`, verbatim: the tool calls whose side effects may
    /// have happened without a durable result. `None` when Broca sent none; an empty list is
    /// Broca's proof that no call was in doubt.
    pub indeterminate_tool_calls: Option<Vec<String>>,
    pub pause_reason: Option<LlmRunnerPauseReason>,
    pub spend_limit: Option<SpendLimitReached>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRunnerStreamCursor {
    pub wal_seq: u64,
    pub sub_index: u32,
    // Bound cursors must be echoed intact; stripping their identity makes every resume expire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmRunnerSubscribeFrom {
    Start,
    Live,
    After(LlmRunnerStreamCursor),
    AfterHead(Value),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmRunnerSubscriptionEvent {
    /// A durable run start, even when the runner cannot identify its initiating send.
    pub run_start: bool,
    pub tool_result_id: Option<String>,
    /// A new model step proves a previously account-paused run resumed without
    /// requiring another RunStarted frame for the same run.
    pub step_started: bool,
    /// A partial durable status record requires a fresh, capability-checked run.status
    /// read; it must not leave a previously cached held-call list in force.
    pub status_changed: bool,
    pub run_started: Option<cortexkit_role_llm_runner::live::RunStarted>,
    pub session_refresh_failed: Option<cortexkit_role_llm_runner::live::SessionRefreshFailed>,
    pub tool_changed: Option<cortexkit_role_llm_runner::live::ToolChanged>,
    pub cursor: Option<LlmRunnerStreamCursor>,
    pub events: Vec<CanonicalEvent>,
    pub run_observation: Option<HarnessRunObservation>,
    /// The detailed outcome behind `run_observation` for terminal and paused control units.
    pub run_outcome: Option<LlmRunnerRunOutcome>,
    /// The accumulated total from a terminal Broca run, when the stream reported it.
    pub run_usage: Option<BrocaUsage>,
    /// The run a control unit names (`run_id`), when it names one. A terminal unit's usage
    /// belongs to this run; Broca builds before `RunFinished` carried the field send none.
    pub run_id: Option<String>,
    pub display: Option<LlmRunnerDisplayEvent>,
    pub display_flush: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmRunnerDisplayEvent {
    Delta {
        message_id: String,
        delta_text: String,
        part_type: DisplayPartType,
    },
    Gap,
    Reset,
}

/// Provider-reported accumulated usage for one Broca run.
///
/// A missing value means the provider did not report usage; a present all-zero value is
/// still an authoritative measurement for an empty run. `Default` is the empty run's
/// counts, which only ever stand in for a missing report beside an explicit unknown
/// marker; if it were recorded on its own it would read as measured zeros.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct BrocaUsage {
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    /// Missing means no provider reported a reasoning breakdown, not zero reasoning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
    /// Number of provider retries consumed inside this run. Older engines omit this field.
    #[serde(default)]
    pub retries_used: u64,
    /// Requested non-standard tier; absent when the run used standard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_applied: Option<String>,
    /// Provider-reported tier, absent when reports are missing or disagree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_served: Option<String>,
}

impl BrocaUsage {
    pub fn as_json_value(&self) -> Value {
        serde_json::to_value(self).expect("Broca usage counters serialize")
    }
}

/// Parses the additive usage shape Broca may attach to a terminal lineage state, a
/// `run.status` or a `run.result`.
///
/// Broca emits snake_case today, while older adapters have camel-cased wire keys, so
/// accept either spelling. Input and output tokens must both be present, or nothing is
/// measured. The runner's `run_usage` (contract §6.4) leaves out any total no step
/// reported: a provider without prompt caching sends no cached or cache-write totals,
/// and a model without a reasoning breakdown sends no reasoning total. Cache totals
/// remain lower bounds; missing reasoning stays unknown so a combined output total
/// is not mistaken for a measured visible-output breakdown.
pub fn broca_usage_from_value(value: Option<&Value>) -> Option<BrocaUsage> {
    let object = value?.as_object()?;
    let token = |snake: &str, camel: &str| {
        object
            .get(snake)
            .or_else(|| object.get(camel))
            .and_then(Value::as_u64)
    };
    Some(BrocaUsage {
        input_tokens: token("input_tokens", "inputTokens")?,
        cached_input_tokens: token("cached_input_tokens", "cachedInputTokens").unwrap_or(0),
        cache_write_tokens: token("cache_write_tokens", "cacheWriteTokens").unwrap_or(0),
        output_tokens: token("output_tokens", "outputTokens")?,
        reasoning_tokens: token("reasoning_tokens", "reasoningTokens"),
        retries_used: object
            .get("retries_used")
            .or_else(|| object.get("retriesUsed"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
        service_tier_applied: object
            .get("service_tier_applied")
            .and_then(Value::as_str)
            .map(str::to_owned),
        service_tier_served: object
            .get("service_tier_served")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

/// Extracts usage from terminal Broca control units, never an in-flight step event.
pub fn broca_usage_from_run_finished_unit(unit: &Value) -> Option<BrocaUsage> {
    let kind = unit
        .get("type")
        .or_else(|| unit.get("kind"))
        .and_then(Value::as_str)?;
    matches!(
        kind,
        "run_finished"
            | "RunFinished"
            | "run_failed"
            | "RunFailed"
            | "run_cancelled"
            | "RunCancelled"
            | "run_error"
            | "RunError"
    )
    .then(|| {
        broca_usage_from_value(unit.get("usage").or_else(|| {
            unit.get("metadata")
                .and_then(|metadata| metadata.get("usage"))
        }))
    })
    .flatten()
}

/// Broca's `run.result` reply: how one run stands or ended and, once it completed, the final
/// assistant message of that run's own episode (Broca cuts the transcript at the next run's
/// start, so a later send's answer is never returned for an earlier run). Text parts are joined
/// and reasoning is left out. Only a completed run carries `final_message`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LlmRunnerRunResult {
    pub run_id: String,
    pub state: LlmRunnerLineageRunState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<cortexkit_role_llm_runner::run::BudgetExhaustedDetail>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_ceiling: Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(
        default,
        deserialize_with = "pause::deserialize_spend_limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub spend_limit: Option<SpendLimitReached>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub final_message: Option<LlmRunnerFinalMessage>,
    /// What Broca reported about a run admitted with `structured_output`, kept raw and read
    /// leniently with [`crate::structured_output::RunReport::from_status_member`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output: Option<Value>,
    /// The run's `usage` member (contract §6.4 `run_usage`), kept raw and read with
    /// [`broca_usage_from_value`]. A failed or cut-off run carries it too, so the
    /// tokens it spent are recorded even when it left no answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
    /// The run's `finish` member (llm-runner 0.7.48), the provider finish value of
    /// its last step, read with [`output_cut::result_cut_at_output_limit`]. Absent
    /// on replies from runners that do not serve it; kept raw so a new value is
    /// never a decode failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_member: Option<Value>,
}

/// The final assistant message of a completed run, as `run.result` returns it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRunnerFinalMessage {
    pub ordinal: u64,
    pub mid: String,
    pub text: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct LlmRunnerStatusSnapshot {
    pub spend_limit: Option<SpendLimitReached>,
    /// The run this observation belongs to, not an earlier run on the session.
    pub run_id: Option<String>,
    /// The credential frozen for this paused run, not a provider's configured pin.
    pub auth: Option<LlmRunnerPausedAuth>,
    /// The vault credential Broca froze for the run (`auth_selection`, for example
    /// `apikey:cline-pass`; Broca 0.3.251 and later), in any state. Optional: older
    /// Broca releases omit it, and Broca omits it when the run froze none.
    pub auth_selection: Option<String>,
    pub state: Option<LlmRunnerLineageRunState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub awaits: Option<LlmRunnerRunAwaits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_wait: Option<RunnerSendWait>,
    pub deadline_ms: Option<u64>,
    /// Earliest retry time for an account-limit pause, as reported by Broca.
    pub resume_not_before_ms: Option<u64>,
    /// Held provider calls, trusted only when the runner advertises `held_calls`.
    pub held_calls: Vec<cortexkit_role_llm_runner::run::HeldCall>,
    pub budget_exhausted: Option<cortexkit_role_llm_runner::run::BudgetExhaustedDetail>,
    pub context_ceiling: Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail>,
    /// An in-flight step reported by the Broca runner's `run.status` response. Absence means the
    /// runner did not expose a step, not that the run has none.
    pub step: Option<LlmRunnerStepStatus>,
    pub reason: Option<String>,
    pub error: Option<Value>,
    pub usage: Option<Value>,
    /// Broca's `indeterminate_tool_calls` from a per-run `interrupted` status, verbatim.
    pub indeterminate_tool_calls: Option<Vec<String>>,
    /// Why the run is paused, when the reply said so.
    pub pause_reason: Option<LlmRunnerPauseReason>,
    /// Accepted steer ids that never reached a model step. A present list is
    /// authoritative; absence means the runner could not establish delivery.
    pub undelivered_steers: Option<Vec<String>>,
    /// The provider finish reason of the run's last model step, verbatim (`stop`, `length`,
    /// `content_filter`, ...). Only a per-run status carries it; session status never does.
    pub final_step_finish_reason: Option<String>,
    /// What Broca reported about a run admitted with `structured_output`: whether the
    /// provider enforced the schema, and whether the value validated. Absent otherwise.
    pub structured_output: Option<crate::structured_output::RunReport>,
}

/// Typed fields from the Broca runner's optional `run.status.step` object. Its last content
/// timestamp is absent until this attempt emits content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LlmRunnerStepStatus {
    pub attempt: u64,
    pub attempt_started_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_content_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_content_gap_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_content_gap_ended_at_ms: Option<i64>,
    pub started_at_ms: i64,
    pub step_id: u64,
}

/// Broca's additive paused-status auth member. Account and path are optional on
/// older runs, and path is an open string so new producer fallbacks still decode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRunnerPausedAuth {
    pub credential_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

pub fn decode_paused_auth(value: &Value) -> Option<LlmRunnerPausedAuth> {
    let auth: LlmRunnerPausedAuth = serde_json::from_value(value.clone()).ok()?;
    (!auth.credential_id.trim().is_empty()
        && auth
            .account_ref
            .as_deref()
            .is_none_or(|account| !account.trim().is_empty()))
    .then_some(auth)
}

impl LlmRunnerStatusSnapshot {
    pub fn is_account_limit_pause(&self) -> bool {
        self.state == Some(LlmRunnerLineageRunState::Paused)
            && self.pause_reason == Some(LlmRunnerPauseReason::AccountLimit)
    }

    pub fn account_limit_label(&self) -> Option<String> {
        if !self.is_account_limit_pause() {
            return None;
        }
        let resume = i64::try_from(self.resume_not_before_ms?).ok()?;
        let at = chrono::DateTime::from_timestamp_millis(resume)?
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        Some(format!("paused at an account usage limit; resumes at {at}"))
    }

    pub fn resource_limit_end(&self) -> Option<&'static str> {
        match self.state? {
            LlmRunnerLineageRunState::BudgetExhausted => Some("budget_exhausted"),
            LlmRunnerLineageRunState::ContextCeiling => Some("context_ceiling"),
            _ => None,
        }
    }

    pub fn resource_limit_report(&self) -> Option<String> {
        let end = self.resource_limit_end()?;
        let detail = match self.state? {
            LlmRunnerLineageRunState::BudgetExhausted => self
                .budget_exhausted
                .as_ref()
                .map(|d| format!("{} (limit {}, spent {})", d.cause, d.limit, d.spent)),
            LlmRunnerLineageRunState::ContextCeiling => self
                .context_ceiling
                .as_ref()
                .map(|d| format!("{} (window {}, size {})", d.cause, d.window, d.size)),
            _ => None,
        };
        Some(format!(
            "Runner ended run {}: {end}: {}. No model or provider failure was reported.",
            self.run_id.as_deref().unwrap_or("(not reported)"),
            detail.as_deref().unwrap_or("cause not reported")
        ))
    }

    pub fn matches_current_run(&self, state: &LlmRunnerRunState) -> bool {
        let anchor = if matches!(
            self.state,
            Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
        ) {
            state.current_run_id()
        } else {
            state.status_run_id()
        };
        self.run_id
            .as_deref()
            .is_none_or(|run_id| anchor == Some(run_id))
    }
    /// Whether the provider refused the run's input (see [`is_provider_refusal_finish`]).
    pub fn provider_refused(&self) -> bool {
        self.final_step_finish_reason
            .as_deref()
            .is_some_and(is_provider_refusal_finish)
    }
}

/// The outcome code core records when a provider refused a run's input on safety grounds.
/// Such a reply is neither malformed nor empty: the model declined, and it declines the same
/// input again, so no caller resends it to the same model.
pub const PROVIDER_REFUSED: &str = "provider_refused";

/// An `account_limit_exhausted` error that names the provider account it hit. Broca's typed
/// error (broca-protocol `ProviderError`, crates/broca-protocol/src/error.rs) carries
/// `account_ref` (the run's selected account), `limit_window` (for example `seven_day`) and
/// `resets_at_ms` (when that account's window refills). Such an error walls one account,
/// not the model route: every other account on the route may still have room, so core
/// records no route cooldown or quota wall for it. Admission and terminal-run
/// recovery use a bounded account wait rather than switching model routes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountScopedLimit {
    pub account_ref: Option<String>,
    pub limit_window: Option<String>,
    pub resets_at_ms: Option<i64>,
}

impl AccountScopedLimit {
    /// `account <ref>, window <name>` for log lines and notices, `unknown` where Broca
    /// left a field out.
    pub fn describe(&self) -> String {
        format!(
            "account {}, window {}",
            self.account_ref.as_deref().unwrap_or("unknown"),
            self.limit_window.as_deref().unwrap_or("unknown")
        )
    }
}

/// Whether the runner refused a `session.send` in a way the same request can never get
/// past, so resending the frozen payload only repeats the refusal and the attempt should
/// end at once.
///
/// Decided by the refusal's code alone ([`refusal_rule::retryable_refusal_code`]): every
/// runner code the contract does not list as retryable is final, whatever its `detail`
/// says, and so is a code this build does not know. `detail.class` describes the refusal
/// but never changes this answer. Route refusals from the subc daemon and errors that
/// are not module refusals (transport failures, an unknown outcome) are not permanent
/// here; their callers keep their own handling.
pub fn is_permanent_send_refusal(error: &LlmRunnerConsumerError) -> bool {
    let LlmRunnerConsumerError::Module { method, code, .. } = error else {
        return false;
    };
    !refusal_rule::daemon_route_refusal(method, code) && !refusal_rule::retryable_refusal_code(code)
}

/// The runner's code when a send was refused before any run because the chosen
/// model can't be opened at all, which routing records as a launch failure of
/// that route: `open_failed` or `variant_unsupported` (the runner's catalog has
/// no row for the model, or not that variant), recognized by code alone. Both
/// are final refusals. Other final refusals describe core's own request, not
/// the route, so they are not reported against the model.
pub fn permanent_open_refusal_code(error: &LlmRunnerConsumerError) -> Option<&str> {
    match error {
        LlmRunnerConsumerError::Module { method, code, .. }
            if matches!(code.as_str(), "open_failed" | "variant_unsupported")
                && !refusal_rule::daemon_route_refusal(method, code) =>
        {
            Some(code)
        }
        _ => None,
    }
}

/// A `session.read` refusal that no later read of the same session can get past.
///
/// Before Broca 0.3.235, reading a session whose log was gone returned an empty transcript.
/// Broca now refuses that read instead, and a reader that treats every read error as
/// "try again later" would wait for a transcript that can never arrive. Readers that used
/// to settle on an empty transcript should settle the same way on either kind below.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionReadRefusal {
    /// `history_unreachable`: Broca's index knows the session but its log is gone, so the
    /// session has no readable history and never will.
    HistoryUnreachable,
    /// `open_failed`: Broca could not open the session. The code is final under the
    /// runner contract whatever its `detail.class` says, so the history is unreadable
    /// for good.
    PermanentOpenFailure,
}

/// Classify a `session.read` error by Broca's code alone, never by `detail` or message
/// text. `None` keeps the caller's existing handling: transport failures, a daemon route
/// refusal and every other code may still heal.
pub fn session_read_refusal(error: &LlmRunnerConsumerError) -> Option<SessionReadRefusal> {
    let LlmRunnerConsumerError::Module { method, code, .. } = error else {
        return None;
    };
    if refusal_rule::daemon_route_refusal(method, code) {
        return None;
    }
    match code.as_str() {
        "history_unreachable" => Some(SessionReadRefusal::HistoryUnreachable),
        "open_failed" => Some(SessionReadRefusal::PermanentOpenFailure),
        _ => None,
    }
}

/// What core remembers about the failing Broca reads of one session: the refusal Broca
/// answered with and when the failures began. Only Broca's code and `detail.class` are
/// kept, never the message, so a log line built from it cannot carry message text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrocaReadFailure {
    /// Broca's refusal code; `None` when the call failed before Broca answered.
    pub code: Option<String>,
    /// Broca's `detail.class` for the refusal, when it sent one.
    pub class: Option<String>,
    /// The shared classifier's verdict: `Some` when no later read can succeed.
    pub verdict: Option<SessionReadRefusal>,
    /// When reads of this session began failing. A later failure, even with another
    /// code, never moves it.
    pub since_ms: i64,
    /// Whether core already logged that it holds this session as a live one.
    pub hold_logged: bool,
}

impl BrocaReadFailure {
    pub fn from_error(error: &LlmRunnerConsumerError, since_ms: i64) -> Self {
        let (code, class) = match error {
            LlmRunnerConsumerError::Module { code, detail, .. } => (
                Some(code.clone()),
                detail
                    .as_ref()
                    .and_then(|detail| detail.get("class"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            ),
            _ => (None, None),
        };
        Self {
            code,
            class,
            verdict: session_read_refusal(error),
            since_ms,
            hold_logged: false,
        }
    }

    /// `code=<code> class=<class> verdict=<verdict>` for log lines; no message text.
    pub fn describe(&self) -> String {
        self.describe_for_runner("Broca")
    }

    pub fn describe_for_runner(&self, runner: &str) -> String {
        let verdict = match self.verdict {
            Some(SessionReadRefusal::HistoryUnreachable) => "permanent (history unreachable)",
            Some(SessionReadRefusal::PermanentOpenFailure) => "permanent (open failed)",
            None => "transient",
        };
        format!(
            "code={} class={} verdict={verdict}",
            self.code
                .clone()
                .unwrap_or_else(|| format!("none (no {runner} reply)")),
            self.class.as_deref().unwrap_or("none"),
        )
    }
}

/// The account a Broca error is scoped to. Two kinds of typed error can be scoped: an
/// `account_limit_exhausted` error, and a billing wall (`billing_exhausted`, or the legacy
/// `insufficient_quota`), where one credential is out of credit. Either one names its
/// account when `account_ref` is set, or when both `limit_window` and `resets_at_ms` are.
/// A named account says nothing about the provider's other credentials, so the error
/// walls no route, and routing's account selection skips that credential at the next
/// admission. An error that names no account returns None. An unnamed
/// `account_limit_exhausted` is then retried later on a bounded timer rather than walling
/// the model route; an unnamed billing wall walls the whole provider. Only the error
/// object Broca sends with these fields at its top level is read, using Broca's
/// snake_case field names.
pub fn account_scoped_limit(error: &Value) -> Option<AccountScopedLimit> {
    let object = error.as_object()?;
    let code = object.get("provider_code").and_then(Value::as_str)?;
    if code != quota::ACCOUNT_LIMIT_EXHAUSTED && !quota::is_billing_wall_code(code) {
        return None;
    }
    let text = |key: &str| {
        object
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    };
    let limit = AccountScopedLimit {
        account_ref: text("account_ref"),
        limit_window: text("limit_window"),
        resets_at_ms: object.get("resets_at_ms").and_then(Value::as_i64),
    };
    let names_account = limit.account_ref.is_some()
        || (limit.limit_window.is_some() && limit.resets_at_ms.is_some());
    names_account.then_some(limit)
}

mod oneshot_failure;
pub use oneshot_failure::{
    is_runner_resource_limit, oneshot_contract_error, oneshot_failure_route_outcome,
    oneshot_request_invalid,
};

/// Whether a step finish reason is a provider refusal. Broca normalizes every provider's
/// safety stop (Anthropic `stop_reason: "refusal"`, OpenAI `content_filter`, Gemini `SAFETY`)
/// to `content_filter`.
pub fn is_provider_refusal_finish(reason: &str) -> bool {
    let reason = reason.trim();
    reason.eq_ignore_ascii_case("content_filter") || reason.eq_ignore_ascii_case("ContentFilter")
}

/// Reads a run's final step finish reason from a Broca `run_finished` unit, if it carries one.
pub fn final_step_finish_reason_of_unit(unit: &Value) -> Option<&str> {
    finish_reason_of(unit)
}

mod provider_names;
pub use provider_names::{
    is_anthropic_family, is_anthropic_family_from_parts, normalize_llm_runner_model_id,
    provider_display_name, provider_refusal_reason,
};

// PartialEq only: lineage_state carries the f64 retry hint (no Eq for f64).
#[derive(Debug, Clone, PartialEq)]
pub struct LlmRunnerReadSnapshot {
    pub messages: Vec<CanonicalMessage>,
    pub lineage_state: LlmRunnerLineageState,
}

/// One page returned by Broca's session.read. The cursor is a forward ordinal owned by
/// Broca; callers must pass it back instead of reading the whole WAL and slicing locally.
// PartialEq only: lineage_state carries the f64 retry hint (no Eq for f64).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LlmRunnerReadPage {
    pub messages: Vec<LlmRunnerReadPageMessage>,
    pub next_from_ordinal: Option<u64>,
    pub head: Option<LlmRunnerReadHead>,
    pub incarnation: Option<String>,
    pub lineage_state: LlmRunnerLineageState,
    pub history_version: Option<u64>,
}

impl LlmRunnerReadPage {
    /// An opaque UI version binding cached ordinals to the runner's snapshot pair.
    pub fn snapshot_identity(&self) -> Option<String> {
        Some(json!([self.history_version?, self.incarnation.as_ref()?]).to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRunnerReadHead {
    pub wal_seq: u64,
    pub sub_index: u64,
    #[serde(default)]
    pub incarnation: Option<String>,
    #[serde(default)]
    pub digest: Option<String>,
}

impl LlmRunnerReadHead {
    pub fn into_stream_cursor(self) -> Result<LlmRunnerStreamCursor, LlmRunnerConsumerError> {
        // Broca encodes cursor sub_index as u32. Reads remain u64-tolerant, but
        // every cursor we send back must prove the producer's outbound bound.
        let sub_index = u32::try_from(self.sub_index).map_err(|_| {
            msg(format!(
                "session.subscribe cursor sub_index {} exceeds Broca's u32 bound",
                self.sub_index
            ))
        })?;
        debug_assert_eq!(u64::from(sub_index), self.sub_index);
        Ok(LlmRunnerStreamCursor {
            wal_seq: self.wal_seq,
            sub_index,
            incarnation: self.incarnation,
            digest: self.digest,
        })
    }
}

pub use read_message::{LlmRunnerReadPagePart, LlmRunnerReadToolTime};

mod read_page_message;
pub use read_page_message::{LlmRunnerReadPageMessage, ReadDeliveryOrigin};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRunnerRetractOutcome {
    Retracted,
    AlreadyStarted,
    NotPending,
    /// The session is gone; the runner did not retract a submission.
    #[serde(skip)]
    Expired,
}

#[derive(Debug, Deserialize)]
pub struct LlmRunnerSubscriptionEnvelope {
    kind: String,
    #[serde(default)]
    state: Option<Value>,
    #[serde(default)]
    cursor: Option<LlmRunnerStreamCursor>,
    #[serde(default)]
    unit: Option<Value>,
    #[serde(default, deserialize_with = "decode_used_subscription_event")]
    pub event: Option<Value>,
}

fn decode_used_subscription_event<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<&serde_json::value::RawValue>::deserialize(deserializer)?;
    let Some(raw) = raw else { return Ok(None) };
    #[derive(Deserialize)]
    struct Kind<'a> {
        #[serde(rename = "type", borrow)]
        event_type: Option<std::borrow::Cow<'a, str>>,
        #[serde(borrow)]
        kind: Option<std::borrow::Cow<'a, str>>,
    }
    let header: Kind<'_> = match serde_json::from_str(raw.get()) {
        Ok(header) => header,
        Err(_) => {
            return serde_json::from_str(raw.get())
                .map(Some)
                .map_err(serde::de::Error::custom)
        }
    };
    let kind = header.event_type.as_deref().or(header.kind.as_deref());
    if kind == Some(cortexkit_role_llm_runner::live::event_types::RICH_UI_CHANGED) {
        // The live display does not use rich UI stamps. Ignore the event without
        // turning it into a display reset or hiding any control unit in the frame.
        return Ok(None);
    }
    if matches!(
        kind,
        Some(
            "text_delta"
                | "TextDelta"
                | "reasoning_delta"
                | "ReasoningDelta"
                | "display_gap"
                | "DisplayGap"
                | "display_reset"
                | "DisplayReset"
                | "run_started"
                | "run_finished"
                | "run_paused"
                | "session_refresh_failed"
                | "tool_changed"
        )
    ) {
        #[cfg(any(test, feature = "test-support"))]
        SUBSCRIPTION_EVENT_MATERIALIZATIONS.with(|count| count.set(count.get() + 1));
        return serde_json::from_str(raw.get())
            .map(Some)
            .map_err(serde::de::Error::custom);
    }
    // Unused live payloads can contain arbitrarily large partial tool inputs. Keep
    // only their discriminator for routing and unknown-kind diagnostics.
    let mut event = serde_json::Map::new();
    if let Some(kind) = header.event_type {
        event.insert("type".into(), Value::String(kind.into_owned()));
    }
    if let Some(kind) = header.kind {
        event.insert("kind".into(), Value::String(kind.into_owned()));
    }
    Ok(Some(Value::Object(event)))
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub static SUBSCRIPTION_EVENT_MATERIALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Pure mapping table. `our_initiated` only decides who a cancel is attributed to: an
/// interrupted run is interrupted whether or not this process was also cancelling it.
pub fn map_finish_reason(reason: &str, our_initiated: bool) -> FinishReasonClass {
    match reason {
        "Completed" | "completed" => FinishReasonClass::Stop,
        "MaxSteps" | "max_steps" | "maxsteps" => FinishReasonClass::Length,
        "BudgetExhausted" | "budget_exhausted" => FinishReasonClass::BudgetExhausted,
        "ContextCeiling" | "context_ceiling" => FinishReasonClass::ContextCeiling,
        "Cancelled" | "cancelled" => FinishReasonClass::Cancelled {
            by_us: our_initiated,
        },
        "Interrupted" | "interrupted" => FinishReasonClass::Interrupted,
        "Error" | "error" => FinishReasonClass::Error,
        "TransformUnavailable" | "transform_unavailable" | "transformunavailable" => {
            FinishReasonClass::Transient
        }
        "Paused" | "paused" => FinishReasonClass::Paused,
        _ => FinishReasonClass::Unknown,
    }
}

/// The canonical status for a finish class. A paused run and a run whose transform is
/// unavailable are resumable under the same run id, so neither is terminal (terminalizing
/// would abandon a run that continues after re-auth), but neither is generating either: both
/// map to `Waiting`, which the task lifecycle does not count as progress. The pause reason
/// itself is only known from the status snapshot, so a bare `Paused` class reads as
/// `WaitingOn::Paused`; [`map_status_snapshot`] refines it to `AuthRequired`.
pub fn status_for_finish(class: FinishReasonClass) -> CanonicalStatus {
    match class {
        FinishReasonClass::Stop | FinishReasonClass::Length => CanonicalStatus::Idle,
        // A cancel, an ambiguous tool dispatch, and a state Broca cannot name all end the run
        // without a clean finish. None of them claims the run crashed, and none reads as idle,
        // which a completion gate would take as a candidate for success.
        FinishReasonClass::Cancelled { .. }
        | FinishReasonClass::BudgetExhausted
        | FinishReasonClass::ContextCeiling
        | FinishReasonClass::Interrupted
        | FinishReasonClass::Unknown => CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted,
        },
        FinishReasonClass::Error => CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed,
        },
        FinishReasonClass::Transient => CanonicalStatus::Waiting {
            on: WaitingOn::TransformUnavailable,
        },
        FinishReasonClass::Paused => CanonicalStatus::Waiting {
            on: WaitingOn::Paused,
        },
    }
}

/// The lineage state a finish class records. Unlike the canonical status, this keeps
/// cancelled, interrupted, paused, and unknown apart.
fn lineage_state_for_finish(class: FinishReasonClass) -> LlmRunnerLineageRunState {
    match class {
        FinishReasonClass::Stop => LlmRunnerLineageRunState::Completed,
        FinishReasonClass::Length => LlmRunnerLineageRunState::MaxSteps,
        FinishReasonClass::BudgetExhausted => LlmRunnerLineageRunState::BudgetExhausted,
        FinishReasonClass::ContextCeiling => LlmRunnerLineageRunState::ContextCeiling,
        FinishReasonClass::Cancelled { .. } => LlmRunnerLineageRunState::Cancelled,
        FinishReasonClass::Interrupted => LlmRunnerLineageRunState::Interrupted,
        FinishReasonClass::Error => LlmRunnerLineageRunState::Error,
        FinishReasonClass::Transient => LlmRunnerLineageRunState::TransformUnavailable,
        FinishReasonClass::Paused => LlmRunnerLineageRunState::Paused,
        FinishReasonClass::Unknown => LlmRunnerLineageRunState::Unknown,
    }
}

/// Who stopped a run in `state`, given whether this process was aborting it. Only a
/// cancelled run, or an interrupted one while our cancel was in flight, has a stopper.
fn cancel_origin_for(
    state: LlmRunnerLineageRunState,
    our_initiated: bool,
) -> Option<LlmRunnerCancelOrigin> {
    match state {
        LlmRunnerLineageRunState::Cancelled if our_initiated => Some(LlmRunnerCancelOrigin::Ours),
        LlmRunnerLineageRunState::Cancelled => Some(LlmRunnerCancelOrigin::Foreign),
        LlmRunnerLineageRunState::Interrupted if our_initiated => Some(LlmRunnerCancelOrigin::Ours),
        _ => None,
    }
}

/// Broca's `indeterminate_tool_calls`: absent stays `None`, and a malformed value is
/// reported rather than silently read as "no calls in doubt".
fn indeterminate_tool_calls_from(value: Option<&Value>) -> Option<Vec<String>> {
    let value = value.filter(|value| !value.is_null())?;
    match serde_json::from_value::<Vec<String>>(value.clone()) {
        Ok(calls) => Some(calls),
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: Broca indeterminate_tool_calls has an unexpected shape ({error}): {value}"
            );
            None
        }
    }
}

/// `session.send` response: the engine's tagged `SendResult`: an admitted run is
/// `{state: "active", run_id}`, or a queued submission with an optional submission ID.
/// A keyed resend of a terminal run returns `finished`; its reason is open text.
/// A restart-paused run accepts a durable steer or its keyed resend as `paused`;
/// that receipt proves admission, not delivery or completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LlmRunnerSendResponse {
    Active {
        run_id: String,
    },
    Paused {
        run_id: String,
        pause_reason: String,
    },
    Finished {
        run_id: String,
        reason: String,
    },
    Pending {
        #[serde(skip_serializing_if = "Option::is_none")]
        submission_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        send_awaits: Option<RunnerSendWait>,
    },
    NotDelivered {
        reason: String,
    },
    DeliveredStepWithoutRun,
    Unknown,
}

/// How Broca's `delivered` receipt says a send reached the model: folded into a
/// running turn as a `step`, or rendered as its own `turn`. Either one proves
/// delivery. Without one, a reply does not prove delivery, though its state
/// may still prove the send was not delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRunnerDeliveredAs {
    Step,
    Turn,
}

/// A `session.send` or `session.send_status` reply as decoded, with its delivery
/// receipt kept. [`LlmRunnerSendResponse`] is the same reply without the
/// receipt. Both come from this one decoder, so a caller that needs
/// `delivered.as` reads exactly what every other caller reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LlmRunnerSendReply {
    pub response: LlmRunnerSendResponse,
    /// `delivered.as` when it is `step` or `turn`. `delivered.as == "unknown"`
    /// decodes as [`LlmRunnerSendResponse::Unknown`] with no receipt.
    pub delivered: Option<LlmRunnerDeliveredAs>,
    /// The run named by a reply without a delivery receipt, including a pending allocation.
    #[serde(skip)]
    pub unreceipted_run_id: Option<String>,
    /// Exact reply fields for callers that need stronger delivery proof than
    /// the `response` field supplies.
    #[serde(skip)]
    pub correlation: LlmRunnerSendCorrelation,
}

impl<'de> Deserialize<'de> for LlmRunnerSendResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        LlmRunnerSendReply::deserialize(deserializer).map(|reply| reply.response)
    }
}

/// Decode one `session.send` or `session.send_status` RPC envelope (`{"result": ...}`)
/// with its delivery receipt, through the same decoder every send uses.
pub fn decode_send_reply_envelope(
    method: &str,
    bytes: &[u8],
) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
    parse_envelope(method, bytes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRunnerLineageRunState {
    Idle,
    #[serde(alias = "running")]
    Active,
    Paused,
    Interrupted,
    Completed,
    MaxSteps,
    BudgetExhausted,
    ContextCeiling,
    Cancelled,
    Error,
    TransformUnavailable,
    /// Broca's per-run `unknown`: it holds no record of the run.
    Unknown,
    /// A future state is not proof that the run ended. Keep waiting for a known state.
    #[serde(other)]
    Unrecognized,
}

fn default_llm_runner_error_class() -> String {
    "LlmRunnerError".to_string()
}

// PartialEq only: retry_after_secs is f64 (producer serves fractional
// seconds), and f64 has no total equality for Eq to derive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LlmRunnerLineageError {
    /// Broca's typed errors carry a class, while older terminal envelopes may omit
    /// it or call it `name`. A generic class keeps those terminal pages decodable
    /// so the manager can still observe and classify a worker crash.
    #[serde(default = "default_llm_runner_error_class", alias = "name")]
    pub class: String,
    pub message: String,
    #[serde(default)]
    pub status: Option<i64>,
    /// f64, not i64: the producer serves fractional seconds (captured 30.0 -
    /// BROCA 6beafcb), and serde only applies `default` to a MISSING field, so
    /// an integer decode would fail the WHOLE page envelope exactly when a run
    /// errored - the one page whose decode matters most.
    #[serde(default)]
    pub retry_after_secs: Option<f64>,
    #[serde(default)]
    pub provider_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_subcode: Option<String>,
    /// Broca's account-limit fields (see [`AccountScopedLimit`]). They are kept so a
    /// harvested error still names the exhausted account; dropping them here made a
    /// one-account limit look route-wide and walled the whole model route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_window: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    /// The credential ID also identifies an exhausted account when Broca supplies
    /// no account alias or reset. Keep it when falling back to transcript errors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_id: Option<String>,
}

// PartialEq only: the error block carries an f64 (see LlmRunnerLineageError).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct LlmRunnerLineageState {
    #[serde(default, alias = "lastRunId", alias = "last_run")]
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub state: Option<LlmRunnerLineageRunState>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    #[serde(default)]
    pub error: Option<LlmRunnerLineageError>,
    /// Additive future Broca field. Keep it raw so unsupported shapes remain absent rather
    /// than turning malformed or partial reports into fabricated zero measurements.
    #[serde(default)]
    pub usage: Option<Value>,
}

// Inline-body projection, used only after the published ReadPage validates a reply.
#[derive(Debug, Default, Deserialize)]
pub struct LlmRunnerReadEnvelope {
    #[serde(default)]
    pub messages: Vec<LlmRunnerReadMessage>,
    #[serde(default, alias = "nextFromOrdinal")]
    pub next_from_ordinal: Option<u64>,
    #[serde(default)]
    pub head: Option<LlmRunnerReadHead>,
    #[serde(default)]
    pub incarnation: String,
    #[serde(default)]
    pub lineage_state: LlmRunnerLineageState,
    #[serde(default)]
    pub history_version: u64,
}

#[derive(Debug, Deserialize)]
pub struct LlmRunnerReadMessage {
    pub ordinal: u64,
    #[serde(default)]
    pub mid: Option<String>,
    #[serde(default)]
    pub notice: bool,
    pub message: LlmRunnerWireMessage,
    // A descriptor can report both write time and creation time; they are separate facts.
    #[serde(default)]
    pub written_at: Option<i64>,
    #[serde(
        default,
        alias = "createdAtMs",
        alias = "created_at",
        alias = "createdAt",
        alias = "timestampMs",
        alias = "timestamp_ms"
    )]
    pub created_at_ms: Option<i64>,
    #[serde(default, alias = "completedAtMs", alias = "completed_at")]
    pub completed_at_ms: Option<i64>,
    #[serde(default)]
    pub tool_times: Vec<LlmRunnerReadToolTime>,
    #[serde(flatten)]
    pub host_facts: LlmRunnerReadHostFacts,
}

#[derive(Debug, Default, Deserialize)]
pub struct LlmRunnerReadHostFacts {
    #[serde(flatten)]
    delivery_origin: ReadDeliveryOrigin,
    #[serde(default)]
    host_parts: Vec<LlmRunnerHostPart>,
    #[serde(default)]
    part_keys: Vec<String>,
    #[serde(default)]
    part_digests: Vec<Value>,
    #[serde(default)]
    tool_times: Vec<LlmRunnerReadToolTime>,
    #[serde(default)]
    tool_calls: Vec<read_message::LlmRunnerReadToolCall>,
}

#[derive(Debug, Deserialize)]
struct LlmRunnerHostPart {
    part: String,
    #[serde(default)]
    host_code: Option<String>,
}

mod read_message;
pub use read_message::LlmRunnerWireMessage;
pub(crate) mod host_frame;
pub use host_frame::ReadHostFrame;
use host_frame::{discard_undecodable_host_frame, verified_host_frames, VerifiedHostFrames};
pub use read_message::read_envelope_to_page;
use read_message::read_envelope_to_page_with_frames;

#[derive(Debug, Deserialize)]
pub struct RunStatusEnvelope {
    // Raw until validated: a partial or malformed additive member must not
    // make the entire status response unreadable.
    #[serde(default)]
    pub auth: Option<Value>,
    // The credential Broca froze for the run. Raw for the same reason as `auth`:
    // a malformed value must not make the status unreadable.
    #[serde(default)]
    pub auth_selection: Option<Value>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub state: Option<LlmRunnerLineageRunState>,
    // Malformed optional wait metadata must not invalidate an otherwise usable status.
    #[serde(default)]
    pub awaits: Option<Value>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub pause_reason: Option<String>,
    #[serde(default)]
    pub spend_limit: Option<Value>,
    #[serde(default)]
    pub undelivered_steers: Option<Vec<String>>,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub usage: Option<Value>,
    #[serde(default)]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub indeterminate_tool_calls: Option<Value>,
    #[serde(default, alias = "finalStepFinishReason")]
    pub final_step_finish_reason: Option<String>,
    /// `finish` (llm-runner 0.7.48), raw: a fallback for `final_step_finish_reason`.
    #[serde(default)]
    pub finish: Option<Value>,
    // Keep step raw until field validation so malformed optional `run.status.step` data cannot
    // reject the containing status reply.
    #[serde(default)]
    pub step: Option<Value>,
    // Raw for the same reason: what Broca reports about a structured-output run is read
    // leniently and dropped when it does not decode.
    #[serde(default)]
    pub structured_output: Option<Value>,
    #[serde(default)]
    pub deadline_ms: Option<Value>,
    #[serde(default)]
    pub resume_not_before_ms: Option<Value>,
    #[serde(default)]
    pub held_calls: Option<Value>,
    #[serde(default)]
    pub detail: Option<Value>,
    #[serde(default)]
    pub context_ceiling: Option<Value>,
}

pub enum ConsumerConnections {
    Connected {
        consumer: Arc<CatalogConsumer>,
        /// This second connection uses a dedicated runtime so its socket reader stays responsive
        /// while the module's main runtime is doing other work.
        subscription_consumer: Arc<CatalogConsumer>,
    },
    #[cfg(any(test, feature = "test-support"))]
    RawCallTest(Arc<dyn RawCallTransport>),
}

#[cfg(any(test, feature = "test-support"))]
pub trait RawCallTransport: Send + Sync {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;

    /// [`Self::call`] for a route opened under `scope`. The default ignores the
    /// scope. A stand-in that models Broca overrides this and refuses inline
    /// tools on a scoped session.
    fn call_scoped<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        scope: Option<&subc_client_rs::ScopeSelector>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        let _ = scope;
        self.call(target, identity, body, options)
    }

    fn close_route<'a>(
        &'a self,
        _identity: BindIdentity,
        _subscription: bool,
        _options: subc_client_rs::CloseRouteOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }

    fn subscribe_for_test(
        &self,
        _identity: BindIdentity,
        _from: LlmRunnerSubscribeFrom,
    ) -> Option<DrainedSubscription> {
        None
    }
}

/// Outbound consumer connection to an llm-runner management surface.
pub struct LlmRunnerConsumer {
    pub connections: ConsumerConnections,
    pub target: RouteTarget,
    pub placement: Option<prefrontal_core::manager::substrate::WorkerPlacement>,
    /// Discovery has no worker session; anchor its metadata to the daemon's directory.
    pub describe_identity: BindIdentity,
    /// Optional registry access for local project-id lookups, not wire identity.
    pub project_ids: Option<BrocaProjectIds>,
    pub worker_store: Option<Arc<AlfonsoCoreStore>>,
    pub read_events:
        std::sync::Mutex<std::sync::Weak<crate::bus::broca_run_events::BrocaRunEvents>>,
    /// Shared across the short-lived effect executors used by successive status passes.
    pub queued_send_polls: std::sync::Mutex<BTreeMap<(PathBuf, String, String), QueuedSendPoll>>,
    pub session_registrations: crate::entorhinal_sessions::BrocaRegistrations,
    /// Whether the connected Broca accepts `session.send` `delivery` (see `send_delivery`).
    pub send_delivery_gate: SendDeliveryGateCell,
    /// Full `role.describe` data shared by optional runner features on this connection.
    pub role_describe_cache: RoleDescribeCacheCell,
    pub worker_describe_cache: RoleDescribeCacheCell,
    /// Whether the connected Broca admits sessions from a fetch plan.
    pub plan_gate: SendDeliveryGateCell,
    pub optional_tools_gate: SendDeliveryGateCell,
    /// Logs once when a session's calls start failing, and once when they recover.
    pub call_failures: call_failure_log::CallFailureLog,
    pub outage_tracker: crate::task_lifecycle::runner_wait::OutageTracker,
    pub raw_send_requests:
        tokio::sync::Mutex<BTreeMap<(PathBuf, String), BTreeMap<String, RawSendRequest>>>,
    pub opened_sessions: std::sync::Mutex<OpenedSessions>,
    /// Immutable step receipts, not run status: these sends cannot have admitted
    /// a new run. Losing or evicting a receipt only costs another repair read.
    pub inbox_step_receipts:
        std::sync::Mutex<std::collections::VecDeque<(PathBuf, String, String)>>,
    pub send_policy_logged: std::sync::Mutex<BTreeSet<String>>,
    pub send_evidence: tokio::sync::Mutex<BTreeMap<(PathBuf, String, String), Option<Value>>>,
}

pub struct QueuedSendPoll {
    pub next_read: tokio::time::Instant,
    pub delay: Duration,
    pub session_changes: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SendFollowMode {
    WaitForReceipt,
    Once,
    ReadOnly,
}

pub const MAX_OPENED_SESSIONS: usize = 4096;
pub const MAX_INBOX_STEP_RECEIPTS: usize = 4096;
pub const RAW_OPENS_SESSION_KEY: &str = "substrate_raw_opens_session";

/// Only the fact that a session has opened is cached, never prompts or run IDs.
/// Least-recently-used entries are evicted so daemon uptime cannot grow it.
#[derive(Default)]
pub struct OpenedSessions {
    pub sessions: BTreeMap<(PathBuf, String), u128>,
    pub recency: BTreeMap<u128, (PathBuf, String)>,
    clock: u128,
}

impl OpenedSessions {
    pub fn contains(&mut self, key: &(PathBuf, String)) -> bool {
        if !self.sessions.contains_key(key) {
            return false;
        }
        self.remember(key.clone());
        true
    }

    pub fn remember(&mut self, key: (PathBuf, String)) {
        if let Some(age) = self.sessions.remove(&key) {
            self.recency.remove(&age);
        }
        if self.sessions.len() == MAX_OPENED_SESSIONS {
            if let Some((_, oldest)) = self.recency.pop_first() {
                self.sessions.remove(&oldest);
            }
        }
        self.clock += 1;
        self.sessions.insert(key.clone(), self.clock);
        self.recency.insert(self.clock, key);
    }

    fn remove(&mut self, key: &(PathBuf, String)) {
        if let Some(age) = self.sessions.remove(key) {
            self.recency.remove(&age);
        }
    }
}

/// Mark the first send of a session whose ID the caller just allocated, avoiding
/// a session.baseline query to ask Broca whether that session already opened.
/// This request metadata is removed before the Broca wire call.
pub fn mark_raw_session_opening(payload: &mut Value) {
    payload[RAW_OPENS_SESSION_KEY] = Value::Bool(true);
}

#[derive(Clone)]
pub struct RawSendRequest {
    pub input: Value,
    pub wire: Value,
}

/// How long a root that resolved to no registered project is trusted before
/// asking the registry again, so a project registered later starts carrying
/// its id without a module restart and without a registry call per Broca call.
const UNREGISTERED_ROOT_RECHECK: std::time::Duration = std::time::Duration::from_secs(60);

/// Registered project ids for roots used by Broca sessions, cached per root.
/// Only registered or alias resolutions yield an id; implicit and unavailable
/// answers are retried after `UNREGISTERED_ROOT_RECHECK`. A known id survives
/// registry outages. Project location travels in scope metadata, not bind labels.
#[derive(Clone)]
pub struct BrocaProjectIds {
    resolver: SharedProjectsConsumer,
    cache: Arc<std::sync::Mutex<HashMap<PathBuf, CachedBrocaProjectId>>>,
}

#[derive(Clone)]
enum CachedBrocaProjectId {
    Registered(String),
    Unregistered(std::time::Instant),
}

impl BrocaProjectIds {
    pub fn new(resolver: SharedProjectsConsumer) -> Self {
        Self {
            resolver,
            cache: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// The registered project id for `project_root`, or `None` when the
    /// registry has none to give (not a registered project, registry disabled,
    /// absent or unreachable).
    pub async fn project_id_for(&self, project_root: &Path) -> Option<String> {
        if let Some(cached) = self.cached(project_root) {
            return cached;
        }
        let resolved = match self.resolver.stamp_project_id(project_root).await {
            Ok(ProjectStampOutcome::Resolved {
                project_id,
                via: ProjectResolveVia::Registered | ProjectResolveVia::Alias,
            }) => Some(project_id),
            _ => None,
        };
        if let Ok(mut cache) = self.cache.lock() {
            let entry = match &resolved {
                Some(project_id) => CachedBrocaProjectId::Registered(project_id.clone()),
                None => CachedBrocaProjectId::Unregistered(std::time::Instant::now()),
            };
            // A concurrent resolution may have stored a registered id first; keep it.
            let slot = cache
                .entry(project_root.to_path_buf())
                .or_insert(entry.clone());
            if !matches!(slot, CachedBrocaProjectId::Registered(_)) {
                *slot = entry;
            }
            if let CachedBrocaProjectId::Registered(project_id) = slot {
                return Some(project_id.clone());
            }
        }
        resolved
    }

    /// `Some(answer)` when the cache can answer for `project_root` without the registry.
    fn cached(&self, project_root: &Path) -> Option<Option<String>> {
        let cache = self.cache.lock().ok()?;
        match cache.get(project_root)? {
            CachedBrocaProjectId::Registered(project_id) => Some(Some(project_id.clone())),
            CachedBrocaProjectId::Unregistered(at) if at.elapsed() < UNREGISTERED_ROOT_RECHECK => {
                Some(None)
            }
            CachedBrocaProjectId::Unregistered(_) => None,
        }
    }

    /// Project-free Broca route identity; location travels on the selected scope.
    pub async fn bind_identity(&self, project_root: &Path, session: &str) -> BindIdentity {
        bind_identity(project_root, session)
    }
}

impl LlmRunnerConsumer {
    pub fn inbox_send_joined_step(&self, root: &Path, session: &str, send_id: &str) -> bool {
        self.inbox_step_receipts
            .lock()
            .expect("inbox step receipts poisoned")
            .iter()
            .any(|(r, s, id)| r == root && s == session && id == send_id)
    }

    pub fn note_inbox_step_receipt(&self, root: &Path, session: &str, send_id: &str) {
        self.clear_owned_send_receipt(session, send_id);
        let mut receipts = self
            .inbox_step_receipts
            .lock()
            .expect("inbox step receipts poisoned");
        if receipts
            .iter()
            .any(|(r, s, id)| r == root && s == session && id == send_id)
        {
            return;
        }
        receipts.push_back((root.to_owned(), session.to_owned(), send_id.to_owned()));
        if receipts.len() > MAX_INBOX_STEP_RECEIPTS {
            receipts.pop_front();
        }
    }

    fn note_read_call(&self, session: &str, method: &str) {
        if matches!(
            method,
            OP_RUN_STATUS | OP_SESSION_READ | cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS
        ) {
            if let Some(events) = self
                .read_events
                .lock()
                .expect("Broca read counters poisoned")
                .upgrade()
            {
                let caller = crate::bus::broca_run_events::read_caller().unwrap_or_else(|| {
                    if self
                        .worker_store
                        .as_ref()
                        .is_some_and(|store| store.has_task_session(session).unwrap_or(false))
                    {
                        "other_worker"
                    } else {
                        "other"
                    }
                });
                events.note_read(caller, method);
            }
        }
    }

    pub fn set_read_events(&self, events: &Arc<crate::bus::broca_run_events::BrocaRunEvents>) {
        *self
            .read_events
            .lock()
            .expect("Broca read counters poisoned") = Arc::downgrade(events);
    }

    fn observation_lease(
        &self,
        project_root: &Path,
        session: &str,
        run: Option<&str>,
    ) -> Option<observation::Lease> {
        if self.is_thalamus() {
            return None;
        }
        let task = self
            .worker_store
            .as_ref()?
            .task_run_projection_by_session(session)
            .ok()??;
        if !matches!(task.substrate.as_deref(), Some("broca")) {
            return None;
        }
        let run = run.or(task.run_id.as_deref())?;
        let hub = self
            .read_events
            .lock()
            .expect("Broca read counters poisoned")
            .upgrade()?;
        hub.views.lease(
            &crate::bus::broca_run_events::session_ref_for(project_root, session),
            run,
        )
    }

    fn note_view_read(&self, operation: &str, reused: bool) {
        if let Some(hub) = self
            .read_events
            .lock()
            .expect("Broca read counters poisoned")
            .upgrade()
        {
            let purpose =
                crate::bus::broca_run_events::read_caller().unwrap_or(if operation == "page" {
                    "transcript_summary"
                } else {
                    "worker_status"
                });
            let action = if reused {
                "reuse"
            } else if observation::is_fresh() {
                "fresh"
            } else {
                "read"
            };
            // Logical view operations are separate from the existing wire-call counters.
            hub.note_read(&format!("shared_view.{purpose}.{action}"), operation);
        }
    }

    pub async fn observed_status_snapshot(
        &self,
        root: &Path,
        session: &str,
        run: Option<&str>,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        self.observed_status(root, session, run)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    pub async fn observed_status(
        &self,
        root: &Path,
        session: &str,
        run: Option<&str>,
    ) -> Result<(LlmRunnerStatusSnapshot, bool), LlmRunnerConsumerError> {
        let read = || {
            self.note_view_read("status", false);
            self.run_or_session_status_snapshot(root, session, run)
        };
        let Some(lease) = self.observation_lease(root, session, run) else {
            return read().await.map(|snapshot| (snapshot, false));
        };
        let (snapshot, reused) = lease.status(read).await?;
        if reused {
            self.note_view_read("status", true);
        }
        Ok((snapshot, reused))
    }

    pub async fn observed_transcript(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<(Arc<Vec<CanonicalMessage>>, Option<String>, bool), LlmRunnerConsumerError> {
        let read = || {
            self.note_view_read("transcript", false);
            self.read_with_diagnostics(root, session)
        };
        let Some(lease) = self.observation_lease(root, session, None) else {
            return read()
                .await
                .map(|(messages, gap)| (Arc::new(messages), gap, false));
        };
        let (transcript, reused) = lease.transcript(read).await?;
        if reused {
            self.note_view_read("transcript", true);
        }
        Ok((transcript.0, transcript.1, reused))
    }

    pub async fn connect(connection_file_path: &Path) -> Result<Self, LlmRunnerConsumerError> {
        Self::connect_runner(connection_file_path, MODULE_ID).await
    }

    pub async fn connect_runner(
        connection_file_path: &Path,
        module_id: &str,
    ) -> Result<Self, LlmRunnerConsumerError> {
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
            module_id,
            (module_id == THALAMUS_MODULE_ID).then_some("opencode"),
        );
        let connected = Self::connect_placement(connection_file_path, &placement).await?;
        let _ = connected.send_delivery_advertised().await;
        Ok(connected)
    }

    pub async fn connect_placement(
        connection_file_path: &Path,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Result<Self, LlmRunnerConsumerError> {
        let consumer = Arc::new(
            CatalogConsumer::connect(connection_file_path, ConsumerOptions::default())
                .await
                .map_err(|e| msg(format!("connect Broca consumer: {e}")))?,
        );
        // Connecting from a task on the stream runtime puts the connection's reader and
        // writer tasks there; reconnects are spawned by that reader, so they stay there.
        let path = connection_file_path.to_path_buf();
        let subscription_consumer = stream::broca_stream_runtime()
            .spawn(async move { CatalogConsumer::connect(&path, ConsumerOptions::default()).await })
            .await
            .map_err(|e| msg(format!("connect Broca subscription consumer: {e}")))?
            .map_err(|e| msg(format!("connect Broca subscription consumer: {e}")))?;
        let connected = Self {
            connections: ConsumerConnections::Connected {
                consumer: Arc::clone(&consumer),
                subscription_consumer: Arc::new(subscription_consumer),
            },
            target: RouteTarget::ManagementSurface {
                module_id: placement.module.clone(),
            },
            placement: Some(placement.clone()),
            describe_identity: BindIdentity::new(prefrontal_core::MODULE_ID, "broca-role-describe"),
            project_ids: None,
            worker_store: None,
            read_events: Default::default(),
            queued_send_polls: Default::default(),
            session_registrations: crate::entorhinal_sessions::BrocaRegistrations::new(
                connection_file_path.into(),
            )
            .with_runner(&placement.module)
            .with_catalog_consumer(Arc::new(tokio::sync::Mutex::new(Some(consumer)))),
            send_delivery_gate: SendDeliveryGateCell::default(),
            role_describe_cache: RoleDescribeCacheCell::default(),
            worker_describe_cache: RoleDescribeCacheCell::default(),
            plan_gate: SendDeliveryGateCell::default().quiet(),
            optional_tools_gate: SendDeliveryGateCell::default().quiet(),
            call_failures: Default::default(),
            outage_tracker: crate::task_lifecycle::runner_wait::OutageTracker::for_connection(
                connection_file_path,
            ),
            raw_send_requests: Default::default(),
            inbox_step_receipts: Default::default(),
            send_evidence: Default::default(),
            opened_sessions: Default::default(),
            send_policy_logged: Default::default(),
        };
        Ok(connected)
    }

    pub fn connection_epoch(&self) -> u64 {
        match &self.connections {
            ConsumerConnections::Connected { consumer, .. } => consumer.current_epoch(),
            #[cfg(any(test, feature = "test-support"))]
            ConsumerConnections::RawCallTest(_) => 1,
        }
    }

    fn consumer(&self) -> &CatalogConsumer {
        match &self.connections {
            ConsumerConnections::Connected { consumer, .. } => consumer,
            #[cfg(any(test, feature = "test-support"))]
            ConsumerConnections::RawCallTest(_) => {
                panic!("the test raw-call consumer does not provide other consumer operations")
            }
        }
    }

    fn subscription_consumer(&self) -> &Arc<CatalogConsumer> {
        match &self.connections {
            ConsumerConnections::Connected {
                subscription_consumer,
                ..
            } => subscription_consumer,
            #[cfg(any(test, feature = "test-support"))]
            ConsumerConnections::RawCallTest(_) => {
                panic!("the test raw-call consumer does not provide subscriptions")
            }
        }
    }

    /// Read the complete role description through one cache so optional capabilities do not
    /// trigger separate probes for the same daemon connection.
    pub async fn role_description(&self, epoch: u64) -> Option<Arc<Value>> {
        self.role_description_result(epoch).await.ok()
    }

    pub async fn routes_account_method(&self, method: &str) -> bool {
        let description = self.role_description(self.connection_epoch()).await;
        account_routing::routes_method(description.as_deref(), method)
    }

    pub async fn apikey_ownership(&self) -> account_routing::AccountOwnership {
        let runner_module = self.runner_name();
        let description = self
            .role_description_fresh(self.connection_epoch())
            .await
            .ok();
        let follows_account_choice = match &self.connections {
            ConsumerConnections::Connected { consumer, .. } => {
                match tokio::time::timeout(
                    ROLE_DESCRIBE_TIMEOUT,
                    consumer.catalog_for(&runner_module, ""),
                )
                .await
                {
                    Ok(Ok(catalog)) => account_routing::declaration_follows_account_choice(
                        &catalog.modules,
                        runner_module.as_str(),
                    ),
                    _ => None,
                }
            }
            #[cfg(any(test, feature = "test-support"))]
            ConsumerConnections::RawCallTest(_) => None,
        };
        account_routing::AccountOwnership::from_sources(
            runner_module,
            description.as_deref(),
            follows_account_choice,
        )
    }

    /// Like [`Self::role_description`], but keeps why the read failed so launch admission can
    /// tell "Broca is restarting" apart from "Broca answered without the capability".
    pub async fn role_description_result(&self, epoch: u64) -> Result<Arc<Value>, String> {
        self.role_description_typed(epoch)
            .await
            .map_err(|error| error.to_string())
    }

    /// Read `role.describe` from Broca now, refreshing the shared cache on success.
    pub async fn role_description_fresh(&self, epoch: u64) -> Result<Arc<Value>, String> {
        self.role_describe_cache
            .refresh_result(epoch, || self.read_role_description())
            .await
    }

    pub async fn read_role_description(&self) -> Result<Value, String> {
        self.read_role_description_at(self.describe_bind())
            .await
            .map_err(|error| error.to_string())
    }
    /// `opens_session` marks a worker send that opens its Broca session (the launch's first
    /// send, or the first send of a fresh session a revival moved the worker to). Such a
    /// send never carries an ordered `delivery` list: Broca reads a list like a steer, as
    /// "take every runner parameter this send omits from the session's frozen values", and
    /// refuses it for good on a session with no episode yet ("the session has no episode to
    /// take them from; name `model`"). Sent as a plain queue, Broca takes defaults instead.
    pub async fn apply_session_send_capabilities(
        &self,
        root: &Path,
        session: &str,
        params: &mut Value,
        opens_session: bool,
    ) -> Result<bool, LlmRunnerConsumerError> {
        let description = self
            .role_description_result(self.connection_epoch())
            .await
            .map_err(msg)?;
        self.project_session_send_description(
            root,
            session,
            params,
            &description,
            opens_session,
            None,
        )
        .await
        .map(|(runner_owned, _)| runner_owned)
    }

    async fn project_session_send_description(
        &self,
        root: &Path,
        session: &str,
        params: &mut Value,
        description: &Value,
        opens_session: bool,
        ownership: Option<&account_routing::AccountOwnership>,
    ) -> Result<(bool, account_routing::AccountOwnership), LlmRunnerConsumerError> {
        let mut description = Some(description.clone());
        if let Some(ownership) = ownership {
            ownership.project_description(&mut description);
        }
        let admission = ownership.cloned().unwrap_or_else(|| {
            account_routing::AccountOwnership::from_sources(
                self.runner_name(),
                description.as_ref(),
                None,
            )
        });
        let runner_owned = params
            .get("auth")
            .and_then(|auth| auth.get("method"))
            .and_then(Value::as_str)
            .is_some_and(|method| account_routing::routes_method(description.as_ref(), method));
        let mason = self.apply_session_mason_contract(session, params)?;
        worker_cache::project(
            root,
            params,
            description.as_ref(),
            opens_session,
            self.send_substrate(),
            mason,
        )
        .await?;
        let retention = if opens_session
            && session_retention::RetainedSessionKind::of_session(session)
                .is_some_and(session_retention::RetainedSessionKind::configurable)
            && description
                .as_ref()
                .is_some_and(session_retention::declared)
        {
            crate::core_config::applied::refresh_process(root)
                .await
                .map_err(|error| msg(error.message()))?;
            session_retention::WorkflowSessionRetention::for_root(root)
        } else {
            session_retention::WorkflowSessionRetention::default()
        };
        Self::project_send_capabilities_with_retention(
            session,
            params,
            description.clone(),
            opens_session,
            retention,
        )?;
        send_policy::prepare_session_send_policy(
            session,
            params,
            self.send_substrate(),
            description.as_ref(),
            opens_session,
        )
        .map_err(msg)?;
        Ok((runner_owned, admission))
    }

    fn apply_session_mason_contract(
        &self,
        session: &str,
        params: &mut Value,
    ) -> Result<bool, LlmRunnerConsumerError> {
        let task = self
            .worker_store
            .as_ref()
            .map(|store| store.get_task_by_session(session))
            .transpose()
            .map_err(|error| msg(error.to_string()))?
            .flatten();
        let state = task.as_ref().map(parse_run_state);
        if task
            .as_ref()
            .is_some_and(crate::finalization_contract::mason_legacy_result_required)
        {
            params[crate::structured_output::LEGACY_MASON_RESULT_KEY] = json!(true);
        }
        apply_mason_contract(state.as_ref(), params, false);
        Ok(params["work_class"] == BROCA_MASON_WORKLOAD
            || task
                .as_ref()
                .zip(state.as_ref())
                .is_some_and(|(task, state)| worker_send_is_mason(task, params, state)))
    }

    /// The role description last read on this connection, if it is still fresh.
    /// It never reads Broca, so it can be called where no await is possible.
    pub fn cached_role_description(&self) -> Option<Arc<Value>> {
        self.role_describe_cache.cached(self.connection_epoch())
    }

    /// The inbox makes a synchronous fit decision from the cached descriptor.
    /// Populate it first so a cold connection is not mistaken for a no-fit runner.
    pub async fn prepare_inbox_capabilities(&self) -> Result<(), String> {
        self.role_description_result(self.connection_epoch())
            .await
            .map(|_| ())
    }

    pub async fn submit_tool_advertised(&self) -> bool {
        self.role_description(self.connection_epoch())
            .await
            .as_deref()
            .is_some_and(crate::structured_output::advertised)
    }

    async fn describe_worker_placement(
        &self,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        root: &Path,
        session: &str,
    ) -> Result<Arc<Value>, CallError> {
        let identity = worker_bind_identity(placement, root, session);
        self.worker_describe_cache
            .description_typed(self.connection_epoch(), || {
                self.read_role_description_at(identity)
            })
            .await
    }

    pub async fn require_worker_fit(
        &self,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        root: &Path,
        session: &str,
        needs: WorkerNeeds,
    ) -> Result<(), WorkerFitError> {
        let refusal = |capability| WorkerFitError::CapabilityMissing {
            capability,
            message: format!(
                "runner {} on harness {} can't host this worker: it doesn't declare {capability}",
                placement.module, placement.harness
            ),
        };
        let description = self
            .describe_worker_placement(placement, root, session)
            .await
            .map_err(WorkerFitError::DescribeUnavailable)?;
        if !crate::fetch_plan::admission::describe_advertises_plans(&description) {
            return Err(refusal("plans"));
        }
        if needs.submit_tool() && !crate::structured_output::advertised(&description) {
            return Err(refusal("structured_output (submit_result)"));
        }
        Ok(())
    }

    /// Discover the optional steer group per connection epoch, outside any run-state lock.
    /// A successful description or explicit unknown_method reply can rule out steering.
    /// Other discovery errors leave support unknown.
    pub async fn send_delivery_advertised(&self) -> Result<bool, String> {
        let epoch = self.connection_epoch();
        let description = self.role_description_result(epoch).await;
        self.send_delivery_gate
            .advertised_with_result(epoch, || async {
                description.map(|description| describe_advertises_steer(&description))
            })
            .await
    }

    /// Retain the local project resolver for session-root lookups.
    pub fn with_project_ids(mut self, project_ids: BrocaProjectIds) -> Self {
        self.project_ids = Some(project_ids);
        self
    }

    pub fn with_worker_store(mut self, store: Arc<AlfonsoCoreStore>) -> Self {
        self.worker_store = Some(store);
        self
    }

    pub fn with_catalog_consumer(mut self, consumer: crate::catalog_follower::CatalogSlot) -> Self {
        self.session_registrations.catalog_consumer = consumer;
        self
    }

    pub fn set_session_initiator(&self, session: &str, class: &'static str, agent: Option<String>) {
        self.session_registrations
            .set_initiator(session, class, agent);
    }

    /// Record the network reach of the tools `session` declares inline, for
    /// its Entorhinal registration (see [`crate::entorhinal_sessions::Network`]).
    pub fn declare_session_network(
        &self,
        session: &str,
        network: crate::entorhinal_sessions::Network,
    ) {
        self.session_registrations.declare_network(session, network);
    }

    pub fn session_open_refusal(&self, session: &str) -> Option<subc_protocol::ErrorBody> {
        let store = self.worker_store.as_ref()?;
        if !store
            .task_session_open_refusal_candidate(session, LATCHED_SCOPE_REFUSAL_CODE)
            .ok()?
        {
            return None;
        }
        // A projected latch is not enough on its own: a malformed run state never latches.
        let task = store.get_task_by_session(session).ok()??;
        let state = parse_run_state(&task);
        if let Some(refusal) = latched_scope_send_refusal(&state) {
            let code = refusal["code"].as_str()?;
            let mut body = subc_protocol::ErrorBody::new(
                code,
                scope_refusal_reason(code, refusal.get("detail"))?,
            );
            body.detail = refusal.get("detail").cloned();
            return Some(body);
        }
        let detail = state.wal_newer_writer?;
        let mut body = subc_protocol::ErrorBody::new(
            "wal_newer_writer",
            wal_newer_writer_reason("wal_newer_writer", Some(&detail))?,
        );
        body.detail = Some(detail);
        Some(body)
    }

    fn record_open_error(&self, session: &str, error: &CallError) {
        record_worker_open_error(self.worker_store.as_deref(), session, error);
    }

    /// Note one runner call result for the session's failure log (see `CallFailureLog`).
    fn note_call_result<T>(&self, session: &str, method: &str, result: &Result<T, CallError>) {
        if let Err(CallError::Module(body)) = result {
            session_retention::log_core_defect(session, &body.code, body.detail.as_ref());
        }
        self.call_failures.observe(
            || self.session_runner_name(session),
            session,
            method,
            result,
        );
    }

    /// The runner module this consumer talks to, for log lines.
    pub fn runner_name(&self) -> String {
        match &self.target {
            RouteTarget::ManagementSurface { module_id } => module_id.clone(),
            other => format!("{other:?}"),
        }
    }

    fn is_thalamus(&self) -> bool {
        matches!(&self.target, RouteTarget::ManagementSurface { module_id } if module_id == THALAMUS_MODULE_ID)
    }

    /// The worker substrate this consumer carries `session.send` for. The runtime
    /// selects the consumer by the task's substrate (Broca by default,
    /// thalamus-harness for Thalamus workers), so the target module names it.
    /// The send policy keys Broca-only fields off this, never off a probe.
    fn send_substrate(&self) -> prefrontal_core::manager::WorkerSubstrate {
        if self.is_thalamus() {
            prefrontal_core::manager::WorkerSubstrate::ThalamusOpencode
        } else {
            prefrontal_core::manager::WorkerSubstrate::Broca
        }
    }

    /// After a send was retried without an unsupported option, make every later
    /// retry of that send id repeat the request the runner accepted, in memory
    /// and in the durable attempt record, so the runner never sees two
    /// different policies under one send id.
    async fn remember_resent_first_send(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        sent: Value,
    ) -> Result<(), LlmRunnerConsumerError> {
        if let Some(cached) = self
            .raw_send_requests
            .lock()
            .await
            .get_mut(&(project_root.to_path_buf(), session.to_owned()))
            .and_then(|sends| sends.get_mut(send_id))
        {
            cached.wire = sent.clone();
        }
        if let Some(store) = self.worker_store.as_ref() {
            let recorded = RecordedSend {
                send_id: send_id.to_owned(),
                request: sent.into(),
                project_root: Some(project_root.to_owned()),
                scope: None,
            };
            store
                .record_attempt_pending_broca_request(
                    session,
                    send_id,
                    &serde_json::to_string(&recorded).expect("recorded send serializes"),
                )
                .map_err(|error| msg(error.to_string()))?;
        }
        Ok(())
    }

    async fn route_identity(&self, project_root: &Path, session: &str) -> BindIdentity {
        worker_bind_identity(&self.worker_placement(), project_root, session)
    }

    pub fn worker_placement(&self) -> prefrontal_core::manager::substrate::WorkerPlacement {
        self.placement.clone().unwrap_or_else(|| {
            prefrontal_core::manager::substrate::WorkerPlacement::new(
                &self.runner_name(),
                (self.is_thalamus()).then_some("opencode"),
            )
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_worker_placement_for_test(
        mut self,
        placement: prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Self {
        self.target = RouteTarget::ManagementSurface {
            module_id: placement.module.clone(),
        };
        self.placement = Some(placement);
        self
    }

    pub async fn send_worker_turn(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        payload: Value,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        self.call_typed(
            project_root,
            session,
            OP_SESSION_SEND,
            send_request(session, send_id, payload, SendToolMode::Worker)?,
        )
        .await
    }

    /// Dispatch a request that was normalized and persisted before this process
    /// started. Recovery must not re-run routing, model, or tool reconstruction.
    pub async fn send_frozen(
        &self,
        project_root: &Path,
        session: &str,
        send_payload_json: &str,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        let mut params: Value = serde_json::from_str(send_payload_json)
            .map_err(|error| msg(format!("invalid frozen session.send payload: {error}")))?;
        // A panel seat round sent into its existing session keeps its fresh-session form
        // beside the send for successors; it is stored, never sent.
        if let Some(object) = params.as_object_mut() {
            object.remove(crate::llm_runner_consumer::service_items::SEAT_FRESH_SESSION_KEY);
        }
        // The attempt's record of which schema it carries is core's own accounting.
        crate::structured_output::strip_core_members(&mut params);
        let lane = params
            .as_object_mut()
            .and_then(|object| object.remove(crate::short_model_calls::FROZEN_LANE_KEY));
        if let Some(policy) = lane
            .as_ref()
            .and_then(Value::as_str)
            .and_then(crate::short_model_calls::for_lane)
        {
            self.send_short_request(project_root, session, params, policy)
                .await
        } else {
            self.call_typed(project_root, session, OP_SESSION_SEND, params)
                .await
        }
    }

    /// [`Self::send_frozen`] for a session that runs under its own scope:
    /// the send goes on a route opened under `scope` through the scoped
    /// [`Self::send_call`] path worker inbox sends use, and the wire fields
    /// negotiated before it (including the `session.baseline` read that may
    /// decide them) are applied on that route too. With no scope this is
    /// [`Self::send_frozen`].
    pub async fn send_frozen_in(
        &self,
        project_root: &Path,
        session: &str,
        send_payload_json: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        let Some(scope) = scope else {
            return self
                .send_frozen(project_root, session, send_payload_json)
                .await;
        };
        let mut params: Value = serde_json::from_str(send_payload_json)
            .map_err(|error| msg(format!("invalid frozen session.send payload: {error}")))?;
        if let Some(object) = params.as_object_mut() {
            object.remove(crate::llm_runner_consumer::service_items::SEAT_FRESH_SESSION_KEY);
        }
        crate::structured_output::strip_core_members(&mut params);
        let lane = params
            .as_object_mut()
            .and_then(|object| object.remove(crate::short_model_calls::FROZEN_LANE_KEY));
        let params = self
            .prepare_raw_send_in(project_root, session, Some(scope), params)
            .await
            .map_err(|error| msg(format!("{OP_SESSION_SEND}: {error}")))?;
        if let Some(policy) = lane
            .as_ref()
            .and_then(Value::as_str)
            .and_then(crate::short_model_calls::for_lane)
        {
            send_short_with(params, policy, |params| {
                self.call_typed_in(project_root, session, Some(scope), OP_SESSION_SEND, params)
            })
            .await
        } else {
            self.call_typed_in(project_root, session, Some(scope), OP_SESSION_SEND, params)
                .await
        }
    }

    /// [`Self::status_snapshot`] on the session's scoped route when it has a
    /// scope.
    pub async fn status_snapshot_in(
        &self,
        project_root: &Path,
        session: &str,
        run_id: Option<&str>,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        self.status_snapshot_in_inner(project_root, session, run_id, scope, true)
            .await
    }

    async fn status_snapshot_in_inner(
        &self,
        project_root: &Path,
        session: &str,
        run_id: Option<&str>,
        scope: Option<&subc_client_rs::ScopeSelector>,
        record_movement: bool,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        let wire: RunStatusEnvelope = self
            .call_typed_in(
                project_root,
                session,
                scope,
                OP_RUN_STATUS,
                run_status_params(run_id),
            )
            .await?;
        let mut snapshot = status_snapshot_from_advertised_envelope(
            wire,
            self.mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::HELD_CALLS)
                .await,
        );
        if snapshot.run_id.is_none() {
            snapshot.run_id = run_id.map(str::to_owned);
        }
        // Session heads and older status replies can name an error ending without
        // carrying its body. Read the durable result before any consumer mistakes
        // the missing final message for a disappeared session.
        if record_movement {
            self.remember_owned_runner(session, &snapshot);
        }
        if snapshot.state == Some(LlmRunnerLineageRunState::Error)
            && snapshot.error.as_ref().is_none_or(Value::is_null)
        {
            if let Some(run) = snapshot.run_id.as_deref() {
                let result = self
                    .run_result_in(project_root, session, run, scope)
                    .await?;
                snapshot.merge_error_result(result)?;
            }
        }
        Ok(snapshot)
    }

    /// [`Self::run_result`] on the session's scoped route when it has a scope.
    pub async fn run_result_in(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerRunResult, LlmRunnerConsumerError> {
        self.run_result_answer(project_root, session, scope, run_id)
            .await
    }

    /// Send a utility call with its own effort; only a catalog admission refusal
    /// may be retried without that effort. No ambiguous transport failure is retried.
    pub async fn send_short_without_tools(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        mut payload: Value,
        policy: crate::short_model_calls::ShortModelCall,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        policy.apply(&mut payload);
        let params = send_request(session, send_id, payload, SendToolMode::Empty)?;
        self.send_short_request(project_root, session, params, policy)
            .await
    }

    async fn send_short_request(
        &self,
        project_root: &Path,
        session: &str,
        params: Value,
        policy: crate::short_model_calls::ShortModelCall,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        send_short_with(params, policy, |params| {
            self.call_typed(project_root, session, OP_SESSION_SEND, params)
        })
        .await
    }

    /// Later send on a session whose first send declared its tools.
    pub async fn send_inheriting_tools(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        payload: Value,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        self.call_typed(
            project_root,
            session,
            OP_SESSION_SEND,
            inherited_send_request(session, send_id, payload)?,
        )
        .await
    }

    /// A tool-loop send retaining the route's effort unless `policy` overrides
    /// it. Only a catalog refusal of that effort is retried, once, at an
    /// offered lower level.
    pub async fn send_short_with_tool_declarations(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        mut payload: Value,
        tools: Value,
        policy: crate::short_model_calls::ShortModelCall,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        policy.apply(&mut payload);
        let params = send_request(session, send_id, payload, SendToolMode::Custom(tools))?;
        self.send_short_request(project_root, session, params, policy)
            .await
    }

    /// A later send on a session whose first send declared its tools, retaining
    /// the route's effort unless `policy` overrides it, with the same catalog-refusal retry.
    pub async fn send_short_inheriting_tools(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        mut payload: Value,
        policy: crate::short_model_calls::ShortModelCall,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        policy.apply(&mut payload);
        let params = inherited_send_request(session, send_id, payload)?;
        self.send_short_request(project_root, session, params, policy)
            .await
    }

    /// [`Self::send_short_with_tool_declarations`] for a session that runs
    /// under its own scope: the send goes on a route opened under `scope`, so
    /// Broca stamps the session's tool calls with it. With no scope this is
    /// [`Self::send_short_with_tool_declarations`].
    #[allow(clippy::too_many_arguments)]
    pub async fn send_short_with_tool_declarations_in(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        payload: Value,
        tools: Value,
        policy: crate::short_model_calls::ShortModelCall,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        let params = Self::short_tool_send_request(session, send_id, payload, tools, policy)?;
        send_short_with(params, policy, |params| {
            self.call_typed_in(project_root, session, scope, OP_SESSION_SEND, params)
        })
        .await
    }

    fn short_tool_send_request(
        session: &str,
        send_id: &str,
        mut payload: Value,
        tools: Value,
        policy: crate::short_model_calls::ShortModelCall,
    ) -> Result<Value, LlmRunnerConsumerError> {
        policy.apply(&mut payload);
        let plan = payload
            .as_object_mut()
            .and_then(|object| object.remove(SEND_PLAN_KEY));
        let mut params = send_request(
            session,
            send_id,
            payload,
            if plan.is_some() {
                // Every tool comes from the plan: the send declares none.
                SendToolMode::Inherit
            } else {
                SendToolMode::Custom(tools)
            },
        )?;
        if let Some(plan) = plan {
            let value = plan.get("plan").cloned().unwrap_or(Value::Null);
            crate::fetch_plan::admission::attach_plan(&mut params, &value).map_err(|mismatch| {
                LlmRunnerConsumerError::Module {
                    method: OP_SESSION_SEND.to_owned(),
                    code: crate::fetch_plan::admission::PLAN_MODEL_MISMATCH.to_owned(),
                    message: format!(
                        "the plan's {} item for {} names model {}, the send carries {}",
                        mismatch.list, mismatch.provider, mismatch.planned, mismatch.sent
                    ),
                    detail: None,
                }
            })?;
        }
        Ok(params)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_short_admission_send_in(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        mut payload: Value,
        tools: Option<Value>,
        policy: crate::short_model_calls::ShortModelCall,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<AdmissionSend, LlmRunnerConsumerError> {
        let params = if let Some(tools) = tools {
            Self::short_tool_send_request(session, send_id, payload, tools, policy)?
        } else {
            policy.apply(&mut payload);
            inherited_send_request(session, send_id, payload)?
        };
        Box::pin(self.prepare_admission_send_in(root, session, scope, params))
            .await
            .map_err(outage::short_send_preparation_error)
    }

    pub async fn send_short_admission(
        &self,
        root: &Path,
        session: &str,
        send: &AdmissionSend,
        policy: crate::short_model_calls::ShortModelCall,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        send_short_with(send.recorded.request.as_ref().clone(), policy, |params| {
            let scope = send.recorded.scope.as_ref().map(|scope| {
                subc_client_rs::ScopeSelector::new(
                    subc_protocol::Principal::Reserved {
                        module_id: CORE_MODULE_ID.into(),
                    },
                    scope.scope_ref.clone(),
                    Some(scope.scope_epoch),
                )
            });
            async move {
                let (_, result) = service_tier::send_with_retention_fallback(
                    &self.runner_name(),
                    session,
                    params,
                    |params| {
                        self.send_call_inner(
                            root,
                            session,
                            scope.as_ref(),
                            OP_SESSION_SEND,
                            params,
                            true,
                        )
                    },
                )
                .await;
                let bytes =
                    result.map_err(|error| mapped_read_call_error(OP_SESSION_SEND, error))?;
                self.decode_live_reply(OP_SESSION_SEND, &bytes).await
            }
        })
        .await
    }

    /// [`Self::send_short_inheriting_tools`] on the session's scoped route when
    /// it has a scope.
    pub async fn send_short_inheriting_tools_in(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        mut payload: Value,
        policy: crate::short_model_calls::ShortModelCall,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        policy.apply(&mut payload);
        let params = inherited_send_request(session, send_id, payload)?;
        send_short_with(params, policy, |params| {
            self.call_typed_in(project_root, session, scope, OP_SESSION_SEND, params)
        })
        .await
    }

    pub async fn send_with_tool_declarations(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        payload: Value,
        tools: Value,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        self.call_typed(
            project_root,
            session,
            OP_SESSION_SEND,
            send_request(session, send_id, payload, SendToolMode::Custom(tools))?,
        )
        .await
    }

    /// Ask the runner to end `session` now (llm-runner §9.14 `session.release`).
    /// It goes on the session's managed route as core, the principal that made
    /// the session's first send. The answer is `pending` (deletion finishes on
    /// its own once the run ends), `deleted` or `absent`; all three mean core
    /// has nothing more to do.
    pub async fn release_session(
        &self,
        project_root: &Path,
        session: &str,
    ) -> Result<cortexkit_role_llm_runner::session_retention::ReleaseState, LlmRunnerConsumerError>
    {
        let reply: cortexkit_role_llm_runner::session_retention::ReleaseReply = self
            .call_typed(
                project_root,
                session,
                session_retention::OP_SESSION_RELEASE,
                json!({}),
            )
            .await?;
        let identity = self.route_identity(project_root, session).await;
        self.forget_cached_session(project_root, &identity).await;
        Ok(reply.state)
    }

    /// Whether the connected runner declares `session_retention`, reading
    /// `role.describe` when no fresh reading is cached. `None` when it cannot
    /// be read right now.
    pub async fn session_retention_declared(&self) -> Option<bool> {
        self.role_description(self.connection_epoch())
            .await
            .map(|description| session_retention::declared(&description))
    }

    /// Cancel one run and say whether it actually stopped. A `not_active` reply is only a
    /// settled no-op when the run's own status proves it already ended; otherwise the id was
    /// unknown to Broca (or the run is still going) and the result is a miss.
    pub async fn cancel(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        self.cancel_with_params(project_root, session, json!({ "run_id": run_id }))
            .await
    }

    /// Finish an in-flight tool batch before stopping. Older runners preserve tool
    /// results on cancel but discard a partial model step; only an advertised
    /// step-boundary cancel also finishes that model step.
    pub async fn request_safe_stop(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
    ) -> Result<LlmRunnerCancelOutcome, LlmRunnerConsumerError> {
        let supports_boundary = self.step_boundary_cancel_advertised().await;
        self.cancel_with_params(
            project_root,
            session,
            safe_stop_params(run_id, supports_boundary),
        )
        .await
    }

    pub async fn step_boundary_cancel_advertised(&self) -> bool {
        let Ok(body) = serde_json::to_vec(&json!({"method":"role.describe", "params":{}})) else {
            return false;
        };
        let options = CallOptions {
            timeout: ROLE_DESCRIBE_TIMEOUT,
            ..CallOptions::default()
        };
        let Ok(Ok(bytes)) = tokio::time::timeout(
            ROLE_DESCRIBE_TIMEOUT,
            self.managed_call(
                self.target.clone(),
                self.describe_identity.clone(),
                body,
                options,
            ),
        )
        .await
        else {
            return false;
        };
        parse_envelope::<Value>("role.describe", &bytes)
            .ok()
            .is_some_and(|reply| describe_advertises_step_boundary_cancel(&reply))
    }

    /// Read Broca's index without opening the session or materializing its log.
    pub async fn session_head(
        &self,
        project_root: &Path,
        session: &str,
    ) -> Result<Value, LlmRunnerConsumerError> {
        let value: Value = self
            .call_typed(project_root, session, "session.head", json!({}))
            .await?;
        decode_head_reply(value)
    }

    /// The canonical status of the session's work, reading our run when we know it.
    ///
    /// Broca's `run.status` answers two different questions: with no params it reports the
    /// session (`idle`, or `active` with the running run), and with `run_id` it reports how
    /// that one run stands or ended. The session answer comes first because it is the only
    /// one that sees a run we have no id for (a queued send that drained, or a send whose
    /// reply was lost). When the session is not active and we hold a run id, the per-run
    /// answer says how that run ended; the session answer alone reads `idle` after every
    /// terminal, which would make a crashed or interrupted run look like a clean finish.
    pub async fn status(
        &self,
        project_root: &Path,
        session: &str,
        run_id: Option<&str>,
        our_initiated: bool,
    ) -> Result<Option<CanonicalStatus>, LlmRunnerConsumerError> {
        let snapshot = self
            .observed_status_snapshot(project_root, session, run_id)
            .await?;
        Ok(Some(map_status_snapshot(&snapshot, our_initiated)))
    }

    /// Session status while the session is active; otherwise, when `run_id` is known, that
    /// run's own status. See [`Self::status`] for why both calls exist.
    pub async fn run_or_session_status_snapshot(
        &self,
        project_root: &Path,
        session: &str,
        run_id: Option<&str>,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        let session_status = self.status_snapshot(project_root, session, None).await?;
        let Some(run_id) = run_id.filter(|run_id| !run_id.is_empty()) else {
            return Ok(session_status);
        };
        if matches!(
            session_status.state,
            Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
        ) {
            // Frozen auth facts may only be on the per-run reply. Query the run
            // actually owning this paused session, never an older cached anchor.
            if session_status.pause_reason == Some(LlmRunnerPauseReason::AuthRequired)
                && session_status.auth.is_none()
            {
                if let Some(current) = session_status.run_id.as_deref() {
                    return self
                        .status_snapshot(project_root, session, Some(current))
                        .await;
                }
            }
            return Ok(session_status);
        }
        self.status_snapshot(project_root, session, Some(run_id))
            .await
    }

    /// One `run.status` call. `run_id: None` asks for session status; `Some` asks for that
    /// run's durable status. The session itself comes from the route bind identity, never
    /// from the params.
    pub async fn status_snapshot(
        &self,
        project_root: &Path,
        session: &str,
        run_id: Option<&str>,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        let wire: RunStatusEnvelope = self
            .call_typed(
                project_root,
                session,
                OP_RUN_STATUS,
                run_status_params(run_id),
            )
            .await?;
        let mut snapshot = status_snapshot_from_advertised_envelope(
            wire,
            self.mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::HELD_CALLS)
                .await,
        );
        if snapshot.run_id.is_none() {
            snapshot.run_id = run_id.map(str::to_owned);
        }
        self.remember_owned_runner(session, &snapshot);
        if snapshot.state == Some(LlmRunnerLineageRunState::Error)
            && snapshot.error.as_ref().is_none_or(Value::is_null)
        {
            if let Some(run) = snapshot.run_id.as_deref() {
                let result = self.run_result(project_root, session, run).await?;
                snapshot.merge_error_result(result)?;
            }
        }
        Ok(snapshot)
    }

    /// Session status for a prompt preflight, retaining whether a failed read is safe to retry.
    pub async fn prompt_status_snapshot(
        &self,
        project_root: &Path,
        session: &str,
    ) -> Result<LlmRunnerStatusSnapshot, PromptStatusReadError> {
        let bytes = self
            .raw_call(
                project_root,
                session,
                OP_RUN_STATUS,
                run_status_params(None),
            )
            .await
            .map_err(|error| PromptStatusReadError {
                session_gone: matches!(&error, CallError::Module(body) if session_gone_code(&body.code)),
                retryable: send_restart::retryable(&error)
                    || (crate::route_open::refusal_body(&error).is_none()
                        && matches!(
                            &error,
                            CallError::NotSent(_) | CallError::CapabilityUnprovided { .. }
                        ))
                    || matches!(&error, CallError::Module(body) if matches!(body.code.as_str(),
                        "route_unavailable" | "transport_error" | "reloading")),
                reason: format!("Broca session run.status: {error}"),
            })?;
        let wire =
            parse_envelope(OP_RUN_STATUS, &bytes).map_err(|error| PromptStatusReadError {
                retryable: false,
                session_gone: false,
                reason: error.to_string(),
            })?;
        Ok(status_snapshot_from_advertised_envelope(
            wire,
            self.mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::HELD_CALLS)
                .await,
        ))
    }

    /// One `run.result` call: the state of `run_id` and, when it completed, its own final
    /// message. Unlike the newest `session.read` page, the answer belongs to this run even
    /// when the session holds earlier or later runs.
    pub async fn run_result(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
    ) -> Result<LlmRunnerRunResult, LlmRunnerConsumerError> {
        self.run_result_answer(project_root, session, None, run_id)
            .await
    }

    /// The `run.result` call itself. The answer is decoded as a raw value first so
    /// its `finish` member survives ([`LlmRunnerRunResult::finish_member`]).
    async fn run_result_answer(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        run_id: &str,
    ) -> Result<LlmRunnerRunResult, LlmRunnerConsumerError> {
        Ok(self
            .run_result_with_awaits_in(project_root, session, run_id, scope)
            .await?
            .result)
    }

    pub async fn read(
        &self,
        project_root: &Path,
        session: &str,
    ) -> Result<Vec<CanonicalMessage>, LlmRunnerConsumerError> {
        self.read_with_diagnostics(project_root, session)
            .await
            .map(|(messages, _)| messages)
    }

    pub async fn read_with_diagnostics(
        &self,
        project_root: &Path,
        session: &str,
    ) -> Result<(Vec<CanonicalMessage>, Option<String>), LlmRunnerConsumerError> {
        read_complete_transcript_observed(|from| {
            self.read_page(project_root, session, Some(from), READ_LIMIT)
        })
        .await
    }

    /// Read one real Broca page. The route bind identity supplies the session; putting a
    /// caller-provided session in the body would let the body disagree with the bound lineage.
    pub async fn observed_page(
        &self,
        project_root: &Path,
        session: &str,
        from_ordinal: Option<u64>,
        limit: u64,
    ) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
        if from_ordinal.is_none() {
            if let Some(lease) = self.observation_lease(project_root, session, None) {
                let (page, reused) = lease
                    .page(limit, || {
                        self.note_view_read("page", false);
                        self.read_page(project_root, session, from_ordinal, limit)
                    })
                    .await?;
                if reused {
                    self.note_view_read("page", true);
                }
                return Ok(page);
            }
        }
        self.note_view_read("page", false);
        self.read_page(project_root, session, from_ordinal, limit)
            .await
    }

    pub async fn read_page(
        &self,
        project_root: &Path,
        session: &str,
        from_ordinal: Option<u64>,
        limit: u64,
    ) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
        // Keep message boundaries intact; callers needing a complete transcript follow
        // next_from_ordinal, including when the runner returns an oversized message alone.
        self.read_page_in(project_root, session, from_ordinal, limit, None)
            .await
    }

    pub async fn read_snapshot(
        &self,
        project_root: &Path,
        session: &str,
    ) -> Result<LlmRunnerReadSnapshot, LlmRunnerConsumerError> {
        // No `from_ordinal`: Broca then returns the newest page, which holds the
        // final reply however long the session is.
        let page = self
            .read_page(project_root, session, None, READ_LIMIT)
            .await?;
        Ok(read_snapshot_from_page(page))
    }

    pub async fn read_snapshot_in(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerReadSnapshot, LlmRunnerConsumerError> {
        let page = self
            .read_page_in(root, session, None, READ_LIMIT, scope)
            .await?;
        Ok(read_snapshot_from_page(page))
    }

    pub async fn raw_call(
        &self,
        project_root: &Path,
        session: &str,
        method: &str,
        mut params: Value,
    ) -> Result<Vec<u8>, CallError> {
        let send_id = (method == OP_SESSION_SEND)
            .then(|| params["send_id"].as_str().unwrap_or_default().to_owned());
        let may_have_accepted = if let Some(send_id) = send_id.as_deref() {
            self.begin_send_evidence(project_root, session, send_id)
                .await?
        } else {
            false
        };
        if let Some(send_id) = send_id.as_deref() {
            let session_key = (project_root.to_path_buf(), session.to_owned());
            let recorded = self
                .raw_send_requests
                .lock()
                .await
                .get(&session_key)
                .and_then(|sends| sends.get(send_id))
                .filter(|send| send.input == params)
                .cloned();
            let durable = if let Some(store) = self.worker_store.as_ref() {
                store
                    .pending_attempt_broca_request(session, send_id)
                    .map_err(|error| CallError::NotSent(Box::new(msg(error.to_string()))))?
                    .and_then(|raw| serde_json::from_str::<RecordedSend>(&raw).ok())
            } else {
                None
            };
            if let Some(recorded) = durable {
                params = Arc::unwrap_or_clone(recorded.request);
            } else if let Some(recorded) = recorded {
                params = recorded.wire;
            } else {
                let input = params.clone();
                params = self.prepare_raw_send(project_root, session, params).await?;
                self.raw_send_requests
                    .lock()
                    .await
                    .entry(session_key)
                    .or_default()
                    .entry(send_id.to_owned())
                    .or_insert_with(|| RawSendRequest {
                        input,
                        wire: params.clone(),
                    });
            }
            if let Some(store) = self.worker_store.as_ref() {
                let recorded = RecordedSend {
                    send_id: send_id.to_owned(),
                    request: params.clone().into(),
                    project_root: Some(project_root.to_owned()),
                    scope: None,
                };
                store
                    .record_attempt_pending_broca_request(
                        session,
                        send_id,
                        &serde_json::to_string(&recorded).expect("recorded send serializes"),
                    )
                    .map_err(|error| CallError::NotSent(Box::new(msg(error.to_string()))))?;
            }
        }
        let original = params.clone();
        let runner = self.runner_name();
        let (mut sent, mut result) =
            service_tier::send_with_retention_fallback(&runner, session, params, |params| {
                self.prepared_raw_call(project_root, session, method, params)
            })
            .await;
        if method == OP_SESSION_SEND {
            if let Err(CallError::Module(refusal)) = &result {
                if worker_cache::refused_tool_waits(&sent, refusal) {
                    if let Some(retry) = self
                        .refresh_refused_send(project_root, session, None, &sent, None, refusal)
                        .await
                    {
                        result = self
                            .prepared_raw_call(project_root, session, method, retry.clone())
                            .await;
                        sent = retry;
                    }
                }
            }
        }
        if method == OP_SESSION_SEND && sent != original {
            self.remember_resent_first_send(
                project_root,
                session,
                sent["send_id"].as_str().unwrap_or_default(),
                sent.clone(),
            )
            .await
            .map_err(|error| CallError::NotSent(Box::new(error)))?;
        }
        if let Some(send_id) = send_id {
            self.finish_send_evidence(project_root, session, &send_id, may_have_accepted, &result)
                .await?;
            let resolved = match &result {
                Ok(bytes) => self
                    .decode_live_reply::<LlmRunnerSendResponse>(OP_SESSION_SEND, bytes)
                    .await
                    .is_ok_and(|response| {
                        self.note_opened_send(project_root, session, &response);
                        !matches!(response, LlmRunnerSendResponse::Pending { .. })
                    }),
                Err(
                    CallError::Module(_) | CallError::NotSent(_) | CallError::StaleRouteHandle(_),
                ) => true,
                Err(_) => false,
            };
            if resolved {
                self.forget_raw_send(project_root, session, &send_id).await;
            }
        }
        result
    }

    /// Apply negotiated wire fields before a send journal saves the exact
    /// request to repeat if its admission remains pending.
    pub async fn prepare_raw_send(
        &self,
        root: &Path,
        session: &str,
        params: Value,
    ) -> Result<Value, CallError> {
        self.prepare_raw_send_in(root, session, None, params).await
    }

    /// [`Self::prepare_raw_send`] for a session that may run under its own
    /// scope: Broca answers `session.baseline` only to the session's owner, so
    /// on a scoped session that read goes on the scoped route.
    pub async fn prepare_raw_send_in(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        params: Value,
    ) -> Result<Value, CallError> {
        Box::pin(self.prepare_admission_send_in(root, session, scope, params))
            .await
            .map(|send| Arc::unwrap_or_clone(send.recorded.request))
    }

    pub async fn prepare_admission_send_in(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        mut params: Value,
    ) -> Result<AdmissionSend, CallError> {
        // A saved retry or a raw send may still carry routing's selected model
        // and credential pin together. Project them just as a new send does.
        if params.get("model").is_some() {
            let (model, pin) =
                send_model(&params).map_err(|error| CallError::NotSent(Box::new(error)))?;
            let source = params.clone();
            account_routing::prepare(&source, &mut params, pin)
                .map_err(|error| CallError::NotSent(Box::new(error)))?;
            params["model"] = model;
        }
        let description = self.describe_for_send_admission().await?;
        let advertises = |group| mode3_capability_advertised(&description, group);
        // Retention and message marks depend on whether the session has opened.
        let retention_policy_due = session_retention::RetainedSessionKind::of_session(session)
            .is_some()
            && session_retention::declared(&description);
        let needs_baseline = self.send_substrate()
            != prefrontal_core::manager::WorkerSubstrate::Broca
            || advertises(cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER)
            || advertises(cortexkit_role_llm_runner::capabilities::USER_COMMANDS)
            || retention_policy_due
            || advertises(cortexkit_role_llm_runner::capabilities::CACHE_POLICY)
            || advertises("message_marks")
            || params["delivery"] == "steer"
            || params["delivery"].is_array();
        let opening = params
            .as_object_mut()
            .and_then(|object| object.remove(RAW_OPENS_SESSION_KEY))
            == Some(Value::Bool(true));
        let key = (root.to_owned(), session.to_owned());
        let opened = self
            .opened_sessions
            .lock()
            .expect("opened sessions poisoned")
            .contains(&key);
        let opens_session = if opening {
            true
        } else if needs_baseline && !opened {
            // Broca's baseline survives restarts of both Broca and core. An
            // empty raw_send_requests cache does not mean the session is new.
            let bytes = self
                .send_call(
                    root,
                    session,
                    scope,
                    crate::fetch_plan::admission::OP_SESSION_BASELINE,
                    json!({}),
                )
                .await?;
            let reply: Value =
                parse_envelope(crate::fetch_plan::admission::OP_SESSION_BASELINE, &bytes)
                    .map_err(|error| CallError::NotSent(Box::new(error)))?;
            match reply["state"].as_str() {
                Some("not_yet") => true,
                Some("ready") if reply["baseline"].is_object() => {
                    self.opened_sessions
                        .lock()
                        .expect("opened sessions poisoned")
                        .remember(key);
                    false
                }
                _ => {
                    return Err(CallError::NotSent(Box::new(msg(
                        "session.baseline did not establish whether the session has opened",
                    ))))
                }
            }
        } else {
            false
        };
        if opens_session {
            params
                .as_object_mut()
                .expect("send params")
                .remove("delivery");
        }
        let (_, ownership) = self
            .project_session_send_description(
                root,
                session,
                &mut params,
                &description,
                opens_session,
                None,
            )
            .await
            .map_err(|error| CallError::NotSent(Box::new(error)))?;
        ensure_session_conversation_key(session, &mut params)
            .map_err(|error| CallError::NotSent(Box::new(error)))?;
        let admission = AdmissionSend {
            ownership,
            recorded: RecordedSend {
                send_id: params["send_id"].as_str().unwrap_or_default().into(),
                request: params.into(),
                project_root: Some(root.to_owned()),
                scope: scope.map(RecordedScope::capture),
            },
        };
        if let Some(store) = &self.worker_store {
            store
                .record_attempt_pending_broca_request(
                    session,
                    &admission.recorded.send_id,
                    &serde_json::to_string(&admission).expect("admission send serializes"),
                )
                .map_err(|error| CallError::NotSent(Box::new(msg(error.to_string()))))?;
        }
        Ok(admission)
    }

    fn note_opened_send(&self, root: &Path, session: &str, response: &LlmRunnerSendResponse) {
        if matches!(
            response,
            LlmRunnerSendResponse::Active { .. }
                | LlmRunnerSendResponse::Finished { .. }
                | LlmRunnerSendResponse::DeliveredStepWithoutRun
        ) {
            self.opened_sessions
                .lock()
                .expect("opened sessions poisoned")
                .remember((root.to_owned(), session.to_owned()));
        }
    }

    pub async fn send_recorded(
        &self,
        root: &Path,
        session: &str,
        send: &RecordedSend,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        let scope = send.scope.as_ref().map(|scope| {
            subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: CORE_MODULE_ID.into(),
                },
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            )
        });
        let bytes = self
            .send_call(
                root,
                session,
                scope.as_ref(),
                OP_SESSION_SEND,
                send.request.as_ref().clone(),
            )
            .await
            .map_err(|error| match error {
                CallError::Module(body) => mapped_module_error(OP_SESSION_SEND, body),
                other => msg(other.to_string()),
            })?;
        self.decode_live_reply(OP_SESSION_SEND, &bytes).await
    }

    async fn forget_raw_send(&self, root: &Path, session: &str, send_id: &str) {
        let mut sessions = self.raw_send_requests.lock().await;
        let key = (root.to_path_buf(), session.to_owned());
        if let Some(sends) = sessions.get_mut(&key) {
            sends.remove(send_id);
            if sends.is_empty() {
                sessions.remove(&key);
            }
        }
    }

    pub async fn pending_raw_send(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
    ) -> Option<RecordedSend> {
        self.raw_send_requests
            .lock()
            .await
            .get(&(root.to_owned(), session.to_owned()))
            .and_then(|sends| sends.get(send_id))
            .map(|send| RecordedSend {
                send_id: send_id.to_owned(),
                request: send.wire.clone().into(),
                project_root: Some(root.to_owned()),
                scope: None,
            })
    }

    pub async fn prepared_raw_call(
        &self,
        project_root: &Path,
        session: &str,
        method: &str,
        mut params: Value,
    ) -> Result<Vec<u8>, CallError> {
        if method == OP_SESSION_SEND {
            self.apply_session_mason_contract(session, &mut params)
                .map_err(|error| CallError::NotSent(Box::new(error)))?;
            crate::structured_output::strip_legacy_mason_hint(&mut params);
        }
        let call_started = (method == OP_SESSION_SEND).then(Instant::now);
        // A status read always goes to Broca, even for a session with a recorded refusal:
        // liveness reads it to learn what is true now, and a reply core made up would hide that.
        // A release goes too: a session whose sends are refused still has storage to free.
        if method != OP_RUN_STATUS
            && method != cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS
            && method != session_retention::OP_SESSION_RELEASE
        {
            if let Some(body) = self.session_open_refusal(session) {
                return Err(CallError::Module(body));
            }
        }
        if method == OP_SESSION_SEND {
            // Frozen sends and verbatim worker resends bypass the normal builder.
            ensure_session_conversation_key(session, &mut params)
                .map_err(|error| CallError::NotSent(Box::new(error)))?;
            // A strict runner refuses unknown send params, so the Thalamus
            // substrate sends contract fields only. This runs after the ensure
            // above so the rebuilt key never reaches that wire either.
            self.apply_marked_wire_send_policy(project_root, session, None, &mut params)
                .await?;
        }
        let plan_network = send_plan_network(method, &params);
        let body = session_call_body(method, params.clone())?;

        // Cancellation and release stay unscoped after the send's scope ends;
        // the daemon-issued registration channel still identifies this consumer as core.
        if matches!(
            method,
            OP_SESSION_RETRACT | OP_RUN_CANCEL | session_retention::OP_SESSION_RELEASE
        ) {
            let result = call_unscoped_abort(method, |opts| async move {
                let identity = self.route_identity(project_root, session).await;
                self.managed_call(self.target.clone(), identity, body, opts)
                    .await
            })
            .await
            .map_err(normalize_scope_call_error);
            self.note_call_result(session, method, &result);
            if let Err(error) = &result {
                self.record_open_error(session, error);
            }
            return result;
        }

        let opts = CallOptions {
            timeout: send_restart::timeout_for_send(method == OP_SESSION_SEND),
            ..CallOptions::default()
        };
        let identity = self.route_identity(project_root, session).await;
        if method == OP_SESSION_SEND {
            self.session_registrations
                .before_send(
                    self.worker_store.as_deref(),
                    &identity,
                    project_root,
                    plan_network,
                )
                .await;
        }
        self.note_read_call(session, method);
        let call = |body: Vec<u8>| {
            let (identity, opts) = (identity.clone(), opts.clone());
            async move {
                if method == OP_SESSION_SEND {
                    service_items::ShortSendFence::check_before_send()?;
                }
                self.managed_call(self.target.clone(), identity, body, opts)
                    .await
            }
        };
        let result = if method == OP_SESSION_SEND {
            crate::message_marks::send_with_fallback(
                &format!(
                    "llm_runner_consumer.prepared_raw_call/{}/{session}",
                    self.runner_name()
                ),
                params,
                |error| match error {
                    CallError::Module(body) => crate::message_marks::refused_field(body),
                    _ => None,
                },
                |first, retry| match (first, retry) {
                    (CallError::Module(first), CallError::Module(retry)) => {
                        CallError::Module(crate::message_marks::both_refused(first, retry))
                    }
                    (_, retry) => retry,
                },
                |params| async {
                    let body = session_call_body(method, params)?;
                    call_with_scope_backoff(|| call(body.clone())).await
                },
            )
            .await
        } else {
            call(body).await
        };
        if let Some(call_started) = call_started {
            let error = result.as_ref().err().map(ToString::to_string);
            crate::runtime_lag::report_outbound_call(
                "session.send",
                call_started.elapsed(),
                None,
                error.as_deref(),
            );
        }
        let result = result.map_err(normalize_scope_call_error);
        self.note_call_result(session, method, &result);
        if let Err(error) = &result {
            self.record_open_error(session, error);
        }
        result
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_test_launch_nonce(self) -> Self {
        self
    }

    /// Find where a send went without treating queue admission as a run.
    /// Prefer read-only session.send_status when advertised. Older runners are queried
    /// by repeating the immutable send id and request; their WAL preserves it.
    pub async fn follow_send(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        recorded: Option<&RecordedSend>,
        event_run: Option<&str>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        // Sidekick nests several short-call futures on a worker stack. Box this
        // future so discovery and fallback-send state do not enlarge its caller.
        Box::pin(self.follow_send_inner(
            project_root,
            session,
            send_id,
            recorded,
            event_run,
            SendFollowMode::WaitForReceipt,
        ))
        .await
        .map(|reply| reply.response)
    }

    /// Cancellation may observe a send, but must never admit it by replaying its request.
    pub async fn follow_send_for_abort(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        recorded: Option<&RecordedSend>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        crate::bus::broca_run_events::read_as(
            "send_abort",
            self.follow_send_inner(
                project_root,
                session,
                send_id,
                recorded,
                None,
                SendFollowMode::ReadOnly,
            ),
        )
        .await
        .map(|reply| reply.response)
    }

    /// An unknown receipt may already have taken effect. Read its delivery or failure proof
    /// without falling back to session.send, even on runners without session.send_status.
    async fn unknown_send_resolution(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        recorded: Option<&RecordedSend>,
        submission: Option<&str>,
    ) -> Result<Option<LlmRunnerSendResponse>, LlmRunnerConsumerError> {
        let scope = recorded.and_then(|send| send.scope.as_ref()).map(|scope| {
            subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: CORE_MODULE_ID.to_owned(),
                },
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            )
        });
        let mut reads = Vec::new();
        if self
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::SEND_STATUS)
            .await
        {
            reads.push((
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
                json!({"send_id": send_id}),
            ));
        }
        if let Some(submission) = submission {
            reads.push((OP_RUN_STATUS, run_status_params(Some(submission))));
        }
        for (method, params) in reads {
            let bytes = match self
                .send_call(root, session, scope.as_ref(), method, params)
                .await
            {
                Ok(bytes) => bytes,
                Err(CallError::Module(body)) if body.code == "unknown_send" => continue,
                Err(error) => return Err(msg(error.to_string())),
            };
            let value: Value = self.decode_live_reply(method, &bytes).await?;
            if method == cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS {
                if let Ok(response) = serde_json::from_value::<LlmRunnerSendResponse>(value.clone())
                {
                    self.resolve_send_evidence(root, session, send_id, &response)
                        .await;
                }
            }
            // A failed queued admission has no delivery receipt: no model ran.
            // Its finished send still names the run whose error settles the worker.
            if method == cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS
                && value["state"] == "finished"
                && value["reason"] == "error"
                && value["delivered"].is_null()
            {
                let response: LlmRunnerSendResponse =
                    serde_json::from_value(value).map_err(|error| msg(error.to_string()))?;
                self.resolve_send_evidence(root, session, send_id, &response)
                    .await;
                self.forget_raw_send(root, session, send_id).await;
                return Ok(Some(response));
            }
            if matches!(value["delivered"]["as"].as_str(), Some("step" | "turn"))
                && value["delivered"]["ref"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
            {
                let response = if send_reply::is_unexposed_step(&value) {
                    LlmRunnerSendResponse::DeliveredStepWithoutRun
                } else {
                    LlmRunnerSendResponse::Active {
                        run_id: value["delivered"]["ref"].as_str().unwrap().to_owned(),
                    }
                };
                self.resolve_send_evidence(root, session, send_id, &response)
                    .await;
                self.forget_raw_send(root, session, send_id).await;
                return Ok(Some(response));
            }
        }
        Ok(None)
    }

    /// The run named by a finished error send owns the routing refusal, even
    /// when no model turn or delivery receipt was created.
    async fn send_run_error(
        &self,
        root: &Path,
        session: &str,
        run_id: &str,
        scope: Option<&RecordedScope>,
    ) -> Result<Option<refused_send::AdmissionError>, LlmRunnerConsumerError> {
        let scope = scope.map(|scope| {
            subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: CORE_MODULE_ID.to_owned(),
                },
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            )
        });
        Ok(refused_send::AdmissionError::from_status(
            self.status_snapshot_in(root, session, Some(run_id), scope.as_ref())
                .await?,
        ))
    }

    async fn follow_send_inner(
        &self,
        project_root: &Path,
        session: &str,
        send_id: &str,
        recorded: Option<&RecordedSend>,
        event_run: Option<&str>,
        mode: SendFollowMode,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
        if let Some(run_id) = event_run {
            if let Some(store) = self.worker_store.as_ref() {
                if store
                    .attempt_broca_refusal(session, send_id)
                    .map_err(|error| msg(error.to_string()))?
                    .is_some()
                {
                    store
                        .record_attempt_broca_refusal(session, send_id, None)
                        .map_err(|error| msg(error.to_string()))?;
                }
            }
            self.resolve_send_evidence(
                project_root,
                session,
                send_id,
                &LlmRunnerSendResponse::Active {
                    run_id: run_id.to_owned(),
                },
            )
            .await;
            self.note_opened_send(
                project_root,
                session,
                &LlmRunnerSendResponse::Active {
                    run_id: run_id.to_owned(),
                },
            );
            self.forget_raw_send(project_root, session, send_id).await;
            return Ok(LlmRunnerSendReply::observed(
                LlmRunnerSendResponse::Active {
                    run_id: run_id.to_owned(),
                },
            ));
        }
        if let Some(refusal) = self
            .known_send_refusal(project_root, session, send_id)
            .await?
        {
            let response = LlmRunnerSendResponse::NotDelivered {
                reason: refusal["code"]
                    .as_str()
                    .unwrap_or("send_refused")
                    .to_owned(),
            };
            self.resolve_send_evidence(project_root, session, send_id, &response)
                .await;
            return Ok(LlmRunnerSendReply::observed(response));
        }
        let status_advertised = self
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::SEND_STATUS)
            .await;
        let (method, request) = if status_advertised || mode == SendFollowMode::ReadOnly {
            (
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
                serde_json::to_value(
                    cortexkit_role_llm_runner::send_status::SendStatusRequest::new(send_id),
                )
                .expect("send status serializes"),
            )
        } else {
            (
                OP_SESSION_SEND,
                match recorded {
                    Some(send) => send.request.as_ref().clone(),
                    None => self
                        .raw_send_requests
                        .lock()
                        .await
                        .get(&(project_root.to_path_buf(), session.to_owned()))
                        .and_then(|sends| sends.get(send_id))
                        .map(|send| send.wire.clone())
                        .ok_or_else(|| msg(format!("no recorded request for send {send_id}")))?,
                },
            )
        };
        let scope = recorded.and_then(|send| send.scope.as_ref()).map(|scope| {
            subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: CORE_MODULE_ID.to_owned(),
                },
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            )
        });
        let reply: LlmRunnerSendReply = if mode != SendFollowMode::WaitForReceipt {
            match self
                .send_call(
                    project_root,
                    session,
                    scope.as_ref(),
                    method,
                    request.clone(),
                )
                .await
            {
                Ok(bytes) => self.decode_live_reply(method, &bytes).await?,
                Err(CallError::Module(body)) if body.code == "unknown_send" => {
                    LlmRunnerSendReply::unknown()
                }
                Err(CallError::Module(body)) => return Err(mapped_module_error(method, body)),
                Err(error) => return Err(msg(error.to_string())),
            }
        } else {
            send_reply::follow_send_with(self, method, || {
                self.send_call(
                    project_root,
                    session,
                    scope.as_ref(),
                    method,
                    request.clone(),
                )
            })
            .await?
        };
        self.note_opened_send(project_root, session, &reply.response);
        self.resolve_send_evidence(project_root, session, send_id, &reply.response)
            .await;
        if !matches!(
            reply.response,
            LlmRunnerSendResponse::Pending { .. } | LlmRunnerSendResponse::Paused { .. }
        ) {
            self.forget_raw_send(project_root, session, send_id).await;
        }
        Ok(reply)
    }

    pub async fn follow_frozen_send(
        &self,
        root: &Path,
        session: &str,
        frozen: &str,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        self.follow_frozen_send_in(root, session, frozen, None)
            .await
    }

    pub async fn follow_frozen_send_in(
        &self,
        root: &Path,
        session: &str,
        frozen: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        let request: Value =
            serde_json::from_str(frozen).map_err(|error| msg(error.to_string()))?;
        let send_id = request["send_id"]
            .as_str()
            .ok_or_else(|| msg("frozen send has no send_id"))?;
        if let Some(refusal) = self.known_send_refusal(root, session, send_id).await? {
            let response = LlmRunnerSendResponse::NotDelivered {
                reason: refusal["code"]
                    .as_str()
                    .unwrap_or("send_refused")
                    .to_owned(),
            };
            self.resolve_send_evidence(root, session, send_id, &response)
                .await;
            return Ok(response);
        }
        if self
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::SEND_STATUS)
            .await
        {
            let recorded = RecordedSend {
                send_id: send_id.into(),
                request: request.clone().into(),
                project_root: Some(root.into()),
                scope: scope.map(RecordedScope::capture),
            };
            return self
                .follow_send(root, session, send_id, Some(&recorded), None)
                .await;
        }
        // An older runner needs the original request. Apply the frozen short-call
        // policy first, then retain its wire request for keyed follow-up.
        let response = self.send_frozen_in(root, session, frozen, scope).await?;
        if matches!(response, LlmRunnerSendResponse::Pending { .. }) {
            let recorded =
                self.pending_raw_send(root, session, send_id)
                    .await
                    .map(|mut recorded| {
                        recorded.scope = scope.map(RecordedScope::capture);
                        recorded
                    });
            self.follow_send(root, session, send_id, recorded.as_ref(), None)
                .await
        } else {
            Ok(response)
        }
    }

    /// Read `session.baseline`: what Broca froze when it admitted the
    /// session's first send. Broca answers it only to the session's owner,
    /// so on a scoped session it goes on the scoped route.
    pub async fn session_baseline(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<crate::fetch_plan::admission::BaselineAnswer, String> {
        self.session_baseline_read(project_root, session, scope)
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn session_baseline_read(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<crate::fetch_plan::admission::BaselineAnswer, LlmRunnerConsumerError> {
        let bytes = self
            .send_call(
                project_root,
                session,
                scope,
                crate::fetch_plan::admission::OP_SESSION_BASELINE,
                json!({}),
            )
            .await
            .map_err(|error| {
                mapped_read_call_error(crate::fetch_plan::admission::OP_SESSION_BASELINE, error)
            })?;
        let reply: Value =
            parse_envelope(crate::fetch_plan::admission::OP_SESSION_BASELINE, &bytes)?;
        let answer =
            crate::fetch_plan::admission::baseline_from_baseline_reply(&reply).map_err(msg)?;
        if matches!(
            answer,
            crate::fetch_plan::admission::BaselineAnswer::Ready(_)
        ) {
            self.opened_sessions
                .lock()
                .expect("opened sessions poisoned")
                .remember((project_root.to_owned(), session.to_owned()));
        }
        Ok(answer)
    }

    pub async fn advertised_groups(&self) -> Vec<Value> {
        let Some(reply) = self.role_description(self.connection_epoch()).await else {
            return Vec::new();
        };
        advertised_groups_of(&reply)
    }

    pub async fn optional_tools_advertised(&self) -> bool {
        self.plan_feature_advertised(
            &self.optional_tools_gate,
            crate::fetch_plan::admission::describe_advertises_optional_tools,
        )
        .await
    }

    pub async fn system_text_default_advertised(&self) -> bool {
        self.role_description(self.connection_epoch())
            .await
            .is_some_and(|reply| {
                crate::fetch_plan::admission::describe_advertises_system_text_default(&reply)
            })
    }

    pub async fn tool_upfront_advertised(&self) -> bool {
        self.role_description(self.connection_epoch())
            .await
            .is_some_and(|reply| {
                crate::fetch_plan::admission::describe_advertises_tool_upfront(&reply)
            })
    }

    async fn plan_feature_advertised(
        &self,
        gate: &SendDeliveryGateCell,
        advertised: fn(&Value) -> bool,
    ) -> bool {
        self.plan_feature_advertisement(gate, advertised)
            .await
            .unwrap_or(false)
    }

    async fn plan_feature_advertisement(
        &self,
        gate: &SendDeliveryGateCell,
        advertised: fn(&Value) -> bool,
    ) -> Result<bool, String> {
        let epoch = self.connection_epoch();
        // Only a gate miss reads, and that read must reach Broca: a description cached by an
        // earlier feature check could predate a Broca restart and hide that it is down.
        gate.advertised_with_result(epoch, || async {
            self.role_description_fresh(epoch)
                .await
                .map(|description| advertised(&description))
        })
        .await
    }

    /// [`Self::call_typed`] on a route opened under `scope` when there is
    /// one, through the scoped [`Self::send_call`] path.
    async fn call_typed_in<T: serde::de::DeserializeOwned>(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        method: &str,
        mut params: Value,
    ) -> Result<T, LlmRunnerConsumerError> {
        let Some(scope) = scope else {
            return self.call_typed(project_root, session, method, params).await;
        };
        let input = params.clone();
        let send_id = params
            .get("send_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if method == OP_SESSION_SEND {
            let durable = self
                .worker_store
                .as_ref()
                .map(|store| store.pending_attempt_broca_request(session, &send_id))
                .transpose()
                .map_err(|error| msg(error.to_string()))?
                .flatten()
                .and_then(|raw| serde_json::from_str::<RecordedSend>(&raw).ok());
            let cached = self
                .raw_send_requests
                .lock()
                .await
                .get(&(project_root.to_owned(), session.to_owned()))
                .and_then(|sends| sends.get(&send_id))
                .filter(|recorded| recorded.input == input)
                .cloned();
            if let Some(recorded) = durable {
                params = Arc::unwrap_or_clone(recorded.request);
            } else if let Some(recorded) = cached {
                params = recorded.wire;
            } else {
                let description = self.role_description(self.connection_epoch()).await;
                service_tier::project(&mut params, description.as_deref());
                account_routing::project(&mut params, description.as_deref());
                self.raw_send_requests
                    .lock()
                    .await
                    .entry((project_root.to_owned(), session.to_owned()))
                    .or_default()
                    .insert(
                        send_id.clone(),
                        RawSendRequest {
                            input: input.clone(),
                            wire: params.clone(),
                        },
                    );
                if let Some(store) = &self.worker_store {
                    let recorded = RecordedSend {
                        send_id: send_id.clone(),
                        request: params.clone().into(),
                        project_root: Some(project_root.to_owned()),
                        scope: Some(RecordedScope::capture(scope)),
                    };
                    store
                        .record_attempt_pending_broca_request(
                            session,
                            &send_id,
                            &serde_json::to_string(&recorded).expect("recorded send serializes"),
                        )
                        .map_err(|error| msg(error.to_string()))?;
                }
            }
        }
        let (sent, result) = service_tier::send_with_fallback(params, |params| {
            // Keep the scoped retry's large future off nested readers' stacks.
            crate::heap_future::heap_future(|| {
                self.send_call_inner(project_root, session, Some(scope), method, params, true)
            })
        })
        .await;
        if method == OP_SESSION_SEND && sent != input {
            self.raw_send_requests
                .lock()
                .await
                .entry((project_root.to_owned(), session.to_owned()))
                .or_default()
                .insert(
                    send_id.clone(),
                    RawSendRequest {
                        input,
                        wire: sent.clone(),
                    },
                );
            if let Some(store) = self.worker_store.as_ref() {
                let recorded = RecordedSend {
                    send_id: send_id.clone(),
                    request: sent.into(),
                    project_root: Some(project_root.to_owned()),
                    scope: Some(RecordedScope::capture(scope)),
                };
                store
                    .record_attempt_pending_broca_request(
                        session,
                        &recorded.send_id,
                        &serde_json::to_string(&recorded).expect("recorded send serializes"),
                    )
                    .map_err(|error| msg(error.to_string()))?;
            }
        }
        if method == OP_SESSION_SEND {
            // A known receipt or refusal needs no replay of the cached wire request.
            // Keep it for ambiguous outcomes, when an older runner may need a resend.
            let resolved = match &result {
                Ok(bytes) => self
                    .decode_live_reply::<LlmRunnerSendResponse>(method, bytes)
                    .await
                    .is_ok_and(|response| {
                        !matches!(response, LlmRunnerSendResponse::Pending { .. })
                    }),
                Err(
                    CallError::Module(_) | CallError::NotSent(_) | CallError::StaleRouteHandle(_),
                ) => true,
                Err(_) => false,
            };
            if resolved {
                self.forget_raw_send(project_root, session, &send_id).await;
            }
        }
        let bytes = result.map_err(|error| mapped_read_call_error(method, error))?;
        self.decode_live_reply(method, &bytes).await
    }

    pub async fn call_typed<T: serde::de::DeserializeOwned>(
        &self,
        project_root: &Path,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<T, LlmRunnerConsumerError> {
        let bytes = self
            .raw_call(project_root, session, method, params)
            .await
            .map_err(|error| mapped_read_call_error(method, error))?;
        self.decode_live_reply(method, &bytes).await
    }
}

/// Repeat a follow-up read while it answers `queued`, for at most 5 seconds.
/// `None` means a read was still unanswered at the deadline, which is not a
/// reply: it lets callers tell "Broca said unknown" from "Broca did not
/// answer".
async fn follow_receipts_within_deadline<R, F, Fut, E>(
    mut resend: F,
    queued: fn(&R) -> bool,
) -> Result<Option<R>, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<R, E>>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut backoff = Duration::from_millis(100);
    loop {
        let response = match tokio::time::timeout_at(deadline, resend()).await {
            Ok(result) => result?,
            Err(_) => return Ok(None),
        };
        if !queued(&response) || tokio::time::Instant::now() + backoff >= deadline {
            return Ok(Some(response));
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
}

/// Call a session abort control on its managed route as the core session owner.
/// The route stays unscoped so cancel and retract still work after the session's
/// scope changes, but Broca must still be able to verify who owns the session.
async fn call_unscoped_abort<F, Fut>(method: &str, call: F) -> Result<Vec<u8>, CallError>
where
    F: FnOnce(CallOptions) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, CallError>>,
{
    debug_assert!(matches!(
        method,
        OP_SESSION_RETRACT | OP_RUN_CANCEL | session_retention::OP_SESSION_RELEASE
    ));

    let options = CallOptions {
        timeout: CALL_TIMEOUT,
        ..CallOptions::default()
    };
    call(options).await
}

pub fn parse_subscription_event(
    session_id: &str,
    bytes: &[u8],
    our_initiated: bool,
) -> Result<LlmRunnerSubscriptionEvent, LlmRunnerConsumerError> {
    let mut envelope: LlmRunnerSubscriptionEnvelope =
        serde_json::from_slice(bytes).map_err(LlmRunnerConsumerError::Json)?;
    let display = display_event_from_envelope(session_id, &envelope);
    if envelope.kind != "control" {
        return Ok(LlmRunnerSubscriptionEvent {
            run_start: false,
            tool_result_id: None,
            step_started: false,
            status_changed: false,
            cursor: None,
            events: Vec::new(),
            run_observation: None,
            run_outcome: None,
            run_usage: None,
            run_id: None,
            run_started: None,
            session_refresh_failed: None,
            tool_changed: None,
            display,
            display_flush: false,
        });
    }
    // The llm-runner/v1 live stream carries lifecycle events in `event`. Broca
    // also supplies richer write-ahead-log data in `unit`; keep it authoritative.
    if envelope.unit.is_none() {
        envelope.unit = envelope
            .event
            .as_ref()
            .filter(|event| event["type"] == "run_paused")
            .cloned();
    }
    if envelope.unit.is_none() {
        if let Some(event) = envelope
            .event
            .as_ref()
            .filter(|event| event["type"] == "run_finished")
            .and_then(|event| cortexkit_role_llm_runner::live::LiveEvent::decode_strict(event).ok())
        {
            if let cortexkit_role_llm_runner::live::LiveEvent::RunFinished(ended) = event {
                envelope.unit = Some(json!({
                    "type": "run_finished", "run_id": ended.run_id, "reason": ended.reason,
                }));
            }
        }
    }
    let display_flush = envelope
        .unit
        .as_ref()
        .is_some_and(control_unit_flushes_display);
    let run_usage = envelope
        .unit
        .as_ref()
        .and_then(broca_usage_from_run_finished_unit);
    let run_id = envelope.unit.as_ref().and_then(control_unit_run_id);
    let run_started = envelope
        .event
        .as_ref()
        .filter(|event| event["type"] == "run_started")
        .and_then(|event| {
            match serde_json::from_value::<cortexkit_role_llm_runner::live::LiveEvent>(
                event.clone(),
            )
            .ok()?
            {
                cortexkit_role_llm_runner::live::LiveEvent::RunStarted(started) => Some(started),
                _ => None,
            }
        });
    let session_refresh_failed = envelope
        .event
        .as_ref()
        .filter(|event| event["type"] == "session_refresh_failed")
        .and_then(|event| {
            match cortexkit_role_llm_runner::live::LiveEvent::decode_strict(event).ok()? {
                cortexkit_role_llm_runner::live::LiveEvent::SessionRefreshFailed(failure) => {
                    Some(failure)
                }
                _ => None,
            }
        });
    let tool_changed = envelope
        .event
        .as_ref()
        .filter(|event| event["type"] == "tool_changed")
        .and_then(|event| {
            match cortexkit_role_llm_runner::live::LiveEvent::decode_strict(event).ok()? {
                cortexkit_role_llm_runner::live::LiveEvent::ToolChanged(change) => Some(change),
                _ => None,
            }
        });
    let run_id = run_started
        .as_ref()
        .map(|started| started.run_id.clone())
        .or(run_id);
    let run_outcome = envelope
        .unit
        .as_ref()
        .and_then(|unit| run_outcome_for_control_unit(unit, our_initiated));
    let run_observation = envelope
        .unit
        .as_ref()
        .and_then(|unit| {
            if unit.get("type").and_then(Value::as_str) == Some("status") {
                // Durable status frames have no lifecycle event; their state is on the
                // envelope, including when omission of held_calls clears the wait list.
                envelope
                    .state
                    .as_ref()
                    .and_then(|state| {
                        serde_json::from_value::<LlmRunnerLineageRunState>(state.clone()).ok()
                    })
                    .map(map_llm_runner_lineage)
            } else {
                lineage_observation_for_control_unit(unit, our_initiated)
            }
        })
        .or_else(|| run_started.as_ref().map(|_| HarnessRunObservation::Active));
    let events = envelope
        .unit
        .as_ref()
        .map(|unit| map_control_unit_to_canonical_events(session_id, unit, our_initiated))
        .unwrap_or_default();
    Ok(LlmRunnerSubscriptionEvent {
        run_start: run_started.is_some()
            || envelope.unit.as_ref().is_some_and(|unit| {
                matches!(
                    unit.get("type").and_then(Value::as_str),
                    Some("run_started" | "RunStarted")
                )
            }),
        tool_result_id: envelope
            .unit
            .as_ref()
            .filter(|unit| {
                matches!(
                    unit.get("type").and_then(Value::as_str),
                    Some("tool_result" | "ToolResult")
                )
            })
            .and_then(|unit| unit.get("result"))
            .and_then(|result| {
                result
                    .get("tool_call_id")
                    .or_else(|| result.get("toolCallId"))
            })
            .and_then(Value::as_str)
            .map(str::to_owned),
        step_started: envelope.unit.as_ref().is_some_and(|unit| {
            matches!(
                unit.get("type").and_then(Value::as_str),
                Some("step_started" | "StepStarted")
            )
        }),
        status_changed: envelope.unit.as_ref().is_some_and(|unit| {
            unit.get("type").and_then(Value::as_str) == Some("status")
                || (unit.get("type").and_then(Value::as_str) == Some("paused")
                    && unit.get("reason").and_then(Value::as_str) == Some("account_limit"))
        }) || run_outcome
            .as_ref()
            .is_some_and(|outcome| outcome.pause_reason == Some(LlmRunnerPauseReason::SpendLimit)),
        cursor: envelope.cursor,
        events,
        run_observation,
        run_outcome,
        run_usage,
        run_id,
        run_started,
        session_refresh_failed,
        tool_changed,
        display,
        display_flush,
    })
}

/// The run a control unit names, under either wire spelling. An empty id names no run.
fn control_unit_run_id(unit: &Value) -> Option<String> {
    unit.get("run_id")
        .or_else(|| unit.get("runId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|run_id| !run_id.is_empty())
        .map(str::to_string)
}

fn control_unit_flushes_display(unit: &Value) -> bool {
    matches!(
        unit.get("type")
            .or_else(|| unit.get("kind"))
            .and_then(Value::as_str),
        Some(
            "assistant_message"
                | "AssistantMessage"
                | "step_finished"
                | "StepFinished"
                | "run_finished"
                | "RunFinished"
        )
    )
}

fn display_event_from_envelope(
    session_id: &str,
    envelope: &LlmRunnerSubscriptionEnvelope,
) -> Option<LlmRunnerDisplayEvent> {
    use cortexkit_role_llm_runner::live::LiveEvent;
    if envelope.event.as_ref().is_some_and(|event| {
        matches!(
            event["type"].as_str(),
            Some(
                "message_started"
                    | "message_finished"
                    | "tool_started"
                    | "tool_finished"
                    | "tool_changed"
                    | "run_started"
                    | "run_finished"
                    | "run_paused"
                    | "reply_method_changed"
                    | "tool_input_delta"
            )
        )
    }) {
        return None;
    }
    // decode_strict rejects unknown event types and malformed required members, not
    // additive fields. Lenient deserialization would turn those errors into resets
    // before the legacy delta reader could recover older wire spellings.
    if let Some(event) = envelope
        .event
        .as_ref()
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("text_delta" | "reasoning_delta" | "display_gap" | "display_reset")
            )
        })
        .and_then(|event| LiveEvent::decode_strict(event).ok())
    {
        let display = match event {
            LiveEvent::TextDelta(delta) | LiveEvent::ReasoningDelta(delta) => {
                let part_type = if envelope.event.as_ref()?["type"] == "reasoning_delta" {
                    DisplayPartType::Reasoning
                } else {
                    DisplayPartType::Text
                };
                let message_id = delta
                    .mid
                    .filter(|mid| !mid.is_empty())
                    .unwrap_or(delta.message_id);
                (!message_id.is_empty() && !delta.delta.is_empty()).then_some(
                    LlmRunnerDisplayEvent::Delta {
                        message_id,
                        delta_text: delta.delta,
                        part_type,
                    },
                )
            }
            LiveEvent::DisplayGap(_) => Some(LlmRunnerDisplayEvent::Gap),
            LiveEvent::DisplayReset => Some(LlmRunnerDisplayEvent::Reset),
            LiveEvent::MessageStarted(_)
            | LiveEvent::MessageFinished(_)
            | LiveEvent::ToolStarted(_)
            | LiveEvent::ToolFinished(_)
            | LiveEvent::RunStarted(_)
            | LiveEvent::RunFinished(_)
            | LiveEvent::RunPaused(_)
            | LiveEvent::ToolInputDelta(_) => return None,
            _ => None,
        };
        if display.is_some() {
            return display;
        }
    }
    let legacy_display = (|| {
        let event = if envelope.kind == "display" {
            envelope.event.as_ref().or(envelope.unit.as_ref())?
        } else {
            envelope.unit.as_ref().or(envelope.event.as_ref())?
        };
        let kind = event
            .get("type")
            .or_else(|| event.get("kind"))
            .and_then(Value::as_str)?;
        match kind {
            "text_delta" | "TextDelta" | "reasoning_delta" | "ReasoningDelta" => {
                let delta_text = event
                    .get("delta")
                    .or_else(|| event.get("text"))
                    .and_then(Value::as_str)?;
                if delta_text.is_empty() {
                    return None;
                }
                let message_id = event
                    .get("message_id")
                    .or_else(|| event.get("messageId"))
                    .or_else(|| event.get("messageID"))
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())?
                    .to_string();
                Some(LlmRunnerDisplayEvent::Delta {
                    message_id,
                    delta_text: delta_text.to_string(),
                    part_type: if matches!(kind, "reasoning_delta" | "ReasoningDelta") {
                        DisplayPartType::Reasoning
                    } else {
                        DisplayPartType::Text
                    },
                })
            }
            "display_gap" | "DisplayGap" => Some(LlmRunnerDisplayEvent::Gap),
            "display_reset" | "DisplayReset" => Some(LlmRunnerDisplayEvent::Reset),
            _ => None,
        }
    })();
    if legacy_display.is_none() && (envelope.event.is_some() || envelope.kind == "display") {
        if let Some(event) = envelope.event.as_ref().or(envelope.unit.as_ref()) {
            let event_type = event
                .get("type")
                .or_else(|| event.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("<missing>");
            if first_skipped_display_event(session_id, event_type) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: skipping unrecognized live display event {event_type:?} in session {session_id:?}");
            }
        }
    }
    legacy_display
}

fn first_skipped_display_event(session_id: &str, event_type: &str) -> bool {
    static SEEN: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<(String, String)>>,
    > = std::sync::OnceLock::new();
    SEEN.get_or_init(Default::default)
        .lock()
        .expect("display log poisoned")
        .insert((session_id.to_string(), event_type.to_string()))
}

fn lineage_observation_for_control_unit(
    unit: &Value,
    our_initiated: bool,
) -> Option<HarnessRunObservation> {
    let state = unit
        .get("state")
        .and_then(|state| serde_json::from_value::<LlmRunnerLineageRunState>(state.clone()).ok())
        .or_else(|| {
            let kind = unit.get("type").and_then(Value::as_str)?;
            match kind {
                "run_started" | "RunStarted" => Some(LlmRunnerLineageRunState::Active),
                "paused" | "Paused" | "run_paused" => Some(LlmRunnerLineageRunState::Paused),
                "error" | "Error" => Some(LlmRunnerLineageRunState::Error),
                "run_finished" | "RunFinished" => {
                    // Broca's RunFinished carries no `error` field; an errored
                    // run arrives here by its `reason`.
                    Some(
                        match map_finish_reason(run_finished_reason(unit), our_initiated) {
                            // A transform outage is retried inside Broca, so the run is still
                            // treated as in progress on the stream, as before.
                            FinishReasonClass::Transient => LlmRunnerLineageRunState::Active,
                            class => lineage_state_for_finish(class),
                        },
                    )
                }
                _ => None,
            }
        })?;
    Some(map_llm_runner_lineage(state))
}

fn run_finished_reason(unit: &Value) -> &str {
    unit.get("reason")
        .or_else(|| unit.get("finish_reason"))
        .or_else(|| unit.get("finishReason"))
        .and_then(Value::as_str)
        .unwrap_or("Error")
}

/// The detailed outcome of a terminal `run_finished` unit or a `paused` unit. Other units
/// describe a run in progress and carry no outcome.
fn run_outcome_for_control_unit(unit: &Value, our_initiated: bool) -> Option<LlmRunnerRunOutcome> {
    let kind = unit
        .get("type")
        .or_else(|| unit.get("kind"))
        .and_then(Value::as_str)?;
    let run_id = unit
        .get("run_id")
        .or_else(|| unit.get("runId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    match kind {
        "run_finished" | "RunFinished" => {
            let state = lineage_state_for_finish(map_finish_reason(
                run_finished_reason(unit),
                our_initiated,
            ));
            Some(LlmRunnerRunOutcome {
                run_id,
                state,
                cancel_origin: cancel_origin_for(state, our_initiated),
                indeterminate_tool_calls: indeterminate_tool_calls_from(
                    unit.get("indeterminate_tool_calls"),
                ),
                pause_reason: None,
                spend_limit: None,
            })
        }
        "paused" | "Paused" | "run_paused" => Some(LlmRunnerRunOutcome {
            run_id,
            state: LlmRunnerLineageRunState::Paused,
            cancel_origin: None,
            indeterminate_tool_calls: None,
            pause_reason: Some(wire_pause_reason(
                unit.get("pause_reason").and_then(Value::as_str),
                unit.get("reason").and_then(Value::as_str),
            )),
            spend_limit: decode_spend_limit(unit.get("spend_limit")),
        }),
        _ => None,
    }
}

pub fn map_control_unit_to_canonical_events(
    session_id: &str,
    unit: &Value,
    our_initiated: bool,
) -> Vec<CanonicalEvent> {
    let Some(kind) = unit.get("type").and_then(Value::as_str) else {
        return Vec::new();
    };
    match kind {
        "run_started"
        | "RunStarted"
        | "step_started"
        | "StepStarted"
        | "assistant_message"
        | "AssistantMessage"
        | "tool_result"
        | "ToolResult"
        | "step_finished"
        | "StepFinished"
        | "tool_batch_started"
        | "ToolBatchStarted"
        | "tool_batch_finished"
        | "ToolBatchFinished"
        | "approval_request"
        | "ApprovalRequest"
        | "status" => vec![CanonicalEvent::SessionActivity {
            session_id: session_id.to_string(),
        }],
        "tool_call" | "ToolCall" => {
            let Some(call) = unit.get("call") else {
                return vec![CanonicalEvent::SessionActivity {
                    session_id: session_id.to_string(),
                }];
            };
            let Some(name) = call
                .get("tool_name")
                .or_else(|| call.get("toolName"))
                .and_then(Value::as_str)
            else {
                return vec![CanonicalEvent::SessionActivity {
                    session_id: session_id.to_string(),
                }];
            };
            vec![CanonicalEvent::ToolCall {
                session_id: session_id.to_string(),
                name: name.to_string(),
                input: call.get("input").cloned().unwrap_or(Value::Null),
                message_id: None,
                part_id: call
                    .get("tool_call_id")
                    .or_else(|| call.get("toolCallId"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
            }]
        }
        "run_finished" | "RunFinished" => map_run_finished_unit(session_id, unit, our_initiated),
        // Let run.status polling recover infrastructure endings without charging
        // worker budgets or turning a runner error into a generic session error.
        "error" | "Error"
            if unit
                .get("error")
                .is_some_and(provider_message::is_runner_ending) =>
        {
            vec![CanonicalEvent::SessionActivity {
                session_id: session_id.to_string(),
            }]
        }
        // An exhausted account that Broca names is left to the status poll, which reads the
        // whole typed error and fails the task by name. As a session error it would carry
        // only the provider's message text, which the rate-limit reader classifies as a
        // route-wide wall ("rate limit", "usage limit has been reached"): one account's
        // window would close the model route for every caller.
        "error" | "Error"
            if unit.get("error").is_some_and(|error| {
                account_scoped_limit(error).is_some()
                    || crate::routing_wait::terminal_account_limit(error)
            }) =>
        {
            vec![CanonicalEvent::SessionActivity {
                session_id: session_id.to_string(),
            }]
        }
        "error" | "Error" => vec![provider_error_event(
            session_id,
            unit.get("error").unwrap_or(&Value::Null),
        )],
        "paused" | "Paused" | "run_paused" => vec![CanonicalEvent::SessionActivity {
            session_id: session_id.to_string(),
        }],
        // Ignore `DisplayReset` and unknown units because they do not affect the tracked
        // session state. Display-only text updates are handled outside this state mapper.
        "display_reset" | "DisplayReset" => Vec::new(),
        _ => Vec::new(),
    }
}

/// The generic session error from older `run_finished` units without typed error detail.
/// The handler reads `run.status.error` for the class and message behind it.
pub const BROCA_RUN_FINISHED_WITH_REASON: &str = "Broca run finished with reason ";

fn map_run_finished_unit(
    session_id: &str,
    unit: &Value,
    our_initiated: bool,
) -> Vec<CanonicalEvent> {
    // Older Broca builds report only a reason; newer ones can also carry a typed error.
    let reason = run_finished_reason(unit);
    let turn_ended = |stop_reason| CanonicalEvent::TurnEnded {
        session_id: session_id.to_string(),
        stop_reason,
    };
    let status = |status| CanonicalEvent::SessionStatus {
        session_id: session_id.to_string(),
        status,
    };
    let class = map_finish_reason(reason, our_initiated);
    // A run whose last step the provider refused finished cleanly at Broca, but it left no
    // reply, and asking the same model again gets the same refusal. It is reported ended
    // rather than idle, so no idle-driven nudge re-asks the model; the status poll then
    // fails the task by name (see `map_status_snapshot`).
    if matches!(class, FinishReasonClass::Stop | FinishReasonClass::Length)
        && final_step_finish_reason_of_unit(unit).is_some_and(is_provider_refusal_finish)
    {
        return vec![
            turn_ended(StopReason::Stop),
            status(CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed,
            }),
        ];
    }
    match class {
        FinishReasonClass::Stop => {
            vec![turn_ended(StopReason::Stop), status(CanonicalStatus::Idle)]
        }
        FinishReasonClass::Length => {
            vec![
                turn_ended(StopReason::Length),
                status(CanonicalStatus::Idle),
            ]
        }
        // Our own abort already terminalized the task; the run ending is the expected echo.
        // That holds for an interrupted run too: the interruption itself is carried on the
        // subscription event's run outcome, with the tool calls in doubt.
        FinishReasonClass::Cancelled { by_us: true } => {
            vec![
                turn_ended(StopReason::Aborted),
                status(CanonicalStatus::Idle),
            ]
        }
        FinishReasonClass::Interrupted if our_initiated => {
            vec![
                turn_ended(StopReason::Aborted),
                status(CanonicalStatus::Idle),
            ]
        }
        // Another caller cancelled the run, or Broca stopped it on an ambiguous tool dispatch.
        // The run is over without a clean finish, and nothing crashed: report it interrupted
        // rather than as an error or as an idle completion candidate.
        class
        @ (FinishReasonClass::Cancelled { by_us: false } | FinishReasonClass::Interrupted) => {
            vec![
                turn_ended(StopReason::Aborted),
                status(status_for_finish(class)),
            ]
        }
        class @ (FinishReasonClass::Unknown
        | FinishReasonClass::BudgetExhausted
        | FinishReasonClass::ContextCeiling) => vec![status(status_for_finish(class))],
        FinishReasonClass::Error => vec![CanonicalEvent::SessionError {
            session_id: session_id.to_string(),
            name: "LlmRunnerError".to_string(),
            // Keep the deadline code machine-readable even if the subsequent status read
            // fails. Other failures retain their existing status-based classification.
            message: unit
                .get("error")
                .filter(|error| is_response_deadline(error))
                .map(Value::to_string)
                .unwrap_or_else(|| format!("{BROCA_RUN_FINISHED_WITH_REASON}{reason}")),
        }],
        FinishReasonClass::Transient | FinishReasonClass::Paused => {
            vec![CanonicalEvent::SessionActivity {
                session_id: session_id.to_string(),
            }]
        }
    }
}

fn provider_error_event(session_id: &str, error: &Value) -> CanonicalEvent {
    let name = error
        .get("provider_code")
        .or_else(|| error.get("providerCode"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| error.get("class").and_then(Value::as_str))
        .unwrap_or("LlmRunnerProviderError")
        .to_string();
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            if error.is_null() {
                "Broca reported an error".to_string()
            } else {
                error.to_string()
            }
        });
    CanonicalEvent::SessionError {
        session_id: session_id.to_string(),
        name,
        message,
    }
}

/// Project-free Broca route labels. Keep the durable `broca` harness and
/// `alfonso:` session prefix stable; Broca obtains scoped location from workdir,
/// and normalizes unscoped routes to its own fixed root.
pub fn bind_identity(_project_root: &Path, session: &str) -> BindIdentity {
    BindIdentity::new("broca".to_string(), wrap_broca_session(session))
}

pub fn worker_bind_identity(
    placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    project_root: &Path,
    session: &str,
) -> BindIdentity {
    let mut identity = bind_identity(project_root, session);
    identity.harness.clone_from(&placement.harness);
    identity
}

pub use prefrontal_core_store::attribution::{unwrap_broca_session, wrap_broca_session};

/// The harness on every route Broca opens to a tool provider for a session it
/// runs, worker tool calls included (broca-subc `TOOL_MODULE_HARNESS`). This
/// is the translation into AFT's closed harness vocabulary that the comment
/// on [`bind_identity`] describes: AFT refuses a route bound as `broca` with
/// `config_divergence`. A route core itself opens to a tool provider for a
/// session that runs on Broca binds with this harness too.
pub const BROCA_TOOL_ROUTE_HARNESS: &str = "runner";

/// Translate a session's residence harness only when opening a tool-provider
/// route. Broca keeps `broca` in its durable session and scope identities, but
/// its tool providers admit the `runner` harness instead.
pub fn tool_route_harness(residence_harness: &str) -> &str {
    match residence_harness {
        "broca" => BROCA_TOOL_ROUTE_HARNESS,
        other => other,
    }
}

#[cfg(test)]
mod tool_route_harness_tests;

/// Only sidekick research and one-shot sessions are short-lived. Mason and
/// consult sessions are durable work and must not inherit this retention policy.
fn is_single_use_broca_session(session: &str) -> bool {
    let session = unwrap_broca_session(session);
    session.starts_with("sidekick-") || session.starts_with("oneshot-")
}

/// Match Broca's `broca-module-serve::run_id_for_send` / `send_id_scope`:
/// scoped sends use the scope's workdir, while unscoped sends use its fixed root.
pub fn deterministic_run_id_for_send(
    scope_workdir: Option<&Path>,
    session: &str,
    send_id: &str,
) -> String {
    let root = scope_workdir.unwrap_or_else(|| Path::new("broca-unscoped-v1"));
    let identity = bind_identity(root, session);
    let mut seed = format!(
        "{}\u{1f}{}\u{1f}{}\u{1f}",
        root.display(),
        identity.harness,
        identity.session
    )
    .into_bytes();
    seed.extend_from_slice(send_id.as_bytes());
    format!("run-sid-{}", base62(fnv1a_128(&seed)))
}

// The run-id derivation below is a port of Broca's, and must stay byte-for-byte identical
// to it: Broca mints the id for a send with a `send_id` as `run-sid-` +
// base62(fnv1a128(seed)) (broca-module-serve `run_id_for_send`, broca-provider `hash.rs`).
// A mismatch makes a pre-receipt retract target a submission Broca never queued.
// This identity is only for retraction; it must never be polled as a run.

/// FNV-1a 64-bit with `salt` mixed into the offset basis, as Broca's `hash::fnv1a64`.
fn fnv1a_64_salted(bytes: &[u8], salt: u64) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET ^ salt.wrapping_mul(FNV_PRIME);
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Two salted FNV-1a lanes, salt 0 in the high half, as Broca's `hash::fnv1a128`.
fn fnv1a_128(bytes: &[u8]) -> u128 {
    (u128::from(fnv1a_64_salted(bytes, 0)) << 64) | u128::from(fnv1a_64_salted(bytes, 1))
}

/// Base62 over `0-9a-zA-Z`, least-significant digit first, as Broca's `hash::base62`.
fn base62(mut n: u128) -> String {
    const BASE62: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    if n == 0 {
        return "0".to_string();
    }
    let mut out = String::new();
    while n > 0 {
        out.push(BASE62[(n % 62) as usize] as char);
        n /= 62;
    }
    out
}

/// Decode one llm-runner role reply body, which must be exactly
/// `{"result": <answer>}`, through the role crate's own reader.
///
/// The reader refuses a bare answer and a body with any top-level key beside
/// `result`, so a runner that starts wrapping replies differently fails loudly
/// here instead of being half-read. Only `RESPONSE` bodies come through here:
/// `session.subscribe` stream events are bare and go through
/// [`parse_subscription_event`], and refusals arrive as module errors.
pub fn parse_envelope<T: serde::de::DeserializeOwned>(
    method: &str,
    bytes: &[u8],
) -> Result<T, LlmRunnerConsumerError> {
    let _ = TURN_REPLY_OBSERVATION.try_with(|observation| {
        let reply = String::from_utf8_lossy(bytes);
        *observation.borrow_mut() = Some(bounded_runner_observation(&reply).to_owned());
    });
    cortexkit_role_llm_runner::wire::read_reply(bytes)
        .map_err(|error| reply_shape_error(method, error))
}

tokio::task_local! {
    static TURN_REPLY_OBSERVATION: std::cell::RefCell<Option<String>>;
}

/// Capture the actual wire reply for one sidekick observation without retaining
/// transcripts or sharing another concurrent turn's diagnostics.
pub async fn observe_turn_reply<F: std::future::Future>(future: F) -> (F::Output, Option<String>) {
    TURN_REPLY_OBSERVATION
        .scope(std::cell::RefCell::new(None), async {
            let result = future.await;
            (
                result,
                TURN_REPLY_OBSERVATION.with(|observation| observation.borrow_mut().take()),
            )
        })
        .await
}

pub fn bounded_runner_observation(saw: &str) -> &str {
    let mut end = saw.len().min(300);
    while !saw.is_char_boundary(end) {
        end -= 1;
    }
    &saw[..end]
}

/// Map a refused reply body onto the consumer's error. A body that is not
/// JSON, or whose answer does not decode, stays a `Json` error with the same
/// serde text as before; a body without `result` keeps its earlier message;
/// extra top-level keys are named.
fn reply_shape_error(method: &str, error: ReplyShapeError) -> LlmRunnerConsumerError {
    match error {
        ReplyShapeError::NotJson(text) | ReplyShapeError::BadAnswer(text) => {
            LlmRunnerConsumerError::Json(<serde_json::Error as serde::de::Error>::custom(text))
        }
        ReplyShapeError::Bare => msg(format!("{method} response missing 'result'")),
        ReplyShapeError::ExtraKeys(keys) => msg(format!(
            "{method} response has top-level keys beside 'result': {}",
            keys.join(", ")
        )),
        other => msg(format!(
            "{method} response refused ({}): {other}",
            other.name()
        )),
    }
}

/// The `run.status` params. Broca's `StatusParams` has exactly one field, `run_id`: absent
/// selects session status, present selects that run. Anything else is ignored by Broca, so
/// it is never sent.
pub fn run_status_params(run_id: Option<&str>) -> Value {
    match run_id {
        Some(run_id) => json!({ "run_id": run_id }),
        None => json!({}),
    }
}

pub fn read_params(from: Option<u64>, limit: u64, include_display_facts: bool) -> Value {
    use cortexkit_role_llm_runner::read::ReadRequest;
    let request = from.map_or_else(ReadRequest::tail, ReadRequest::range);
    serde_json::to_value(
        request
            .with_limit(limit)
            .with_max_bytes(SESSION_READ_MAX_BYTES)
            .with_include_display_facts(include_display_facts),
    )
    .expect("read request serializes")
}

pub fn subscribe_params(from: LlmRunnerSubscribeFrom) -> Value {
    json!({"from":match from {
        LlmRunnerSubscribeFrom::Start => json!("start"),
        LlmRunnerSubscribeFrom::Live => json!("live"),
        LlmRunnerSubscribeFrom::After(cursor) => {
            serde_json::to_value(cursor).expect("stream cursor serializes")
        }
        LlmRunnerSubscribeFrom::AfterHead(cursor) => cursor,
    }})
}

fn step_status_from_value(value: Option<&Value>) -> Option<LlmRunnerStepStatus> {
    let step = value?.as_object()?;
    let last_content_at_ms = match step.get("last_content_at_ms") {
        Some(value) => Some(value.as_i64()?),
        None => None,
    };
    Some(LlmRunnerStepStatus {
        attempt: step.get("attempt")?.as_u64()?,
        attempt_started_at_ms: step.get("attempt_started_at_ms")?.as_i64()?,
        last_content_at_ms,
        max_content_gap_ms: match step.get("max_content_gap_ms") {
            Some(value) => Some(value.as_u64()?),
            None => None,
        },
        max_content_gap_ended_at_ms: match step.get("max_content_gap_ended_at_ms") {
            Some(value) => Some(value.as_i64()?),
            None => None,
        },
        started_at_ms: step.get("started_at_ms")?.as_i64()?,
        step_id: step.get("step_id")?.as_u64()?,
    })
}

pub fn status_snapshot_from_advertised_envelope(
    wire: RunStatusEnvelope,
    held_calls_advertised: bool,
) -> LlmRunnerStatusSnapshot {
    let pause_reason = if wire.state == Some(LlmRunnerLineageRunState::Paused) {
        Some(wire_pause_reason(
            wire.pause_reason.as_deref(),
            wire.reason.as_deref(),
        ))
    } else {
        None
    };
    LlmRunnerStatusSnapshot {
        send_wait: None,
        spend_limit: (pause_reason == Some(LlmRunnerPauseReason::SpendLimit))
            .then(|| decode_spend_limit(wire.spend_limit.as_ref()))
            .flatten(),
        deadline_ms: wire.deadline_ms.and_then(|v| v.as_u64()),
        resume_not_before_ms: wire.resume_not_before_ms.and_then(|v| v.as_u64()),
        held_calls: if held_calls_advertised {
            wire.held_calls
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        budget_exhausted: wire.detail.and_then(|v| serde_json::from_value(v).ok()),
        context_ceiling: wire
            .context_ceiling
            .and_then(|v| serde_json::from_value(v).ok()),
        run_id: wire.run_id,
        auth: (wire.state == Some(LlmRunnerLineageRunState::Paused))
            .then(|| wire.auth.as_ref().and_then(decode_paused_auth))
            .flatten(),
        // Broca sends the frozen credential id as a string; an object form is read
        // through its `credential_id`.
        auth_selection: wire
            .auth_selection
            .as_ref()
            .and_then(|selection| {
                selection
                    .as_str()
                    .or_else(|| selection.get("credential_id").and_then(Value::as_str))
            })
            .map(str::trim)
            .filter(|credential| !credential.is_empty())
            .map(str::to_owned),
        state: wire.state,
        awaits: wire.awaits.and_then(|v| serde_json::from_value(v).ok()),
        step: step_status_from_value(wire.step.as_ref()),
        indeterminate_tool_calls: indeterminate_tool_calls_from(
            wire.indeterminate_tool_calls.as_ref(),
        ),
        pause_reason,
        undelivered_steers: wire.undelivered_steers,
        final_step_finish_reason: wire.final_step_finish_reason.or_else(|| {
            wire.finish
                .as_ref()
                .and_then(Value::as_str)
                .map(str::to_owned)
        }),
        structured_output: crate::structured_output::RunReport::from_status_member(
            wire.structured_output.as_ref(),
        ),
        reason: wire.reason,
        error: wire.error,
        usage: wire.usage.or_else(|| {
            wire.metadata
                .as_ref()
                .and_then(|metadata| metadata.get("usage").cloned())
        }),
    }
}

fn scope_owner_mismatch_abort_outcome(
    method: &str,
    body: &subc_protocol::ErrorBody,
) -> (DispatchOutcome, Option<i64>) {
    log_scope_owner_mismatch(method, &body.code, body.detail.as_ref());
    let message = scope_refusal_reason(&body.code, body.detail.as_ref())
        .unwrap_or_else(|| body.message.clone());
    (
        DispatchOutcome::Terminal {
            error_code: Some("scope_owner_mismatch".to_string()),
            error_json: Some(
                json!({"code": "scope_owner_mismatch", "message": message, "detail": body.detail})
                    .to_string(),
            ),
        },
        None,
    )
}

/// A runner accepted the cancel (`ack`) or did not find the requested run active (`not_active`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelReply {
    Ack,
    NotActive,
}

pub fn parse_cancel_reply(result: &Value) -> Result<CancelReply, LlmRunnerConsumerError> {
    let outcome = result
        .as_str()
        .or_else(|| result.get("state").and_then(Value::as_str))
        .unwrap_or_default();
    match outcome {
        "ack" => Ok(CancelReply::Ack),
        "not_active" => Ok(CancelReply::NotActive),
        _ => Err(msg(format!("run.cancel returned unknown outcome {result}"))),
    }
}

/// How a cancel attempt on one run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmRunnerCancelOutcome {
    /// Broca acknowledged the cancel.
    Stopped,
    /// Broca did not stop it, and it has evidence the run had already ended.
    AlreadyEnded {
        state: Option<LlmRunnerLineageRunState>,
    },
    /// Broca did not stop it and has no evidence it ended: the id is unknown to Broca, or the
    /// run is still going. The run may keep running; callers must report this as a miss.
    Missed {
        state: Option<LlmRunnerLineageRunState>,
    },
}

impl LlmRunnerCancelOutcome {
    pub fn is_miss(&self) -> bool {
        matches!(self, Self::Missed { .. })
    }
}

/// Whether a per-run state proves the run is over.
pub fn run_state_has_ended(state: Option<LlmRunnerLineageRunState>) -> bool {
    matches!(
        state,
        Some(
            LlmRunnerLineageRunState::Completed
                | LlmRunnerLineageRunState::MaxSteps
                | LlmRunnerLineageRunState::BudgetExhausted
                | LlmRunnerLineageRunState::ContextCeiling
                | LlmRunnerLineageRunState::Cancelled
                | LlmRunnerLineageRunState::Interrupted
                | LlmRunnerLineageRunState::Error
                | LlmRunnerLineageRunState::TransformUnavailable
        )
    )
}

pub enum SendToolMode {
    Worker,
    Empty,
    Custom(Value),
    /// Omit `tools` on a later send so Broca reuses the tool declarations it froze from the
    /// session's first send.
    Inherit,
}

pub fn worker_send_tool_mode(payload: &mut Value) -> SendToolMode {
    payload
        .as_object_mut()
        .and_then(|object| object.remove("substrate_tool_declarations"))
        .map(|declarations| {
            let mut declarations = declarations.as_array().cloned().unwrap_or_default();
            declarations.extend(crate::worker_tools::declarations());
            SendToolMode::Custom(Value::Array(declarations))
        })
        .unwrap_or(SendToolMode::Worker)
}

fn worker_send_conversation_key(
    session: &str,
    payload: &Value,
    state: &LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    state
        .session_send_frame
        .as_ref()
        .and_then(|frame| frame.repeated.get("conversation_key"))
        .or_else(|| {
            state
                .last_send
                .as_ref()
                .and_then(|send| send.request.get("conversation_key"))
        })
        .cloned()
        .map(Ok)
        .unwrap_or_else(|| session_conversation_key(session, payload))
}

/// The credential pin a joining steer carries. Broca lets a steer without `auth`
/// join and inherit, refuses one whose pin differs from the active run's frozen
/// credential, and refuses any pin sent to a run that froze none. A steer into
/// an idle session starts a run of its own, and that run needs the pin.
/// - an active run whose admitting send is recorded: that send's pin, or none
///   when it sent none, so a revival that switched keys is followed exactly;
/// - an active run whose admitting send is not recorded: no pin (inherit);
/// - no active run: the latest recorded send's pin, the one a new run starts on.
fn join_steer_auth(state: &LlmRunnerRunState) -> Option<Value> {
    let pin = |send: &RecordedSend| {
        send.request
            .get("auth")
            .filter(|auth| auth.is_object())
            .cloned()
    };
    match state.active_run_id.as_deref() {
        Some(run) => state.run_sends.get(run).and_then(pin),
        None => state.last_send.as_ref().and_then(pin),
    }
}

/// A steer inherits the joined run's settings. Its restart policy only takes
/// effect if the runner is idle and the steer starts a run instead.
fn worker_join_steer_request(
    session: &str,
    send_id: &str,
    payload: &Value,
    state: &mut LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    let mut request = json!({
        "prompt": send_prompt(payload)?,
        "send_id": send_id,
        "conversation_key": worker_send_conversation_key(session, payload, state)?,
    });
    if let Some(auth) = join_steer_auth(state) {
        request["auth"] = auth;
    }
    if let Some(author) = payload.get(crate::message_marks::AUTHOR) {
        request[crate::message_marks::AUTHOR] = author.clone();
    }
    if payload["one_shot"].as_bool() != Some(true) {
        send_policy::apply_restart_for_purpose(
            &mut request,
            worker_send_purpose(payload, state).unwrap_or(""),
        );
    }
    if payload.get(SEND_SCOPED_KEY).and_then(Value::as_bool) == Some(true) {
        state.scoped_sends = true;
    }
    Ok(request)
}

/// The `session.send` request for one worker prompt: the session frame shapes or captures the
/// send, then the tool declarations are resolved (omitted when the lineage's frozen surface
/// is inherited).
pub fn worker_send_request(
    session: &str,
    send_id: &str,
    mut payload: Value,
    state: &mut LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    sanitize_session_send_title_payload(&mut payload);
    // Text-only answers, nudges and resumes often have no workload of their own.
    // Prefer the session's recorded purpose, then the task workload supplied by
    // the executor for legacy sessions that never captured a frame.
    let purpose = worker_send_purpose(&payload, state)
        .unwrap_or("")
        .to_owned();
    // Capture the routing key with the first send's frame, not after normalization.
    // Text-only follow-ups and durable resumes must keep that same account affinity.
    let conversation_key = worker_send_conversation_key(session, &payload, state)?;
    if let Some(object) = payload.as_object_mut() {
        object.insert("conversation_key".to_string(), conversation_key.clone());
    }
    let (scoped, plan) = match payload.as_object_mut() {
        Some(object) => (
            object
                .remove(SEND_SCOPED_KEY)
                .and_then(|flag| flag.as_bool())
                == Some(true),
            object.remove(SEND_PLAN_KEY),
        ),
        None => (false, None),
    };
    if scoped {
        state.scoped_sends = true;
    }
    send_policy::remove_model_limits(&mut payload);
    let framed = apply_session_send_frame(&mut payload, state);
    let tool_mode = if framed {
        SendToolMode::Inherit
    } else if plan.is_some() {
        // Every tool comes from the plan: the send declares none.
        if let Some(object) = payload.as_object_mut() {
            object.remove("substrate_tool_declarations");
        }
        SendToolMode::Inherit
    } else {
        worker_send_tool_mode(&mut payload)
    };
    let mut request = send_request(session, send_id, payload, tool_mode)?;
    // Older durable frames did not capture the key. The recorded wire request
    // still witnesses it, even when applying such a frame removed the field.
    request["conversation_key"] = conversation_key;
    apply_keep_warm_for_purpose(&mut request, &purpose);
    if let Some(plan) = plan {
        let value = plan.get("plan").cloned().unwrap_or(Value::Null);
        crate::fetch_plan::admission::attach_plan(&mut request, &value).map_err(|mismatch| {
            LlmRunnerConsumerError::Module {
                method: OP_SESSION_SEND.to_owned(),
                code: crate::fetch_plan::admission::PLAN_MODEL_MISMATCH.to_owned(),
                message: format!(
                    "the plan's {} item for {} names model {}, the send carries {}",
                    mismatch.list, mismatch.provider, mismatch.planned, mismatch.sent
                ),
                detail: None,
            }
        })?;
        state.plan = Some(crate::fetch_plan::admission::PlanRecord {
            identity: plan["identity"].as_str().unwrap_or_default().to_owned(),
            composition_digest: plan["composition_digest"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            send_id: send_id.to_owned(),
            baseline: None,
            granted_capabilities: vec![],
        });
        state.plan_provider_fingerprints = plan
            .get("provider_fingerprints")
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok())
            .unwrap_or_default();
        state.plan_app_server_state = Some(
            plan.get("app_server_state")
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok())
                .unwrap_or_else(|| {
                    crate::fetch_plan::app_server::State::from_plan(&request["plan"])
                }),
        );
        state.refreshed_plan = None;
        state.plan_remote_runs =
            Some(plan.get(SEND_PLAN_REMOTE_RUNS_KEY).and_then(Value::as_bool) == Some(true));
    }
    Ok(request)
}

/// Payload flag a Broca worker's first send sets when its session must go under the worker's
/// scope (see [`LlmRunnerRunState::scoped_sends`]). Stripped before the wire.
pub const SEND_SCOPED_KEY: &str = "substrate_send_scoped";

/// Payload member carrying the fetch plan for a Broca worker's first send:
/// `{plan, identity, composition_digest}`. The send then declares no tools and no system
/// prompt; the plan replaces both. Stripped before the wire.
pub const SEND_PLAN_KEY: &str = "substrate_plan";

/// Member of the [`SEND_PLAN_KEY`] object: whether the plan's shell tool takes `runon`,
/// as read from the preflight catalog the plan was composed from (see
/// [`LlmRunnerRunState::plan_remote_runs`]). Core-only; it never reaches the wire.
pub const SEND_PLAN_REMOTE_RUNS_KEY: &str = "remote_runs";

/// The network reach of the fetch plan a `session.send` carries on the wire,
/// or `None` for any other call and for a send without a plan.
pub fn send_plan_network(
    method: &str,
    params: &Value,
) -> Option<crate::entorhinal_sessions::Network> {
    if method != OP_SESSION_SEND {
        return None;
    }
    let plan = params.get("plan").filter(|plan| !plan.is_null())?;
    Some(crate::entorhinal_sessions::network_for_plan(Some(plan)))
}

/// Payload member naming which kind of input a Broca worker send carries (`brief` or
/// `owner_prompt`; see [`LlmRunnerRunState::latest_input`]). Absent on core-written
/// continuations. Stripped before the wire.
pub const SEND_INPUT_REQUEST_KEY: &str = "substrate_send_input";

/// Mark a Broca worker's `prompt_session` payload with the kind of input it carries. Other
/// harnesses receive the payload as is: the record only serves Broca's refusal notices.
pub fn mark_send_input(
    task: &ManagerTaskRecord,
    payload: &mut Value,
    input: prefrontal_core::manager::provider_policy::SendInput,
) {
    if !prefrontal_core::manager::WorkerSubstrate::parse(task.substrate.as_deref())
        .is_some_and(|substrate| substrate.is_llm_runner())
    {
        return;
    }
    if let Some(object) = payload.as_object_mut() {
        object.insert(SEND_INPUT_REQUEST_KEY.to_string(), json!(input));
    }
}

pub fn mark_send_input_from(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    payload: &mut Value,
    input: prefrontal_core::manager::provider_policy::SendInput,
) {
    mark_send_input(task, payload, input);
    crate::message_marks::worker_words(store, task, payload);
}

/// The kind of input a refused execution last received, for its refusal notice. Executions
/// with no record (other harnesses, or sends built before core kept one) read as the brief.
pub fn refused_send_input(
    task: &ManagerTaskRecord,
) -> prefrontal_core::manager::provider_policy::SendInput {
    parse_run_state(task).latest_input.unwrap_or_default()
}

/// Build the REAL Broca `session.send` params (`SendParams` in the engine's wire.rs,
/// verified against the live module): `prompt` (required string), `system?`, `send_id`,
/// `model: {provider, model}` (required: NOT the host's `{providerID, modelID}` casing),
/// optional `generation`, and `tools: [{name, description, input_schema, module?}]`.
/// `title` is optional session metadata; core sanitizes it to a nonblank, control-free value
/// of at most 200 Unicode characters before it reaches Broca.
/// The manager's parts-based payload is flattened: text parts concatenate into `prompt`.
/// Normal worker sends declare the ask tool so a worker can park a parent question mid-run;
/// tool-less one-shots pass an empty tool list to keep the model call isolated.
pub fn build_send_payload(
    session: &str,
    send_id: &str,
    payload: Value,
    tool_declarations: Value,
) -> Result<String, LlmRunnerConsumerError> {
    if !tool_declarations.is_array() {
        return Err(msg("session.send tool declarations must be an array"));
    }
    let normalized = send_request(
        session,
        send_id,
        payload,
        SendToolMode::Custom(tool_declarations),
    )?;
    serde_json::to_string(&normalized).map_err(|error| {
        msg(format!(
            "could not serialize normalized session.send payload: {error}"
        ))
    })
}

pub fn inherited_send_request(
    session: &str,
    send_id: &str,
    payload: Value,
) -> Result<Value, LlmRunnerConsumerError> {
    send_request(session, send_id, payload, SendToolMode::Inherit)
}

fn send_prompt(payload: &Value) -> Result<String, LlmRunnerConsumerError> {
    payload
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|p| !p.trim().is_empty())
        .or_else(|| {
            payload
                .get("parts")
                .and_then(Value::as_array)
                .map(|parts| {
                    parts
                        .iter()
                        .filter_map(|p| p.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .filter(|p| !p.trim().is_empty())
        })
        .or_else(|| payload.as_str().map(str::to_string))
        .ok_or_else(|| msg("session.send payload has no text parts to form a prompt"))
}

/// Comment reviews repeat this prefix across single-use sessions. A shared key
/// lets those sessions reuse OpenAI-family caches. Broca marks the end of every
/// block before the last as reusable provider input for Anthropic models. Other
/// oneshots have no sibling reader. Leave TTL selection to the provider: some
/// OpenAI-family routes reject an explicit TTL even when they support caching.
pub fn apply_comment_review_cache(payload: &mut Value, prefix: &str, block: &str) {
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(prefix.as_bytes()));
    payload["cache"] = json!({"key": format!("comment-review-{}", &digest[..16])});
    payload["prompt_blocks"] = json!([prefix, block]);
}

fn send_model(
    payload: &Value,
) -> Result<(Value, Option<crate::routing_wire::RunnerAuthPin>), LlmRunnerConsumerError> {
    let mut runner = payload
        .get("model")
        .and_then(|m| {
            let provider = m.get("providerID").or_else(|| m.get("provider"))?.as_str()?;
            let model = m.get("modelID").or_else(|| m.get("model"))?.as_str()?;
            // New routing replies carry native identity. Legacy persisted sends and
            // panel seats use the same routing-owned translation as a fallback.
            let mut runner = match m.get("runner") {
                Some(value) => match serde_json::from_value::<crate::routing_wire::RunnerModel>(value.clone()) {
                    Ok(runner) => runner,
                    Err(error) => return Some(Err(msg(format!("session.send for {provider}/{model} carries an invalid routing runner: {error}")))),
                },
                None => crate::routing_wire::RunnerModel::broca(
                    provider, model, m.get("variant").and_then(Value::as_str),
                ),
            };
            if let Some(variant) = m.get("variant").and_then(Value::as_str) {
                runner.variant = Some(variant.to_string());
            }
            // Some callers put routing's launch target itself in `model` (panel
            // seats), so its credential pin sits beside provider and model.
            if runner.auth.is_none() {
                runner.auth = m
                    .get("auth")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok());
            }
            Some(Ok(runner))
        })
        .ok_or_else(|| msg("session.send payload carries no resolvable model (provider+model required by the engine)"))??;
    // The pin is a send field, not part of Broca's model object.
    let runner_pin = runner.auth.take();
    // A key-pool target with no leased key would send on the provider's default
    // credentials (the subscription logins). Refuse it rather than send.
    runner.pool_session = None;
    if let Some(pool) = runner.pool.take() {
        if runner_pin.is_none() {
            return Err(msg(format!(
                "session.send for key-pool provider {pool} carries no leased key; acquire one with route.pool_acquire first"
            )));
        }
        if runner_pin.as_ref().is_some_and(|pin| {
            pin.method != "apikey"
                || pin
                    .account
                    .as_deref()
                    .is_some_and(|account| account.trim().is_empty())
        }) {
            return Err(msg(format!(
                "session.send for key-pool provider {pool} carries no admissible apikey pin"
            )));
        }
    }
    Ok((json!(runner), runner_pin))
}

pub fn send_request(
    session: &str,
    send_id: &str,
    mut payload: Value,
    tools: SendToolMode,
) -> Result<Value, LlmRunnerConsumerError> {
    send_policy::remove_legacy_run_limits(&mut payload);
    send_policy::remove_model_limits(&mut payload);
    let prompt_blocks = payload
        .get("prompt_blocks")
        .filter(|value| !value.is_null());
    if let Some(blocks) = prompt_blocks {
        if blocks.as_array().is_none_or(|blocks| {
            blocks.len() != 2
                || blocks
                    .iter()
                    .any(|block| block.as_str().is_none_or(|text| text.trim().is_empty()))
        }) {
            return Err(msg(
                "comment-review prompt_blocks must contain a prefix and a block",
            ));
        }
    }
    let prompt = if prompt_blocks.is_none() {
        Some(send_prompt(&payload)?)
    } else {
        None
    };
    let (model, runner_pin) = send_model(&payload)?;
    let tools = match tools {
        SendToolMode::Worker => Some(json!(crate::worker_tools::declarations())),
        SendToolMode::Empty => Some(json!([])),
        SendToolMode::Custom(tools) => Some(tools),
        SendToolMode::Inherit => None,
    };
    let mut request = json!({
        "send_id": send_id,
        "model": model,
    });
    if let Some(decision) = payload.get("route_decision_id") {
        request["route_decision_id"] = decision.clone();
    }
    if let Some(tier) = payload
        .get("model")
        .and_then(|model| model.get("service_tier_chosen"))
        .or_else(|| payload.get("service_tier"))
        .and_then(Value::as_str)
        .filter(|tier| matches!(*tier, "fast" | "ultrafast"))
    {
        request["service_tier"] = json!(tier);
    }
    if let Some(blocks) = prompt_blocks {
        request["prompt_blocks"] = blocks.clone();
    } else if let Some(prompt) = prompt {
        request["prompt"] = json!(prompt);
    }
    if let Some(session_class) = payload.get("session_class").and_then(Value::as_str) {
        request["session_class"] = json!(session_class);
    }
    if let Some(tools) = tools {
        request["tools"] = tools;
    }
    if let Some(system) = payload
        .get("system")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        request["system"] = json!(system);
    }
    if let Some(generation) = payload.get("generation").filter(|value| !value.is_null()) {
        if !generation.is_object() {
            return Err(msg("session.send payload generation must be an object"));
        }
        request["generation"] = generation.clone();
    }
    // A title names the run but does not change the caller-supplied send identity.
    if let Some(title) = payload
        .get("title")
        .and_then(Value::as_str)
        .and_then(sanitize_session_send_title)
    {
        request["title"] = json!(title);
    }
    if let Some(stop_when) = payload.get("stop_when").filter(|value| !value.is_null()) {
        if !stop_when.is_array() {
            return Err(msg("session.send payload stop_when must be an array"));
        }
        request["stop_when"] = stop_when.clone();
    }
    // Preserve explicit tool-choice controls for callers that must keep declared tools in
    // the prompt prefix while disabling tool dispatch for a run.
    if let Some(tool_choice) = payload.get("tool_choice").filter(|value| !value.is_null()) {
        if !tool_choice.is_object() {
            return Err(msg("session.send payload tool_choice must be an object"));
        }
        request["tool_choice"] = tool_choice.clone();
    }
    if let Some(cache) = payload.get("cache").filter(|value| !value.is_null()) {
        if !cache.is_object() {
            return Err(msg("session.send payload cache must be an object"));
        }
        request["cache"] = cache.clone();
    }
    // A tool-free contract's JSON Schema. The send path drops it again unless the runner's
    // role.describe lists the structured_output group (apply_session_send_capabilities).
    if let Some(structured_output) = payload
        .get(crate::structured_output::SEND_FIELD)
        .filter(|value| !value.is_null())
    {
        if !structured_output.is_object() {
            return Err(msg(
                "session.send payload structured_output must be an object",
            ));
        }
        request[crate::structured_output::SEND_FIELD] = structured_output.clone();
    }
    if let Some(keep_warm) = payload.get("keep_warm").filter(|value| !value.is_null()) {
        if !matches!(keep_warm.as_str(), Some("auto" | "off")) {
            return Err(msg("session.send payload keep_warm must be auto or off"));
        }
        request["keep_warm"] = keep_warm.clone();
    }
    if let Some(on_restart) = payload.get("on_restart").filter(|value| !value.is_null()) {
        if !matches!(on_restart.as_str(), Some("resume" | "interrupt")) {
            return Err(msg(
                "session.send payload on_restart must be resume or interrupt",
            ));
        }
        request["on_restart"] = on_restart.clone();
    }
    account_routing::prepare(&payload, &mut request, runner_pin)?;
    request["conversation_key"] = session_conversation_key(session, &payload)?;
    if let Some(work_class) = payload.get("work_class").filter(|value| !value.is_null()) {
        let work_class = work_class
            .as_str()
            .ok_or_else(|| msg("session.send payload work_class must be a string"))?;
        request["work_class"] = json!(work_class);
    }
    if let Some(one_shot) = payload.get("one_shot").filter(|value| !value.is_null()) {
        let one_shot = one_shot
            .as_bool()
            .ok_or_else(|| msg("session.send payload one_shot must be a boolean"))?;
        request["one_shot"] = json!(one_shot);
        if one_shot {
            if prompt_blocks.is_none() {
                // Most oneshots are never reopened and have no repeated prefix.
                // Only comment-review sends opt into sibling reuse with blocks
                // and a shared key; keep ordinary oneshots free of cache writes.
                request["cache"] = json!({"mode": "none"});
            }
            apply_keep_warm_for_purpose(&mut request, "llm.oneshot");
        }
    }
    for field in [
        "delivery",
        "dedupe_key",
        "expires_at_ms",
        RAW_OPENS_SESSION_KEY,
        crate::message_marks::AUTHOR,
        send_size::REPLACED_PROMPT,
    ] {
        if let Some(value) = payload.get(field) {
            request[field] = value.clone();
        }
    }
    Ok(request)
}

/// Broca refuses overlong or blank titles rather than repairing them. Keep that validation
/// from turning otherwise valid core sends into refusals, while retaining a readable label.
pub fn sanitize_session_send_title(title: &str) -> Option<String> {
    let without_controls = title
        .chars()
        .filter(|character| !character.is_control())
        .collect::<String>();
    let collapsed = without_controls
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let bounded = collapsed.chars().take(200).collect::<String>();
    (!bounded.trim().is_empty()).then_some(bounded)
}

pub fn sanitize_session_send_title_payload(payload: &mut Value) {
    let Some(object) = payload.as_object_mut() else {
        return;
    };
    let title = object
        .get("title")
        .and_then(Value::as_str)
        .and_then(sanitize_session_send_title);
    match title {
        Some(title) => {
            object.insert("title".to_string(), json!(title));
        }
        None => {
            object.remove("title");
        }
    }
}

pub fn mason_send_title<'a>(
    task: &'a ManagerTaskRecord,
    work_item_title: Option<&'a str>,
) -> Option<&'a str> {
    work_item_title
        .filter(|title| !title.trim().is_empty())
        .or(task.description.as_deref())
}

fn assign_mason_send_title(
    task: &ManagerTaskRecord,
    payload: &mut Value,
    state: &LlmRunnerRunState,
    work_item_title: Option<&str>,
) {
    if !worker_send_is_mason(task, payload, state) {
        return;
    }
    if let Some(object) = payload.as_object_mut() {
        object.remove("title");
    }
    if let Some(title) = mason_send_title(task, work_item_title) {
        payload["title"] = json!(title);
    }
}

/// Resolve account affinity once from a caller's key, or from the stable session id.
/// Never use the send id: a follow-up or a resumed worker sends a new turn into the
/// same session. Hash the fallback so arbitrary session ids fit Broca's ASCII limit.
fn session_conversation_key(
    session: &str,
    payload: &Value,
) -> Result<Value, LlmRunnerConsumerError> {
    if let Some(key) = payload
        .get("conversation_key")
        .filter(|value| !value.is_null())
    {
        return key
            .as_str()
            .map(|key| json!(key))
            .ok_or_else(|| msg("session.send payload conversation_key must be a string"));
    }
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(session.as_bytes());
    Ok(json!(format!("core-session:{digest:x}")))
}

fn ensure_session_conversation_key(
    session: &str,
    payload: &mut Value,
) -> Result<(), LlmRunnerConsumerError> {
    let key = session_conversation_key(session, payload)?;
    if let Some(object) = payload.as_object_mut() {
        object.insert("conversation_key".to_string(), key);
    }
    Ok(())
}

/// The `ask` tool declaration offered to every substrate worker (the ToolProvider role's
/// manifest schema, restated on the send because the engine's per-send tool list IS the
/// allowed set for the turn). `module` pins resolution to us explicitly.
pub fn ask_tool_declaration() -> Value {
    json!({
        "name": "ask",
        "description": "Ask your task-giver (the parent session) a blocking question when you hit a decision you cannot resolve yourself. Holds the call until the answer arrives and returns the answer text. If the bounded wait ends first, the result says still waiting: your ask stays open, so end your turn, and the answer arrives as your next message. Do not ask again. Continue only guided by that answer. Never use ask to report something that needs no answer; use notify, which doesn't stop you.",
        "input_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["question"],
            "properties": {
                "question": { "type": "string", "description": "The question for the parent session." },
                "context": { "type": "string", "description": "Background the parent needs to answer well." },
                "why_it_matters": { "type": "string", "description": "What changes depending on the answer." },
                "options": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Concrete answer choices, if the decision is a pick."
                },
                "urgency": { "type": "string", "enum": ["low", "normal", "high"] }
            }
        },
        "module": prefrontal_core::MODULE_ID
    })
}

#[cfg(any(test, feature = "test-support"))]
pub fn map_run_status(wire: RunStatusEnvelope, our_initiated: bool) -> CanonicalStatus {
    map_status_snapshot(&status_snapshot_from_envelope(wire), our_initiated)
}

pub fn map_status_snapshot(
    snapshot: &LlmRunnerStatusSnapshot,
    our_initiated: bool,
) -> CanonicalStatus {
    if snapshot.state == Some(LlmRunnerLineageRunState::Unrecognized) {
        return CanonicalStatus::Waiting {
            on: WaitingOn::Paused,
        };
    }
    if snapshot.runner_wait() {
        return CanonicalStatus::Waiting {
            on: WaitingOn::Paused,
        };
    }
    if snapshot.resource_limit_end().is_some() {
        return CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted,
        };
    }
    // A restart or an unfamiliar pause is not a terminal, even if an older error/reason
    // remains on the reply. Only Broca can decide when this same run resumes.
    if snapshot.state == Some(LlmRunnerLineageRunState::Paused) {
        match snapshot.pause_reason.as_ref() {
            Some(LlmRunnerPauseReason::Restart) => {
                return CanonicalStatus::Waiting {
                    on: WaitingOn::Restart,
                }
            }
            Some(LlmRunnerPauseReason::AccountLimit | LlmRunnerPauseReason::SpendLimit) => {
                return CanonicalStatus::Waiting {
                    on: WaitingOn::Paused,
                };
            }
            Some(LlmRunnerPauseReason::Other(reason)) => {
                log_unknown_pause_once(reason);
                return CanonicalStatus::Waiting {
                    on: WaitingOn::Paused,
                };
            }
            _ => {}
        }
    }
    // A different account cannot resume the run admitted under the original account.
    if is_account_changed(snapshot) {
        return CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed,
        };
    }
    // Both errors describe a runner that cannot carry on an old run.
    let interrupted = snapshot
        .error
        .as_ref()
        .is_some_and(|error| match snapshot.state {
            Some(LlmRunnerLineageRunState::Interrupted) => {
                provider_message::is_runner_ending(error)
            }
            Some(LlmRunnerLineageRunState::Error) => {
                provider_message::is_runner_resume_refusal(error)
            }
            _ => false,
        });
    if interrupted {
        return status_for_finish(FinishReasonClass::Interrupted);
    }
    // A paused run carries the error behind its pause (Broca's `run.status` reports the 401
    // that paused it), so an error only means a crash when the run is not paused.
    if snapshot.state != Some(LlmRunnerLineageRunState::Paused)
        && snapshot
            .error
            .as_ref()
            .is_some_and(|error| !error.is_null())
    {
        return CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed,
        };
    }
    // A recognized terminal reason outranks the state. An unrecognized reason does not: a
    // paused run carries its pause reason here (`auth_required`), which is not a terminal.
    if let Some(reason) = snapshot
        .reason
        .as_deref()
        .filter(|reason| !reason.is_empty())
    {
        let class = map_finish_reason(reason, our_initiated);
        if matches!(
            class,
            FinishReasonClass::Error
                | FinishReasonClass::Cancelled { .. }
                | FinishReasonClass::Interrupted
        ) {
            return status_for_finish(class);
        }
    }
    // A run the provider refused is over without a reply. Reading it as idle made it a
    // completion candidate, and the nudges that follow re-ask the same model the same thing.
    if snapshot.provider_refused()
        && matches!(
            snapshot.state,
            None | Some(
                LlmRunnerLineageRunState::Idle
                    | LlmRunnerLineageRunState::Completed
                    | LlmRunnerLineageRunState::MaxSteps
            )
        )
    {
        return CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed,
        };
    }
    match snapshot.state.unwrap_or(LlmRunnerLineageRunState::Idle) {
        LlmRunnerLineageRunState::Active => CanonicalStatus::Active,
        LlmRunnerLineageRunState::Paused => {
            let action = snapshot
                .pause_reason
                .as_ref()
                .map(LlmRunnerPauseReason::operator_action)
                .unwrap_or_else(|| "Broca did not say why".to_string());
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: Broca run is PAUSED, not working: {action}. It stays non-terminal because it resumes under the same run id."
            );
            match snapshot.pause_reason {
                Some(LlmRunnerPauseReason::AuthRequired) | None => CanonicalStatus::Waiting {
                    on: WaitingOn::AuthRequired,
                },
                _ => status_for_finish(FinishReasonClass::Paused),
            }
        }
        LlmRunnerLineageRunState::Idle | LlmRunnerLineageRunState::Completed => {
            status_for_finish(FinishReasonClass::Stop)
        }
        LlmRunnerLineageRunState::MaxSteps => status_for_finish(FinishReasonClass::Length),
        LlmRunnerLineageRunState::BudgetExhausted => {
            status_for_finish(FinishReasonClass::BudgetExhausted)
        }
        LlmRunnerLineageRunState::ContextCeiling => {
            status_for_finish(FinishReasonClass::ContextCeiling)
        }
        LlmRunnerLineageRunState::Cancelled => status_for_finish(FinishReasonClass::Cancelled {
            by_us: our_initiated,
        }),
        LlmRunnerLineageRunState::Interrupted => status_for_finish(FinishReasonClass::Interrupted),
        LlmRunnerLineageRunState::Error => status_for_finish(FinishReasonClass::Error),
        LlmRunnerLineageRunState::TransformUnavailable => {
            status_for_finish(FinishReasonClass::Transient)
        }
        LlmRunnerLineageRunState::Unknown => status_for_finish(FinishReasonClass::Unknown),
        LlmRunnerLineageRunState::Unrecognized => unreachable!("unrecognized states wait above"),
    }
}

fn log_unknown_pause_once(reason: &str) {
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    if SEEN
        .get_or_init(Default::default)
        .lock()
        .expect("pause log poisoned")
        .insert(reason.to_string())
    {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: unknown Broca pause_reason {reason:?}; waiting without auth recovery or cancellation");
    }
}

pub fn before_lineage_start(error: &LlmRunnerConsumerError) -> bool {
    // Compaction can remove earlier ordinals from readable history without ending the session.
    matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == "before_lineage_start")
}

pub fn exhausted_read_page(
    error: LlmRunnerConsumerError,
) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
    if before_lineage_start(&error) {
        Ok(read_envelope_to_page(LlmRunnerReadEnvelope::default()))
    } else {
        Err(error)
    }
}

fn contract_read_page_with_host_facts(
    page: cortexkit_role_llm_runner::read::ReadPage,
    host_facts: Vec<LlmRunnerReadHostFacts>,
    frames: Vec<VerifiedHostFrames>,
) -> LlmRunnerReadPage {
    let mut host_facts = host_facts.into_iter();
    let messages = page
        .messages
        .into_iter()
        .map(|entry| {
            // OpenCode 2's native synthetic profile has one text part with the
            // stored key "0", not a role/content message body.
            let native_synthetic = (entry.message["type"] == "synthetic")
                .then(|| entry.message["text"].as_str())
                .flatten()
                .map(|text| json!({"type": "text", "part": "0", "text": text}));
            let message = if let Some(part) = native_synthetic {
                LlmRunnerWireMessage {
                    role: "synthetic".into(),
                    content: vec![part],
                    origin: None,
                    created_at_ms: None,
                    completed_at_ms: None,
                }
            } else {
                read_message::contract_body(entry.message, entry.role)
            };
            let mut host_facts = host_facts.next().unwrap_or_default();
            LlmRunnerReadMessage {
                ordinal: entry.ordinal,
                mid: Some(entry.mid),
                notice: entry.notice,
                message,
                written_at: entry.written_at.and_then(|at| i64::try_from(at).ok()),
                created_at_ms: None,
                completed_at_ms: None,
                tool_times: std::mem::take(&mut host_facts.tool_times),
                host_facts,
            }
        })
        .collect();
    read_envelope_to_page_with_frames(
        LlmRunnerReadEnvelope {
            messages,
            next_from_ordinal: page.next_from_ordinal,
            head: page
                .head
                .and_then(|head| serde_json::from_value(Value::Object(head)).ok()),
            incarnation: page.incarnation,
            history_version: page.history_version,
            lineage_state: LlmRunnerLineageState::default(),
            ..Default::default()
        },
        frames,
    )
}

pub fn contract_read_reply(value: Value) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
    decode_read_page(value).map_err(LlmRunnerConsumerError::Json)
}

pub fn decode_head_reply(value: Value) -> Result<Value, LlmRunnerConsumerError> {
    let _: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(value.clone()).map_err(|error| msg(error.to_string()))?;
    Ok(value)
}

fn read_page_to_canonical(
    page: LlmRunnerReadPage,
    lineage_state: &LlmRunnerLineageState,
) -> Vec<CanonicalMessage> {
    read_page_to_canonical_at(page, lineage_state, now_ms())
}

pub fn read_page_to_canonical_at(
    page: LlmRunnerReadPage,
    lineage_state: &LlmRunnerLineageState,
    read_at: i64,
) -> Vec<CanonicalMessage> {
    let mut messages = Vec::with_capacity(page.messages.len());
    for entry in page.messages {
        entry.append_canonical(lineage_state, read_at, &mut messages);
    }
    synthesize_lineage_markers(&mut messages, lineage_state);
    if let Some(warning) =
        prefrontal_core::manager::canonical::TranscriptOrder::new(&messages).warning()
    {
        // Transcripts are re-read on every liveness and completion poll; the
        // warning names no session, so it is written once per window in total.
        if let Some(held_back) = crate::log_throttle::admit("broca.transcript_order", warning) {
            tracing::warn!(held_back, "{warning}");
        }
    }
    messages
}

fn wire_content_to_page_part_at(value: Value, part_index: usize) -> Option<LlmRunnerReadPagePart> {
    if value["host"] == true || value["host_code"].is_string() {
        return Some(runner_host_page_part(
            &value,
            value["host_code"].as_str().map(str::to_owned),
        ));
    }
    if runner_server_fallback_part(&value) {
        return Some(runner_host_page_part(
            &value,
            Some(SERVER_FALLBACK.to_owned()),
        ));
    }
    let canonical = |part| Some(LlmRunnerReadPagePart::Canonical(part));
    let injected_or_text = |text: String| {
        if text.trim_start().starts_with("<system-reminder>") {
            Some(LlmRunnerReadPagePart::Injected { text })
        } else {
            canonical(CanonicalPart::Text { text })
        }
    };
    match value {
        Value::String(text) => injected_or_text(text),
        Value::Object(map) => {
            let kind = map
                .get("type")
                .or_else(|| map.get("kind"))
                .and_then(Value::as_str)
                .map(str::to_string);
            match kind.as_deref() {
                Some("text" | "text_with_state") => map
                    .get("text")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .and_then(injected_or_text)
                    .or_else(|| {
                        Some(LlmRunnerReadPagePart::Unknown {
                            raw_kind: "text".to_string(),
                            raw: Value::Object(map.clone()),
                        })
                    }),
                Some("reasoning") => map
                    .get("text")
                    .and_then(Value::as_str)
                    .map(|text| CanonicalPart::Reasoning {
                        text: text.to_string(),
                    })
                    .map(LlmRunnerReadPagePart::Canonical)
                    .or_else(|| {
                        // Only the provider can read a reasoning block's signature
                        // or encrypted data, so drop them before the unknown-part
                        // renderer prints this block as JSON text.
                        let mut raw = map.clone();
                        raw.remove("signature");
                        raw.remove("data");
                        Some(LlmRunnerReadPagePart::Unknown {
                            raw_kind: "reasoning".to_string(),
                            raw: Value::Object(raw),
                        })
                    }),
                // Encrypted reasoning, provider handoffs and media references are not
                // model-facing text. Keep them out of the unknown-part JSON renderer.
                Some("redacted_reasoning" | "provider_fallback" | "media") => None,
                None => map
                    .get("text")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .and_then(injected_or_text)
                    .or_else(|| {
                        Some(LlmRunnerReadPagePart::Unknown {
                            raw_kind: "<missing>".to_string(),
                            raw: Value::Object(map.clone()),
                        })
                    }),
                Some("injected" | "system-reminder") => {
                    let text = map
                        .get("text")
                        .or_else(|| map.get("content"))
                        .map(runner_wire_part_text)
                        .unwrap_or_else(|| runner_wire_part_text(&Value::Object(map.clone())));
                    Some(LlmRunnerReadPagePart::Injected { text })
                }
                Some("file" | "artifact") => Some(LlmRunnerReadPagePart::File {
                    part_index,
                    raw: Value::Object(map),
                }),
                Some("tool_call" | "tool_use") => canonical(CanonicalPart::ToolCall {
                    in_flight: None,
                    name: map
                        .get("name")
                        .or_else(|| map.get("tool_name"))
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    input: map.get("input").cloned().unwrap_or(Value::Null),
                    state: map.get("state").and_then(Value::as_str).and_then(|state| {
                        Some(match state {
                            "pending" => ToolCallState::Pending,
                            "running" => ToolCallState::Running,
                            "completed" => ToolCallState::Completed,
                            "error" => ToolCallState::Error,
                            _ => return None,
                        })
                    }),
                    call_id: ["tool_call_id", "toolCallId", "call_id", "id"]
                        .into_iter()
                        .find_map(|key| map.get(key).and_then(Value::as_str))
                        .filter(|id| !id.is_empty())
                        .map(str::to_string),
                    // Broca's optional tool_times page metadata supplies per-call starts;
                    // ordinary reads fall back to the issuing step's timestamp.
                    started_at: ["started_at_ms", "startedAtMs", "started_at"]
                        .into_iter()
                        .find_map(|key| map.get(key).and_then(Value::as_i64))
                        .filter(|at| *at > 0),
                }),
                Some("tool_result") => canonical(CanonicalPart::ToolResult {
                    call_id: ["tool_call_id", "toolCallId", "call_id", "id", "tool_use_id"]
                        .into_iter()
                        .find_map(|key| map.get(key).and_then(Value::as_str))
                        .filter(|id| !id.is_empty())
                        .map(str::to_string),
                    content: map
                        .get("content")
                        .or_else(|| map.get("output"))
                        .cloned()
                        .unwrap_or(Value::Null),
                    is_error: map
                        .get("is_error")
                        .or_else(|| map.get("isError"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                }),
                Some("turn_end") => canonical(CanonicalPart::TurnEnd {
                    stop_reason: match map.get("stop_reason").and_then(Value::as_str) {
                        Some("length") => StopReason::Length,
                        Some("aborted") => StopReason::Aborted,
                        _ => StopReason::Stop,
                    },
                }),
                Some(raw_kind) => Some(LlmRunnerReadPagePart::Unknown {
                    raw_kind: raw_kind.to_string(),
                    raw: Value::Object(map),
                }),
            }
        }
        other => Some(LlmRunnerReadPagePart::Unknown {
            raw_kind: format!(
                "json_{}",
                match other {
                    Value::Null => "null",
                    Value::Bool(_) => "bool",
                    Value::Number(_) => "number",
                    Value::Array(_) => "array",
                    Value::String(_) | Value::Object(_) => unreachable!(),
                }
            ),
            raw: other,
        }),
    }
}

// commons cabc1364, crates/cortexkit-role-llm-runner/src/display.rs:402-409.
// These marks apply only at the start of a signed reasoning signature, never
// to the text of a model reply or an arbitrary substring of a signature.
const SERVER_FALLBACK: &str = "server_fallback";
pub const SERVER_FALLBACK_PREFIX: &str = "cortexkit-server-fallback-v1:";
pub const SERVER_FALLBACK_USAGE_PREFIX: &str = "cortexkit-server-fallback-usage-v1:";

fn runner_server_fallback_part(value: &Value) -> bool {
    matches!(
        value
            .get("type")
            .or_else(|| value.get("kind"))
            .and_then(Value::as_str),
        Some("thinking" | "reasoning")
    ) && value["signature"].as_str().is_some_and(|signature| {
        signature.starts_with(SERVER_FALLBACK_PREFIX)
            || signature.starts_with(SERVER_FALLBACK_USAGE_PREFIX)
    })
}

fn runner_host_page_part(value: &Value, host_code: Option<String>) -> LlmRunnerReadPagePart {
    let kind = value
        .get("type")
        .or_else(|| value.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("host");
    LlmRunnerReadPagePart::Host {
        kind: if kind == "thinking" {
            "reasoning"
        } else {
            kind
        }
        .to_owned(),
        text: value
            .get("text")
            .or_else(|| value.get("thinking"))
            .and_then(Value::as_str)
            .or_else(|| value.as_str())
            .unwrap_or_default()
            .to_owned(),
        host_code: host_code
            .or_else(|| value["host_code"].as_str().map(str::to_owned))
            .or_else(|| runner_server_fallback_part(value).then(|| SERVER_FALLBACK.to_owned())),
    }
}

pub fn runner_host_display_part(
    role: &str,
    kind: &str,
    text: &str,
    host_code: &Option<String>,
) -> Option<Value> {
    // Projected display parts no longer have stored keys. Reuse the contract's
    // host-role guard with a single local key instead of a second role allowlist.
    let mut fact = cortexkit_role_llm_runner::read::HostPart::new("0");
    fact.host_code = host_code.clone();
    let entry = cortexkit_role_llm_runner::read::ReadMessage::new(0, "", Value::Null)
        .with_host_parts(vec![fact]);
    entry.check_host_parts(role, &["0"]).ok()?;
    let mut part = json!({"type": kind, "text": text, "host": true});
    if let Some(code) = host_code {
        part["host_code"] = json!(code);
    }
    Some(part)
}

fn runner_wire_part_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        _ => serde_json::to_string(value).unwrap_or_else(|_| "null".to_string()),
    }
}

/// Full-history consumers start at ordinal zero, unlike tail-only snapshot readers.
pub async fn read_complete_transcript<F, Fut>(
    mut read_page: F,
) -> Result<Vec<CanonicalMessage>, LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
{
    let first = read_page(0).await.or_else(exhausted_read_page)?;
    let complete = finish_read_pages(first, 0, read_page).await?;
    Ok(read_snapshot_from_page(complete).messages)
}

/// Complete a range whose public reply has no continuation cursor. Refuse non-progress,
/// snapshot changes and excessive history rather than silently returning partial evidence.
/// The bound includes the initial page and prevents a growing session from keeping us forever.
pub async fn finish_read_pages<F, Fut>(
    mut page: LlmRunnerReadPage,
    mut from: u64,
    mut read_page: F,
) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
{
    const MAX_PAGES: usize = 64;
    for _ in 1..MAX_PAGES {
        let Some(next) = page.next_from_ordinal else {
            return Ok(page);
        };
        if next <= from {
            return Err(msg("session.read transcript cursor did not advance"));
        }
        from = next;
        let continuation = match read_page(from).await {
            Err(error) if before_lineage_start(&error) => {
                page.next_from_ordinal = None;
                return Ok(page);
            }
            result => result?,
        };
        if page.history_version != continuation.history_version
            || page.incarnation != continuation.incarnation
        {
            return Err(LlmRunnerConsumerError::HistoryChanged);
        }
        page.messages.extend(continuation.messages);
        page.next_from_ordinal = continuation.next_from_ordinal;
        page.head = continuation.head;
        page.lineage_state = continuation.lineage_state;
    }
    if page.next_from_ordinal.is_none() {
        Ok(page)
    } else {
        Err(msg("session.read transcript exceeded 64-page safety bound"))
    }
}

pub fn read_snapshot_from_page(page: LlmRunnerReadPage) -> LlmRunnerReadSnapshot {
    let lineage_state = page.lineage_state.clone();
    LlmRunnerReadSnapshot {
        messages: read_page_to_canonical(page, &lineage_state),
        lineage_state,
    }
}

fn synthesize_lineage_markers(messages: &mut [CanonicalMessage], lineage: &LlmRunnerLineageState) {
    match lineage.state {
        Some(LlmRunnerLineageRunState::Completed) => append_turn_end(messages, StopReason::Stop),
        Some(LlmRunnerLineageRunState::MaxSteps) => append_turn_end(messages, StopReason::Length),
        Some(LlmRunnerLineageRunState::Cancelled | LlmRunnerLineageRunState::Interrupted) => {
            append_turn_end(messages, StopReason::Aborted)
        }
        Some(LlmRunnerLineageRunState::Error) => {
            attach_lineage_error(messages, lineage.error.as_ref())
        }
        _ => {}
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct LlmRunnerRunState {
    /// API-key ownership and both source readings, keyed by the admitting send.
    /// Older states without a reading retain core's pool lifecycle.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub account_ownership: BTreeMap<String, account_routing::AccountOwnership>,
    /// Account ownership frozen with the admitting send, not recomputed from a
    /// runner advertisement when a run ends or its request is replayed.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub runner_owned_sends: BTreeSet<String>,
    /// Sessions retired by a fresh-session replacement; current runs stay in this state.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_executions: Vec<prefrontal_core_store::agent_details::TaskSessionExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_chosen: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_requested: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_decision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_last_sent: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub service_tier_logged: bool,
    /// Causes are authoritative only for runners declaring `run_cause`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub run_causes: BTreeMap<String, LlmRunnerRunCause>,
    /// The negotiated new-turn request's submit contract, retained across joining steers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mason_submit_tool: Option<bool>,
    /// Whether the shell tool in the session's frozen fetch plan takes `runon`, recorded
    /// when a planned send is prepared and persisted before it goes out, so role text
    /// Broca fetches for that plan can say how to use remote runs. Absent until a planned
    /// send, and on tasks launched before core recorded it; both read as no remote runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_remote_runs: Option<bool>,
    /// Terminal reports belong to individual sends, not to the session's latest run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mason_submissions: BTreeMap<String, crate::finalization_contract::MasonSubmission>,
    /// Task revival anchors keyed by actual run IDs supplied by Broca.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mason_run_anchors: BTreeMap<String, i64>,
    /// Frozen task windows keyed by send ID before admission. Older snapshots may contain run keys.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mason_send_anchors: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mason_anchor_repaired_through: Option<MasonAnchorRepairCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mason_initial_send_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mason_initial_run_id: Option<String>,
    /// The first running transition, proven by the initial prompt's durable receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mason_initial_started_at: Option<i64>,
    /// What core learned by asking Broca about a Mason's first send while its plan
    /// was unconfirmed; the launch's failure reason quotes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_send_probe: Option<first_send_probe::FirstSendProbe>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_send_runner_wait: Option<first_send_probe::FirstSendRunnerWait>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mason_report_retries: BTreeMap<String, crate::finalization_contract::MasonReportRetry>,
    #[serde(default)]
    pub active_run_id: Option<String>,
    #[serde(default)]
    pub queued_send_ids: Vec<String>,
    /// Answer sends for which Broca returned a Pending admission receipt. A
    /// send journaled before I/O is not sufficient evidence of queue admission.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_answer_ids: Vec<String>,
    #[serde(default)]
    pub queued_submission_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub send_submissions: BTreeMap<String, String>,
    /// Retry histories by wire send ID while the runner owns the submission.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub admission_retry_effects: BTreeMap<String, refused_send::AdmissionRetry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub abort_send_targets: BTreeMap<String, SendStopTarget>,
    /// Immutable requests keyed by send ID, retained so queue admission can be
    /// resolved later without inventing a run ID.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub send_requests: BTreeMap<String, RecordedSend>,
    /// Delivery was explicitly unconfirmable. These sends must not be repeated,
    /// including after core restarts or the effect reconciler redrives them.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub unknown_send_ids: BTreeSet<String>,
    /// Last control frame received from Broca, independent of manager writes and status polls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_control_event_at: Option<i64>,
    /// Run starts already folded from live controls, oldest first (at most eight).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub control_started_runs: Vec<String>,
    /// Tool identities in the current step. A replayed step start retains this set;
    /// a different run or step clears it. Step cursors are compared for equality,
    /// never ordered across runner incarnations.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub control_tool_calls: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub control_tool_results: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_tool_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_step_cursor: Option<LlmRunnerStreamCursor>,
    /// A terminal received on the control lane needs no missed-event recovery poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_terminal_run_id: Option<String>,
    /// Rate limits terminal recovery polls when a long model step emits no control frames.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_terminal_probe_at: Option<i64>,
    /// Last status poll that confirmed Broca still owned an active run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_active_status_at: Option<i64>,
    /// Latest run observed ended while its task still needs reconciliation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_run: Option<EndedRun>,
    #[serde(default)]
    pub abort_initiated: bool,
    /// The run named by the most recent delivered send. Queue admission alone
    /// never supplies a run id; unresolved sends keep their send identities.
    /// Rows written before this field existed fall back to `active_run_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run_id: Option<String>,
    /// A proven later run makes older account refusals obsolete, even after
    /// that run ends. Queue admission and joining steers are not run starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_account_admission_at: Option<i64>,
    /// Most recent accumulated usage reported for this worker session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<BrocaUsage>,
    /// Recorded from a worker's first send when it carries [`SESSION_SEND_FRAME_KEY`]: the
    /// fields later sends repeat, and the signal that they omit `tools` and `system`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_send_frame: Option<SessionSendFrame>,
    /// The most recent attempted `session.send`, for transport recovery and abort.
    /// This may be a steer joining an existing run, so it is NOT that run's admitting
    /// send. Auth recovery looks up the admitting request in `run_sends` instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_send: Option<RecordedSend>,
    /// Admitting requests indexed only by run ids Broca actually named. Joined
    /// steers never replace the request that originally admitted their run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub run_sends: BTreeMap<String, RecordedSend>,
    /// One replacement admission claimed per legacy auth-paused run whose request
    /// was lost. Persisted before I/O so restart or a lost reply cannot interrupt twice.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub auth_pause_recoveries: BTreeMap<String, RecordedSend>,
    /// The key-pool lease of the session's latest run on an explicit-only pool
    /// provider (`anthropic-platform`), renewed while the run lives and released
    /// when the task ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_lease: Option<PoolLeaseRecord>,
    /// The most recent worker send Broca did not accept (never sent, backpressure, a capability
    /// refusal, or a handler error such as a reused send id or an exhausted account), with the
    /// reason as Broca or the transport gave it. Cleared by the next accepted send. The effect
    /// ledger reports several of these refusals as an unknown outcome, so this record is the
    /// only place the status poll can learn that the worker was refused and is not progressing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_send_refusal: Option<SendRefusal>,
    /// Error code from Broca's permanent refusal of the initial open, before Broca returned a run ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permanent_open_refusal: Option<String>,
    /// A session ownership refusal cannot be repaired by resending under refreshed credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_adoption_refused: Option<String>,
    /// The refusal ending a send: original owner and scope epoch on an ownership mismatch,
    /// or the last busy refusal after the five-minute retry deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_send_refusal: Option<Value>,
    /// Original refusal detail, retained so later operations fail locally without opening the WAL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_newer_writer: Option<Value>,
    /// New messages held during an authentication pause. A later status poll that reports
    /// the run is no longer paused releases them for delivery.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_sends: Vec<HeldSend>,
    /// An unrecoverable pause refusal; the task fails with terminal reason `run_paused`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_paused_failure: Option<RunPausedRefusal>,
    /// The `delivery` mode each send Broca may still hold went out with, keyed by send id.
    /// Broca refuses a reused send id whose `delivery` differs, so a retry of a send whose
    /// reply was lost must repeat this mode even if the capability gate has changed since.
    /// Entries are kept only for send ids still queued or recorded as `last_send`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub send_deliveries: BTreeMap<String, SendDelivery>,
    /// A steer receipt is admission, not model delivery. Keep every immutable request until
    /// its run proves consumption, or the next-turn fallback is admitted under its stable id.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pending_steers: BTreeMap<String, PendingSteer>,
    /// Terminal non-delivery by send ID. Pending instruction text can survive
    /// for a replacement opening without polling that terminal send again.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub undelivered_send_reasons: BTreeMap<String, String>,
    /// Confirmed admission order under the worker lock; IDs and timestamps
    /// cannot order two steers accepted during the same tool call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steer_order: Vec<String>,
    /// Original sends represented by one replacement opening message. Keep the
    /// association until that message is confirmed delivered, including across restarts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub folded_sends: BTreeMap<String, String>,
    /// Delivery proof survives a crash between the run-state write and settling its intent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub completed_steers: Vec<String>,
    /// Messages retired when an owner released a finished worker's outcome.
    /// Retirement is not delivery proof and must never permit an independent replay.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub retired_sends: BTreeSet<String>,
    /// Durable report paired with retirement, returned even after finalization
    /// recovery or a lost resume reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_pause_retirement: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inbox_queued_sends: BTreeMap<String, RecordedSend>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inbox_queued_submissions: BTreeMap<String, String>,
    /// The opening text of owner-written steers that Broca reported it never delivered
    /// after their run had ended, oldest first. The owner's completion notice names each
    /// one so the owner knows the worker never saw it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub undelivered_owner_steers: Vec<String>,
    /// Run ids returned by Broca when it starts a new turn for a worker waiting
    /// on tool permission. Retain these acknowledgments if a crash occurs before
    /// the instruction's effect is settled in the store.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub permission_steer_admissions: BTreeMap<String, String>,
    /// Set by a first send that went out under the worker's scope: every later send of the
    /// session goes under it too, because Broca froze that scope and accepts sends only on
    /// routes stamped with it. A session whose first send was unscoped keeps sending
    /// unscoped.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scoped_sends: bool,
    /// Scope actually frozen by the session's first scoped admission. Continuations
    /// that recover a lost admitting request must not adopt a different scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_send_scope: Option<RecordedScope>,
    /// The session's accepted plan identity and baseline; the send ID names its original admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<crate::fetch_plan::admission::PlanRecord>,
    /// Store the accepted refreshed plan separately from immutable send requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refreshed_plan: Option<Value>,
    #[serde(default)]
    pub plan_refresh_generation: u64,
    /// Last pins handled by tool_changed refetches on this session, by provider and tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_refetched_pins: Option<worker_plan_refresh::RefetchedPins>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plan_provider_fingerprints: crate::fetch_plan::provider::CatalogFingerprints,
    /// Session-local app authorization and bounded catalog-absence evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_app_server_state: Option<crate::fetch_plan::app_server::State>,
    /// The kind of the latest launch brief or owner prompt core built a send for. Core-written
    /// continuations (stall nudges, account or auth recovery turns) leave it unchanged: they
    /// carry on the conversation that input started. A provider refusal notice reads it to say
    /// whether a plain retry, which resends only the item's brief, would drop the refused text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_input: Option<prefrontal_core::manager::provider_policy::SendInput>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PendingSteer {
    pub request: Value,
    pub run_id: Option<String>,
    #[serde(default)]
    pub replaying: bool,
    /// Durable send point, recorded before I/O. Missing on older core rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_at_ms: Option<i64>,
    /// A terminal status did not establish delivery and transcript evidence was
    /// unavailable. Keep the completion hold and let the stall notice name why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_error: Option<String>,
}

pub fn steer_delivered_in_transcript(
    pending: &PendingSteer,
    sent_at_ms: Option<i64>,
    page: &LlmRunnerReadPage,
) -> Result<bool, LlmRunnerConsumerError> {
    let expected = pending.request["prompt"]
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| msg("recorded steer has no text to confirm"))?;
    let mut uncertain = false;
    for message in page
        .messages
        .iter()
        .filter(|message| message.role == "user")
    {
        let text_matches = message.matches_steer(expected);
        if text_matches {
            match (sent_at_ms, message.created_at_ms) {
                (Some(sent), Some(created)) if created >= sent => return Ok(true),
                (Some(_), Some(_)) => {}
                _ => uncertain = true,
            }
        }
        uncertain |= message
            .parts
            .iter()
            .any(|part| matches!(part, LlmRunnerReadPagePart::Unknown { .. }));
    }
    if uncertain {
        Err(msg(
            "session transcript cannot place the steer's text after its send point",
        ))
    } else {
        Ok(false)
    }
}

pub async fn confirm_terminal_steer_delivery<F, Fut>(
    status: &LlmRunnerStatusSnapshot,
    send_id: &str,
    pending: &PendingSteer,
    sent_at_ms: Option<i64>,
    mut read_page: F,
) -> Result<bool, LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
{
    if let Some(ids) = status.undelivered_steers.as_ref() {
        return Ok(!ids.iter().any(|id| id == send_id));
    }
    // Only readable history can supply evidence that the steer landed.
    let first = read_page(0).await.or_else(exhausted_read_page)?;
    let page = finish_read_pages(first, 0, read_page).await?;
    steer_delivered_in_transcript(pending, sent_at_ms, &page)
}

pub fn steer_next_turn_request(send_id: &str, request: &Value) -> Value {
    let mut request = request.clone();
    request
        .as_object_mut()
        .expect("recorded send object")
        .remove("delivery");
    request["send_id"] = json!(format!("broca-undelivered-steer-{send_id}"));
    request
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HeldSend {
    pub effect_id: String,
    pub payload: Value,
}

pub fn hold_worker_send(state: &mut LlmRunnerRunState, effect_id: &str, payload: Value) {
    if !state
        .held_sends
        .iter()
        .any(|held| held.effect_id == effect_id)
    {
        state.held_sends.push(HeldSend {
            effect_id: effect_id.to_owned(),
            payload,
        });
    }
}

/// Pause serializes with inbox wire handoffs without holding the observation
/// lock while awaiting a receipt: Broca can publish run-start before replying.
pub fn inbox_handoff_lock_key(task_id: &str) -> String {
    format!("inbox-handoff:{task_id}")
}

pub fn record_run_paused(
    state: &mut LlmRunnerRunState,
    paused: RunPausedRefusal,
    effect_id: &str,
    payload: Value,
    auth_waiting: bool,
) -> DispatchOutcome {
    if paused.reason != "auth_required" || (auth_waiting && state.last_send.is_some()) {
        if !matches!(
            paused.reason.as_str(),
            "restart" | "auth_required" | "account_limit" | "spend_limit"
        ) {
            log_unknown_pause_once(&paused.reason);
        }
        hold_worker_send(state, effect_id, payload);
        DispatchOutcome::NotSent
    } else {
        let message = format!(
            "run_paused: run {} is paused ({}) without a recoverable auth wait",
            paused.run_id, paused.reason
        );
        state.run_paused_failure = Some(paused);
        DispatchOutcome::Terminal {
            error_code: Some("run_paused".into()),
            error_json: Some(json!({"message": message}).to_string()),
        }
    }
}

/// A planned send refused before admission is settled, not an ambiguous idle send, so
/// the launcher can end the mason's launch by the refusal's code. Non-plan refusals, and
/// refusals of a send that carries no plan (Broca workers other than a mason), keep the
/// generic refusal handling.
pub fn plan_fetch_refusal_outcome(
    carries_plan: bool,
    body: &subc_protocol::ErrorBody,
) -> Option<DispatchOutcome> {
    if !carries_plan || !crate::fetch_plan::admission::is_plan_fetch_refusal(&body.code) {
        return None;
    }
    let message = if body.code == "plan_param_refused"
        || body.detail.as_ref().is_some_and(|detail| {
            detail["provider_code"] == "plan_param_refused" || detail["param"] == "allow_paths"
        }) {
        format!(
            "{}: {}",
            body.message,
            body.detail.as_ref().unwrap_or(&Value::Null)
        )
    } else {
        body.message.clone()
    };
    Some(DispatchOutcome::Terminal {
        error_code: Some(body.code.clone()),
        error_json: Some(json!({"message": message, "detail": body.detail}).to_string()),
    })
}

/// One worker send Broca did not accept. See [`LlmRunnerRunState::last_send_refusal`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct SendRefusal {
    pub send_id: String,
    pub reason: String,
    pub at: i64,
}

/// Name for Broca's refusal of a joining steer whose credential pin differs from the
/// pin the active run froze (`invalid_params` with `detail.field = "auth"`). Named so
/// a steer that lost its pin, or carried a stale one after a revival switched keys,
/// reads as that and not as a generic malformed send.
pub const STEER_AUTH_REFUSED: &str = "steer_auth_refused";

/// The reason recorded for a `session.send` Broca refused under its own code.
pub fn send_refusal_reason(body: &subc_protocol::ErrorBody) -> String {
    let auth_field = body
        .detail
        .as_ref()
        .and_then(|detail| detail.get("field"))
        .and_then(Value::as_str)
        == Some("auth");
    if body.code == "invalid_params" && auth_field {
        return format!("{STEER_AUTH_REFUSED}: {}", body.message);
    }
    format!("{}: {}", body.code, body.message)
}

fn record_send_refusal(state: &mut LlmRunnerRunState, send_id: &str, reason: String) {
    state.last_send_refusal = Some(SendRefusal {
        send_id: send_id.to_string(),
        reason,
        at: now_ms(),
    });
    state.prune_refused_admissions();
}

/// A key leased from an explicit-only provider's pool for one run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolLeaseRecord {
    /// The routing pool provider, for example `anthropic-platform`.
    pub provider: String,
    /// The pool session (the task id), stable across revivals.
    pub session: String,
    pub lease_id: String,
    pub credential_id: String,
}

/// The routing pool provider a launch target draws its key from: `runner.pool`
/// on a routing model object, or `pool` on a bare launch target.
pub fn pool_provider_of(model: &Value) -> Option<String> {
    model
        .get("runner")
        .and_then(|runner| runner.get("pool"))
        .or_else(|| model.get("pool"))
        .and_then(Value::as_str)
        .filter(|pool| !pool.is_empty())
        .map(str::to_string)
}

/// `model` with its launch target replaced by a freshly leased key's target.
pub fn model_with_pool_runner(model: &Value, runner: &Value) -> Value {
    if model.get("providerID").is_some() || model.get("runner").is_some() {
        let mut model = model.clone();
        model["runner"] = runner.clone();
        model
    } else {
        runner.clone()
    }
}

/// The full credential id a run was pinned to, read from the recorded send that
/// admitted it (`auth` plus the model's provider): `method:provider[:account]`.
pub fn pinned_credential_for_run(state: &LlmRunnerRunState, run: Option<&str>) -> Option<String> {
    if runner_owned_run(state, run) {
        return None;
    }
    let send = run
        .and_then(|run| state.run_sends.get(run))
        .or(state.last_send.as_ref())?;
    let auth = send.request.get("auth")?;
    let method = auth.get("method")?.as_str()?;
    let provider = send.request.get("model")?.get("provider")?.as_str()?;
    Some(match auth.get("account").and_then(Value::as_str) {
        Some(account) => format!("{method}:{provider}:{account}"),
        None => format!("{method}:{provider}"),
    })
}

pub fn runner_owned_run(state: &LlmRunnerRunState, run: Option<&str>) -> bool {
    match run {
        Some(run) => state.run_sends.get(run),
        None => state.last_send.as_ref(),
    }
    .is_some_and(|send| {
        state.account_ownership.get(&send.send_id).map_or_else(
            || {
                send.request["auth"]["method"] != "apikey"
                    && state.runner_owned_sends.contains(&send.send_id)
            },
            |ownership| {
                send.request["auth"]["method"]
                    .as_str()
                    .is_some_and(|method| ownership.routes_method(method))
            },
        )
    })
}

/// Only the holder recorded for this send may report its admission back-offs.
/// Older runs without an ownership snapshot remain core's responsibility.
pub fn run_reports_admissions(state: &LlmRunnerRunState, run: Option<&str>) -> bool {
    let send = match run {
        Some(run) => state.run_sends.get(run),
        None => state.last_send.as_ref(),
    };
    send.is_some_and(|send| {
        state
            .account_ownership
            .get(&send.send_id)
            .is_some_and(|ownership| ownership.reports_admissions_for(&send.request))
    })
}

/// One `session.send` request as sent, kept so the same send can be repeated verbatim.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct RecordedSend {
    pub send_id: String,
    #[serde(with = "send_evidence::shared_request")]
    pub request: Arc<Value>,
    /// The original route root is part of Broca's session identity. A replay must
    /// not follow a task row whose worktree or parent directory has since moved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_root: Option<PathBuf>,
    /// Exact authorization selector used for this admission, outside the send body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<RecordedScope>,
}

/// Save the request and the account-selection and back-off reporting owner
/// together before a non-worker send.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmissionSend {
    #[serde(flatten)]
    pub recorded: RecordedSend,
    pub ownership: account_routing::AccountOwnership,
}

impl AdmissionSend {
    pub fn reports_admissions(&self) -> bool {
        self.ownership
            .reports_admissions_for(&self.recorded.request)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedScope {
    pub scope_ref: String,
    pub scope_epoch: u64,
}

pub fn replay_scope_for_send<'a>(
    replay_record: Option<&'a RecordedSend>,
    steer_replay: Option<&Value>,
    state: &'a LlmRunnerRunState,
) -> Option<&'a RecordedScope> {
    replay_record
        .and_then(|send| send.scope.as_ref())
        .or_else(|| steer_replay.and(state.session_send_scope.as_ref()))
}

impl RecordedScope {
    pub fn capture(selector: &subc_client_rs::ScopeSelector) -> Self {
        Self {
            scope_ref: selector.scope_ref.clone(),
            scope_epoch: selector
                .scope_epoch
                .expect("core sends use an explicit scope epoch"),
        }
    }
}

/// The interrupt that replaces an auth-paused run, on the run's frozen `model`.
/// That model may be the recorded wire request's, whose credential pin sits in
/// the request's `auth` rather than in the model, so the pin is carried over
/// too: without it the interrupt would start a run on the provider's default
/// credentials.
pub fn auth_recovery_payload(state: &LlmRunnerRunState, model: Value) -> Value {
    let mut payload = json!({
        "model": model,
        "prompt": "Continue the task from where you stopped; your last provider call failed on an expired credential, which is now refreshed."
    });
    if let Some(auth) = state
        .last_send
        .as_ref()
        .and_then(|send| send.request.get("auth"))
        .filter(|auth| auth.is_object())
    {
        payload["auth"] = auth.clone();
    }
    if let Some(send) = &state.last_send {
        for setting in ["route_decision_id", "account_route"] {
            if let Some(value) = send.request.get(setting) {
                payload[setting] = value.clone();
            }
        }
    }
    payload
}

/// Build the wire request for one worker send and record it as the run state's latest send.
/// The executor journals the returned value under its admitting run before I/O,
/// so auth recovery repeats the original bytes even after later steers.
pub fn prepare_recorded_worker_send(
    session: &str,
    send_id: &str,
    mut payload: Value,
    delivery: SendDelivery,
    state: &mut LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    if let Some(object) = payload.as_object_mut() {
        object.remove(SEND_DELIVERY_REQUEST_KEY);
        if let Some(input) = object
            .remove(SEND_INPUT_REQUEST_KEY)
            .and_then(|value| serde_json::from_value(value).ok())
        {
            state.latest_input = Some(input);
        }
    }
    let mut request = if delivery == SendDelivery::Steer {
        worker_join_steer_request(session, send_id, &payload, state)?
    } else {
        worker_send_request(session, send_id, payload, state)?
    };
    request["session_class"] = json!(BrocaSessionClass::Mason.as_str());
    if let Some(mode) = delivery.wire_value() {
        request["delivery"] = Value::from(mode);
    }
    apply_mason_contract(Some(state), &mut request, false);
    state.last_send = Some(RecordedSend {
        send_id: send_id.to_string(),
        request: request.clone().into(),
        project_root: None,
        scope: None,
    });
    state.journal_send_delivery(send_id, delivery);
    Ok(request)
}

/// Use the task's current model for each new admission, even when its durable intent or
/// session frame predates a change to the task's pin (rows written by an older core can carry
/// a variant it lowered after a response deadline). The frame still owns the prompt
/// prefix fields, but its model must follow the task's pin rather than the first send.
/// Joining steers inherit the running turn's settings without changing the frame.
/// Recorded-send replays for paused runs bypass this builder and remain byte-identical.
pub fn prepare_task_worker_send(
    task: &ManagerTaskRecord,
    session: &str,
    send_id: &str,
    mut payload: Value,
    delivery: SendDelivery,
    state: &mut LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    supply_mason_workload(task, &mut payload, state);
    if delivery == SendDelivery::Steer {
        return prepare_recorded_worker_send(session, send_id, payload, delivery, state);
    }
    // Freeze the routing attribution in the recorded send, not the session frame:
    // a later run may be rerouted, while a retry must keep the original decision.
    if let Some(decision) = crate::work_run_state::route_decision_id_for_task(task) {
        payload["route_decision_id"] = json!(decision);
    }
    if let Some(model) = task
        .model_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    {
        payload["model"] = model.clone();
        if let Some(frame) = state.session_send_frame.as_mut() {
            frame.repeated.insert("model".to_string(), model);
        }
    }
    prepare_recorded_worker_send(session, send_id, payload, delivery, state)
}

pub fn prepare_task_worker_send_with_title(
    task: &ManagerTaskRecord,
    work_item_title: Option<&str>,
    session: &str,
    send_id: &str,
    mut payload: Value,
    delivery: SendDelivery,
    state: &mut LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    assign_mason_send_title(task, &mut payload, state, work_item_title);
    prepare_task_worker_send(task, session, send_id, payload, delivery, state)
}

/// Durable send retries retain their settings even if today's pin or capability differs.
/// The submission contract is repaired separately because an old steer may now start a run.
pub fn prepare_task_worker_send_or_replay(
    task: &ManagerTaskRecord,
    work_item_title: Option<&str>,
    session: &str,
    send_id: &str,
    payload: Value,
    delivery: SendDelivery,
    replay: Option<&Value>,
    state: &mut LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    if let Some(request) = replay {
        let replay_send_id = request
            .get("send_id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                msg(format!(
                    "task {}: recorded replay request has no send_id",
                    task.background_task_id
                ))
            })?;
        let mut request = request.clone();
        apply_mason_contract(Some(state), &mut request, false);
        first_send_probe::restore_recorded_plan(state, replay_send_id, &request)?;
        state.last_send = Some(RecordedSend {
            send_id: replay_send_id.into(),
            request: request.clone().into(),
            project_root: None,
            scope: None,
        });
        Ok(request)
    } else if let Some(frozen) = payload.get("broca_frozen_request") {
        let mut request = frozen.clone();
        if frozen["send_id"].as_str() != Some(send_id) {
            send_policy::apply_fresh_worker_admission_policy(task, &payload, state, &mut request);
        }
        if let Some(author) = payload.get(crate::message_marks::AUTHOR) {
            request[crate::message_marks::AUTHOR] = author.clone();
        }
        request["send_id"] = json!(send_id);
        if request.get("route_decision_id").is_none() {
            if let Some(decision) = crate::work_run_state::route_decision_id_for_task(task) {
                request["route_decision_id"] = json!(decision);
            }
        }
        apply_mason_contract(Some(state), &mut request, false);
        first_send_probe::restore_recorded_plan(state, send_id, &request)?;
        state.last_send = Some(RecordedSend {
            send_id: send_id.into(),
            request: request.clone().into(),
            project_root: None,
            scope: None,
        });
        Ok(request)
    } else {
        prepare_task_worker_send_with_title(
            task,
            work_item_title,
            session,
            send_id,
            payload,
            delivery,
            state,
        )
    }
}

/// Once delivery is disproved, the replacement is a new queued admission with a fresh id.
/// Legacy settings-bearing steers keep their frozen settings; settings-free joins must use
/// the normal admission builder before the replacement is frozen for its own retries.
pub fn prepare_steer_next_turn_request(
    task: &ManagerTaskRecord,
    work_item_title: Option<&str>,
    session: &str,
    effect_id: &str,
    payload: Value,
    request: &Value,
    state: &LlmRunnerRunState,
) -> Result<Value, LlmRunnerConsumerError> {
    if request.get("model").is_some() {
        let mut request = steer_next_turn_request(effect_id, request);
        send_policy::apply_fresh_worker_admission_policy(task, &payload, state, &mut request);
        apply_mason_contract(Some(state), &mut request, false);
        Ok(request)
    } else {
        let send_id = format!("broca-undelivered-steer-{effect_id}");
        prepare_task_worker_send_with_title(
            task,
            work_item_title,
            session,
            &send_id,
            payload,
            SendDelivery::Queue,
            &mut state.clone(),
        )
    }
}

/// The `delivery` one worker send goes out with: the journaled mode when the send id was
/// already sent, otherwise the payload's requested mode if the gate allows it.
pub fn worker_send_delivery(
    state: &LlmRunnerRunState,
    send_id: &str,
    payload: &Value,
    capability_advertised: bool,
) -> SendDelivery {
    resolve_send_delivery(
        state.send_deliveries.get(send_id).copied(),
        requested_send_delivery(payload),
        capability_advertised,
    )
}

/// A confirmed idle session needs a fresh admission with settings, not a
/// model-less join. Missing or unrecognized status keeps the existing policy;
/// a journaled send still retains its original mode for idempotent retries.
pub fn worker_send_delivery_for_session(
    state: &LlmRunnerRunState,
    send_id: &str,
    payload: &Value,
    capability_advertised: bool,
    session_state: Option<LlmRunnerLineageRunState>,
) -> SendDelivery {
    worker_send_delivery(
        state,
        send_id,
        payload,
        capability_advertised && session_state != Some(LlmRunnerLineageRunState::Idle),
    )
}

/// What a worker's own run says about a session that Broca's session status reported idle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleSessionRunCheck {
    /// The run core last saw for this worker is still running or paused (a run paused while
    /// Broca restarts is the same live run); a steer joins it.
    Live(LlmRunnerLineageRunState),
    /// The run has ended, reads idle itself, or Broca holds no record of it, so the session
    /// really is idle and the send opens a fresh turn with the full run settings.
    Idle,
    /// The run's own status could not be read or is a state core does not know. Core cannot
    /// tell whether the run is live, so the send waits rather than giving up on steering.
    Undetermined,
}

/// Decide from one per-run `run.status` read whether an idle session report is true. While
/// Broca restarts, its session status can read idle although the worker's run is only paused
/// and is about to resume; a steer sent as an opening send then waits behind that run.
pub fn classify_idle_session_run<E>(
    run_status: Result<Option<LlmRunnerLineageRunState>, E>,
) -> IdleSessionRunCheck {
    match run_status {
        Ok(Some(state @ (LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused))) => {
            IdleSessionRunCheck::Live(state)
        }
        Ok(Some(LlmRunnerLineageRunState::Idle | LlmRunnerLineageRunState::Unknown)) => {
            IdleSessionRunCheck::Idle
        }
        Ok(state) if run_state_has_ended(state) => IdleSessionRunCheck::Idle,
        Ok(_) | Err(_) => IdleSessionRunCheck::Undetermined,
    }
}

/// Payload flag a worker's first send sets when the rest of the session must reuse the prompt
/// prefix that send established. Broca's rules for a later send on the same lineage:
/// - `tools` omitted inherits the first send's frozen tool bytes (a fresh lineage treats an
///   omission as tool-less, so the first send must carry them); a different array re-freezes
///   and moves the cached prefix.
/// - The first send's system prompt is the lineage's leading message. Omitting it on a later
///   send is free; a different one is refused for good.
/// - Queued sends read model, tool choice, generation settings (including thinking), the
///   cache request and stop conditions from each send; omissions get defaults. Steer sends
///   can inherit the latest frozen config, but core repeats these fields explicitly so a
///   task's updated reasoning tier is not lost to the session's earlier configuration.
///
/// Every Broca worker's initial prompt sets the flag. The later sends of a worker (nudges,
/// finalize reminders, reasks, delivered ask answers) are built from prompt text alone. For a framed session they therefore omit tools and system, and
/// carry the frame's values for every field in [`SESSION_REPEATED_FIELDS`]. A worker's model
/// is refreshed from the task pin before replaying the frame, so effort changes survive
/// continuations, ask answers and restarts without rebuilding the other prefix fields.
pub const SESSION_SEND_FRAME_KEY: &str = "substrate_session_send_frame";

/// Send fields a framed session repeats on every later send. The task's current model
/// replaces the first send's model; other fields repeat byte-for-byte. A field the first
/// send left unset is removed from later sends, so they match too.
/// `work_class` is not rendered into the prompt; it is repeated so usage is attributed to the
/// same workload. `title` keeps a worker's first human-readable session name across later sends.
/// `conversation_key` keeps every turn on the account that cached the first.
pub const SESSION_REPEATED_FIELDS: &[&str] = &[
    "model",
    "title",
    "tool_choice",
    "generation",
    "cache",
    "work_class",
    "conversation_key",
    "stop_when",
];

/// The stop conditions every Broca mason send carries: end the run only when the model
/// finishes on its own. The manager still watches masons for stalled or abandoned runs.
/// `stop_when` is per send, never inherited.
pub fn broca_mason_stop_when() -> Value {
    json!([{ "type": "loop_finished" }])
}

/// Apply a mason's delivery contract (`submit_tool`, or the legacy tag block when the
/// worker was launched without it) to one send payload.
///
/// Broca freezes `submit_result` from the send that starts each run, not from the session:
/// a core resend, nudge or answer into an idle mason session starts a run of its own, so it
/// must carry the same contract the launch negotiated. Every core builder that sends a
/// mason text routes its payload through this helper: owner prompts, steers, nudges, inbox
/// deliveries, and the contract nudge's own request. A new send kind belongs here too, or
/// its run starts without the tool the worker was launched with.
pub fn apply_mason_contract_for_task(task: &ManagerTaskRecord, payload: &mut Value) {
    let mut request = std::mem::take(payload);
    apply_mason_contract(Some(&parse_run_state(task)), &mut request, false);
    *payload = request;
}

/// Broca freezes the submission tool from the send that starts each run, not from
/// the session. A steer can become an idle-start admission after a restart, so a
/// submit-tool worker must carry its contract on steers as well as queued sends.
/// Admission inference is only for builders before capability negotiation; the
/// raw transport repairs known submit-tool sessions without opting legacy ones in.
pub fn apply_mason_contract(
    state: Option<&LlmRunnerRunState>,
    request: &mut Value,
    infer_admission: bool,
) {
    if state.is_some_and(|state| state.mason_submit_tool == Some(false)) {
        request[crate::structured_output::LEGACY_MASON_RESULT_KEY] = json!(true);
    }
    if request
        .get(crate::structured_output::LEGACY_MASON_RESULT_KEY)
        .and_then(Value::as_bool)
        == Some(true)
    {
        if let Some(object) = request.as_object_mut() {
            object.remove(crate::structured_output::SEND_FIELD);
        }
        return;
    }
    let submit_tool = state.is_some_and(|state| match state.mason_submit_tool {
        Some(offered) => offered,
        None => state
            .status_run_id()
            .and_then(|run| state.run_sends.get(run))
            .or(state.last_send.as_ref())
            .is_some_and(|send| {
                send.request[crate::structured_output::SEND_FIELD]["mode"] == "submit_tool"
                    && send.request[crate::structured_output::SEND_FIELD]["name"] == "mason_result"
            }),
    });
    let mason_admission = infer_admission
        && SendDelivery::of_request(request) != SendDelivery::Steer
        && (request.get("work_class").and_then(Value::as_str) == Some(BROCA_MASON_WORKLOAD)
            || state.is_some_and(|state| {
                state.session_send_frame.as_ref().is_some_and(|frame| {
                    frame.repeated.get("work_class").and_then(Value::as_str)
                        == Some(BROCA_MASON_WORKLOAD)
                })
            }));
    if submit_tool || mason_admission {
        request[crate::structured_output::SEND_FIELD] =
            crate::finalization_contract::MASON_RESULT_CONTRACT.send_member();
    } else if SendDelivery::of_request(request) == SendDelivery::Steer
        && request[crate::structured_output::SEND_FIELD]["mode"] != "submit_tool"
    {
        if let Some(object) = request.as_object_mut() {
            object.remove(crate::structured_output::SEND_FIELD);
        }
    }
}

/// The workload class a mason launches under; the substrate router maps it to a substrate.
pub const BROCA_MASON_WORKLOAD: &str = "mason";

/// The first send's values for [`SESSION_REPEATED_FIELDS`], kept in the task's run state. Its
/// presence also means later sends omit `tools` and `system`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct SessionSendFrame {
    #[serde(default)]
    pub repeated: serde_json::Map<String, Value>,
}

impl SessionSendFrame {
    pub fn capture(payload: &Value) -> Self {
        let repeated = SESSION_REPEATED_FIELDS
            .iter()
            .filter_map(|field| {
                payload
                    .get(*field)
                    .filter(|value| !value.is_null())
                    .map(|value| (field.to_string(), value.clone()))
            })
            .collect();
        Self { repeated }
    }

    pub fn apply(&self, payload: &mut Value) {
        let Some(object) = payload.as_object_mut() else {
            return;
        };
        object.remove("substrate_tool_declarations");
        object.remove("system");
        for field in SESSION_REPEATED_FIELDS {
            match self.repeated.get(*field) {
                Some(value) => {
                    object.insert(field.to_string(), value.clone());
                }
                None => {
                    object.remove(*field);
                }
            }
        }
    }
}

/// Capture the session frame from a first send that carries [`SESSION_SEND_FRAME_KEY`], or
/// shape a later send of a framed session: drop its tools and system prompt and set every
/// repeated field to the first send's value. Returns true when the send must omit `tools`.
/// A session that never captured a frame (one whose initial prompt predates the flag, or a
/// resumed task that sent no initial prompt) is left exactly as it was.
fn apply_session_send_frame(payload: &mut Value, state: &mut LlmRunnerRunState) -> bool {
    let Some(object) = payload.as_object_mut() else {
        return false;
    };
    if object
        .remove(SESSION_SEND_FRAME_KEY)
        .and_then(|flag| flag.as_bool())
        == Some(true)
    {
        state.session_send_frame = Some(SessionSendFrame::capture(payload));
        return false;
    }
    let Some(frame) = state.session_send_frame.as_ref() else {
        return false;
    };
    frame.apply(payload);
    true
}

impl LlmRunnerRunState {
    /// A live run can belong to a resumed worker without a journaled initiating send.
    /// Retain its report window before a later core send replaces the current run, or
    /// report recovery would never read the run that accepted `submit_result`.
    pub fn anchor_live_mason_run(&mut self, task: &ManagerTaskRecord, run: &str) {
        if !matches!(task.task_state.as_deref(), Some("running" | "starting"))
            || crate::finalization_contract::contract_agent(task.agent.as_deref())
                != Some(crate::finalization_contract::ContractAgent::Mason)
            || !crate::finalization_contract::mason_submit_tool_offered(task)
        {
            return;
        }
        // An older known run must stay outside a revived task's window.
        self.mason_run_anchors
            .entry(run.to_owned())
            .or_insert(task.started_at.unwrap_or(task.time_created));
    }

    pub fn run_cause(&self, run_id: &str) -> Option<&LlmRunnerRunCause> {
        self.run_causes.get(run_id)
    }

    pub fn record_run_started(&mut self, started: &cortexkit_role_llm_runner::live::RunStarted) {
        // A run-start event names the initiating send, even if it beats the send's
        // receipt. Its frozen window is authoritative; a joining steer is not.
        if let Some(send_id) = started.send_id.as_deref() {
            self.adopt_mason_run_anchor(send_id, SendDelivery::Queue, &started.run_id);
        }
        let cause = match started.send_id.as_deref() {
            Some(send_id)
                if self.send_by_id(send_id).is_some()
                    || self.mason_send_anchors.contains_key(send_id) =>
            {
                LlmRunnerRunCause::Core {
                    send_id: send_id.to_owned(),
                }
            }
            Some(send_id) => LlmRunnerRunCause::OtherSender {
                send_id: send_id.to_owned(),
            },
            None => LlmRunnerRunCause::Host,
        };
        self.run_causes.insert(started.run_id.clone(), cause);
    }

    /// A known queued admission still owns a future turn. An unknown send may
    /// already have been consumed, so only its matching submission is exempt.
    pub fn has_known_queued_delivery(&self) -> bool {
        self.queued_send_ids
            .iter()
            .any(|id| !self.unknown_send_ids.contains(id) && !self.admission_refused(id))
            || self.queued_submission_ids.iter().any(|submission| {
                self.unrefused_submission(submission)
                    && !self
                        .send_submissions
                        .iter()
                        .any(|(send, id)| id == submission && self.unknown_send_ids.contains(send))
            })
    }

    /// Delivery uncertainty cannot hold a confirmed completed run indefinitely;
    /// all other run states keep the existing delivery fence.
    pub fn has_pending_delivery(&self, completed: bool) -> bool {
        if !completed {
            return self
                .queued_send_ids
                .iter()
                .any(|id| !self.admission_refused(id))
                || self
                    .queued_submission_ids
                    .iter()
                    .any(|id| self.unrefused_submission(id))
                || self
                    .pending_steers
                    .keys()
                    .any(|id| !self.admission_refused(id));
        }
        self.has_known_queued_delivery()
            || self.pending_steers.iter().any(|(id, pending)| {
                !self.admission_refused(id)
                    && !self.unknown_send_ids.contains(id)
                    && !pending.request["send_id"]
                        .as_str()
                        .is_some_and(|send| self.unknown_send_ids.contains(send))
            })
    }

    /// The completion gate uses the same next-turn delivery fence as other ended runs.
    pub fn holds_completed_run(&self) -> bool {
        self.holds_ended_run()
    }

    /// Whether delivery still owns the session after Broca reported the latest run
    /// ended. Only core's own next-turn work holds it: a known queued send, or a
    /// steer being replayed as a new turn. A steer admitted into a run that has now
    /// ended no longer has a run to land in, so it cannot keep that ended run
    /// from being recorded; it is followed read-only instead.
    pub fn holds_ended_run(&self) -> bool {
        self.has_known_queued_delivery()
            || self.pending_steers.iter().any(|(id, pending)| {
                pending.replaying
                    && !self.admission_refused(id)
                    && !self.unknown_send_ids.contains(id)
                    && !pending.request["send_id"]
                        .as_str()
                        .is_some_and(|send| self.unknown_send_ids.contains(send))
            })
    }

    /// Whether a pending steer is one core is still delivering although the run it was
    /// admitted into, if any, is no longer live: a steer being replayed as the next turn, or
    /// one whose admission reply was lost (it names no run, so core may still be admitting it).
    /// A steer admitted into a run that has since ended is not: it can no longer land there
    /// and is followed read-only instead. Nor is a steer whose send Broca does not know.
    pub fn steer_delivery_continues(&self) -> bool {
        self.pending_steers.iter().any(|(id, pending)| {
            (pending.replaying || pending.run_id.is_none())
                && !self.admission_refused(id)
                && !self.unknown_send_ids.contains(id)
                && !pending.request["send_id"]
                    .as_str()
                    .is_some_and(|send| self.unknown_send_ids.contains(send))
        })
    }

    /// Whether core is still delivering to the session after Broca reported its latest run
    /// completed, as the status poll and the missing-declaration reminder read it: a known
    /// queued send, or a steer whose delivery continues ([`Self::steer_delivery_continues`]).
    /// Compared with [`Self::holds_completed_run`], this also counts a steer whose admission
    /// reply was lost.
    pub fn delivering_after_completed_run(&self) -> bool {
        self.has_known_queued_delivery() || self.steer_delivery_continues()
    }

    pub fn send_for_run(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
    ) -> Option<&RecordedSend> {
        let _ = (project_root, session);
        self.run_sends.get(run_id)
    }

    pub fn journal_run_send(&mut self, project_root: &Path, session: &str, recorded: RecordedSend) {
        let active = self.active_run_id.as_deref();
        let latest = self.latest_run_id.as_deref();
        self.run_sends.retain(|run, send| {
            Some(run.as_str()) == active
                || Some(run.as_str()) == latest
                || self.queued_send_ids.contains(&send.send_id)
                || self
                    .pending_steers
                    .values()
                    .any(|pending| pending.request["send_id"] == send.send_id)
        });
        let _ = (project_root, session);
        self.send_requests
            .insert(recorded.send_id.clone(), recorded);
    }

    pub fn journal_mason_run_send(
        &mut self,
        project_root: &Path,
        session: &str,
        recorded: RecordedSend,
        task: &ManagerTaskRecord,
    ) {
        self.anchor_mason_run_send(&recorded.send_id, &recorded.request, task);
        self.journal_run_send(project_root, session, recorded);
    }

    fn anchor_mason_run_send(&mut self, send_id: &str, request: &Value, task: &ManagerTaskRecord) {
        if crate::finalization_contract::contract_agent(task.agent.as_deref())
            != Some(crate::finalization_contract::ContractAgent::Mason)
        {
            return;
        }
        if SendDelivery::of_request(request) != SendDelivery::Steer {
            // The submission contract is decided once, at launch: the run state's flag
            // records that negotiation. Later sends repeat it (apply_mason_contract) and
            // must not re-negotiate it, so a send whose tool list came from its plan, or
            // was recorded before the repair, cannot turn the worker's tool off. With
            // nothing recorded yet (a row written before core kept sends), the request in
            // hand is all there is to read.
            let settled = self.mason_submit_tool.or_else(|| {
                self.status_run_id()
                    .and_then(|run| self.run_sends.get(run))
                    .or(self.last_send.as_ref())
                    .map(|send| {
                        send.request
                            .get(crate::structured_output::SEND_FIELD)
                            .and_then(|contract| contract.get("mode"))
                            .and_then(Value::as_str)
                            == Some("submit_tool")
                    })
            });
            self.mason_submit_tool = Some(settled.unwrap_or_else(|| {
                request
                    .get(crate::structured_output::SEND_FIELD)
                    .is_some_and(|contract| !contract.is_null())
                    && request[crate::structured_output::SEND_FIELD]["mode"].as_str()
                        == Some("submit_tool")
            }));
        }
        let initial_send = format!("initial-prompt-{}", task.background_task_id);
        if self.mason_initial_run_id.is_none() {
            self.mason_initial_run_id = self
                .status_run_id()
                .filter(|run| {
                    self.run_sends
                        .get(*run)
                        .is_some_and(|send| send.send_id == initial_send)
                })
                .map(str::to_owned)
                .or_else(|| {
                    self.run_sends
                        .iter()
                        .find(|(_, send)| send.send_id == initial_send)
                        .map(|(run, _)| run.clone())
                });
        }
        let anchor = task.started_at.unwrap_or(task.time_created);
        // Keep report history independently of the bounded resend cache. Before admission,
        // only the send ID is known; an opaque run ID is adopted from Broca's receipt later.
        let initial_run = self.mason_initial_run_id.clone();
        self.mason_run_anchors.retain(|run, at| {
            *at >= anchor
                || (initial_run.as_deref() == Some(run.as_str()) && *at >= task.time_created)
        });
        self.mason_send_anchors.retain(|send, at| {
            *at >= anchor
                || ((send == &initial_send || initial_run.as_deref() == Some(send.as_str()))
                    && *at >= task.time_created)
        });
        self.mason_submissions = std::mem::take(&mut self.mason_submissions)
            .into_iter()
            .filter(|(_, submission)| {
                crate::finalization_contract::mason_submission_in_task_window(
                    task, self, submission,
                )
            })
            .collect();
        self.mason_report_retries
            .retain(|_, retry| retry.started_at >= anchor);
        if crate::finalization_contract::contract_agent(task.agent.as_deref())
            == Some(crate::finalization_contract::ContractAgent::Mason)
            && request.get(crate::structured_output::SEND_FIELD).is_some()
        {
            if send_id == initial_send {
                self.mason_initial_send_id = Some(send_id.to_owned());
            }
            self.mason_send_anchors
                .entry(send_id.to_owned())
                .or_insert(anchor);
        }
    }

    pub fn send_by_id(&self, send_id: &str) -> Option<&RecordedSend> {
        self.send_requests
            .get(send_id)
            .or_else(|| self.run_sends.values().find(|send| send.send_id == send_id))
            .or_else(|| {
                self.last_send
                    .as_ref()
                    .filter(|send| send.send_id == send_id)
            })
    }

    pub fn auth_waiting(&self, progress_json: Option<&str>) -> bool {
        progress_json
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|progress| {
                progress["substrateWait"]["on"] == "auth_required"
                    && progress["substrateWait"]["runId"].as_str() == self.current_run_id()
            })
    }
    pub fn record_resend_response(
        &mut self,
        send_id: &str,
        delivery: SendDelivery,
        response: LlmRunnerSendResponse,
    ) {
        if response.updates_runner_owned_send() {
            self.observe_first_send_wait(send_id, response.runner_wait(), now_ms());
        }
        match response {
            LlmRunnerSendResponse::Active { run_id }
            | LlmRunnerSendResponse::Paused { run_id, .. } => {
                let latest = self.latest_run_id.clone();
                self.record_active_reply(send_id, delivery, run_id);
                if latest.is_some() {
                    self.latest_run_id = latest;
                }
            }
            LlmRunnerSendResponse::Finished { run_id, .. } => {
                self.record_finished_send(send_id, run_id);
            }
            LlmRunnerSendResponse::Pending { submission_id, .. } => {
                self.abort_initiated = false;
                if let Some(submission_id) = submission_id {
                    self.send_submissions
                        .insert(send_id.to_owned(), submission_id);
                }
            }
            LlmRunnerSendResponse::NotDelivered { .. } => self.forget_queued_send(send_id),
            LlmRunnerSendResponse::DeliveredStepWithoutRun => self.finish_unexposed_steer(send_id),
            LlmRunnerSendResponse::Unknown => {
                self.unknown_send_ids.insert(send_id.to_owned());
            }
        }
    }

    /// Record Broca's accepted reply to a worker send that went out with `delivery`.
    /// `pending` is a queued send whatever was asked: a steer that raced a turn which had
    /// just stopped taking steers comes back `pending` and runs after it like any queued send.
    pub fn record_send_reply(
        &mut self,
        send_id: &str,
        delivery: SendDelivery,
        response: LlmRunnerSendResponse,
    ) {
        if response.updates_runner_owned_send() {
            self.observe_first_send_wait(send_id, response.runner_wait(), now_ms());
        }
        if let LlmRunnerSendResponse::Finished { run_id, reason } = &response {
            if reason == "error" {
                self.record_failed_admission_run(send_id, run_id.clone());
                return;
            }
        }
        if delivery == SendDelivery::Queue
            && matches!(
                response,
                LlmRunnerSendResponse::Active { .. } | LlmRunnerSendResponse::Finished { .. }
            )
        {
            self.complete_folded_send(send_id);
        }
        // Only Broca's acknowledgment can supply an admitted run id. A joined
        // steer does not replace the run's original admitting request.
        let admitted = match &response {
            LlmRunnerSendResponse::Finished { run_id, .. } => Some(run_id.clone()),
            LlmRunnerSendResponse::Active { run_id }
            | LlmRunnerSendResponse::Paused { run_id, .. }
                if delivery != SendDelivery::Steer
                    || self.current_run_id() != Some(run_id.as_str()) =>
            {
                Some(run_id.clone())
            }

            _ => None,
        };
        if let (Some(run_id), Some(send)) = (
            admitted,
            self.last_send
                .as_ref()
                .filter(|send| send.send_id == send_id),
        ) {
            self.run_sends.insert(run_id, send.clone());
        }
        // Accepted work belongs to the new turn; a previous run's finalization cancel
        // must not make a follow-up interruption look like our own cancellation echo.
        self.abort_initiated = false;
        match response {
            LlmRunnerSendResponse::Active { run_id }
            | LlmRunnerSendResponse::Paused { run_id, .. } => {
                self.record_active_reply(send_id, delivery, run_id);
            }
            LlmRunnerSendResponse::Finished { run_id, .. } => {
                self.record_finished_send(send_id, run_id);
            }
            LlmRunnerSendResponse::Pending { submission_id, .. } => {
                if !self.queued_send_ids.iter().any(|id| id == send_id) {
                    self.queued_send_ids.push(send_id.to_owned());
                }
                if let Some(submission_id) = submission_id {
                    self.send_submissions
                        .insert(send_id.to_owned(), submission_id.clone());
                    if !self.queued_submission_ids.contains(&submission_id) {
                        self.queued_submission_ids.push(submission_id);
                    }
                }
            }
            LlmRunnerSendResponse::NotDelivered { .. } => self.forget_queued_send(send_id),
            LlmRunnerSendResponse::DeliveredStepWithoutRun => self.finish_unexposed_steer(send_id),
            LlmRunnerSendResponse::Unknown => {
                self.unknown_send_ids.insert(send_id.to_owned());
            }
        }
    }

    fn adopt_mason_run_anchor(&mut self, send_id: &str, delivery: SendDelivery, run: &str) {
        let Some(anchor) = self
            .mason_send_anchors
            .get(send_id)
            .copied()
            .or_else(|| self.mason_send_anchors.get(run).copied())
        else {
            return;
        };
        if delivery == SendDelivery::Steer && self.current_run_id() == Some(run) {
            return;
        }
        if self.mason_initial_send_id.as_deref() == Some(send_id) {
            self.mason_initial_run_id = Some(run.to_owned());
        }
        self.mason_run_anchors
            .entry(run.to_owned())
            .or_insert(anchor);
    }

    fn forget_queued_send(&mut self, send_id: &str) {
        let only_queued = self.queued_send_ids.len() == 1 && self.queued_send_ids[0] == send_id;
        self.queued_send_ids.retain(|id| id != send_id);
        if let Some(submission) = self.send_submissions.remove(send_id) {
            self.queued_submission_ids.retain(|id| id != &submission);
        } else if only_queued {
            self.queued_submission_ids.clear();
        }
    }

    pub fn rearm_not_delivered(&mut self, effect_id: &str, send: &RecordedSend, request: Value) {
        if !self.steer_order.iter().any(|id| id == effect_id) {
            self.steer_order.push(effect_id.to_owned());
        }
        self.forget_queued_send(&send.send_id);
        self.pending_answer_ids.retain(|id| id != effect_id);
        self.pending_steers.insert(
            effect_id.to_owned(),
            PendingSteer {
                request,
                replaying: true,
                ..Default::default()
            },
        );
    }

    /// Record the run Broca named. A steer joining the current run must not
    /// replace a later accepted turn. Queue admission identifies no run; look
    /// up its send ID later to resolve delivery.
    pub fn record_active_reply(&mut self, send_id: &str, delivery: SendDelivery, run_id: String) {
        self.adopt_mason_run_anchor(send_id, delivery, &run_id);
        self.forget_queued_send(send_id);
        let joined_running_run =
            delivery == SendDelivery::Steer && self.current_run_id() == Some(run_id.as_str());
        if !joined_running_run && self.current_run_id() != Some(run_id.as_str()) {
            self.last_account_admission_at = Some(now_ms());
        }
        if !joined_running_run {
            if let Some(send) = self.send_by_id(send_id).cloned() {
                self.run_sends.insert(run_id.clone(), send);
            }
        }
        if !joined_running_run || self.latest_run_id.is_none() {
            // A finalization cancel belongs to the previous run, not its follow-up.
            // Do not attribute that cancellation to a newly admitted run.
            self.abort_initiated = false;
            self.latest_run_id = Some(run_id.clone());
        }
        self.active_run_id = Some(run_id);
    }

    /// Reconcile a run observation before folding its session-level events. A terminal for
    /// the previous run must not idle the session while an admitted next turn is queued.
    pub fn observe_run(
        &mut self,
        run_id: &str,
        observation: Option<HarnessRunObservation>,
    ) -> bool {
        let was_current = self.current_run_id() == Some(run_id);
        let promoted = self.queued_send_ids.len() == 1
            && !self.unknown_send_ids.contains(&self.queued_send_ids[0])
            && !self.admission_refused(&self.queued_send_ids[0])
            && self.current_run_id() != Some(run_id)
            && !self.run_sends.contains_key(run_id)
            && observation.is_some();
        if promoted {
            let send_id = self.queued_send_ids[0].clone();
            self.record_active_reply(&send_id, SendDelivery::Queue, run_id.to_owned());
        }
        let terminal = observation.is_some_and(|state| {
            !matches!(
                state,
                HarnessRunObservation::Active
                    | HarnessRunObservation::Paused
                    | HarnessRunObservation::TransformUnavailable
            )
        });
        if terminal {
            if self.active_run_id.as_deref() == Some(run_id) {
                self.active_run_id = None;
            }
            if self.latest_run_id.is_none() {
                self.latest_run_id = Some(run_id.to_owned());
            }
            return self.status_run_id() == Some(run_id)
                && if observation == Some(HarnessRunObservation::Completed) {
                    !self.has_known_queued_delivery()
                } else {
                    self.queued_submission_ids.is_empty() && self.queued_send_ids.is_empty()
                };
        }
        if promoted || self.latest_run_id.is_none() {
            if self.queued_submission_ids.is_empty() {
                self.latest_run_id = Some(run_id.to_owned());
            }
        }
        // Do not let a delayed frame from a known older run replace its successor.
        let current = promoted
            || self.active_run_id.as_deref() == Some(run_id)
            || self.status_run_id() == Some(run_id)
            || !self.run_sends.contains_key(run_id);
        if current {
            if !was_current {
                self.last_account_admission_at = Some(now_ms());
            }
            self.active_run_id = Some(run_id.to_owned());
            if self.queued_submission_ids.is_empty() {
                self.latest_run_id = Some(run_id.to_owned());
            }
        }
        current
    }

    /// Remember the mode `send_id` went out with, dropping entries for sends that are
    /// neither queued nor the recorded latest send (Broca can no longer see a retry of them).
    fn journal_send_delivery(&mut self, send_id: &str, delivery: SendDelivery) {
        let last_send_id = self.last_send.as_ref().map(|send| send.send_id.clone());
        let queued = &self.queued_send_ids;
        self.send_deliveries
            .retain(|id, _| queued.contains(id) || last_send_id.as_deref() == Some(id.as_str()));
        self.send_deliveries.insert(send_id.to_string(), delivery);
    }

    pub fn record_finished_send(&mut self, send_id: &str, run_id: String) {
        if self.current_run_id() != Some(run_id.as_str()) && !self.run_sends.contains_key(&run_id) {
            self.last_account_admission_at = Some(now_ms());
        }
        self.adopt_mason_run_anchor(send_id, SendDelivery::Queue, &run_id);
        self.complete_folded_send(send_id);
        self.forget_queued_send(send_id);
        if self.current_run_id() != Some(run_id.as_str()) && !self.run_sends.contains_key(&run_id) {
            if let Some(send) = self.send_by_id(send_id).cloned() {
                self.run_sends.insert(run_id.clone(), send);
            }
        }
        // Recovery polls latest_run_id even when no run is active. Keep the terminal
        // run addressable for status/harvest without waiting for another stream event.
        self.latest_run_id = Some(run_id);
        self.active_run_id = None;
    }

    fn record_failed_admission_run(&mut self, send_id: &str, run_id: String) {
        // A failed admission owns an error run, not delivery of its prompt.
        // Retain the failed send and the original instructions it represents
        // for an explicit retry, rather than recording them as delivered.
        self.adopt_mason_run_anchor(send_id, SendDelivery::Queue, &run_id);
        if let Some(send) = self.send_by_id(send_id).cloned() {
            self.run_sends.insert(run_id.clone(), send);
        }
        self.abort_initiated = false;
        self.forget_queued_send(send_id);
        self.latest_run_id = Some(run_id);
        self.active_run_id = None;
    }

    /// The run whose own status tells how this worker's latest turn ended.
    pub fn status_run_id(&self) -> Option<&str> {
        self.latest_run_id
            .as_deref()
            .or(self.active_run_id.as_deref())
    }

    /// The run currently owning the session, rather than a queued later turn.
    pub fn current_run_id(&self) -> Option<&str> {
        self.active_run_id
            .as_deref()
            .or(self.latest_run_id.as_deref())
    }
}

pub fn task_project_root(default_root: &Path, task: &ManagerTaskRecord) -> PathBuf {
    task.worktree_json
        .as_deref()
        .and_then(|j| serde_json::from_str::<crate::worktree::TaskWorktree>(j).ok())
        .map(|wt| PathBuf::from(wt.path))
        .or_else(|| task.parent_directory.as_ref().map(PathBuf::from))
        .unwrap_or_else(|| default_root.to_path_buf())
}

pub fn parse_run_state(task: &ManagerTaskRecord) -> LlmRunnerRunState {
    #[cfg(test)]
    session_open_refusal_tests::RUN_STATE_DECODES.with(|count| count.set(count.get() + 1));
    let mut state = crate::task_lifecycle::decode_run_state(task.substrate_run_json.as_deref())
        .unwrap_or_default();
    service_tier::sync(task, &mut state);
    state
}

/// Effect-dispatch adapter that lets the substrate reuse the durable effect-intent ledger.
pub struct LlmRunnerEffectExecutor {
    consumer: Arc<LlmRunnerConsumer>,
    store: Arc<AlfonsoCoreStore>,
    default_project_root: PathBuf,
    run_state_locks:
        Arc<tokio::sync::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>>,
    routing_recorder: Option<Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>>,
    worker_plan_composer: Option<Arc<dyn worker_plan_refresh::WorkerPlanComposer>>,
    session_readable: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    catalog: Option<worker_catalog::WorkerCatalog>,
    #[cfg(any(test, feature = "test-support"))]
    account_retry_clock: Option<Arc<std::sync::atomic::AtomicI64>>,
}

impl LlmRunnerEffectExecutor {
    pub fn placement(&self) -> prefrontal_core::manager::substrate::WorkerPlacement {
        self.consumer.worker_placement()
    }

    pub fn task_placement(
        &self,
        task_id: &str,
    ) -> Result<prefrontal_core::manager::substrate::WorkerPlacement, String> {
        self.store
            .task_placement_for_session(task_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("task {task_id} is missing"))
    }
}

/// Weak entries release mutexes when their last holder or waiter leaves. Prune
/// expired task ids on lookup so the map does not retain the task history either.
/// Upgrading under the map mutex keeps concurrent writers on the same lock.
pub async fn task_run_state_lock(
    locks: &tokio::sync::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    task_id: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = locks.lock().await;
    locks.retain(|_, lock| lock.strong_count() > 0);
    let slot = locks.entry(task_id.to_string()).or_default();
    match slot.upgrade() {
        Some(lock) => lock,
        None => {
            let lock = Arc::new(tokio::sync::Mutex::new(()));
            *slot = Arc::downgrade(&lock);
            lock
        }
    }
}

/// Why a key-pool lease was not obtained before a send.
pub enum PoolLeaseFailure {
    /// Routing refused (for example `explicit_provider_pool_exhausted`): nothing
    /// is sent, and nothing falls back to the subscription logins.
    Refused {
        code: String,
        message: String,
        detail: Option<Value>,
    },
    /// Routing could not be asked; the send is retried later.
    Unavailable(String),
}

impl LlmRunnerEffectExecutor {
    /// Lease a key from `pool` for the task's next run and return the task model
    /// pinned to it. The lease is recorded in the run state so the run can be
    /// renewed, walled on the key it used, and released.
    pub async fn lease_pool_key(
        &self,
        task: &ManagerTaskRecord,
        model: &Value,
        pool: &str,
        state: &mut LlmRunnerRunState,
    ) -> Result<Value, PoolLeaseFailure> {
        let Some(recorder) = self.routing_recorder.as_ref() else {
            return Err(PoolLeaseFailure::Unavailable(
                "no routing connection to lease a key".into(),
            ));
        };
        let recorder = crate::routing_cooldown::task_recorder(recorder, task);
        let target = model.get("runner").unwrap_or(model);
        let model_id = target
            .get("model")
            .or_else(|| model.get("modelID"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let variant = model
            .get("variant")
            .or_else(|| target.get("variant"))
            .and_then(Value::as_str)
            .map(str::to_string);
        // The session routing leased under at selection, carried by the launch
        // target, so selection and every send share one lease; else the task.
        let session = target
            .get("pool_session")
            .and_then(Value::as_str)
            .filter(|session| !session.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| task.background_task_id.clone());
        match recorder
            .pool_acquire(pool, &model_id, variant.as_deref(), &session)
            .await
        {
            Ok(grant) => {
                state.pool_lease = Some(PoolLeaseRecord {
                    provider: pool.to_string(),
                    session,
                    lease_id: grant.lease_id.clone(),
                    credential_id: grant.credential_id.clone(),
                });
                Ok(model_with_pool_runner(model, &grant.runner))
            }
            Err(crate::routing_cooldown::PoolCallError::Refused {
                code,
                message,
                detail,
            }) => Err(PoolLeaseFailure::Refused {
                code,
                message,
                detail,
            }),
            Err(crate::routing_cooldown::PoolCallError::Unavailable(message)) => {
                Err(PoolLeaseFailure::Unavailable(message))
            }
        }
    }

    /// Keep an account-admission refusal on the intent's durable clock. The
    /// first refusal fixes the wait budget for a bounded consult or research send;
    /// a mason instead keeps its execution until admission returns or it is canceled.
    /// The executor has not opened a run, so no route is penalized.
    pub async fn defer_account_refusal(
        &self,
        effect_id: &str,
        code: &str,
        detail: Option<&Value>,
        now: i64,
        provider: &str,
    ) -> Result<Option<DispatchOutcome>, crate::effect_dispatch::DispatchError> {
        use crate::routing_wait::{RoutingWait, MAX_ROUTING_WAIT_MS};
        use prefrontal_core::effects::store::EffectStore;
        let intent = self
            .store
            .get_intent(effect_id)
            .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?;
        let Some(intent) = intent else {
            return Ok(None);
        };
        let prior = RoutingWait::from_error_json(intent.error_json.as_deref())
            .or_else(|| RoutingWait::from_budget_context(Some(&intent.payload_json)));
        let deadline = prior
            .as_ref()
            .map_or(now.saturating_add(MAX_ROUTING_WAIT_MS), |w| w.deadline);
        let failures = if code == "account_limit_exhausted"
            || detail
                .and_then(|v| v.get("provider_code"))
                .and_then(Value::as_str)
                == Some("account_limit_exhausted")
        {
            if prior.is_some() {
                intent.reconcile_attempts.saturating_add(1)
            } else {
                0
            }
        } else {
            intent.reconcile_attempts
        };
        let mason = intent
            .task_id
            .as_deref()
            .and_then(|id| self.store.get_task(id).ok().flatten())
            .is_some_and(|task| task.agent.as_deref() == Some("mason"));
        let mason_wait = mason
            .then(|| crate::routing_wait::refusal_account_wait(code, detail, now, failures))
            .flatten();
        let Some(mut wait) = mason_wait.or(crate::routing_wait::account_wait_with_routing(
            self.routing_recorder.as_deref(),
            provider,
            code,
            detail,
            now,
            deadline,
            failures,
        )
        .await) else {
            return Ok(None);
        };
        if let Some(prior) = prior
            .filter(|prior| prior.provider_gave_no_reset && wait.provider_resets_at_ms.is_none())
        {
            wait.provider_gave_no_reset = true;
            wait.reading_resets_at_ms = wait.reading_resets_at_ms.or(prior.reading_resets_at_ms);
        }
        if now >= wait.deadline || wait.retry_at > wait.deadline {
            return Ok(Some(DispatchOutcome::Terminal {
                error_code: Some(wait.reason.clone()),
                error_json: Some(wait.expired_json()),
            }));
        }
        self.store
            .defer_routing_effect(
                effect_id,
                intent.intent_epoch,
                &wait.reason,
                &wait.error_json(),
                wait.next_recheck_at(now),
            )
            .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?;
        Ok(Some(DispatchOutcome::OutcomeUnknown))
    }

    pub fn new(
        consumer: Arc<LlmRunnerConsumer>,
        store: Arc<AlfonsoCoreStore>,
        default_project_root: PathBuf,
        run_state_locks: Arc<
            tokio::sync::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
        >,
    ) -> Self {
        Self {
            consumer,
            store,
            default_project_root,
            run_state_locks,
            routing_recorder: None,
            worker_plan_composer: None,
            session_readable: None,
            catalog: None,
            #[cfg(any(test, feature = "test-support"))]
            account_retry_clock: None,
        }
    }

    pub fn with_routing_recorder(
        mut self,
        recorder: Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>,
    ) -> Self {
        self.routing_recorder = Some(recorder);
        self
    }

    pub fn with_session_readable(mut self, notify: Arc<dyn Fn(&str) + Send + Sync>) -> Self {
        self.session_readable = Some(notify);
        self
    }

    fn note_session_readable(&self, session: &str) {
        if let Some(notify) = &self.session_readable {
            notify(session);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Let retry tests cross a persisted wall-clock deadline without sleeping.
    pub fn with_account_retry_clock_for_test(
        mut self,
        clock: Arc<std::sync::atomic::AtomicI64>,
    ) -> Self {
        self.account_retry_clock = Some(clock);
        self
    }

    fn account_retry_now_ms(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(clock) = &self.account_retry_clock {
            return clock.load(std::sync::atomic::Ordering::Relaxed);
        }
        now_ms()
    }

    fn task_for_session(
        &self,
        session: &str,
    ) -> Result<ManagerTaskRecord, crate::effect_dispatch::DispatchError> {
        self.store
            .get_task_by_session(session)
            .or_else(|_| self.store.get_task(session))
            .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?
            .ok_or_else(|| {
                crate::effect_dispatch::DispatchError::Executor(format!(
                    "Broca task not found for session {session}"
                ))
            })
    }

    fn work_item_title_for_task(&self, task: &ManagerTaskRecord) -> Option<String> {
        self.store
            .work_item_for_execution(&task.background_task_id)
            .ok()
            .flatten()
            .and_then(|item_id| self.store.get_item(&item_id).ok().flatten())
            .map(|item| item.title)
    }

    pub fn update_run_state(
        &self,
        task_id: &str,
        state: LlmRunnerRunState,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        self.persist_run_state(task_id, &state, true)?;
        let session = if state.completed_steers.is_empty() {
            None
        } else {
            self.store
                .get_task(task_id)
                .map_err(|error| crate::effect_dispatch::DispatchError::Store(error.to_string()))?
                .and_then(|task| task.session_id)
        };
        self.settle_run_state_steers(&state, session.as_deref())
    }

    fn persist_run_state(
        &self,
        task_id: &str,
        state: &LlmRunnerRunState,
        changed: bool,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        crate::routing_report::track_runs(&self.store, task_id, state)
            .map_err(crate::effect_dispatch::DispatchError::Store)?;
        if changed {
            let json = serde_json::to_string(state)
                .map_err(|e| crate::effect_dispatch::DispatchError::Executor(e.to_string()))?;
            self.store
                .set_task_substrate_run_json(task_id, Some(&json), now_ms())
                .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?;
        }
        Ok(())
    }

    fn settle_run_state_steers(
        &self,
        state: &LlmRunnerRunState,
        session: Option<&str>,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        // A replacement opening message can confirm several earlier steers.
        // Settle their receipts only after the run state durably records that proof.
        use prefrontal_core::effects::{store::EffectStore, types::IntentOutcome};
        for id in &state.completed_steers {
            if let Some(session) = session {
                self.store
                    .record_owned_send_receipt(session, id, false)
                    .map_err(|error| {
                        crate::effect_dispatch::DispatchError::Store(error.to_string())
                    })?;
            }
            self.store
                .resolve_reconciled_intent(
                    id,
                    &IntentOutcome::Completed {
                        result_json:
                            json!({"answer_delivery":"delivered", "confirmation":"steer_journal"})
                                .to_string(),
                    },
                    now_ms(),
                )
                .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?;
        }
        Ok(())
    }

    async fn run_state_lock(&self, task_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        task_run_state_lock(&self.run_state_locks, task_id).await
    }

    pub async fn follow_queued_sends(&self, session: &str) -> Result<(), String> {
        use prefrontal_core::effects::{store::EffectStore, types::IntentOutcome};
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let mut state = parse_run_state(&task);
        if state.prune_refused_admissions() {
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| error.to_string())?;
        }
        self.consumer.queued_send_polls.lock().unwrap().retain(
            |(_, pending_session, send_id), _| {
                pending_session != session || state.queued_send_ids.contains(send_id)
            },
        );
        if self
            .store
            .is_task_paused(&task.background_task_id)
            .map_err(|error| error.to_string())?
        {
            drop(_guard);
            let handoff = self
                .run_state_lock(&inbox_handoff_lock_key(&task.background_task_id))
                .await;
            let _handoff = handoff.lock().await;
            return self.retract_owner_paused_sends(session).await;
        }
        for send_id in state.queued_send_ids.clone() {
            let effect_id = state.effect_for_admission(&send_id);
            if self.holds_catalog_send(&task.background_task_id, effect_id) {
                continue;
            }
            let permission_effect = self
                .queued_permission_effect(&send_id, &state)
                .map_err(|error| error.to_string())?;
            if state.completed_steers.contains(&send_id) {
                // Delivery proof outranks an older queued snapshot, including
                // while the send-status reader is resting between polls.
                self.store
                    .record_owned_send_receipt(session, &send_id, false)
                    .map_err(|error| error.to_string())?;
                state.forget_queued_send(&send_id);
                state.unknown_send_ids.remove(&send_id);
                self.update_run_state(&task.background_task_id, state.clone())
                    .map_err(|error| error.to_string())?;
                continue;
            }
            if permission_effect.is_none() && state.unknown_send_ids.contains(&send_id) {
                let send = state.send_by_id(&send_id).cloned();
                let root = send
                    .as_ref()
                    .and_then(|send| send.project_root.clone())
                    .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
                match crate::bus::broca_run_events::read_as(
                    "unknown_send",
                    self.consumer.unknown_send_resolution(
                        &root,
                        session,
                        &send_id,
                        send.as_ref(),
                        state.send_submissions.get(&send_id).map(String::as_str),
                    ),
                )
                .await
                {
                    Ok(Some(response)) => {
                        self.note_session_readable(session);
                        // Delivery may belong to a much older run. Retire the receipt,
                        // not the latest run pointer used by completion polling.
                        let effect_id = state.effect_for_admission(&send_id).to_owned();
                        if let LlmRunnerSendResponse::Finished { run_id, reason } = &response {
                            if reason == "error" {
                                let outcome = self
                                    .settle_failed_admission(
                                        &task,
                                        &root,
                                        session,
                                        &effect_id,
                                        &send_id,
                                        run_id,
                                        &mut state,
                                        send.as_ref().and_then(|send| send.scope.as_ref()),
                                    )
                                    .await
                                    .map_err(|error| error.to_string())?;
                                self.settle_failed_continuation(&effect_id, &send_id, outcome)?;
                                continue;
                            }
                        }
                        if send.as_ref().is_some_and(|send| {
                            refused_continuation::ran_its_own_turn(&effect_id, send, &response)
                        }) {
                            // This answer proves delivery but may name a message, not a
                            // run. Read the send as an ordinary queued one next time,
                            // so the prompt settles with the run that took it.
                            state.unknown_send_ids.remove(&send_id);
                            state.unknown_send_ids.remove(&effect_id);
                            self.update_run_state(&task.background_task_id, state.clone())
                                .map_err(|error| error.to_string())?;
                            continue;
                        }
                        if matches!(response, LlmRunnerSendResponse::Finished { .. }) {
                            let delivery = send.as_ref().map_or(SendDelivery::Queue, |send| {
                                SendDelivery::of_request(&send.request)
                            });
                            state.record_send_reply(&send_id, delivery, response);
                        } else {
                            state.complete_folded_send(&send_id);
                        }
                        state.forget_queued_send(&send_id);
                        state.unknown_send_ids.remove(&send_id);
                        state.unknown_send_ids.remove(&effect_id);
                        state.pending_steers.remove(&effect_id);
                        if !state.completed_steers.contains(&effect_id) {
                            state.completed_steers.push(effect_id);
                        }
                        self.update_run_state(&task.background_task_id, state.clone())
                            .map_err(|error| error.to_string())?;
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] unknown-send read-only follow send_id={send_id}: {error}"
                    ),
                }
                continue;
            }
            let Some(send) = state.send_by_id(&send_id).cloned() else {
                continue;
            };
            let root = send
                .project_root
                .clone()
                .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
            if let Some(refusal) = self
                .consumer
                .known_send_refusal(&root, session, &send_id)
                .await
                .map_err(|error| error.to_string())?
            {
                let original = state
                    .pending_steers
                    .iter()
                    .find(|(_, pending)| pending.request["send_id"] == send_id)
                    .map(|(id, _)| id.clone())
                    .unwrap_or_else(|| send_id.clone());
                record_send_refusal(&mut state, &original, refusal.to_string());
                if !state.queued_send_ids.contains(&send_id) {
                    self.store
                        .resolve_reconciled_intent(
                            &original,
                            &IntentOutcome::Terminal {
                                error_code: refusal["code"].as_str().map(str::to_owned),
                                error_json: Some(refusal.to_string()),
                            },
                            now_ms(),
                        )
                        .map_err(|error| error.to_string())?;
                    self.update_run_state(&task.background_task_id, state.clone())
                        .map_err(|error| error.to_string())?;
                    continue;
                }
            }
            let key = (root.clone(), session.to_owned(), send_id.clone());
            let session_changes =
                self.consumer
                    .read_events
                    .lock()
                    .unwrap()
                    .upgrade()
                    .map_or(0, |events| {
                        events.session_change_count(&crate::bus::broca_run_events::session_ref_for(
                            &root, session,
                        ))
                    });
            if self
                .consumer
                .queued_send_polls
                .lock()
                .unwrap()
                .get(&key)
                .is_some_and(|poll| {
                    poll.session_changes == session_changes
                        && tokio::time::Instant::now() < poll.next_read
                })
            {
                continue;
            }
            let runner_owned = state.first_send_wait_for_send(&send_id).is_some();
            let response = crate::bus::broca_run_events::read_as(
                "queued_send",
                Box::pin(self.consumer.follow_send_inner(
                    &root,
                    session,
                    &send_id,
                    Some(&send),
                    None,
                    if runner_owned
                        || permission_effect.is_some() && state.unknown_send_ids.contains(&send_id)
                    {
                        SendFollowMode::ReadOnly
                    } else {
                        SendFollowMode::Once
                    },
                )),
            )
            .await;
            let reply = match response {
                Ok(reply) => reply,
                Err(error) => {
                    if let LlmRunnerConsumerError::Module { code, detail, .. } = &error {
                        self.store.record_owned_send_refusal(session, &send_id, &json!({"code":code,"class":detail.as_ref().and_then(|d|d.get("class"))}))
                            .map_err(|error|error.to_string())?;
                    }
                    return Err(error.to_string());
                }
            };
            let effect_id = state.effect_for_admission(&send_id).to_owned();
            if self
                .settle_held_non_delivery(&task, session, &effect_id, &send, &mut state, &reply)
                .map_err(|error| error.to_string())?
                .is_some()
            {
                continue;
            }
            let LlmRunnerSendReply {
                response,
                delivered,
                ..
            } = reply;
            {
                let mut polls = self.consumer.queued_send_polls.lock().unwrap();
                if matches!(
                    response,
                    LlmRunnerSendResponse::Pending { .. } | LlmRunnerSendResponse::Paused { .. }
                ) {
                    let delay = polls
                        .get(&key)
                        .filter(|poll| poll.session_changes == session_changes)
                        .map_or(Duration::from_secs(1), |poll| {
                            (poll.delay * 2).min(Duration::from_secs(60))
                        });
                    // Keep the pre-read watermark: an event arriving during the read
                    // must invalidate even a Pending reply that races with admission.
                    polls.insert(
                        key,
                        QueuedSendPoll {
                            next_read: tokio::time::Instant::now() + delay,
                            delay,
                            session_changes,
                        },
                    );
                } else {
                    polls.remove(&key);
                }
            }
            if runner_owned && !response.updates_runner_owned_send() {
                continue;
            }
            if !matches!(response, LlmRunnerSendResponse::Unknown) {
                self.note_session_readable(session);
            }
            if let LlmRunnerSendResponse::Finished { run_id, reason } = &response {
                if reason == "error" && delivered.is_none() {
                    let outcome = self
                        .settle_failed_admission(
                            &task,
                            &root,
                            session,
                            &effect_id,
                            &send_id,
                            run_id,
                            &mut state,
                            send.scope.as_ref(),
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    self.settle_failed_continuation(&effect_id, &send_id, outcome)?;
                    continue;
                }
            }
            if let Some(effect_id) = permission_effect.filter(|_| response.run_id().is_some()) {
                if let Some(result) =
                    state.permission_follow_up_reply(&effect_id, &send_id, response)
                {
                    self.settle_queued_permission_follow_up(
                        &task, session, &effect_id, &state, result,
                    )
                    .map_err(|error| error.to_string())?;
                }
                continue;
            }
            if refused_continuation::ran_its_own_turn(&effect_id, &send, &response) {
                self.settle_landed_continuation(
                    &task, session, &effect_id, &send, response, &mut state,
                )?;
                continue;
            }
            match response {
                LlmRunnerSendResponse::Pending { .. } => {
                    let old = state
                        .first_send_runner_wait()
                        .and_then(|state| state.wait.as_ref());
                    if old != response.runner_wait() {
                        state.observe_first_send_wait(&send_id, response.runner_wait(), now_ms());
                        if state.first_send_runner_wait().is_some() {
                            self.update_run_state(&task.background_task_id, state.clone())
                                .map_err(|error| error.to_string())?;
                        }
                    }
                    continue;
                }
                LlmRunnerSendResponse::Paused { .. } => continue,
                LlmRunnerSendResponse::Unknown => {
                    state.unknown_send_ids.insert(send_id.clone());
                    state.unknown_send_ids.insert(effect_id.clone());
                }
                LlmRunnerSendResponse::NotDelivered { reason }
                    if reason == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED =>
                {
                    let outcome = self
                        .settle_host_refused(&task, &effect_id, &send_id, &mut state)
                        .map_err(|error| error.to_string())?;
                    let DispatchOutcome::Terminal {
                        error_code,
                        error_json,
                    } = outcome
                    else {
                        unreachable!()
                    };
                    self.store
                        .resolve_reconciled_intent(
                            &effect_id,
                            &IntentOutcome::Terminal {
                                error_code,
                                error_json,
                            },
                            now_ms(),
                        )
                        .map_err(|error| error.to_string())?;
                }
                LlmRunnerSendResponse::NotDelivered { .. } => {
                    self.rearm_queued_non_delivery(&task, session, &effect_id, &send, &mut state)?
                }
                response => {
                    state.record_send_reply(
                        &send_id,
                        SendDelivery::of_request(&send.request),
                        response,
                    );
                }
            }
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    /// Send an inbox delivery's stored request to worker task `task_id`.
    ///
    /// The reply is recorded only on the inbox attempt, by the caller. The
    /// worker run state learns of the send only when Broca names a new run it
    /// admitted (an `idle_start` turn): that run's admitting send is recorded,
    /// so its completion is accounted to the task like any run. The send id
    /// stays in a separate inbox queue until admission resolves, so pause can
    /// retract it without `follow_queued_sends` scheduling inbox work again.
    pub async fn inbox_send(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
        let (root, session, scope) = {
            let task = self
                .store
                .get_task(task_id)
                .map_err(|error| msg(error.to_string()))?
                .ok_or_else(|| msg(format!("worker task {task_id} not found")))?;
            self.inbox_route(&task, parse_run_state(&task).scoped_sends)
                .await?
        };
        let handoff = self.run_state_lock(&inbox_handoff_lock_key(task_id)).await;
        let _handoff_guard = handoff.lock().await;
        // Freeze the task window before I/O: subscription events can arrive before
        // session.send returns, and must already be able to identify this send.
        {
            let lock = self.run_state_lock(task_id).await;
            let _guard = lock.lock().await;
            if self
                .store
                .is_task_paused(task_id)
                .map_err(|error| msg(error.to_string()))?
            {
                return serde_json::from_value(
                    json!({"state":"not_delivered","reason":"owner_paused"}),
                )
                .map_err(|error| msg(error.to_string()));
            }
            let task = self
                .store
                .get_task(task_id)
                .map_err(|e| msg(e.to_string()))?
                .ok_or_else(|| msg(format!("worker task {task_id} not found")))?;
            if task.session_id.as_deref() != Some(session.as_str()) {
                return Err(msg("inbox worker session changed before send"));
            }
            let mut state = parse_run_state(&task);
            let send_id = request["send_id"]
                .as_str()
                .ok_or_else(|| msg("inbox request has no send_id"))?;
            let attempt = self
                .store
                .inbox_send_metadata(send_id)
                .map_err(|e| msg(e.to_string()))?;
            if attempt.as_ref().is_some_and(|attempt| {
                attempt.delivery_mode
                    == prefrontal_core_store::awaited_work::delivery::IDLE_RESULT_TURN_MODE
            }) && (crate::awaited_work::idle_result_turn_since(&task).is_none()
                || self
                    .store
                    .worker_has_open_ask(task_id, &session)
                    .map_err(|error| msg(error.to_string()))?)
            {
                return serde_json::from_value(
                    json!({"state":"not_delivered","reason":"worker_no_longer_idle"}),
                )
                .map_err(|error| msg(error.to_string()));
            }
            if state.send_by_id(send_id).is_none() {
                Box::pin(self.refresh_worker_plan_before_run(
                    &task,
                    &root,
                    &session,
                    scope.as_ref(),
                    &mut state,
                ))
                .await;
            }
            if attempt.is_some_and(|attempt| {
                attempt.created_at_ms >= task.started_at.unwrap_or(task.time_created)
                    && attempt.address["session"].as_str() == Some(session.as_str())
            }) {
                // Inbox attempts own the request bytes. Only the frozen send window
                // is needed before admission to handle an early run_started event.
                state.anchor_mason_run_send(send_id, request, &task);
            }
            state.inbox_queued_sends.insert(
                send_id.to_owned(),
                RecordedSend {
                    send_id: send_id.to_owned(),
                    request: request.clone().into(),
                    project_root: Some(root.clone()),
                    scope: scope.as_ref().map(RecordedScope::capture),
                },
            );
            self.update_run_state(task_id, state)
                .map_err(|e| msg(e.to_string()))?;
        }
        // Box the send and the checks of its reply: unoptimized builds give each call
        // site its own slot in this frame, which sits beneath inbox delivery.
        let bytes = crate::heap_future::heap_future(|| {
            self.consumer.send_call(
                &root,
                &session,
                scope.as_ref(),
                OP_SESSION_SEND,
                request.clone(),
            )
        })
        .await
        .map_err(|error| match error {
            CallError::Module(body) => mapped_module_error(OP_SESSION_SEND, body),
            other => msg(format!("{OP_SESSION_SEND}: {other}")),
        })?;
        let mut reply: LlmRunnerSendReply = self
            .consumer
            .decode_live_reply(OP_SESSION_SEND, &bytes)
            .await?;
        if !self.record_inbox_rpc_reply(request, &mut reply, true)? {
            return Ok(LlmRunnerSendReply::unknown());
        }
        crate::heap_future::heap_future(|| {
            self.consumer
                .check_inbox_send_reply(&root, &session, scope.as_ref(), &mut reply, true)
        })
        .await?;
        let lock = self.run_state_lock(task_id).await;
        let _guard = lock.lock().await;
        let task = self.store.get_task(task_id).map_err(|error| msg(error.to_string()))?
            .ok_or_else(|| msg("the worker's record was removed while core recorded Broca's reply to a queued message"))?;
        crate::heap_future::heap_future(|| {
            self.save_inbox_run_reply(
                &task,
                parse_run_state(&task),
                (&root, &session, scope.as_ref()),
                request,
                &reply,
                true,
            )
        })
        .await?;
        Ok(reply)
    }

    /// The selector a scoped worker's sends go under: the task's live worker scope at its
    /// current epoch, once the daemon has applied it. Waits up to
    /// [`crate::scope_owner::SCOPE_SYNC_WAIT`] for the sync that follows the launch.
    async fn send_scope(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<subc_client_rs::ScopeSelector, String> {
        let row =
            crate::scope_owner::synced_task_scope(&self.store, &task.background_task_id).await?;
        crate::outbound_scope::core_scope_selector(
            &row.scope_ref,
            row.scope_epoch,
            &crate::scope_owner::scope_record(&row, CORE_MODULE_ID).attributes,
            &self.consumer.runner_name(),
        )
        .map_err(|error| error.message())
    }

    async fn frozen_send_scope(
        &self,
        recorded: Option<&RecordedScope>,
        scoped: bool,
        task: &ManagerTaskRecord,
    ) -> Result<Option<subc_client_rs::ScopeSelector>, String> {
        if let Some(recorded) = recorded {
            crate::scope_owner::wait_scope_held(
                &recorded.scope_ref,
                recorded.scope_epoch,
                crate::scope_owner::SCOPE_SYNC_WAIT,
            )
            .await
            .map_err(|error| error.to_string())?;
            return crate::outbound_scope::core_scope_selector(
                &recorded.scope_ref,
                recorded.scope_epoch,
                &subc_protocol::scope::ScopeAttributes::default(),
                &self.consumer.runner_name(),
            )
            .map(Some)
            .map_err(|error| error.message());
        }
        if scoped {
            self.send_scope(task).await.map(Some)
        } else {
            Ok(None)
        }
    }

    /// Record what Broca froze from the plan: the admission reply's `baseline`, or, when the
    /// reply carried none, what `session.baseline` answers.
    async fn record_plan_baseline(
        &self,
        state: &mut LlmRunnerRunState,
        planned: &Value,
        reply: &[u8],
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<(), String> {
        let from_reply = serde_json::from_slice::<Value>(reply)
            .ok()
            .and_then(|value| value.get("result").cloned())
            .and_then(|result| crate::fetch_plan::admission::baseline_from_send_reply(&result));
        let baseline = match from_reply {
            Some(baseline) => Some(baseline),
            None => match self
                .consumer
                .session_baseline(project_root, session, scope)
                .await
            {
                Ok(crate::fetch_plan::admission::BaselineAnswer::Ready(baseline)) => Some(baseline),
                Ok(crate::fetch_plan::admission::BaselineAnswer::NotYet) => None,
                Err(error) => {
                    eprintln!("[Broca] session.baseline for {session} failed: {error}");
                    None
                }
            },
        };
        // After a refresh the session's baseline describes the plan it was
        // first admitted with; the refreshed plan is checked against the
        // applied refresh under `effective`. While that can't be read (the
        // refresh isn't applied yet, or the runner predates `effective`), the
        // session keeps the baseline it was admitted with. Clearing it would
        // mark the session as never admitted, and core then refuses to wake it.
        let refreshed =
            state.plan_refresh_generation > 0 && state.refreshed_plan.as_ref() == Some(planned);
        let baseline = if refreshed {
            match baseline.and_then(|baseline| {
                crate::fetch_plan::admission::applied_refresh_baseline(
                    &baseline,
                    state.plan_refresh_generation,
                )
            }) {
                Some(view) => Some(view),
                None => return Ok(()),
            }
        } else {
            baseline
        };
        if let Some(plan) = state.plan.as_mut() {
            if let Some(baseline) = baseline {
                plan.record_baseline(planned, baseline)?;
            } else {
                plan.baseline = None;
            }
        }
        Ok(())
    }

    /// Re-send a worker's recorded `session.send` verbatim: same send id, same request bytes.
    /// For an auth-paused run this can resume it under the same id. A graceful-restart
    /// pause can instead acknowledge the same send while still waiting for boot recovery.
    /// Only the current run's admitting request may be replayed, never a joined steer.
    pub async fn resend_recorded_send(
        &self,
        session: &str,
        recorded: &RecordedSend,
    ) -> Result<(), String> {
        let initial_task = self.task_for_session(session).map_err(|e| e.to_string())?;
        let state_lock = self.run_state_lock(&initial_task.background_task_id).await;
        let _state_guard = state_lock.lock().await;
        let task = self.task_for_session(session).map_err(|e| e.to_string())?;
        let project_root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
        if !recorded.request.get("plan").is_some_and(Value::is_object) {
            if let Some(reason) = mason_plan_wake_refusal(
                &task,
                self.store
                    .work_item_for_execution(&task.background_task_id)
                    .ok()
                    .flatten()
                    .as_deref(),
            ) {
                return Err(reason);
            }
        }
        let mut state = parse_run_state(&task);
        if state.unknown_send_ids.contains(&recorded.send_id) {
            return Err(
                "outcome_unknown: Broca cannot confirm delivery; the send must not be repeated"
                    .into(),
            );
        }
        let run_id = state
            .current_run_id()
            .ok_or("the task has no current Broca run")?;
        if state.send_for_run(&project_root, session, run_id) != Some(recorded) {
            return Err(
                "the current run's admitting send changed; not repeating another run".to_string(),
            );
        }
        // A recorded first send repeats its plan byte for byte; the plan model rule holds for
        // it as for the original.
        crate::fetch_plan::admission::check_send(&recorded.request).map_err(|mismatch| {
            format!(
                "{}: {mismatch:?}",
                crate::fetch_plan::admission::PLAN_MODEL_MISMATCH
            )
        })?;
        let scope = self
            .frozen_send_scope(recorded.scope.as_ref(), state.scoped_sends, &task)
            .await
            .map_err(|reason| format!("{}: {reason}", crate::scope_owner::SEND_SCOPE_NOT_SYNCED))?;
        let bytes = self
            .consumer
            .send_call(
                &project_root,
                session,
                scope.as_ref(),
                OP_SESSION_SEND,
                recorded.request.as_ref().clone(),
            )
            .await;
        let bytes = match bytes {
            Ok(bytes) => bytes,
            Err(CallError::Module(body)) => {
                if let Some(reason) =
                    record_session_open_refusal(&mut state, &body.code, body.detail.as_ref())
                {
                    self.update_run_state(&task.background_task_id, state)
                        .map_err(|e| e.to_string())?;
                    return Err(reason);
                }
                return Err(format!("{}: {}", body.code, body.message));
            }
            Err(other) => return Err(other.to_string()),
        };
        let response: LlmRunnerSendResponse = self
            .consumer
            .decode_live_reply(OP_SESSION_SEND, &bytes)
            .await
            .map_err(|e| e.to_string())?;
        self.note_session_readable(session);
        if recorded.request.get("plan").is_some_and(Value::is_object) {
            self.record_plan_baseline(
                &mut state,
                &recorded.request["plan"],
                &bytes,
                &project_root,
                session,
                scope.as_ref(),
            )
            .await?;
        }
        // Broca accepted the send, so an earlier refusal no longer describes the worker.
        state.last_send_refusal = None;
        state.permanent_open_refusal = None;
        state.run_paused_failure = None;
        // The recorded request carries the original `delivery`, so the resend repeats it.
        // Replaying an admitting send is not a new submission: a queued later send
        // must not become the auth recovery anchor.
        state.record_resend_response(
            &recorded.send_id,
            SendDelivery::of_request(&recorded.request),
            response,
        );
        self.update_run_state(&task.background_task_id, state)
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Old rows may have lost the admitting request to a later joined steer. Never
    /// rebuild a request under that consumed id: one new interrupt admission resumes
    /// the same transcript, with the frozen model, without spending a worker retry.
    pub async fn recover_unjournaled_auth_pause(
        &self,
        session: &str,
        paused_run: &str,
    ) -> Result<bool, String> {
        let initial = self.task_for_session(session).map_err(|e| e.to_string())?;
        let lock = self.run_state_lock(&initial.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self.task_for_session(session).map_err(|e| e.to_string())?;
        if let Some(reason) = mason_plan_wake_refusal(
            &task,
            self.store
                .work_item_for_execution(&task.background_task_id)
                .ok()
                .flatten()
                .as_deref(),
        ) {
            return Err(reason);
        }
        let mut state = parse_run_state(&task);
        let root = state
            .last_send
            .as_ref()
            .and_then(|send| send.project_root.clone())
            .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
        if state.current_run_id() != Some(paused_run)
            || state.send_for_run(&root, session, paused_run).is_some()
            || state.auth_pause_recoveries.contains_key(paused_run)
        {
            return Ok(false);
        }
        let model = state
            .session_send_frame
            .as_ref()
            .and_then(|frame| frame.repeated.get("model"))
            .cloned()
            .or_else(|| {
                state
                    .last_send
                    .as_ref()
                    .and_then(|send| send.request.get("model"))
                    .cloned()
            })
            .or_else(|| {
                task.model_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            })
            .ok_or("the task has no frozen Broca model for auth recovery")?;
        let send_id = format!(
            "broca-auth-recovery-{}-{paused_run}",
            task.background_task_id
        );
        let frozen_scope = state.session_send_scope.as_ref().or_else(|| {
            state
                .last_send
                .as_ref()
                .and_then(|send| send.scope.as_ref())
        });
        let scope = self
            .frozen_send_scope(frozen_scope, state.scoped_sends, &task)
            .await?;
        let mut payload = auth_recovery_payload(&state, model);
        supply_mason_workload(&task, &mut payload, &state);
        let mut request = prepare_recorded_worker_send(
            session,
            &send_id,
            payload,
            SendDelivery::Interrupt,
            &mut state,
        )
        .map_err(|e| e.to_string())?;
        if crate::finalization_contract::mason_legacy_result_required(&task) {
            request[crate::structured_output::LEGACY_MASON_RESULT_KEY] = json!(true);
        }
        apply_mason_contract(Some(&state), &mut request, true);
        self.consumer
            .apply_session_send_capabilities(&root, session, &mut request, false)
            .await
            .map_err(|error| error.to_string())?;
        service_tier::apply(
            &task,
            &mut state,
            &mut request,
            self.consumer.cached_role_description().as_deref(),
            true,
        );
        let recorded = state.last_send.as_mut().expect("prepared recovery send");
        recorded.request = request.clone().into();
        recorded.project_root = Some(root.clone());
        recorded.scope = scope.as_ref().map(RecordedScope::capture);
        let recorded = recorded.clone();
        state
            .auth_pause_recoveries
            .insert(paused_run.to_owned(), recorded.clone());
        state.queued_send_ids.push(send_id.clone());
        state.journal_mason_run_send(&root, session, recorded, &task);
        self.update_run_state(&task.background_task_id, state.clone())
            .map_err(|e| e.to_string())?;
        let mut receipt = self
            .consumer
            .send_call(
                &root,
                session,
                scope.as_ref(),
                OP_SESSION_SEND,
                request.clone(),
            )
            .await;
        if request.get("service_tier").is_some()
            && receipt
                .as_ref()
                .err()
                .is_some_and(service_tier::unsupported)
        {
            service_tier::fallback(&task, &mut state, &mut request);
            self.update_run_state(&task.background_task_id, state.clone())
                .map_err(|error| error.to_string())?;
            receipt = self
                .consumer
                .send_call(&root, session, scope.as_ref(), OP_SESSION_SEND, request)
                .await;
        }
        let bytes = receipt.map_err(|error| error.to_string())?;
        let response = self
            .consumer
            .decode_live_reply::<LlmRunnerSendResponse>(OP_SESSION_SEND, &bytes)
            .await
            .map_err(|e| e.to_string())?;
        if matches!(&response, LlmRunnerSendResponse::Active { run_id } if run_id == paused_run) {
            return Err("Broca did not replace the auth-paused run on interrupt admission".into());
        }
        let pending = response.queued();
        state.record_send_reply(&send_id, SendDelivery::Interrupt, response);
        if pending {
            state.active_run_id = None;
        }
        state.last_send_refusal = None;
        state.permanent_open_refusal = None;
        state.run_paused_failure = None;
        self.update_run_state(&task.background_task_id, state)
            .map_err(|e| e.to_string())?;
        Ok(true)
    }
}

impl crate::effect_dispatch::EffectExecutor for LlmRunnerEffectExecutor {
    async fn execute_effect(
        &self,
        effect_id: &str,
        effect_type: &str,
        payload: Value,
        _transport: Option<&str>,
    ) -> Result<(DispatchOutcome, Option<i64>), crate::effect_dispatch::DispatchError> {
        match effect_type {
            "prompt_session" => {
                let session = payload
                    .get("target_session_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        crate::effect_dispatch::DispatchError::Executor(
                            "prompt_session missing target_session_id".to_string(),
                        )
                    })?;
                // Read the send-delivery gate BEFORE taking the worker's run-state lock: a
                // refresh can wait on the daemon catalog, and every other send to this
                // worker waits on that lock. Queued sends never read the gate.
                let initial_task = self.task_for_session(session)?;
                if initial_task.finalized_at.is_some() {
                    return Ok((admission_refusal::obsolete_worker_message(), None));
                }
                let mut payload = payload.clone();
                crate::message_marks::worker_words(&self.store, &initial_task, &mut payload);
                let owner_waits_for_outage = effect_id.starts_with("initial-prompt-")
                    || payload["runner_outage_steer"] == true;
                let recorded = parse_run_state(&initial_task)
                    .send_by_id(effect_id)
                    .is_some();
                let defer_discovery = || {
                    if owner_waits_for_outage && self.consumer.runner_outage().is_some() {
                        return (DispatchOutcome::RunnerNotSent, None);
                    }
                    (
                        DispatchOutcome::Deferred {
                            retry_at: now_ms()
                                + prefrontal_core::effects::ReconcileBackoff::default().base_ms,
                        },
                        None,
                    )
                };
                // A missing description does not establish that the runner takes the old
                // top-level keep_warm. Read it once, outside the run-state lock, and shape
                // this send's cache and capability fields from that same reply.
                let description = if !recorded
                    && payload.get("broca_frozen_request").is_none()
                    && payload["refused_send_retry"] != true
                {
                    match self
                        .consumer
                        .role_description_result(self.consumer.connection_epoch())
                        .await
                    {
                        Ok(description) => Some(description),
                        Err(_) => return Ok(defer_discovery()),
                    }
                } else {
                    None
                };
                let capability_advertised =
                    if requested_send_delivery(&payload) == SendDelivery::Steer && !recorded {
                        match self.consumer.send_delivery_advertised().await {
                            Ok(advertised) => advertised,
                            Err(_) => {
                                // No send has been attempted. An unreadable description is not
                                // evidence that Broca lacks steering; retry discovery without
                                // spending the bounded delivery-confirmation budget.
                                return Ok(defer_discovery());
                            }
                        }
                    } else {
                        false
                    };
                // Session status, without a run id, is the authority for whether
                // a steer can join live work. Probe before taking the run-state
                // lock so an unavailable provider does not block other sends.
                let session_state = if capability_advertised {
                    crate::bus::broca_run_events::read_as(
                        "steer_preflight",
                        self.consumer.status_snapshot(
                            &task_project_root(&self.default_project_root, &initial_task),
                            session,
                            None,
                        ),
                    )
                    .await
                    .inspect(|_| self.note_session_readable(session))
                    .ok()
                    .and_then(|status| status.state)
                } else {
                    None
                };
                // Broca's session status can read idle while the worker's run is paused for a
                // runner restart and has not resumed yet. Before treating idle as a reason to
                // open a fresh turn, ask about the run core last saw for this worker: a run that
                // is still running or paused keeps the steer, and an unreadable answer waits
                // and retries rather than turning the steer into an opening send.
                let session_state = match (
                    session_state,
                    parse_run_state(&initial_task).current_run_id(),
                ) {
                    (Some(LlmRunnerLineageRunState::Idle), Some(run_id)) => {
                        let run_status = crate::bus::broca_run_events::read_as(
                            "steer_preflight",
                            self.consumer.status_snapshot(
                                &task_project_root(&self.default_project_root, &initial_task),
                                session,
                                Some(run_id),
                            ),
                        )
                        .await
                        .inspect(|_| self.note_session_readable(session))
                        .map(|status| status.state);
                        match classify_idle_session_run(run_status) {
                            IdleSessionRunCheck::Live(state) => Some(state),
                            IdleSessionRunCheck::Idle => Some(LlmRunnerLineageRunState::Idle),
                            IdleSessionRunCheck::Undetermined => {
                                return Ok((
                                    DispatchOutcome::Deferred {
                                        retry_at: now_ms()
                                            + prefrontal_core::effects::ReconcileBackoff::default()
                                                .base_ms,
                                    },
                                    None,
                                ));
                            }
                        }
                    }
                    (session_state, _) => session_state,
                };
                let state_lock = self.run_state_lock(&initial_task.background_task_id).await;
                let _state_guard = state_lock.lock().await;
                let task = self.task_for_session(session)?;
                if task.finalized_at.is_some() {
                    return Ok((admission_refusal::obsolete_worker_message(), None));
                }
                if self.hold_owner_paused_send(&task, effect_id, &payload)? {
                    return Ok((DispatchOutcome::NotSent, None));
                }
                if payload["broca_automatic_prompt"] == true {
                    let retained = worker_catalog::kept_send(&task, effect_id).is_some();
                    if payload.get("routingWaitBudget").is_none() && !retained {
                        if let Some((_, _, retry_at)) =
                            crate::routing_wait::mason_task_wait(&self.store, &task)
                        {
                            return Ok((DispatchOutcome::Deferred { retry_at }, None));
                        }
                    }
                    if let Some(retry_at) =
                        crate::task_lifecycle::broca_provider_retry::broca_provider_retry_at(
                            &task, effect_id,
                        )
                    {
                        return Ok((
                            DispatchOutcome::Deferred {
                                retry_at: retry_at.max(now_ms().saturating_add(5_000)),
                            },
                            None,
                        ));
                    }
                }
                if let Some(failed_run) = payload["broca_provider_retry_run"].as_str() {
                    let state = parse_run_state(&task);
                    if state.status_run_id() != Some(failed_run)
                        && state.send_by_id(effect_id).is_none()
                    {
                        return Ok((
                            DispatchOutcome::Result {
                                result_json: json!({"provider_retry_superseded":true}).to_string(),
                            },
                            None,
                        ));
                    }
                }
                // A quota continuation belongs to the failed run named by its
                // identity. A newer run already took over the session, even if
                // this retry snapshot was captured before its wait was retired.
                if crate::routing_wait::mason_account_continuation_obsolete(
                    &task, effect_id, &payload,
                ) {
                    return Ok((DispatchOutcome::OutcomeUnknown, None));
                }
                if let Some(outcome) =
                    Box::pin(self.check_catalog_hold(&task, session, effect_id)).await?
                {
                    return Ok((outcome, None));
                }
                let refused_retry = worker_catalog::kept_send(&task, effect_id);
                if payload["refused_send_retry"] == true && refused_retry.is_none() {
                    return Ok((DispatchOutcome::OutcomeUnknown, None));
                }
                if let Some(retry) = &refused_retry {
                    use prefrontal_core::effects::store::EffectStore;
                    let now = self.account_retry_now_ms();
                    let account_recheck_due = self
                        .store
                        .get_intent(effect_id)
                        .ok()
                        .flatten()
                        .is_some_and(|intent| {
                            crate::routing_wait::RoutingWait::from_error_json(
                                intent.error_json.as_deref(),
                            )
                            .is_some_and(|wait| wait.recheck_due(intent.next_reconcile_at, now))
                        });
                    let paused = self
                        .store
                        .get_task_pause(&task.background_task_id)
                        .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?
                        .is_some_and(|pause| pause.resumed_at.is_none());
                    if !refused_send::refused_send_is_live(&task)
                        || retry.session_id != session
                        || paused
                        // A catalog hold was already found due, on its own clock.
                        || (retry.not_due(now, account_recheck_due)
                            && !self.holds_catalog_send(&task.background_task_id, effect_id))
                    {
                        return Ok((DispatchOutcome::OutcomeUnknown, None));
                    }
                }
                // This also fences durable follow-ups and ask-answer fallbacks
                // redriven by reconciliation, not only calls to manager.prompt.
                let carries_plan = refused_retry
                    .as_ref()
                    .is_some_and(|retry| retry.recorded.request.get("plan").is_some())
                    || payload
                        .get(SEND_PLAN_KEY)
                        .is_some_and(|record| record.get("plan").is_some_and(Value::is_object))
                    || payload
                        .get("broca_frozen_request")
                        .is_some_and(|request| request.get("plan").is_some_and(Value::is_object));
                if !carries_plan {
                    if let Some(reason) = mason_plan_wake_refusal(
                        &task,
                        self.store
                            .work_item_for_execution(&task.background_task_id)
                            .ok()
                            .flatten()
                            .as_deref(),
                    ) {
                        return Ok((
                            DispatchOutcome::Terminal {
                                error_code: Some(
                                    crate::fetch_plan::admission::PLAN_UNAVAILABLE.into(),
                                ),
                                error_json: Some(json!({"message": reason}).to_string()),
                            },
                            None,
                        ));
                    }
                }
                let mut project_root = task_project_root(&self.default_project_root, &task);
                let reprobe_hold_epoch = match self.prompt_routing_wait(effect_id)? {
                    std::ops::ControlFlow::Continue(epoch) => epoch,
                    std::ops::ControlFlow::Break(outcome) => return Ok((outcome, None)),
                };
                // A fresh admission needs a model even when launch stored it
                // only on the task row. The joining-steer builder omits it later
                // so the active run's settings remain unchanged.
                let held_payload = payload.clone();
                let mut payload = payload.clone();
                if payload.get("model").is_none() {
                    if let Some(model) = task
                        .model_json
                        .as_deref()
                        .and_then(|j| serde_json::from_str::<Value>(j).ok())
                    {
                        payload["model"] = model;
                    }
                }
                if payload.get("workload").is_none() {
                    if let Some(workload) = task
                        .initial_prompt_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .and_then(|initial| initial.get("workload").cloned())
                    {
                        payload["workload"] = workload;
                    }
                }
                // Decide on the model the send will carry: a worker send takes the
                // task's model (see `prepare_task_worker_send`), whatever model the
                // prompt payload names.
                let sent_model = task
                    .model_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .or_else(|| payload.get("model").cloned());
                if let Some(m) = sent_model.as_ref() {
                    // The provider the send is served by: routing's launch target
                    // names it for a provider that borrows another's rows (a
                    // key-pool provider is served by `anthropic`).
                    let provider = m
                        .get("runner")
                        .and_then(|runner| runner.get("provider"))
                        .or_else(|| m.get("providerID"))
                        .or_else(|| m.get("provider"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let model = m
                        .get("modelID")
                        .or_else(|| m.get("model"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if is_anthropic_family_from_parts(provider, model) {
                        // Cache warming covers long tool waits, so workers avoid paying double input cost for a one-hour cache write.
                        payload["cache"] = json!({
                            "role": "primary",
                            "ttl": "5m"
                        });
                    }
                }
                let mut state = parse_run_state(&task);
                if state.retired_sends.contains(effect_id) {
                    return Ok((admission_refusal::obsolete_worker_message(), None));
                }
                if let Some(outcome) = state.saved_permission_follow_up(effect_id) {
                    self.store
                        .record_owned_send_receipt(session, effect_id, false)
                        .map_err(|error| {
                            crate::effect_dispatch::DispatchError::Store(error.to_string())
                        })?;
                    return Ok((outcome, None));
                }
                if held_payload.get("tool_permission_steer_id").is_some() {
                    if let Some(outcome) = Box::pin(
                        self.recover_permission_follow_up(&task, session, effect_id, &mut state),
                    )
                    .await?
                    {
                        return Ok((outcome, None));
                    }
                }
                if held_payload.get("tool_permission_steer_id").is_none() {
                    if let Some(outcome) = Box::pin(self.follow_refused_continuation(
                        &task,
                        session,
                        effect_id,
                        refused_retry.as_ref(),
                        &mut state,
                    ))
                    .await?
                    {
                        return Ok((outcome, None));
                    }
                }
                if state.unknown_send_ids.contains(effect_id) {
                    // A send an earlier reply already confirmed keeps its id in
                    // `completed_steers`. It must report delivered even though an older
                    // ambiguous reply also flagged the id unknown: the completion that
                    // proved it landed does not clear the flag, so checking the flag
                    // first would hide the proof behind it.
                    if state.completed_steers.iter().any(|id| id == effect_id) {
                        self.store
                            .record_owned_send_receipt(session, effect_id, false)
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Store(error.to_string())
                            })?;
                        return Ok((DispatchOutcome::Result { result_json: json!({"answer_delivery": "delivered", "confirmation": "steer_journal"}).to_string() }, None));
                    }
                    // A queued send the run state already shows admitted into a run has
                    // landed: Broca named the run for this send id, so the worker got a
                    // turn from it. Settle it completed instead of parking it unknown
                    // until reconcile gives up on it. Steers stay on their run-owned path
                    // (a joined steer is WaitingOnRun, not a completed turn of its own),
                    // as do permission follow-ups (their admission waits on their own
                    // run's receipt).
                    let admitted_run = state
                        .admitted_run_for_send(effect_id)
                        .filter(|_| held_payload.get("tool_permission_steer_id").is_none());
                    if let Some(run_id) = admitted_run {
                        self.store
                            .record_owned_send_receipt(session, effect_id, false)
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Store(error.to_string())
                            })?;
                        state.unknown_send_ids.remove(effect_id);
                        self.update_run_state(&task.background_task_id, state)?;
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] prompt {effect_id} already admitted into run {run_id}; settling completed without resending"
                        );
                        return Ok((DispatchOutcome::Result { result_json: json!({"answer_delivery": "delivered", "confirmation": "run_status"}).to_string() }, None));
                    }
                    // A previous reply left this send's fate unknown, so this dispatch
                    // must not resend it blindly (a duplicate could run the brief
                    // twice). Ask Broca read-only where the original send went before
                    // keeping it ambiguous: an admitted send settles here, while a send
                    // Broca never saw stays unknown for the bounded reconcile loop.
                    if let Some(outcome) = self
                        .confirm_unknown_send_landed(&task, session, effect_id, &mut state)
                        .await?
                    {
                        return Ok((outcome, None));
                    }
                    return Ok((DispatchOutcome::OutcomeUnknown, None));
                }
                let joining_live_run = matches!(
                    session_state,
                    Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
                ) && worker_send_delivery_for_session(
                    &state,
                    effect_id,
                    &payload,
                    capability_advertised,
                    session_state,
                ) == SendDelivery::Steer;
                if let Some(outcome) = self
                    .fold_undelivered_steers(
                        &task,
                        session,
                        effect_id,
                        joining_live_run,
                        &mut payload,
                        &mut state,
                    )
                    .await?
                {
                    self.update_run_state(&task.background_task_id, state)?;
                    return Ok((outcome, None));
                }
                if state.completed_steers.iter().any(|id| id == effect_id) {
                    self.store
                        .record_owned_send_receipt(session, effect_id, false)
                        .map_err(|error| {
                            crate::effect_dispatch::DispatchError::Store(error.to_string())
                        })?;
                    return Ok((DispatchOutcome::Result { result_json: json!({"answer_delivery": "delivered", "confirmation": "steer_journal"}).to_string() }, None));
                }
                // A send acknowledgment is not evidence that a queued answer entered the
                // transcript. Recovery reads the worker's user messages before redriving
                // the stable send id; a lost response must not create a second answer.
                let answer_send =
                    effect_id.starts_with("ask-answer-") || effect_id.starts_with("parent-answer-");
                if answer_send
                    && !state.pending_steers.contains_key(effect_id)
                    && state.queued_send_ids.iter().any(|id| id == effect_id)
                {
                    let expected = payload["parts"]
                        .as_array()
                        .and_then(|parts| parts.first())
                        .and_then(|part| part["text"].as_str())
                        .unwrap_or("");
                    if !expected.is_empty()
                        && crate::bus::broca_run_events::read_as(
                            "answer_delivery",
                            self.consumer.read(&project_root, session),
                        )
                        .await
                        .is_ok_and(|messages| {
                            messages.iter().any(|message| {
                                message.role == "user"
                                    && message.parts.iter().any(|part| {
                                        matches!(part,
                                CanonicalPart::Text { text } if text == expected)
                                    })
                            })
                        })
                    {
                        self.store
                            .record_owned_send_receipt(session, effect_id, false)
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Store(error.to_string())
                            })?;
                        state.queued_send_ids.retain(|id| id != effect_id);
                        state.pending_answer_ids.retain(|id| id != effect_id);
                        self.update_run_state(&task.background_task_id, state)?;
                        return Ok((DispatchOutcome::Result {
                            result_json: json!({"answer_delivery": "delivered", "confirmation": "transcript"}).to_string(),
                        }, None));
                    }
                }
                let mut steer_replay = refused_retry
                    .as_ref()
                    .map(|retry| retry.recorded.request.as_ref().clone())
                    // A module refusal can remove the pending steer and restore last_send.
                    // run_sends still holds the request saved before I/O. Reuse it rather
                    // than rebuilding optional fields from a reconnect's empty cache.
                    .or_else(|| {
                        // The runner's refusal of the original id is final, so once a
                        // continuation went out, only its id can tell where the prompt is.
                        state
                            .latest_continuation(effect_id)
                            .or_else(|| state.send_by_id(effect_id))
                            .map(|send| send.request.as_ref().clone())
                    });
                if let Some(mut pending) = state.pending_steers.get(effect_id).cloned() {
                    if !pending.replaying {
                        if let Some(run_id) = pending.run_id.clone() {
                            let status = crate::bus::broca_run_events::read_as(
                                "steer_delivery",
                                self.consumer.status_snapshot(
                                    &project_root,
                                    session,
                                    Some(&run_id),
                                ),
                            )
                            .await
                            .inspect(|_| self.note_session_readable(session))
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Executor(error.to_string())
                            })?;
                            if !run_state_has_ended(status.state) {
                                return Ok((
                                    DispatchOutcome::WaitingOnRun {
                                        run_id: run_id.to_string(),
                                    },
                                    None,
                                ));
                            }
                            let sent_at = pending.sent_at_ms;
                            let delivered = confirm_terminal_steer_delivery(
                                &status,
                                effect_id,
                                &pending,
                                sent_at,
                                |from| {
                                    crate::bus::broca_run_events::read_as(
                                        "steer_delivery",
                                        self.consumer.read_page(
                                            &project_root,
                                            session,
                                            Some(from),
                                            READ_LIMIT,
                                        ),
                                    )
                                },
                            )
                            .await;
                            let delivered = match delivered {
                                Ok(delivered) => {
                                    pending.confirmation_error = None;
                                    delivered
                                }
                                Err(error) => {
                                    pending.confirmation_error = Some(error.to_string());
                                    state.pending_steers.insert(effect_id.to_string(), pending);
                                    self.update_run_state(&task.background_task_id, state)?;
                                    return Ok((
                                        DispatchOutcome::WaitingOnRun {
                                            run_id: run_id.to_string(),
                                        },
                                        None,
                                    ));
                                }
                            };
                            if delivered {
                                state.complete_folded_send(effect_id);
                                state.pending_steers.remove(effect_id);
                                if !state.completed_steers.iter().any(|id| id == effect_id) {
                                    state.completed_steers.push(effect_id.to_string());
                                }
                                state.pending_answer_ids.retain(|id| id != effect_id);
                                self.update_run_state(&task.background_task_id, state)?;
                                return Ok((DispatchOutcome::Result { result_json: json!({"answer_delivery": "delivered", "confirmation": if status.undelivered_steers.is_some() { "run_status" } else { "transcript" }}).to_string() }, None));
                            }
                            let work_item_title = worker_send_is_mason(&task, &payload, &state)
                                .then(|| self.work_item_title_for_task(&task))
                                .flatten();
                            pending.request = prepare_steer_next_turn_request(
                                &task,
                                work_item_title.as_deref(),
                                session,
                                effect_id,
                                payload.clone(),
                                &pending.request,
                                &state,
                            )
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Executor(error.to_string())
                            })?;
                            pending.replaying = true;
                            // The runner or a complete transcript established that this steer
                            // did not land. Next-turn admission is now
                            // a real delivery attempt, no longer a wait on the originating run.
                            use prefrontal_core::effects::{
                                store::EffectStore, types::IntentOutcome,
                            };
                            self.store
                                .resolve_reconciled_intent(
                                    effect_id,
                                    &IntentOutcome::OutcomeUnknown,
                                    now_ms(),
                                )
                                .map_err(|error| {
                                    crate::effect_dispatch::DispatchError::Store(error.to_string())
                                })?;
                        }
                    }
                    // Lost admission replies retry the original immutable steer bytes. Once
                    // the terminal names it undelivered, retries use the frozen queue fallback.
                    steer_replay = Some(pending.request.clone());
                    state.pending_steers.insert(effect_id.to_string(), pending);
                }
                let auth_waiting = state.auth_waiting(task.progress_json.as_deref());
                if auth_waiting && state.last_send.is_some() {
                    hold_worker_send(&mut state, effect_id, held_payload);
                    self.update_run_state(&task.background_task_id, state)?;
                    return Ok((DispatchOutcome::NotSent, None));
                }
                let previous_send = state.last_send.clone();
                let mut previous_plan = state.plan.clone();
                let previous_session_scope = state.session_send_scope.clone();
                let previous_scoped_sends = state.scoped_sends;
                let previous_session_frame = state.session_send_frame.clone();
                let replay_record = refused_retry
                    .as_ref()
                    .map(|retry| retry.recorded.clone())
                    .or_else(|| {
                        steer_replay
                            .as_ref()
                            .and_then(|request| {
                                request["send_id"]
                                    .as_str()
                                    .and_then(|id| state.send_by_id(id))
                                    .or_else(|| state.send_by_id(effect_id))
                            })
                            .cloned()
                    });
                if let Some(root) = replay_record
                    .as_ref()
                    .and_then(|send| send.project_root.as_ref())
                {
                    project_root = root.clone();
                }
                // A journaled mode wins over the gate read above (see `send_deliveries`).
                // A send that opens the session never steers: a steer leaves its runner
                // parameters, the model included, to a session that has none to give.
                let opens_session = held_payload
                    .get(SESSION_SEND_FRAME_KEY)
                    .and_then(Value::as_bool)
                    == Some(true);
                let delivery = if let Some(request) = steer_replay.as_ref() {
                    SendDelivery::of_request(request)
                } else if opens_session {
                    state
                        .send_deliveries
                        .get(effect_id)
                        .copied()
                        .unwrap_or(SendDelivery::Queue)
                } else {
                    worker_send_delivery_for_session(
                        &state,
                        effect_id,
                        &payload,
                        capability_advertised,
                        session_state,
                    )
                };
                // Clear the permission blocker only after Broca acknowledges a
                // new run for this instruction. Instructions sent into an already
                // running turn use normal delivery tracking and leave the card open.
                let permission_follow_up = delivery == SendDelivery::Queue
                    && held_payload.get("tool_permission_steer_id").is_some();
                // A worker on an explicit-only key pool takes a key from routing on
                // every send that can start a run (first send, revival, takeover,
                // continuation): a revival may move to another key and must pin it.
                // A joining steer, a verbatim replay and a frozen request keep the
                // key they were built with.
                let mut pool_task = None;
                if steer_replay.is_none()
                    && delivery != SendDelivery::Steer
                    && payload.get("broca_frozen_request").is_none()
                {
                    if let Some(model) = task
                        .model_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    {
                        let pool = pool_provider_of(&model);
                        let method = model
                            .get("runner")
                            .and_then(|runner| runner.get("auth"))
                            .and_then(|auth| auth.get("method"))
                            .and_then(Value::as_str)
                            .or_else(|| pool.as_ref().map(|_| "apikey"));
                        if method.is_some() && !state.account_ownership.contains_key(effect_id) {
                            let ownership = self.consumer.apikey_ownership().await;
                            state
                                .account_ownership
                                .insert(effect_id.to_owned(), ownership);
                            self.update_run_state(&task.background_task_id, state.clone())?;
                        }
                        let runner_owned = method.is_some_and(|method| {
                            let ownership = &state.account_ownership[effect_id];
                            ownership.routes_method(method)
                        });
                        let refreshed = if runner_owned {
                            state.pool_lease = None;
                            Ok(task.clone())
                        } else if let Some(pool) = &pool {
                            self.lease_pool_key(&task, &model, pool, &mut state)
                                .await
                                .map(|model| {
                                    let mut leased = task.clone();
                                    leased.model_json = Some(model.to_string());
                                    leased
                                })
                        } else {
                            self.revalidate_worker_account(&task, &model, effect_id)
                                .await
                        };
                        match refreshed {
                            Ok(refreshed) => {
                                pool_task = Some(refreshed);
                            }
                            Err(PoolLeaseFailure::Refused {
                                code,
                                message,
                                detail,
                            }) => {
                                state.queued_send_ids.retain(|id| id != effect_id);
                                record_send_refusal(
                                    &mut state,
                                    effect_id,
                                    format!("{code}: {message}"),
                                );
                                self.update_run_state(&task.background_task_id, state)?;
                                return Ok((
                                    DispatchOutcome::Terminal {
                                        error_code: Some(code),
                                        error_json: Some(
                                            json!({"message": message, "detail": detail})
                                                .to_string(),
                                        ),
                                    },
                                    None,
                                ));
                            }
                            Err(PoolLeaseFailure::Unavailable(message)) => {
                                return Err(crate::effect_dispatch::DispatchError::Executor(
                                    pool.as_deref().map_or_else(
                                        || format!("routing couldn't check the worker's account: {message}"),
                                        |pool| format!("key pool lease for {pool}: {message}"),
                                    ),
                                ));
                            }
                        }
                    }
                }
                let send_task = pool_task.as_ref().unwrap_or(&task);
                let starts_run = delivery != SendDelivery::Steer
                    && (opens_session
                        || session_state == Some(LlmRunnerLineageRunState::Idle)
                        || (state.active_run_id.is_none() && !state.has_known_queued_delivery()));
                let work_item_title = (steer_replay.is_none()
                    && payload.get("broca_frozen_request").is_none()
                    && worker_send_is_mason(&task, &payload, &state))
                .then(|| self.work_item_title_for_task(&task))
                .flatten();
                let prepared = prepare_task_worker_send_or_replay(
                    send_task,
                    work_item_title.as_deref(),
                    session,
                    effect_id,
                    payload.clone(),
                    delivery,
                    steer_replay.as_ref(),
                    &mut state,
                );
                let mut request = match prepared {
                    Ok(request) => request,
                    // The plan names another model than the send: core's bug, and Broca would
                    // refuse it. Nothing is sent, and the same payload never will be.
                    Err(LlmRunnerConsumerError::Module { code, message, .. })
                        if code == crate::fetch_plan::admission::PLAN_MODEL_MISMATCH =>
                    {
                        let mut state = parse_run_state(&task);
                        record_send_refusal(&mut state, effect_id, format!("{code}: {message}"));
                        self.update_run_state(&task.background_task_id, state)?;
                        return Ok((
                            DispatchOutcome::Terminal {
                                error_code: Some(code),
                                error_json: Some(json!({ "message": message }).to_string()),
                            },
                            None,
                        ));
                    }
                    Err(error) => {
                        return Err(crate::effect_dispatch::DispatchError::Executor(
                            error.to_string(),
                        ))
                    }
                };
                ensure_session_conversation_key(session, &mut request)
                    .map_err(|e| crate::effect_dispatch::DispatchError::Executor(e.to_string()))?;
                // A joining steer drops admission settings, including a payload's
                // plan. Check the actual request as well as the input intent.
                if !request.get("plan").is_some_and(Value::is_object) {
                    if let Some(reason) = mason_plan_wake_refusal(
                        &task,
                        self.store
                            .work_item_for_execution(&task.background_task_id)
                            .ok()
                            .flatten()
                            .as_deref(),
                    ) {
                        return Ok((
                            DispatchOutcome::Terminal {
                                error_code: Some(
                                    crate::fetch_plan::admission::PLAN_UNAVAILABLE.into(),
                                ),
                                error_json: Some(json!({"message": reason}).to_string()),
                            },
                            None,
                        ));
                    }
                }
                // Persist exactly the optional fields Broca will receive. A
                // frozen request already resolved optional fields at its first send.
                if steer_replay.is_none() && held_payload.get("broca_frozen_request").is_none() {
                    let description = match description {
                        Some(description) => description,
                        None => match self
                            .consumer
                            .role_description_result(self.consumer.connection_epoch())
                            .await
                        {
                            Ok(description) => description,
                            Err(_) => return Ok(defer_discovery()),
                        },
                    };
                    service_tier::apply(
                        &task,
                        &mut state,
                        &mut request,
                        Some(&description),
                        starts_run,
                    );
                    if crate::finalization_contract::mason_legacy_result_required(&task) {
                        request[crate::structured_output::LEGACY_MASON_RESULT_KEY] = json!(true);
                    }
                    apply_mason_contract(Some(&state), &mut request, true);
                    let (runner_owned, _) = self
                        .consumer
                        .project_session_send_description(
                            &project_root,
                            session,
                            &mut request,
                            &description,
                            opens_session,
                            state.account_ownership.get(effect_id),
                        )
                        .await
                        .map_err(|error| {
                            crate::effect_dispatch::DispatchError::Executor(error.to_string())
                        })?;
                    if runner_owned {
                        state.runner_owned_sends.insert(effect_id.to_owned());
                    }
                    if let (Some(plan), Some(record)) = (request.get("plan"), state.plan.as_mut()) {
                        record.identity =
                            crate::fetch_plan::plan::plan_identity(plan).map_err(|error| {
                                crate::effect_dispatch::DispatchError::Executor(error.to_string())
                            })?;
                    }
                }
                if held_payload.get(send_size::REPLACED_PROMPT).is_some() {
                    // The prompt alone exceeded the frame cap before dispatch. Resolve
                    // the final metadata shape, but never journal or send its stand-in.
                    self.consumer
                        .apply_session_mason_contract(session, &mut request)
                        .map_err(|error| {
                            crate::effect_dispatch::DispatchError::Executor(error.to_string())
                        })?;
                    crate::structured_output::strip_legacy_mason_hint(&mut request);
                    self.consumer
                        .apply_marked_wire_send_policy(&project_root, session, None, &mut request)
                        .await
                        .map_err(|error| {
                            crate::effect_dispatch::DispatchError::Executor(error.to_string())
                        })?;
                    let bytes = send_size::original_body_bytes(request);
                    let body = session_send_size_refusal(bytes);
                    let reason = send_refusal_reason(&body);
                    call_failure_log::initial_prompt_failure(
                        &self.store,
                        &task.background_task_id,
                        &body.code,
                        true,
                        bytes,
                        &CallError::Module(body.clone()).to_string(),
                    );
                    return Ok((
                        DispatchOutcome::Terminal {
                            error_code: Some(body.code),
                            error_json: Some(
                                json!({"message": reason, "detail": body.detail}).to_string(),
                            ),
                        },
                        None,
                    ));
                }
                if let Some(recorded) = state.last_send.as_mut() {
                    recorded.request = request.clone().into();
                    recorded.project_root = Some(project_root.clone());
                }
                // A scoped session's sends go only under its scope, once the daemon has it.
                // Never unscoped instead: Broca would freeze no scope, and nothing Broca fetches
                // or calls for the session could carry one.
                // A new turn after an idle scope reopen uses the task's live scope epoch.
                // Only an immutable send replay keeps its recorded epoch; sending the old
                // session's first-send scope here would make Broca reject the new turn.
                let replay_scope =
                    replay_scope_for_send(replay_record.as_ref(), steer_replay.as_ref(), &state);
                let scope = if state.scoped_sends || replay_scope.is_some() {
                    match self
                        .frozen_send_scope(replay_scope, state.scoped_sends, &task)
                        .await
                    {
                        Ok(scope) => scope,
                        Err(reason) => {
                            state.last_send = previous_send;
                            state.session_send_scope = previous_session_scope;
                            state.plan = previous_plan;
                            let outcome = self.unsynced_scope_refusal(
                                &task.background_task_id,
                                effect_id,
                                state,
                                reason,
                            )?;
                            return Ok((outcome, None));
                        }
                    }
                } else {
                    None
                };
                if let Some(recorded) = state.last_send.as_mut() {
                    recorded.scope = scope.as_ref().map(RecordedScope::capture);
                    if state.session_send_scope.is_none() {
                        state.session_send_scope = recorded.scope.clone();
                    }
                }
                let carries_plan = request.get("plan").is_some();
                if !carries_plan
                    && !opens_session
                    && !state
                        .run_sends
                        .values()
                        .any(|send| Some(send.send_id.as_str()) == request["send_id"].as_str())
                    && !matches!(
                        session_state,
                        Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
                    )
                {
                    Box::pin(self.refresh_worker_plan_before_run(
                        &task,
                        &project_root,
                        session,
                        scope.as_ref(),
                        &mut state,
                    ))
                    .await;
                    previous_plan = state.plan.clone();
                }
                if self
                    .store
                    .inbox_owns_legacy_effect(effect_id)
                    .map_err(|error| {
                        crate::effect_dispatch::DispatchError::Store(error.to_string())
                    })?
                {
                    return Ok((DispatchOutcome::OutcomeUnknown, None));
                }
                // The send's identity is durable BEFORE the wire call. The call bound abandons
                // the wait, not the admission: a reply lost to the bound leaves the send queued
                // or running on Broca, and abort derives its retract and cancel targets from the
                // recorded send ids (deterministic submission and run ids). Recording only on a
                // successful reply left such a send invisible to abort, which then reported
                // success while the late admission went on to race the retry.
                // The same write persists a session frame captured above.
                let wire_send_id = request["send_id"].as_str().unwrap_or(effect_id).to_string();
                let earlier_call_open = state.queued_send_ids.contains(&wire_send_id);
                let continuation =
                    refused_continuation::effect_of(&wire_send_id) == Some(effect_id);
                if !continuation && !state.queued_send_ids.iter().any(|id| id == effect_id) {
                    state.queued_send_ids.push(effect_id.to_string());
                }
                if let Some(retry) = refused_retry.as_ref().filter(|_| continuation) {
                    state.record_admission_retry(retry, self.account_retry_now_ms());
                }
                if delivery == SendDelivery::Steer || permission_follow_up {
                    state
                        .pending_steers
                        .entry(effect_id.to_string())
                        .or_insert_with(|| PendingSteer {
                            request: request.clone(),
                            run_id: None,
                            replaying: delivery != SendDelivery::Steer,
                            sent_at_ms: Some(now_ms()),
                            confirmation_error: None,
                        });
                }
                if wire_send_id != effect_id && !state.queued_send_ids.contains(&wire_send_id) {
                    // An ambiguous fallback admission must remain addressable by abort using
                    // its actual wire identity, not the originating steer's different id.
                    state.queued_send_ids.push(wire_send_id.clone());
                }
                state.journal_mason_run_send(
                    &project_root,
                    session,
                    state.last_send.clone().expect("prepared send"),
                    &task,
                );
                if refused_retry.is_some() {
                    // Scope preparation may await. Recheck the durable queue at the
                    // wire boundary so a cancel or pause during preparation wins.
                    let current = self.task_for_session(session)?;
                    let still_queued = refused_send::refused_send_is_live(&current)
                        && worker_catalog::kept_send(&current, effect_id).is_some();
                    let paused = self
                        .store
                        .is_task_paused(&current.background_task_id)
                        .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?;
                    if !still_queued || paused {
                        return Ok((DispatchOutcome::OutcomeUnknown, None));
                    }
                }
                // Scope and baseline preparation can await after the first pause check.
                // Recheck at the wire boundary so a newly persisted owner hold wins.
                if self.hold_owner_paused_send(&task, effect_id, &held_payload)? {
                    return Ok((DispatchOutcome::NotSent, None));
                }
                if !self.bind_catalog_send(&task, session, effect_id, &wire_send_id)? {
                    return Ok((DispatchOutcome::OutcomeUnknown, None));
                }
                self.update_run_state(&task.background_task_id, state.clone())?;
                let planned = request.get("plan").cloned();
                let initial_payload_bytes = effect_id.starts_with("initial-prompt-").then(|| {
                    serde_json::to_vec(&json!({"method": OP_SESSION_SEND, "params": &request}))
                        .map_or(0, |body| body.len())
                });
                if let Some(epoch) = reprobe_hold_epoch {
                    // Discovery and send preparation do not start the delivery-backlog age.
                    self.store
                        .release_routing_effect_hold(effect_id, epoch, self.account_retry_now_ms())
                        .map_err(|e| crate::effect_dispatch::DispatchError::Store(e.to_string()))?;
                }
                // The send runs beneath this frame; box it so this long arm does
                // not also hold the send's state.
                let mut receipt = crate::heap_future::heap_future(|| {
                    self.consumer.send_call_inner(
                        &project_root,
                        session,
                        scope.as_ref(),
                        OP_SESSION_SEND,
                        request.clone(),
                        owner_waits_for_outage,
                    )
                })
                .await;
                if request.get("service_tier").is_some()
                    && receipt
                        .as_ref()
                        .err()
                        .is_some_and(service_tier::unsupported)
                {
                    service_tier::fallback(&task, &mut state, &mut request);
                    self.update_run_state(&task.background_task_id, state.clone())?;
                    receipt = crate::heap_future::heap_future(|| {
                        self.consumer.send_call_inner(
                            &project_root,
                            session,
                            scope.as_ref(),
                            OP_SESSION_SEND,
                            request,
                            owner_waits_for_outage,
                        )
                    })
                    .await;
                }
                if let (Some(bytes), Err(error)) = (initial_payload_bytes, &receipt) {
                    let (code, permanent) = match error {
                        CallError::Module(body) => (
                            body.code.clone(),
                            !self.is_withdrawal(Some(&body.code))
                                && refused_send::terminal_send_refusal(
                                    body,
                                    refused_retry.as_ref(),
                                ),
                        ),
                        CallError::CapabilityUnprovided { .. }
                        | CallError::CapabilityAmbiguous { .. }
                        | CallError::InvalidCapabilityIdentifier { .. }
                        | CallError::DaemonTooOld { .. } => ("capability_refused".into(), true),
                        _ => (
                            crate::route_open::refusal_body(error)
                                .map(|body| body.code.clone())
                                .unwrap_or_else(|| call_failure_log::call_error_kind(error)),
                            false,
                        ),
                    };
                    call_failure_log::initial_prompt_failure(
                        &self.store,
                        &task.background_task_id,
                        &code,
                        permanent,
                        bytes,
                        &error.to_string(),
                    );
                }
                let outage_refused = owner_waits_for_outage
                    && receipt
                        .as_ref()
                        .is_err_and(|error| refusal_rule::daemon_call_refusal(error).is_some());
                let receipt = receipt.map_err(|error| {
                    if matches!(&error, CallError::Module(_))
                        && refusal_rule::daemon_call_refusal(&error).is_some()
                    {
                        CallError::NotSent(Box::new(error))
                    } else {
                        error
                    }
                });
                match receipt {
                    Ok(bytes) => {
                        let wire_reply: Value = self
                            .consumer
                            .decode_live_reply(OP_SESSION_SEND, &bytes)
                            .await
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Executor(error.to_string())
                            })?;
                        let landed = matches!(
                            wire_reply["delivered"]["as"].as_str(),
                            Some("step" | "turn")
                        );
                        if permission_follow_up && permission_follow_up::unnamed_pause(&wire_reply)
                        {
                            return Ok((DispatchOutcome::OutcomeUnknown, None));
                        }
                        let delivered_ref = wire_reply["delivered"]["ref"]
                            .as_str()
                            .filter(|id| !id.is_empty())
                            .map(str::to_owned);
                        let delivered_as = match wire_reply["delivered"]["as"].as_str() {
                            Some("step") => Some("delivered_step"),
                            Some("turn") => Some("delivered_turn"),
                            _ => None,
                        };
                        let reply: LlmRunnerSendReply = serde_json::from_value(wire_reply)
                            .map_err(LlmRunnerConsumerError::Json)
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Executor(error.to_string())
                            })?;
                        // A fresh reply proves the session is served even when delivery is pending.
                        self.note_session_readable(session);
                        if let Some(outcome) = self.settle_held_non_delivery(
                            &task,
                            session,
                            effect_id,
                            state
                                .last_send
                                .as_ref()
                                .cloned()
                                .as_ref()
                                .expect("recorded send"),
                            &mut state,
                            &reply,
                        )? {
                            return Ok((outcome, None));
                        }
                        let response = reply.response;
                        if let LlmRunnerSendResponse::Finished { run_id, reason } = &response {
                            if reason == "error" && !landed {
                                let recorded_scope = scope.as_ref().map(RecordedScope::capture);
                                let outcome = self
                                    .settle_failed_admission(
                                        &task,
                                        &project_root,
                                        session,
                                        effect_id,
                                        &wire_send_id,
                                        run_id,
                                        &mut state,
                                        recorded_scope.as_ref(),
                                    )
                                    .await?;
                                return Ok((outcome, None));
                            }
                        }
                        if matches!(&response, LlmRunnerSendResponse::NotDelivered { reason }
                            if reason == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED)
                        {
                            let outcome = self.settle_host_refused(
                                &task,
                                effect_id,
                                &wire_send_id,
                                &mut state,
                            )?;
                            return Ok((outcome, None));
                        }
                        if let LlmRunnerSendResponse::NotDelivered { reason } = &response {
                            if payload["awaited_work_task_window"].is_i64()
                                && matches!(reason.as_str(), "session_not_found" | "session_ended")
                            {
                                state
                                    .queued_send_ids
                                    .retain(|id| id != effect_id && id != &wire_send_id);
                                state.last_send = previous_send;
                                state.session_send_scope = previous_session_scope;
                                state.plan = previous_plan;
                                self.update_run_state(&task.background_task_id, state)?;
                                return Ok((
                                    DispatchOutcome::Terminal {
                                        error_code: Some(reason.clone()),
                                        error_json: None,
                                    },
                                    None,
                                ));
                            }
                            let send = state.last_send.clone().expect("recorded send");
                            let outcome = self.rearm_direct_non_delivery(
                                &task, session, effect_id, &send, payload, &mut state,
                            )?;
                            return Ok((outcome, None));
                        }
                        if matches!(response, LlmRunnerSendResponse::Unknown) {
                            state.unknown_send_ids.insert(effect_id.to_owned());
                            state.unknown_send_ids.insert(wire_send_id.clone());
                            self.update_run_state(&task.background_task_id, state)?;
                            return Ok((DispatchOutcome::OutcomeUnknown, None));
                        }
                        let queued = response.queued();
                        if refused_retry.is_some() {
                            self.drop_kept_send(&task, effect_id)?;
                        }
                        let effective_plan = planned.clone().or_else(|| {
                            (delivery != SendDelivery::Steer)
                                .then(|| state.refreshed_plan.clone())
                                .flatten()
                        });
                        if let Some(effective_plan) =
                            effective_plan.filter(|_| response.runner_wait().is_none())
                        {
                            if let Err(message) = crate::heap_future::heap_future(|| {
                                self.record_plan_baseline(
                                    &mut state,
                                    &effective_plan,
                                    &bytes,
                                    &project_root,
                                    session,
                                    scope.as_ref(),
                                )
                            })
                            .await
                            {
                                record_send_refusal(&mut state, effect_id, message.clone());
                                self.update_run_state(&task.background_task_id, state)?;
                                return Ok((
                                    DispatchOutcome::Terminal {
                                        error_code: Some("plan_admission_mismatch".into()),
                                        error_json: Some(json!({"message": message}).to_string()),
                                    },
                                    None,
                                ));
                            }
                        }
                        state.last_send_refusal = None;
                        state.permanent_open_refusal = None;
                        state.run_paused_failure = None;
                        state.held_sends.retain(|held| held.effect_id != effect_id);
                        if permission_follow_up {
                            let result = state.permission_follow_up_reply(
                                effect_id,
                                &wire_send_id,
                                response,
                            );
                            self.update_run_state(&task.background_task_id, state)?;
                            return Ok((
                                result.map_or(DispatchOutcome::OutcomeUnknown, |result_json| {
                                    DispatchOutcome::Result { result_json }
                                }),
                                None,
                            ));
                        }
                        let joined_run =
                            if let LlmRunnerSendResponse::Paused { run_id, .. } = &response {
                                // Paused admission alone does not prove delivery, including a
                                // retry with the same send ID. An explicit delivery receipt can settle it.
                                (!landed).then(|| run_id.clone())
                            } else if delivery == SendDelivery::Steer && !landed {
                                match &response {
                                    LlmRunnerSendResponse::Active { run_id }
                                    | LlmRunnerSendResponse::Finished { run_id, .. } => {
                                        // A run ID identifies admission, not consumption. A run
                                        // absent from our journal may already have been running.
                                        Some(run_id.clone())
                                    }
                                    _ => None,
                                }
                            } else {
                                None
                            };
                        let pending = answer_send
                            && !landed
                            && (response.queued() || response.paused() || joined_run.is_some());
                        state.pending_answer_ids.retain(|id| id != effect_id);
                        if pending {
                            state.pending_answer_ids.push(effect_id.to_string());
                        }
                        let mut result = if pending {
                            eprintln!("[ask] {effect_id} queued by Broca; delivery pending, recovery will confirm or redrive the same send id");
                            json!({"answer_delivery": "pending"})
                        } else if answer_send {
                            json!({"answer_delivery": "delivered", "confirmation": "send_receipt"})
                        } else if held_payload["runner_outage_steer"] == true
                            || held_payload[SEND_INPUT_REQUEST_KEY] == "owner_prompt"
                        {
                            // Carry only this send's receipt to the caller. Admission can
                            // name a run even when the prompt hasn't reached the model.
                            let delivery = delivered_as
                                .or_else(|| response.run_id().map(|_| "accepted_into_run"));
                            json!({"prompt_receipt": {"delivery": delivery,
                                "runId": response.run_id(), "deliveryRef": delivered_ref.filter(|_| delivered_as == Some("delivered_step"))}})
                        } else {
                            json!({})
                        };
                        if continuation && !pending && !queued && joined_run.is_none() {
                            // The original id's own refused run stays on the runner's
                            // record, so the receipt names the run that took the prompt.
                            if let Some(run_id) = response.run_id() {
                                refused_continuation::name_run(&mut result, run_id);
                            }
                            state.forget_admission_retries(effect_id);
                        }
                        let result_json = result.to_string();
                        if wire_send_id != effect_id {
                            state.queued_send_ids.retain(|id| id != effect_id);
                        }
                        state.record_send_reply(&wire_send_id, delivery, response);
                        if let Some(run_id) = joined_run {
                            if steer_replay.is_none()
                                && !state.steer_order.iter().any(|id| id == effect_id)
                            {
                                state.steer_order.push(effect_id.to_string());
                            }
                            let request = state
                                .last_send
                                .as_ref()
                                .expect("recorded accepted send")
                                .request
                                .as_ref()
                                .clone();
                            // Older queued sends did not journal a steer send point. Missing
                            // boundaries must remain unknown, never invented from retry time.
                            state
                                .pending_steers
                                .entry(effect_id.to_string())
                                .or_insert_with(|| PendingSteer {
                                    request,
                                    ..Default::default()
                                })
                                .run_id = Some(run_id.clone());
                            self.update_run_state(&task.background_task_id, state)?;
                            // Do not settle the logical delivery on a steer admission receipt.
                            return Ok((DispatchOutcome::WaitingOnRun { run_id }, None));
                        }
                        if !pending {
                            state.complete_folded_send(effect_id);
                            if state.pending_steers.remove(effect_id).is_some() {
                                state.completed_steers.push(effect_id.to_string());
                            }
                        } else if state
                            .pending_steers
                            .get(effect_id)
                            .is_some_and(|steer| !steer.replaying)
                        {
                            // A Pending receipt is ordinary queue admission, not a joined steer.
                            // The existing queued-answer transcript confirmation remains authoritative.
                            state.pending_steers.remove(effect_id);
                        }
                        self.update_run_state(&task.background_task_id, state)?;
                        Ok((
                            if queued && !answer_send {
                                DispatchOutcome::OutcomeUnknown
                            } else {
                                DispatchOutcome::Result { result_json }
                            },
                            // Broca responses do not carry a host-provider connection epoch.
                            None,
                        ))
                    }
                    Err(err @ (CallError::NotSent(_) | CallError::StaleRouteHandle(_))) => {
                        // Provably never reached Broca: nothing for abort to target, and not a
                        // send a paused run could be resumed with.
                        state
                            .queued_send_ids
                            .retain(|id| id != effect_id && id != &wire_send_id);
                        if state
                            .pending_steers
                            .get(effect_id)
                            .is_some_and(|pending| pending.run_id.is_none() && !pending.replaying)
                        {
                            state.pending_steers.remove(effect_id);
                        }
                        state.last_send = previous_send;
                        state.session_send_scope = previous_session_scope;
                        state.plan = previous_plan;
                        let confirmed_worker_steer = held_payload["runner_outage_steer"] == true
                            && requested_send_delivery(&held_payload) == SendDelivery::Steer
                            && task.task_state.as_deref() == Some("running")
                            && has_confirmed_plan(&state);
                        record_send_refusal(
                            &mut state,
                            effect_id,
                            format!("the send never reached Broca: {err}"),
                        );
                        self.update_run_state(&task.background_task_id, state)?;
                        let outcome = if outage_refused {
                            DispatchOutcome::RunnerNotSent
                        } else if confirmed_worker_steer {
                            DispatchOutcome::SteerTransportNotSent
                        } else {
                            DispatchOutcome::NotSent
                        };
                        Ok((outcome, None))
                    }
                    Err(CallError::OutcomeUnknown(_) | CallError::RouteDead(_)) => {
                        // The send may be queued or running; its identity stays recorded so a
                        // later abort retracts or cancels it by deterministic id.
                        Ok((DispatchOutcome::OutcomeUnknown, None))
                    }
                    // Capability refusal is pre-dispatch and deterministic (subc capability
                    // lanes): terminal executor error, never a retryable transport shape.
                    Err(
                        err @ (CallError::CapabilityUnprovided { .. }
                        | CallError::CapabilityAmbiguous { .. }
                        | CallError::InvalidCapabilityIdentifier { .. }
                        | CallError::DaemonTooOld { .. }),
                    ) => {
                        state.last_send = previous_send;
                        state.session_send_scope = previous_session_scope;
                        record_send_refusal(
                            &mut state,
                            effect_id,
                            format!("capability_refused: {err}"),
                        );
                        self.update_run_state(&task.background_task_id, state)?;
                        Ok((
                            DispatchOutcome::Terminal {
                                error_code: Some("capability_refused".into()),
                                error_json: Some(
                                    json!({"message": format!("capability_refused: {err}")})
                                        .to_string(),
                                ),
                            },
                            None,
                        ))
                    }
                    Err(CallError::Module(body)) => {
                        if state
                            .pending_steers
                            .get(effect_id)
                            .is_some_and(|pending| pending.run_id.is_none() && !pending.replaying)
                        {
                            state.pending_steers.remove(effect_id);
                        }
                        let before = refused_send::BeforeSend {
                            last_send: previous_send.clone(),
                            session_scope: previous_session_scope.clone(),
                            plan: previous_plan.clone(),
                        };
                        if let Some(outcome) = self.keep_refused_send(
                            &task,
                            session,
                            effect_id,
                            refused_retry.as_ref(),
                            earlier_call_open,
                            &body,
                            &mut state,
                            before,
                        )? {
                            return Ok((outcome, None));
                        }
                        self.end_catalog_hold(&task.background_task_id, effect_id)?;
                        if refused_retry.is_some() {
                            self.drop_kept_send(&task, effect_id)?;
                        }
                        // Every account-wait code was kept in the refused-send queue above,
                        // so a refusal reaching here waits only if its outer code allows it;
                        // a final refusal's detail cannot turn it into a wait.
                        if let Some(outcome) = self
                            .defer_account_refusal(
                                effect_id,
                                &body.code,
                                body.detail.as_ref(),
                                self.account_retry_now_ms(),
                                task.model_json
                                    .as_deref()
                                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                                    .and_then(|m| {
                                        m.get("providerID")
                                            .or_else(|| m.get("provider"))
                                            .and_then(Value::as_str)
                                            .map(str::to_owned)
                                    })
                                    .as_deref()
                                    .unwrap_or(""),
                            )
                            .await?
                        {
                            state.queued_send_ids.retain(|id| id != effect_id);
                            // Keep last_send's frozen request for a verbatim retry.
                            self.update_run_state(&task.background_task_id, state)?;
                            return Ok((outcome, None));
                        }
                        // A refused plan wrote nothing. Settle its effect rather than leaving
                        // an ambiguous send for the idle/stall ladder to replay, and restore the
                        // run state the refused admission would have set, so the launcher's one
                        // re-preflight of a stale plan starts clean. Any other plan or fetch
                        // refusal ends the launch by name; nothing is resent without the plan.
                        if let Some(outcome) = plan_fetch_refusal_outcome(carries_plan, &body) {
                            state.last_send = previous_send;
                            state.session_send_scope = previous_session_scope;
                            state.plan = previous_plan;
                            state.scoped_sends = previous_scoped_sends;
                            state.session_send_frame = previous_session_frame;
                            state.queued_send_ids.retain(|id| id != effect_id);
                            let reason = format!("{}: {}", body.code, body.message);
                            record_send_refusal(&mut state, effect_id, reason);
                            self.update_run_state(&task.background_task_id, state)?;
                            return Ok((outcome, None));
                        }
                        if let Some(paused) =
                            RunPausedRefusal::from_error(&body.code, body.detail.as_ref())
                        {
                            state.last_send = previous_send;
                            state.session_send_scope = previous_session_scope;
                            state.queued_send_ids.retain(|id| id != effect_id);
                            let outcome = record_run_paused(
                                &mut state,
                                paused,
                                effect_id,
                                held_payload,
                                auth_waiting,
                            );
                            self.update_run_state(&task.background_task_id, state)?;
                            return Ok((outcome, None));
                        }
                        if let Some(reason) = record_session_open_refusal(
                            &mut state,
                            &body.code,
                            body.detail.as_ref(),
                        ) {
                            state.last_send = previous_send;
                            state.session_send_scope = previous_session_scope;
                            state.queued_send_ids.retain(|id| id != effect_id);
                            record_send_refusal(&mut state, effect_id, reason.clone());
                            self.update_run_state(&task.background_task_id, state)?;
                            return Ok((
                                DispatchOutcome::Terminal {
                                    error_code: Some(body.code.clone()),
                                    error_json: Some(json!({"message": reason}).to_string()),
                                },
                                None,
                            ));
                        }
                        // Broca refused the send (a paused run refuses any new episode), so it
                        // started no run: keep the previous send as the one a resume repeats.
                        state.last_send = previous_send;
                        state.session_send_scope = previous_session_scope;
                        state.plan = previous_plan;
                        let reason = send_refusal_reason(&body);
                        record_send_refusal(&mut state, effect_id, reason.clone());
                        if state.status_run_id().is_none() && state.run_sends.is_empty() {
                            state.permanent_open_refusal = permanent_open_refusal_code(
                                &mapped_module_error(OP_SESSION_SEND, body.clone()),
                            )
                            .map(str::to_owned);
                        }
                        self.update_run_state(&task.background_task_id, state)?;
                        if refused_send::terminal_send_refusal(&body, refused_retry.as_ref()) {
                            return Ok((
                                DispatchOutcome::Terminal {
                                    error_code: Some(body.code),
                                    error_json: Some(
                                        json!({"message":reason,"detail":body.detail}).to_string(),
                                    ),
                                },
                                None,
                            ));
                        }
                        Err(crate::effect_dispatch::DispatchError::Executor(format!(
                            "Broca session.send handler error {reason}"
                        )))
                    }
                    // Backpressure is a pre-dispatch refusal on a unary lane: provably not sent.
                    Err(err @ CallError::SubscriptionBackpressure(_)) => {
                        state.queued_send_ids.retain(|id| id != effect_id);
                        state.last_send = previous_send;
                        state.session_send_scope = previous_session_scope;
                        record_send_refusal(
                            &mut state,
                            effect_id,
                            format!("Broca applied backpressure: {err}"),
                        );
                        self.update_run_state(&task.background_task_id, state)?;
                        Ok((DispatchOutcome::NotSent, None))
                    }
                }
            }
            "abort_session" => {
                use prefrontal_core::effects::store::EffectStore;
                let session = payload
                    .get("target_session_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        crate::effect_dispatch::DispatchError::Executor(
                            "abort_session missing target_session_id".to_string(),
                        )
                    })?;
                let initial_task = self.task_for_session(session)?;
                // Wait for the inbox send to finish before treating an unknown
                // send status as proof that the runner never admitted it.
                let handoff = self
                    .run_state_lock(&inbox_handoff_lock_key(&initial_task.background_task_id))
                    .await;
                let _handoff = handoff.lock().await;
                let state_lock = self.run_state_lock(&initial_task.background_task_id).await;
                let _state_guard = state_lock.lock().await;
                let task = self.task_for_session(session)?;
                let project_root = task_project_root(&self.default_project_root, &task);
                let mut state = parse_run_state(&task);
                state.prune_refused_admissions();
                state.abort_initiated = true;
                self.update_run_state(&task.background_task_id, state.clone())?;

                let deadline = self
                    .store
                    .get_intent(effect_id)
                    .map_err(|error| {
                        crate::effect_dispatch::DispatchError::Store(error.to_string())
                    })?
                    .and_then(|intent| intent.reconcile_deadline);
                let wire = ConsumerAbortWire {
                    consumer: &self.consumer,
                    project_root: &project_root,
                    session,
                };
                let targets = abort_target_state(&state, &payload);
                let budget = Duration::from_millis(
                    deadline
                        .map(|at| at.saturating_sub(now_ms()).clamp(0, 10_000) as u64)
                        .unwrap_or(10_000),
                );
                let aborted = if budget.is_zero() {
                    (DispatchOutcome::Deferred { retry_at: now_ms() }, None)
                } else {
                    match tokio::time::timeout(
                        budget,
                        crate::heap_future::heap_future(|| {
                            abort::abort_session_checkpointed(&wire, session, targets, |targets| {
                                let mut updated = state.clone();
                                updated
                                    .abort_send_targets
                                    .clone_from(&targets.abort_send_targets);
                                updated
                                    .queued_submission_ids
                                    .clone_from(&targets.queued_submission_ids);
                                self.update_run_state(&task.background_task_id, updated)
                            })
                        }),
                    )
                    .await
                    {
                        Ok(result) => result?,
                        Err(_) => (
                            DispatchOutcome::Deferred {
                                retry_at: now_ms() + 1_000,
                            },
                            None,
                        ),
                    }
                };
                // A timeout can interrupt the abort after it saved a target but before
                // it got the runner's stop acknowledgement.
                state = parse_run_state(&self.task_for_session(session)?);
                let aborted = if matches!(aborted.0, DispatchOutcome::Deferred { .. })
                    && deadline.is_some_and(|deadline| now_ms() >= deadline)
                {
                    (
                        DispatchOutcome::Terminal {
                            error_code: Some("cancel_unconfirmed".into()),
                            error_json: Some(
                                json!({"send_ids": state.queued_send_ids}).to_string(),
                            ),
                        },
                        None,
                    )
                } else {
                    aborted
                };
                if matches!(aborted.0, DispatchOutcome::Result { .. }) {
                    use prefrontal_core::effects::store::EffectStore;
                    let target_run = payload["run_id"].as_str();
                    let abandoned: Vec<String> = state
                        .pending_steers
                        .iter()
                        .filter(|(_, steer)| {
                            target_run.is_none() || steer.run_id.as_deref() == target_run
                        })
                        .map(|(id, _)| id.clone())
                        .collect();
                    for id in abandoned {
                        self.store
                            .retire_intent_for_deleted_target(&id, now_ms())
                            .map_err(|error| {
                                crate::effect_dispatch::DispatchError::Store(error.to_string())
                            })?;
                        state.pending_steers.remove(&id);
                        state.pending_answer_ids.retain(|answer| answer != &id);
                    }
                    self.update_run_state(&task.background_task_id, state)?;
                }
                Ok(aborted)
            }
            other => Err(crate::effect_dispatch::DispatchError::Executor(format!(
                "Broca substrate does not support effect type {other}"
            ))),
        }
    }
}

pub fn abort_target_state(state: &LlmRunnerRunState, payload: &Value) -> LlmRunnerRunState {
    if let Some(run_id) = payload["run_id"].as_str() {
        // A terminal account-change cancel must still target the observed run after a restart,
        // even if the session's active-run pointer has since been cleared or replaced.
        LlmRunnerRunState {
            active_run_id: Some(run_id.into()),
            abort_initiated: true,
            ..Default::default()
        }
    } else {
        state.clone()
    }
}

mod abort;
pub use abort::{abort_session_on, AbortWire, ConsumerAbortWire, SendStopTarget};

pub mod call_failure_log;
pub mod credential_refusal;
mod ephemeral_routes;
pub mod full_message;
pub mod oneshot;
pub mod provider_message;
pub use provider_message::{is_account_changed, is_previous_process_ended_unsealed};
mod quota;
pub mod routing_usage;
mod runtime;
mod user_commands;
pub use ephemeral_routes::{EphemeralRoutes, EphemeralSessionRoutes};
#[cfg(test)]
mod account_continue_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod account_limit_tests;
#[cfg(test)]
mod allocation_tests;
#[cfg(test)]
pub mod broca_0_7_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod broca_cache_write_split_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod broca_contract_0811_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod broca_fork_answer_tests;
#[cfg(test)]
mod broca_gateway_run_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod broca_generation_tests;
#[cfg(test)]
mod broca_head_provider_code_tests;
#[cfg(test)]
mod broca_plan_note_writer_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod broca_reply_tags_tests;
#[cfg(any(test, feature = "test-support"))]
#[path = "broca_role_describe_0_3_261_tests.rs"]
pub mod broca_role_describe_0_3_261;
#[cfg(test)]
mod broca_run_provider_code_tests;
#[cfg(test)]
mod broca_run_references_tests;
#[cfg(test)]
mod cache_policy_send_tests;
mod capability_retry;
#[cfg(test)]
mod host_parity_samples_tests;
#[cfg(test)]
mod spend_limit_tests;
pub use capability_retry::{mode3_capability_advertised, refused_capability_field};
#[cfg(test)]
mod broca_provider_fallback_tests;
#[cfg(test)]
mod broca_rich_ui_stamp_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod broca_service_tier_tests;
#[cfg(test)]
mod broca_session_change_tests;
#[cfg(test)]
mod broca_tool_outage_tests;
#[cfg(test)]
mod broca_tool_routes_1128_tests;
#[cfg(test)]
pub mod broca_turn_system_tests;
mod inbox_request;
#[cfg(test)]
mod inbox_steer_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod kimi_limit_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod message_marks_tests;
#[cfg(test)]
mod not_delivered_step2_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod run_awaits_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod send_promote_describe_tests;
#[cfg(test)]
mod session_open_refusal_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod synthetic_host_codes_0848_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod thalamus_describe_retract_tests;

#[cfg(test)]
mod broca_media_tests;
#[cfg(test)]
mod broca_subscribe_flatten_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod control_no_reset_1116_tests;
pub mod ended_run;
mod ended_steer_follow;
#[cfg(test)]
mod reader_checks;
pub use ended_run::EndedRun;
#[cfg(test)]
mod held_calls_status_tests;
pub use ended_steer_follow::{pending_owner_steer_excerpts, STEER_NOT_DELIVERED};
#[cfg(test)]
mod call_times_v1_tests;
pub mod first_send_probe;
#[cfg(any(test, feature = "test-support"))]
#[path = "../../../prefrontal-core-module/tests/support/llm_runner_fixture_contracts.rs"]
pub mod fixture_contracts;
#[cfg(any(test, feature = "test-support"))]
mod fixture_decoders;
#[cfg(any(test, feature = "test-support"))]
pub use fixture_decoders::{
    contract_read_page, decode_run_status_reply_for_test,
    decode_run_status_with_held_calls_for_test, decode_send_reply_for_test,
    page_from_inline_fixture, read_envelope_to_canonical, read_page_from_wire_value,
    read_snapshot_from_wire_value, snapshot_from_inline_fixture, status_snapshot_from_envelope,
    wire_content_to_page_part, wire_content_to_part,
};
#[cfg(test)]
mod mode3_tests;
pub mod observation;
mod output_cut;
#[cfg(any(test, feature = "test-support"))]
pub mod reader_0854_tests;
pub mod refusal_rule;
mod refused_continuation;
pub mod refused_send;
#[cfg(any(test, feature = "test-support"))]
pub mod runner_length_refusal_tests;
#[cfg(test)]
mod runner_upgrade_tests;
#[cfg(test)]
mod tool_input_delta_v1_tests;
#[cfg(test)]
mod tool_name_1118_tests;

mod admission_refusal;
#[cfg(any(test, feature = "test-support"))]
pub mod admission_reports_tests;
mod owner_pause;
pub use owner_pause::settle_paused_prompt_from_run_record;
mod permission_follow_up;
#[cfg(any(test, feature = "test-support"))]
pub mod run_error_cause_tests;
mod send_confirmation;
pub mod send_delivery;
mod send_evidence;
pub mod send_policy;
#[cfg(test)]
mod send_promote_v2_tests;
mod send_reply;
pub use send_reply::LlmRunnerSendCorrelation;
pub(crate) mod send_restart;
#[cfg(any(test, feature = "test-support"))]
pub mod send_terminal_0853_tests;
mod send_wait;
pub mod session_pictures;
pub use send_wait::{LlmRunnerSendFollow, RunnerSendWait};
pub mod service_tier;
pub mod session_retention;
mod steer_revival;
pub mod stream;
mod stream_cut;
mod worker_cache;
pub mod worker_catalog;
pub mod worker_plan_refresh;

pub use output_cut::LENGTH_FINISH;
pub use output_cut::{finish_reason_of, run_cut_at_output_limit};
#[cfg(test)]
pub use output_cut::{result_cut_at_output_limit, status_cut_at_output_limit};
pub(crate) use quota::provider_code_for_notice;
#[cfg(any(test, feature = "test-support"))]
pub use quota::{
    billing_exhausted_xai_account_error, billing_exhausted_xai_no_account_error,
    code_assist_account_limit_error, legacy_insufficient_quota_error,
};
pub use quota::{
    broca_quota_exhaustion, describe_broca_run_error, is_billing_wall_code, pool_key_wall,
    provider_billing_wall_update, record_short_call_terminal_wall, BrocaQuotaExhaustion,
    BILLING_EXHAUSTED,
};
#[cfg(test)]
pub use routing_usage::broca_run_usage_facts;
pub use routing_usage::spawn_broca_run_generation;
pub use stream::broca_stream_runtime;
#[cfg(any(test, feature = "test-support"))]
pub use stream::ResumableSubscription;
pub use stream::{DrainedSubscription, StreamEvents};
pub use stream_cut::{broca_stream_cut, is_response_deadline};

pub use runtime::{llm_runner_consumer_runtime_items, llm_runner_consumer_runtime_methods};

#[cfg(test)]
mod transcript_page_tests;

async fn send_short_with<F, Fut>(
    mut params: Value,
    policy: crate::short_model_calls::ShortModelCall,
    mut send: F,
) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError>
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<LlmRunnerSendResponse, LlmRunnerConsumerError>>,
{
    let result = send(params.clone()).await;
    if let Some(fallback) = result
        .as_ref()
        .err()
        .and_then(|error| short_variant_fallback(error, &params))
    {
        log_short_variant_fallback_once(policy.lane, &params, fallback.as_deref());
        let model = params["model"]
            .as_object_mut()
            .expect("refusal matched a model");
        model.remove("variant");
        if let Some(variant) = fallback {
            model.insert("variant".into(), variant.into());
        }
        return send(params).await;
    }
    result
}

fn short_variant_fallback(
    error: &LlmRunnerConsumerError,
    params: &Value,
) -> Option<Option<String>> {
    let LlmRunnerConsumerError::Module {
        method,
        code,
        detail,
        ..
    } = error
    else {
        return None;
    };
    if method != OP_SESSION_SEND {
        return None;
    }
    let provider = params["model"]["provider"].as_str()?;
    let model = params["model"]["model"].as_str()?;
    let variant = params["model"]["variant"].as_str()?;
    let catalog_model = format!("{provider}/{model}");
    if code == "variant_unsupported" {
        let detail = detail.as_ref()?;
        if detail["model"].as_str()? != catalog_model || detail["variant"].as_str()? != variant {
            return None;
        }
        let defined = detail["defined"].as_array()?;
        let levels = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];
        let requested = levels.iter().position(|level| *level == variant)?;
        // A strictly lower level only: the refused variant may itself be listed as
        // defined (the model defines it but its route has no tier for it), and sending
        // it again would repeat the final refusal byte for byte.
        let fallback = levels[..requested]
            .iter()
            .rev()
            .find(|level| defined.iter().any(|value| value.as_str() == Some(**level)))
            .map(|level| (*level).to_string());
        return Some(fallback);
    }
    None
}

fn log_short_variant_fallback_once(lane: &str, params: &Value, fallback: Option<&str>) {
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    let key = format!(
        "{lane}:{}/{}",
        params["model"]["provider"], params["model"]["model"]
    );
    if SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(key)
    {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN {lane}: Broca catalog rejected {}; retrying once with variant={}",
            params["model"],
            fallback.unwrap_or("<omitted>")
        );
    }
}

#[cfg(test)]
mod short_variant_tests;

/// Capability groups from an `llm-runner/v1` description. Empty when that
/// major is absent, including when the reply lists groups under another major.
pub fn advertised_groups_of(reply: &Value) -> Vec<Value> {
    if !reply["majors"].as_array().is_some_and(|majors| {
        majors
            .iter()
            .any(|major| major["version"] == "llm-runner/v1")
    }) {
        return Vec::new();
    }
    reply["capabilities"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// Steering groups a cached role description advertises. An unread description
/// advertises neither, so no inbox claim is made until the reply has been read.
pub fn inbox_runner_capabilities_of(description: Option<&Value>) -> Value {
    let advertised = |group: &str| {
        description.is_some_and(|reply| {
            reply["majors"].as_array().is_some_and(|majors| {
                majors
                    .iter()
                    .any(|major| major["version"] == "llm-runner/v1")
            }) && reply["capabilities"]
                .as_array()
                .is_some_and(|groups| groups.iter().any(|name| name == group))
        })
    };
    json!({
        "steer": advertised("steer"),
        "delivery_order": advertised(cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER),
    })
}

pub fn describe_advertises_step_boundary_cancel(reply: &Value) -> bool {
    // Older runners silently ignore unknown cancel parameters. Only the explicit
    // llm-runner/v1 run_cancel group grants step-boundary cancellation.
    reply
        .get("run_cancel")
        .and_then(|group| group.get("at"))
        .and_then(Value::as_array)
        .is_some_and(|values| {
            values
                .iter()
                .any(|value| value.as_str() == Some("step_boundary"))
        })
}

pub fn safe_stop_params(run_id: &str, supports_boundary: bool) -> Value {
    let mut params = json!({"run_id": run_id});
    if supports_boundary {
        params["at"] = json!("step_boundary");
    }
    params
}

pub mod service_items;

#[path = "service.rs"]
pub mod llm_runner_service;
