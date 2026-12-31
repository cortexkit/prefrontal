//! Transport ownership for the llm_runner/Broca subscription plane.
//!
//! The hub owns only connection reuse, `session.subscribe` lifetime, reconnects,
//! frame receipt, and frame decoding. Registered consumers receive decoded values,
//! never a stream handle. Task eligibility, task-row reads, and lifecycle ingestion
//! remain in the residual-core task-lifecycle consumer.

use prefrontal_core::held_memory::{HeldBytes, TryHold};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub use crate::catalog_follower::connection;
pub mod read_access;
#[cfg(test)]
mod reopen_tests;
mod retry;

use self::read_access::RunnerHeadReadAccess;
use self::retry::{RefusalRetries, RetryPolicy};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::ErrorBody;
use tokio::sync::Mutex as AsyncMutex;

use crate::llm_runner_consumer::{
    parse_subscription_event, run_outcome_report, BrocaUsage, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerDisplayEvent, LlmRunnerRunOutcome, LlmRunnerStreamCursor,
    LlmRunnerSubscribeFrom, LlmRunnerSubscriptionEvent,
};
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::CanonicalEvent;

/// Log a run outcome an operator must act on or check (an interrupted run's tool calls in
/// doubt, a pause waiting on credentials, a cancel another caller issued).
fn report_run_outcome(session_id: &str, outcome: &LlmRunnerRunOutcome) {
    if let Some(report) = run_outcome_report(outcome) {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: Broca session {session_id}: {report}");
    }
}

const LLM_RUNNER_SUBSCRIPTION_BACKOFF_BASE_MS: u64 = 200;
/// Cap while the runner can't be reached or the subscribe call fails. The
/// runner is usually restarting, and the stream should resume soon after it is
/// back.
const LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS: u64 = 3_000;
/// Cap while the runner accepts the subscription and then ends it before it
/// serves anything new. Reconnecting quickly can't help, and each attempt makes
/// the runner replay its in-flight controls into core.
const LLM_RUNNER_SUBSCRIPTION_CLOSED_MAX_MS: u64 = 60_000;
/// Cap for runner faults that end an established stream with a transient error.
const LLM_RUNNER_SUBSCRIPTION_TRANSIENT_MAX_MS: u64 = 30_000;
/// How long a subscription must stay open before its close counts as a fresh
/// outage rather than one more failed attempt.
const LLM_RUNNER_SUBSCRIPTION_HEALTHY: Duration = Duration::from_secs(10);

/// Retry state for one session's Broca subscription.
///
/// The delay doubles per failed attempt up to the cap and carries -20%..+20%
/// jitter, so sessions dropped together do not resubscribe in lockstep. It
/// returns to the base only after a subscription actually served the session
/// without a transient error, or stayed open for the healthy interval.
/// A successful `session.subscribe` alone is not that evidence: Broca can accept
/// the call and close the stream at once, and resetting on acceptance would
/// retry at the base delay forever.
#[derive(Debug, Default)]
pub struct SubscriptionRetries {
    failures: u32,
    refusal: RefusalRetries,
}

impl SubscriptionRetries {
    /// Delay a failed store operation while processing a frame on an open stream.
    pub fn next_frame_retry_delay(&mut self) -> Duration {
        self.next_delay(
            subscription_retry_jitter(),
            LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS,
        )
    }

    /// Record that an established subscription closed after `open_for`.
    /// `progressed` is true when it delivered a control frame that advanced the
    /// resume cursor. Return the retry cap for the stream's terminal result.
    fn closed(
        &mut self,
        progressed: bool,
        open_for: Duration,
        outcome: &Result<(), subc_client_rs::CallError>,
    ) -> u64 {
        let transient = matches!(outcome, Err(subc_client_rs::CallError::Module(body)) if body.code == "transient");
        // A runner can replay controls before failing each attempt. Those frames
        // do not establish recovery from a transient fault; a healthy lifetime does.
        if (progressed && !transient) || open_for >= LLM_RUNNER_SUBSCRIPTION_HEALTHY {
            *self = Self::default();
        }
        if transient {
            LLM_RUNNER_SUBSCRIPTION_TRANSIENT_MAX_MS
        } else {
            LLM_RUNNER_SUBSCRIPTION_CLOSED_MAX_MS
        }
    }

    /// Count one more failed attempt and return the delay before the next one.
    /// `jitter` is a value in 0..=100 that scales the delay from 80% to 120%,
    /// and `max_ms` caps the delay before jitter.
    fn next_delay(&mut self, jitter: u64, max_ms: u64) -> Duration {
        self.failures = self.failures.saturating_add(1);
        let shift = self.failures.saturating_sub(1).min(9);
        let delay_ms =
            (LLM_RUNNER_SUBSCRIPTION_BACKOFF_BASE_MS.saturating_mul(1u64 << shift)).min(max_ms);
        Duration::from_millis(delay_ms * (200 + jitter.min(100)) / 250)
    }
}

fn subscription_retry_jitter() -> u64 {
    u64::from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos()
            % 101,
    )
}

pub type SubscriptionFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

#[derive(Default)]
struct SubscriptionResume {
    cursor: Option<LlmRunnerStreamCursor>,
    reconcile_worker: bool,
    replay_required: bool,
    recovery_from: Option<LlmRunnerSubscribeFrom>,
    retries: SubscriptionRetries,
}

/// A scoped session whose owner persists control effects before advancing its opaque cursor.
/// The hub still owns draining, cancellation and reconnect backoff for these sessions.
/// Without a cursor, the owner opens live before reconciling the session's current state.
pub trait HeadSubscriptionStream: Send + Sync {
    fn set_eligible(&self, eligible: bool);
    fn flush(&self, force: bool) -> Result<(), String>;
    fn flush_after(&self) -> Option<Duration>;
    fn cursor(&self) -> Result<Option<serde_json::Value>, String>;
    /// Drop and persist away the stored cursor after the runner refused it as an
    /// attach point it doesn't hold, so the next open follows the head live.
    fn forget_cursor(&self) -> Result<(), String>;
    fn read_access_refused(&self);
    fn read_access_succeeded(&self);
    /// The runner says that this chat has moved to another program.
    fn chat_left(&self) {}
    fn request_head_refresh(&self) {}
    fn head_refresh_requested(&self) -> SubscriptionFuture<'_> {
        Box::pin(std::future::pending())
    }
    fn refresh_head(&self) -> SubscriptionFuture<'_> {
        Box::pin(async {})
    }
    /// Capture the current scope before opening, then wait for a new live scope
    /// for the same binding if the attempt is refused.
    fn scope_retry_wake(&self) -> SubscriptionFuture<'_> {
        Box::pin(std::future::pending())
    }
    fn open<'a>(
        &'a self,
        cursor: Option<serde_json::Value>,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        crate::llm_runner_consumer::DrainedSubscription,
                        subc_protocol::ErrorBody,
                    >,
                > + Send
                + 'a,
        >,
    >;
    fn ingest<'a>(
        &'a self,
        event: cortexkit_role_llm_runner::subscribe::SubscribeEvent,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
}

/// Whether a runner closed a subscription because it doesn't hold the attach
/// point it was given. The runner contract refuses an unknown attach point
/// with `invalid_params` naming `from`. From runner contract 0.8.11, a cursor
/// the runner no longer holds (expired, or minted before it restored its
/// store) is refused `cursor_expired`. Either way, retrying the same cursor
/// can never succeed.
pub fn refuses_attach_point(body: &ErrorBody) -> bool {
    refused_attach_point(&body.code, &body.message, body.detail.as_ref())
}

fn refused_attach_point(code: &str, message: &str, detail: Option<&Value>) -> bool {
    let names_from = detail
        .as_ref()
        .and_then(|detail| detail.get("field"))
        .and_then(Value::as_str)
        == Some("from")
        // Thalamus's runners name the field only in the message.
        || message.contains("from");
    code == "cursor_expired" || (code == "invalid_params" && names_from)
}

fn forget_refused_head_cursor(head: &dyn HeadSubscriptionStream, session_id: &str) {
    if let Err(error) = head.forget_cursor() {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: couldn't clear the refused stream position for {session_id}: {error}");
    }
}

/// Whether a stream closed because the runner refused the position it was
/// opened from. Such a refusal comes before any frame, so a stream that
/// delivered controls ended for some other reason.
fn refused_resume_point(closed: &Result<(), subc_client_rs::CallError>, progressed: bool) -> bool {
    !progressed
        && matches!(closed, Err(subc_client_rs::CallError::Module(body))
            if refuses_attach_point(body))
}

#[cfg(test)]
mod refused_resume_point_tests {
    use super::{refused_resume_point, refuses_attach_point};
    use serde_json::json;
    use subc_client_rs::CallError;
    use subc_protocol::ErrorBody;

    #[test]
    fn only_a_refused_from_or_an_expired_cursor_is_an_unknown_attach_point() {
        let named = ErrorBody {
            code: "invalid_params".into(),
            message: "unknown attach point".into(),
            detail: Some(json!({"field":"from"})),
        };
        assert!(refuses_attach_point(&named));
        // THALAMUS's runner names the field only in its message.
        assert!(refuses_attach_point(&ErrorBody::new(
            "invalid_params",
            "invalid or unsupported parameter from"
        )));
        let other_field = ErrorBody {
            code: "invalid_params".into(),
            message: "bad limits".into(),
            detail: Some(json!({"field":"limits"})),
        };
        assert!(!refuses_attach_point(&other_field));
        // Runner contract 0.8.11's code for a cursor the runner no longer holds.
        assert!(refuses_attach_point(&ErrorBody::new(
            "cursor_expired",
            "cursor predates the store restore"
        )));
        assert!(!refuses_attach_point(&ErrorBody::new(
            "runner_unavailable",
            "restarting, retry from the cursor"
        )));
    }

    fn module(code: &str, message: &str) -> Result<(), CallError> {
        Err(CallError::Module(ErrorBody::new(code, message)))
    }

    #[test]
    fn only_a_frameless_attach_point_refusal_forgets_the_cursor() {
        // The exact close reason a restored runner can send.
        let thalamus = module("invalid_params", "invalid or unsupported parameter from");
        assert!(refused_resume_point(&thalamus, false));
        assert!(refused_resume_point(
            &module("cursor_expired", "cursor predates the store restore"),
            false
        ));
        // A stream that delivered controls ended for another reason.
        assert!(!refused_resume_point(&thalamus, true));
        assert!(!refused_resume_point(
            &module("invalid_params", "bad limits"),
            false
        ));
        assert!(!refused_resume_point(
            &module("module_reloading", "restarting"),
            false
        ));
        assert!(!refused_resume_point(&Ok(()), false));
    }
}

/// Task-lifecycle context looked up by the registered residual-core consumer.
///
/// The hub needs only subscription routing and the abort bit used to preserve
/// the existing decoded terminal classification. It does not own the task row
/// from which these values are derived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionContext {
    pub project_root: PathBuf,
    pub abort_initiated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscriptionEligibility<T> {
    Ready(T),
    Ineligible,
    Unknown(String),
}

/// Narrow decoded-frame contract for a subscription owner.
///
/// Registration deliberately exposes no `Subscription`, store, eligibility tracker, or
/// manager handle. A consumer can decide whether a session remains eligible and
/// receive decoded values, but cannot bypass hub transport ordering or control
/// the Broca stream directly.
pub trait SubscriptionConsumer: Send + Sync {
    /// `project_root` is the root the stream was opened with, when the caller has it. It
    /// is fixed at launch, so a consumer given it need not look it up for each frame.
    fn observe_control(
        &self,
        _session: &str,
        _project_root: Option<&std::path::Path>,
        _event: &LlmRunnerSubscriptionEvent,
    ) {
    }

    fn subscription_disconnected(&self, _session: &str) {}

    #[cfg(any(test, feature = "test-support"))]
    fn worker_subscription_queued_for_test(&self) {}

    fn head_stream(&self) -> Option<&dyn HeadSubscriptionStream> {
        None
    }

    fn subscription_context(
        &self,
        session_id: &str,
    ) -> SubscriptionEligibility<SubscriptionContext>;

    /// Whether an open stream may take its next control frame, with the task's current
    /// abort flag. The stream already holds the launch-time routing from
    /// [`Self::subscription_context`], so a consumer can answer this from the values that
    /// change while the stream is open.
    fn subscription_frame_eligibility(&self, session_id: &str) -> SubscriptionEligibility<bool> {
        match self.subscription_context(session_id) {
            SubscriptionEligibility::Ready(context) => {
                SubscriptionEligibility::Ready(context.abort_initiated)
            }
            SubscriptionEligibility::Ineligible => SubscriptionEligibility::Ineligible,
            SubscriptionEligibility::Unknown(error) => SubscriptionEligibility::Unknown(error),
        }
    }

    fn consume_display(&self, session_id: &str, display: LlmRunnerDisplayEvent);

    fn flush_display(&self, session_id: &str);

    /// Persist run identity before session events can make the task eligible for completion.
    fn reconcile_run<'a>(
        &'a self,
        session_id: &'a str,
        event: &'a LlmRunnerSubscriptionEvent,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>;

    fn observe_run(
        &self,
        session_id: &str,
        run_id: Option<&str>,
        observation: HarnessRunObservation,
    );

    /// A terminal run's usage. `run_id` is the run the terminal unit names, when it names one.
    fn record_usage<'a>(
        &'a self,
        session_id: &'a str,
        run_id: Option<&'a str>,
        usage: BrocaUsage,
    ) -> SubscriptionFuture<'a>;

    fn ingest_canonical<'a>(&'a self, event: CanonicalEvent) -> SubscriptionFuture<'a>;

    /// Observe the named terminal run after semantic completion handling has had
    /// a chance to record a more specific outcome, such as a contract failure.
    fn finished_run(
        &self,
        _session: &str,
        _run: Option<&str>,
        _observation: Option<HarnessRunObservation>,
    ) {
    }

    fn reattach_display(&self, session_id: &str);
}

pub fn observe_subscription_run(
    consumer: &dyn SubscriptionConsumer,
    session_id: &str,
    event: &LlmRunnerSubscriptionEvent,
) {
    if let Some(observation) = event.run_observation {
        consumer.observe_run(session_id, event.run_id.as_deref(), observation);
    }
}

pub async fn ingest_subscription_control(
    consumer: &dyn SubscriptionConsumer,
    session_id: &str,
    event: LlmRunnerSubscriptionEvent,
) -> Option<LlmRunnerStreamCursor> {
    ingest_subscription_control_at(consumer, session_id, None, event).await
}

/// [`ingest_subscription_control`] for a stream that knows the project root it was
/// opened with.
pub async fn ingest_subscription_control_at(
    consumer: &dyn SubscriptionConsumer,
    session_id: &str,
    project_root: Option<&std::path::Path>,
    mut event: LlmRunnerSubscriptionEvent,
) -> Option<LlmRunnerStreamCursor> {
    consumer.observe_control(session_id, project_root, &event);
    if let Some(display) = event.display.take() {
        consumer.consume_display(session_id, display);
    }
    if event.display_flush {
        consumer.flush_display(session_id);
    }
    if let Some(outcome) = event.run_outcome.as_ref() {
        report_run_outcome(session_id, outcome);
    }
    let current_run = consumer.reconcile_run(session_id, &event).await;
    if current_run {
        observe_subscription_run(consumer, session_id, &event);
    }
    if let Some(usage) = event.run_usage {
        consumer
            .record_usage(session_id, event.run_id.as_deref(), usage)
            .await;
    }
    if current_run {
        for canonical in event.events {
            consumer.ingest_canonical(canonical).await;
        }
    }
    consumer.finished_run(session_id, event.run_id.as_deref(), event.run_observation);
    event.cursor
}

async fn reconcile_worker_after_cursor_reset(
    runner: &LlmRunnerConsumer,
    consumer: &dyn SubscriptionConsumer,
    session_id: &str,
    context: &SubscriptionContext,
) -> Result<(), LlmRunnerConsumerError> {
    let status = crate::bus::broca_run_events::read_as(
        "subscription_reset",
        runner.status_snapshot(&context.project_root, session_id, None),
    )
    .await?;
    let vault_end = status.state
        == Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Error)
        && status.step.is_none()
        && status.error.as_ref().is_some_and(|error| {
            crate::llm_runner_consumer::refusal_rule::vault_admission_error(
                error,
                status.usage.as_ref(),
            )
        });
    let event = LlmRunnerSubscriptionEvent {
        run_start: false,
        tool_result_id: None,
        step_started: false,
        status_changed: false,
        run_started: None,
        session_refresh_failed: None,
        tool_changed: None,
        cursor: None,
        events: vec![CanonicalEvent::SessionStatus {
            session_id: session_id.into(),
            status: crate::llm_runner_consumer::map_status_snapshot(
                &status,
                context.abort_initiated,
            ),
        }],
        run_observation: status
            .state
            .map(crate::harness_attach::map_llm_runner_lineage),
        run_outcome: vault_end.then(|| crate::llm_runner_consumer::LlmRunnerRunOutcome {
            run_id: status.run_id.clone(),
            state: crate::llm_runner_consumer::LlmRunnerLineageRunState::Error,
            cancel_origin: None,
            indeterminate_tool_calls: None,
            pause_reason: None,
            spend_limit: None,
        }),
        run_usage: None,
        run_id: status.run_id,
        display: None,
        display_flush: false,
    };
    ingest_subscription_control_at(consumer, session_id, Some(&context.project_root), event).await;
    Ok(())
}

fn declares_head_cursor_recovery(description: &Value) -> bool {
    let Some(major) = description["majors"].as_array().and_then(|majors| {
        majors
            .iter()
            .find(|major| major["version"] == "llm-runner/v1")
    }) else {
        return false;
    };
    let declares_op = |op| {
        major["ops"]
            .as_array()
            .is_some_and(|ops| ops.iter().any(|candidate| candidate == op))
    };
    let declares_group = |group| {
        description["capabilities"]
            .as_array()
            .is_some_and(|groups| groups.iter().any(|candidate| candidate == group))
    };
    declares_op("session.head")
        && declares_op("session.subscribe")
        && declares_group("transcript_reads")
        && declares_group("streaming")
}

/// A head read and a subscribe strictly after it close the status/attach race. Runners
/// that do not declare the head/subscribe ops and transcript_reads/streaming groups keep
/// the older live attach and status reconciliation.
async fn worker_reset_from_head(
    runner: &LlmRunnerConsumer,
    project_root: &std::path::Path,
    session_id: &str,
) -> Result<Option<LlmRunnerSubscribeFrom>, LlmRunnerConsumerError> {
    let description = runner
        .role_description_result(runner.connection_epoch())
        .await
        .map_err(LlmRunnerConsumerError::Message)?;
    if !declares_head_cursor_recovery(&description) {
        return Ok(None);
    }
    let head = runner.session_head(project_root, session_id).await?;
    Ok(Some(
        head.get("head")
            .filter(|head| !head.is_null())
            .cloned()
            .map(LlmRunnerSubscribeFrom::AfterHead)
            .unwrap_or(LlmRunnerSubscribeFrom::Start),
    ))
}

struct LlmRunnerSubscriptionTask {
    handle: tokio::task::JoinHandle<()>,
    abort_on_drop: bool,
    // The task owns its consumer. A strong copy here would form a cycle when the
    // task-lifecycle consumer contains a runtime clone sharing this hub's map.
    consumer: std::sync::Weak<dyn SubscriptionConsumer>,
}

struct HeadSubscriptionFlushGuard(Arc<dyn SubscriptionConsumer>, String);

struct SubscriptionRegistration<'a>(&'a SubscriptionHub, &'a str, tokio::task::Id);

impl Drop for SubscriptionRegistration<'_> {
    fn drop(&mut self) {
        self.0.finish_subscription(self.1, self.2);
    }
}

impl Drop for HeadSubscriptionFlushGuard {
    fn drop(&mut self) {
        self.0.subscription_disconnected(&self.1);
        // Tokio cancels the future on runtime shutdown, even if another owner retains the consumer.
        if let Some(head) = self.0.head_stream() {
            if head.flush(true).is_err() {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: couldn't save a runner head's stream position; it resumes from the last saved one");
            }
        }
    }
}

impl LlmRunnerSubscriptionTask {
    fn disarm(mut self) {
        self.abort_on_drop = false;
    }
}

impl Drop for LlmRunnerSubscriptionTask {
    fn drop(&mut self) {
        if self.abort_on_drop {
            if let Some(consumer) = self.consumer.upgrade() {
                if let Some(head) = consumer.head_stream() {
                    head.set_eligible(false);
                    if head.flush(true).is_err() {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: couldn't save a runner head's stream position; it resumes from the last saved one");
                    }
                }
            }
            self.handle.abort();
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SubscriptionFrameContext<T> {
    Display,
    Ignored,
    Ready(T),
    Unknown(String),
    Stop,
}

#[derive(Deserialize)]
struct SubscriptionFrameKind<'a> {
    #[serde(borrow)]
    kind: &'a str,
}

/// Why a frame could not be decoded, for a log line. Frames carry a session's messages, so
/// a JSON error, which quotes its input, is reduced to its place.
fn decode_failure(error: &LlmRunnerConsumerError) -> String {
    match error {
        LlmRunnerConsumerError::Json(error) => prefrontal_core::json_error_place(error),
        other => other.to_string(),
    }
}

#[test]
fn a_frame_that_does_not_decode_leaves_its_words_out_of_the_log() {
    let error = parse_subscription_event("session", br#"{"kind":["marker words"]}"#, false)
        .err()
        .expect("a frame whose kind is a list");
    let quoted = parse_subscription_event("session", br#""marker words""#, false)
        .err()
        .expect("a frame that is a string");
    assert!(quoted.to_string().contains("marker words"), "{quoted}");
    for error in [error, quoted] {
        let line = decode_failure(&error);
        assert!(line.contains("error at line 1 column "), "{line}");
        assert!(!line.contains("marker"), "{line}");
    }
}

pub fn subscription_frame_context<T>(
    bytes: &[u8],
    load_context: impl FnOnce() -> SubscriptionEligibility<T>,
) -> Result<SubscriptionFrameContext<T>, LlmRunnerConsumerError> {
    let frame: SubscriptionFrameKind<'_> =
        serde_json::from_slice(bytes).map_err(LlmRunnerConsumerError::Json)?;
    if frame.kind == "display" {
        return Ok(SubscriptionFrameContext::Display);
    }
    if frame.kind != "control" {
        return Ok(SubscriptionFrameContext::Ignored);
    }
    Ok(match load_context() {
        SubscriptionEligibility::Ready(context) => SubscriptionFrameContext::Ready(context),
        SubscriptionEligibility::Ineligible => SubscriptionFrameContext::Stop,
        SubscriptionEligibility::Unknown(error) => SubscriptionFrameContext::Unknown(error),
    })
}

#[test]
fn control_no_reset_1116_all_captures_keep_control_context_routing() {
    for (name, before, after) in crate::llm_runner_consumer::control_no_reset_1116_tests::CAPTURES {
        for bytes in [before, after] {
            let context =
                subscription_frame_context(bytes.as_bytes(), || SubscriptionEligibility::Ready(()))
                    .unwrap();
            assert_eq!(context, SubscriptionFrameContext::Ready(()), "{name}");
        }
    }
}

#[test]
fn broca_run_awaits_display_frames_never_request_control_context() {
    use crate::broca_run_awaits_samples as samples;

    let mut checked = 0;
    for name in samples::json_names() {
        if !name.contains("subscribe") || samples::body(&name)["kind"] != "display" {
            continue;
        }
        let context = subscription_frame_context::<()>(&samples::bytes(&name), || {
            panic!("{name}: display must not request worker lifecycle context")
        })
        .unwrap();
        assert_eq!(context, SubscriptionFrameContext::Display, "{name}");
        checked += 1;
    }
    assert_eq!(
        checked, 5,
        "retry, clearing, past-floor, and unknown-vocabulary display frames"
    );
}

/// The separately owned llm_runner/Broca transport component.
///
/// Its fields are exhaustively transport-scoped: connection reuse,
/// subscription task cancellation, and reconnect observability. The hub has no
/// task state, task-row handle, eligibility state, or lifecycle lock.
#[derive(Clone)]
pub struct SubscriptionHub {
    primary: connection::Primary,
    connection_file: PathBuf,
    catalog_consumer: Option<crate::catalog_follower::CatalogSlot>,
    runners: Arc<
        AsyncMutex<
            HashMap<prefrontal_core::manager::substrate::WorkerPlacement, Arc<LlmRunnerConsumer>>,
        >,
    >,
    subscriptions: Arc<Mutex<HashMap<String, LlmRunnerSubscriptionTask>>>,
    resubscribe_count: Arc<AtomicU64>,
    #[cfg(any(test, feature = "test-support"))]
    retry_delays: Arc<Mutex<Vec<Duration>>>,
    head_read_access: Arc<Mutex<HashMap<[String; 5], Arc<RunnerHeadReadAccess>>>>,
    /// Registered project ids for Broca binds, shared across reconnects.
    broca_project_ids: Option<crate::llm_runner_consumer::BrocaProjectIds>,
    worker_store: Option<Arc<prefrontal_core_store::AlfonsoCoreStore>>,
}

impl SubscriptionHub {
    fn live_runners(&self) -> Vec<Arc<LlmRunnerConsumer>> {
        let runners = self
            .runners
            .try_hold(prefrontal_core::held_memory::LOCK_WAIT, |runners| {
                runners.values().cloned().collect::<Vec<_>>()
            });
        runners.unwrap_or_default()
    }

    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        // The runners are shared, so their own locks are taken one after another
        // once the map is free again.
        report.nested(
            "runner.consumers",
            &self.runners,
            |runners, _| (0, runners.values().cloned().collect::<Vec<_>>()),
            |_, _| 0,
        );
        for runner in self.live_runners() {
            runner.held_memory(report);
        }
        report.measured(
            "subscriptions.tasks",
            &self.subscriptions,
            |tasks, meter| {
                let each = std::mem::size_of::<(String, LlmRunnerSubscriptionTask)>();
                let names: usize = tasks.keys().map(|name| name.held_bytes(meter)).sum();
                (tasks.len(), names + tasks.len() * each)
            },
        );
        report.measured(
            "subscriptions.read_access",
            &self.head_read_access,
            |access, meter| {
                let names: usize = access.keys().map(|key| key.held_bytes(meter)).sum();
                // Each entry shares one allocation with a watch channel inside.
                (access.len(), names * 2 + access.len() * 512)
            },
        );
    }
}

impl SubscriptionHub {
    pub fn with_catalog_consumer(mut self, consumer: crate::catalog_follower::CatalogSlot) -> Self {
        self.catalog_consumer = Some(consumer);
        self
    }

    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            primary: connection::Primary::for_path(&connection_file),
            connection_file,
            catalog_consumer: None,
            runners: Default::default(),
            subscriptions: Arc::new(Mutex::new(HashMap::new())),
            resubscribe_count: Arc::new(AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-support"))]
            retry_delays: Default::default(),
            head_read_access: Default::default(),
            broca_project_ids: None,
            worker_store: None,
        }
    }

    pub fn runner_head_read_access(
        &self,
        agent: &str,
        runner: &str,
        harness: &str,
        session: &str,
        root: &str,
    ) -> Arc<RunnerHeadReadAccess> {
        let key = [agent, runner, harness, session, root].map(str::to_owned);
        self.head_read_access
            .lock()
            .expect("runner head read access poisoned")
            .entry(key)
            .or_insert_with(|| Arc::new(RunnerHeadReadAccess::new(agent, runner, session)))
            .clone()
    }

    pub fn retain_runner_head_read_access<'a>(&self, live: impl IntoIterator<Item = [&'a str; 5]>) {
        let live: HashSet<_> = live.into_iter().collect();
        self.head_read_access
            .lock()
            .expect("runner head read access poisoned")
            .retain(|key, access| {
                // Keep the refusal state shared across plan changes and while a
                // port is in flight, even before its new binding becomes eligible.
                live.contains(&key.each_ref().map(String::as_str)) || Arc::strong_count(access) > 1
            });
    }

    /// Carry each project root's registered project id on the Broca binds of
    /// every consumer this hub connects.
    pub fn with_broca_project_ids(
        mut self,
        project_ids: crate::llm_runner_consumer::BrocaProjectIds,
    ) -> Self {
        self.broca_project_ids = Some(project_ids);
        self
    }

    pub fn with_worker_store(
        mut self,
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    ) -> Self {
        self.worker_store = Some(store);
        self
    }

    /// Register the residual task-lifecycle consumer for one active session.
    ///
    /// The spawned task retains the consumer only for its subscription lifetime;
    /// removing the registration cancels the wire subscription through the
    /// existing task-drop behavior.
    pub fn ensure_task_lifecycle_subscription(
        &self,
        session_id: &str,
        consumer: Arc<dyn SubscriptionConsumer>,
    ) {
        let mut subscriptions = self
            .subscriptions
            .lock()
            .expect("llm_runner_subscriptions poisoned");
        if subscriptions.contains_key(session_id) {
            return;
        }
        let hub = self.clone();
        let session_id = session_id.to_string();
        let spawned_session_id = session_id.clone();
        let task_consumer = consumer.clone();
        let handle = tokio::spawn(async move {
            hub.run_subscription(spawned_session_id, task_consumer)
                .await;
        });
        subscriptions.insert(
            session_id,
            LlmRunnerSubscriptionTask {
                handle,
                abort_on_drop: true,
                consumer: Arc::downgrade(&consumer),
            },
        );
    }

    pub fn stop_subscription(&self, session_id: &str) {
        self.subscriptions
            .lock()
            .expect("llm_runner_subscriptions poisoned")
            .remove(session_id);
    }

    pub fn retain_runner_head_subscriptions(&self, live: &std::collections::HashSet<String>) {
        self.subscriptions
            .lock()
            .expect("subscription tasks poisoned")
            .retain(|key, task| {
                if !key.starts_with("runner-head:") {
                    return true;
                }
                let eligible = live.contains(key);
                if let Some(consumer) = task.consumer.upgrade() {
                    if let Some(head) = consumer.head_stream() {
                        head.set_eligible(eligible);
                    }
                }
                eligible
            });
    }

    #[cfg(any(test, feature = "test-support"))]
    // A restart test must await cancellation so the old subscription releases its store lease.
    pub async fn stop_subscription_and_wait(&self, session_id: &str) {
        let task = self
            .subscriptions
            .lock()
            .expect("subscription tasks poisoned")
            .remove(session_id);
        if let Some(mut task) = task {
            task.abort_on_drop = false;
            task.handle.abort();
            let _ = (&mut task.handle).await;
        }
    }

    fn finish_subscription(&self, session_id: &str, id: tokio::task::Id) {
        let mut subscriptions = self
            .subscriptions
            .lock()
            .expect("llm_runner_subscriptions poisoned");
        // A stopped poll can still finish after a replacement was registered.
        if subscriptions
            .get(session_id)
            .is_some_and(|task| task.handle.id() == id)
        {
            if let Some(task) = subscriptions.remove(session_id) {
                task.disarm();
            }
        }
    }

    pub fn has_task_lifecycle_subscription(&self, session_id: &str) -> bool {
        self.subscriptions
            .lock()
            .map(|map| map.contains_key(session_id))
            .unwrap_or(false)
    }

    pub fn request_head_refresh(&self, key: &str) {
        let consumer = self
            .subscriptions
            .lock()
            .expect("subscription tasks poisoned")
            .get(key)
            .and_then(|task| task.consumer.upgrade());
        if let Some(head) = consumer
            .as_ref()
            .and_then(|consumer| consumer.head_stream())
        {
            head.request_head_refresh();
        }
    }

    pub fn active_subscriptions(&self) -> usize {
        self.subscriptions.lock().map(|map| map.len()).unwrap_or(0)
    }

    pub fn resubscribe_count(&self) -> u64 {
        self.resubscribe_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn retry_delays_for_test(&self) -> Vec<Duration> {
        self.retry_delays.lock().unwrap().clone()
    }

    pub async fn runner_consumer(
        &self,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Result<Arc<LlmRunnerConsumer>, LlmRunnerConsumerError> {
        if let Some(existing) = self.runners.lock().await.get(placement).cloned() {
            return Ok(existing);
        }
        let mut consumer = Box::pin(LlmRunnerConsumer::connect_placement(
            &self.connection_file,
            placement,
        ))
        .await?;
        if let Some(catalog_consumer) = &self.catalog_consumer {
            consumer = consumer.with_catalog_consumer(Arc::clone(catalog_consumer));
        }
        if let Some(store) = &self.worker_store {
            consumer = consumer.with_worker_store(Arc::clone(store));
        }
        if let Some(project_ids) = &self.broca_project_ids {
            consumer = consumer.with_project_ids(project_ids.clone());
        }
        let consumer = Arc::new(consumer);
        let mut guard = self.runners.lock().await;
        let entry = guard.entry(placement.clone()).or_insert(consumer);
        Ok(Arc::clone(entry))
    }

    pub async fn prune_terminal_send_evidence(&self) {
        let consumers: Vec<_> = self.runners.lock().await.values().cloned().collect();
        for consumer in consumers {
            if let Err(error) = consumer.prune_terminal_send_evidence().await {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not prune terminal runner send evidence: {error}"
                );
            }
        }
    }

    async fn run_subscription(self, session_id: String, consumer: Arc<dyn SubscriptionConsumer>) {
        let _flush_on_cancel = HeadSubscriptionFlushGuard(consumer.clone(), session_id.clone());
        let _registration = SubscriptionRegistration(&self, &session_id, tokio::task::id());
        let mut resume = SubscriptionResume::default();
        let mut primary = self.primary.clone();
        while let Some(closed) = primary.ready().await {
            tokio::select! {
                biased;
                () = closed => {
                    if let Some(head) = consumer.head_stream() {
                        let _ = head.flush(true);
                    }
                    consumer.reattach_display(&session_id);
                    resume.retries = SubscriptionRetries::default();
                }
                () = self.run_subscription_on_wire(&session_id, &consumer, &mut resume) => break,
            }
        }
    }

    async fn run_subscription_on_wire(
        &self,
        session_id: &str,
        consumer: &Arc<dyn SubscriptionConsumer>,
        resume: &mut SubscriptionResume,
    ) {
        let SubscriptionResume {
            cursor,
            reconcile_worker,
            replay_required,
            recovery_from,
            retries,
        } = resume;
        loop {
            let context = match consumer.subscription_context(&session_id) {
                SubscriptionEligibility::Ready(context) => context,
                SubscriptionEligibility::Ineligible => break,
                SubscriptionEligibility::Unknown(error) => {
                    if !self
                        .retry_subscription(
                            &session_id,
                            &consumer,
                            retries,
                            &format!("subscription context read failed: {error}"),
                            LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS.into(),
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };
            let placement = match self
                .worker_store
                .as_ref()
                .map(|store| store.task_placement_for_session(&session_id))
                .transpose()
            {
                Ok(placement) => placement.flatten().unwrap_or_default(),
                Err(error) => {
                    if !self
                        .retry_subscription(
                            &session_id,
                            &consumer,
                            retries,
                            &format!("worker runner lookup failed: {error}"),
                            LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS.into(),
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };
            let llm_runner = if consumer.head_stream().is_some() {
                None
            } else {
                match self.runner_consumer(&placement).await {
                    Ok(llm_runner) => Some(llm_runner),
                    Err(error) => {
                        if !self
                            .retry_subscription(
                                &session_id,
                                &consumer,
                                retries,
                                &format!("consumer unavailable: {error}"),
                                LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS.into(),
                            )
                            .await
                        {
                            break;
                        }
                        continue;
                    }
                }
            };
            if *reconcile_worker {
                if let Some(runner) = &llm_runner {
                    match worker_reset_from_head(runner, &context.project_root, &session_id).await {
                        Ok(from) => *recovery_from = from,
                        Err(error) => {
                            if !self
                                .retry_subscription(
                                    &session_id,
                                    &consumer,
                                    retries,
                                    &error.to_string(),
                                    LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS.into(),
                                )
                                .await
                            {
                                break;
                            }
                            continue;
                        }
                    }
                }
            }
            let from = cursor
                .clone()
                .map(LlmRunnerSubscribeFrom::After)
                .unwrap_or_else(|| {
                    if *replay_required {
                        LlmRunnerSubscribeFrom::Start
                    } else {
                        recovery_from
                            .clone()
                            .unwrap_or(LlmRunnerSubscribeFrom::Live)
                    }
                });
            let mut head_start_cursor = None;
            let head = consumer.head_stream();
            let scope_wake = head.map(|head| head.scope_retry_wake());
            let opened = if let Some(head) = head {
                match head.cursor() {
                    Ok(cursor) => {
                        head_start_cursor = cursor.clone();
                        head.open(cursor)
                            .await
                            .map_err(|error| LlmRunnerConsumerError::Module {
                                method: "session.subscribe".into(),
                                code: error.code,
                                message: error.message,
                                detail: error.detail,
                            })
                    }
                    Err(error) => Err(LlmRunnerConsumerError::Message(error)),
                }
            } else {
                llm_runner
                    .as_ref()
                    .expect("worker consumer")
                    .subscribe(&context.project_root, &session_id, from)
                    .await
            };
            let mut subscription = match opened {
                Ok(subscription) => subscription,
                Err(error) => {
                    if matches!(&error, LlmRunnerConsumerError::Module { code, message, detail, .. }
                        if refused_attach_point(code, message, detail.as_ref()))
                    {
                        if let Some(head) = consumer.head_stream() {
                            forget_refused_head_cursor(head, session_id);
                        } else {
                            *cursor = None;
                            *replay_required = false;
                            *recovery_from = None;
                            *reconcile_worker = true;
                        }
                    }
                    if matches!(&error, LlmRunnerConsumerError::Module { code, .. } if code == "scope_owner_mismatch")
                    {
                        if let Some(head) = consumer.head_stream() {
                            head.read_access_refused();
                            continue;
                        }
                    }
                    if matches!(&error, LlmRunnerConsumerError::Module { code, .. } if code == "session_left")
                    {
                        if let Some(head) = consumer.head_stream() {
                            head.chat_left();
                        }
                    }
                    if consumer.head_stream().is_none()
                        && matches!(&error, crate::llm_runner_consumer::LlmRunnerConsumerError::Module { code, .. } if code == "wal_newer_writer")
                    {
                        break;
                    }
                    let code = match &error {
                        LlmRunnerConsumerError::Module { code, .. } => Some(code.as_str()),
                        _ => None,
                    };
                    if !self
                        .retry_subscription(
                            &session_id,
                            &consumer,
                            retries,
                            &error.to_string(),
                            RetryPolicy::for_result(
                                code,
                                LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS,
                                scope_wake,
                            ),
                        )
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };

            #[cfg(any(test, feature = "test-support"))]
            if llm_runner.is_some() {
                consumer.worker_subscription_queued_for_test();
            }
            let opened_at = std::time::Instant::now();
            if *reconcile_worker {
                // Capable runners subscribed after a head read above. This status can be newer
                // than the replay that follows; consumer reconciliation ignores controls behind
                // its recorded terminal run, so replay cannot reopen or complete that run twice.
                if let Err(error) = reconcile_worker_after_cursor_reset(
                    llm_runner.as_ref().expect("worker consumer"),
                    consumer.as_ref(),
                    &session_id,
                    &context,
                )
                .await
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: couldn't reconcile worker {session_id} after its stream cursor expired: {error}");
                }
                *reconcile_worker = false;
            }
            let run_cause = if let Some(llm_runner) = &llm_runner {
                llm_runner
                    .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::RUN_CAUSE)
                    .await
            } else {
                false
            };
            let mut progressed = false;
            let mut head_received_control = false;
            let mut stop_subscription = false;
            let mut intake_error = None;
            let mut head_seq = 0;
            let mut head_access_confirmed = false;
            let healthy_at = tokio::time::Instant::now() + LLM_RUNNER_SUBSCRIPTION_HEALTHY;
            // Slow usage and lifecycle store writes run behind a byte-bounded frame queue,
            // never on the shared socket. On saturation, process every queued frame before
            // resubscribing to Broca after the last control this consumer finished ingesting.
            'frames: loop {
                let flush_after = consumer.head_stream().and_then(|head| head.flush_after());
                let bytes = tokio::select! {
                    bytes = subscription.events().recv() => match bytes {
                        Some(bytes) => bytes,
                        None => break,
                    },
                    _ = tokio::time::sleep_until(healthy_at), if consumer.head_stream().is_some() && !head_access_confirmed => {
                        consumer.head_stream().expect("head stream").read_access_succeeded();
                        head_access_confirmed = true;
                        continue;
                    }
                    _ = tokio::time::sleep(flush_after.unwrap_or_default()), if flush_after.is_some() => {
                        if let Some(head) = consumer.head_stream() {
                            if let Err(error) = head.flush(false) {
                                intake_error = Some(error);
                                break;
                            }
                        }
                        continue;
                    }
                    _ = async { if let Some(head) = head { head.head_refresh_requested().await } }, if head.is_some() => {
                        if let Some(head) = head {
                            head.refresh_head().await;
                        }
                        continue;
                    }
                };
                if let Some(head) = consumer.head_stream() {
                    let decoded = serde_json::from_slice::<
                        cortexkit_role_llm_runner::subscribe::SubscribeEvent,
                    >(&bytes);
                    match decoded {
                        Ok(event) => {
                            let seq = event.body.get("seq").and_then(serde_json::Value::as_u64);
                            if seq != Some(head_seq + 1) {
                                intake_error = Some("head stream sequence gap".to_string());
                                break;
                            }
                            head_seq += 1;
                            if event.kind == "control" {
                                match consumer.subscription_frame_eligibility(&session_id) {
                                    SubscriptionEligibility::Ready(_) => {}
                                    SubscriptionEligibility::Ineligible => {
                                        stop_subscription = true;
                                        break;
                                    }
                                    SubscriptionEligibility::Unknown(error) => {
                                        intake_error = Some(error);
                                        break;
                                    }
                                }
                            }
                            head_received_control |= event.cursor.is_some();
                            if let Err(error) = head.ingest(event).await {
                                intake_error = Some(error);
                                break;
                            }
                            if !head_access_confirmed {
                                head.read_access_succeeded();
                                head_access_confirmed = true;
                            }
                        }
                        Err(error) => {
                            intake_error = Some(prefrontal_core::json_error_place(&error));
                            break;
                        }
                    }
                    continue;
                }
                let mut reads = SubscriptionRetries::default();
                let current_abort_initiated = loop {
                    match subscription_frame_context(&bytes, || {
                        consumer.subscription_frame_eligibility(&session_id)
                    }) {
                        Ok(SubscriptionFrameContext::Display) => {
                            match parse_subscription_event(&session_id, &bytes, false) {
                                Ok(event) => {
                                    if let Some(display) = event.display {
                                        consumer.consume_display(&session_id, display);
                                    }
                                }
                                Err(error) => eprintln!(
                                    "[{PREFRONTAL_MODULE_ID}] WARN: Broca display decode failed for {session_id}: {}",
                                    decode_failure(&error)
                                ),
                            }
                            // Display frames never request lifecycle context or task rows.
                            continue 'frames;
                        }
                        Ok(SubscriptionFrameContext::Ignored) => continue 'frames,
                        Ok(SubscriptionFrameContext::Ready(abort_initiated)) => {
                            break abort_initiated
                        }
                        Ok(SubscriptionFrameContext::Unknown(error)) => {
                            // A disconnect can cancel the retry before a cursor
                            // exists. Reopen from the start rather than skipping the control.
                            *replay_required |= cursor.is_none();
                            tracing::warn!(%error, session_id, "retrying worker control eligibility");
                            tokio::time::sleep(reads.next_frame_retry_delay()).await;
                        }
                        Ok(SubscriptionFrameContext::Stop) => {
                            stop_subscription = true;
                            break 'frames;
                        }
                        Err(error) => {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: Broca subscribe decode failed for {session_id}: {}",
                                decode_failure(&error)
                            );
                            continue 'frames;
                        }
                    }
                };
                match parse_subscription_event(
                    &session_id,
                    &bytes,
                    current_abort_initiated || context.abort_initiated,
                ) {
                    Ok(mut event) => {
                        if !run_cause {
                            event.run_started = None;
                        }
                        *replay_required |= cursor.is_none();
                        if let Some(next_cursor) = ingest_subscription_control_at(consumer.as_ref(), &session_id, Some(&context.project_root), event).await {
                            *cursor = Some(next_cursor);
                            progressed = true;
                        }
                    }
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: Broca subscribe decode failed for {session_id}: {}",
 decode_failure(&error)
                    ),
                }
            }

            if let Some(head) = consumer.head_stream() {
                if let Err(error) = head.flush(true) {
                    intake_error = Some(error);
                } else {
                    // Replayed controls can carry older cursors before ending at the
                    // same resume point. Only the persisted position after draining
                    // the attempt is evidence that the subscription made progress.
                    match head.cursor() {
                        Ok(cursor) => progressed = cursor.is_some() && cursor != head_start_cursor,
                        Err(error) => intake_error = Some(error),
                    }
                }
            }
            if stop_subscription {
                break;
            }
            let overflowed = subscription.overflowed();
            consumer.subscription_disconnected(&session_id);
            let closed = if let Some(error) = intake_error {
                drop(subscription);
                Err(subc_client_rs::CallError::NotSent(error.into()))
            } else {
                subscription.closed().await
            };
            let max_delay_ms = retries.closed(progressed, opened_at.elapsed(), &closed);
            // Overflow before the first processed control has no cursor to resume after.
            // Replaying from start is lossless; attaching live would skip those controls.
            *replay_required |= overflowed;
            if matches!(&closed, Err(subc_client_rs::CallError::Module(body)) if body.code == "scope_owner_mismatch")
            {
                if let Some(head) = consumer.head_stream() {
                    head.read_access_refused();
                    continue;
                }
            }
            if matches!(&closed, Err(subc_client_rs::CallError::Module(body)) if body.code == "session_left")
            {
                if let Some(head) = consumer.head_stream() {
                    head.chat_left();
                }
            }
            if matches!(&closed, Err(subc_client_rs::CallError::Module(body)) if body.code == "wal_newer_writer")
            {
                break;
            }
            // A runner that restored its store refuses every cursor minted before
            // the restore, and the refusal arrives as the stream's close. Retrying
            // the stored cursor would fail forever; recover from a fresh baseline.
            if refused_resume_point(&closed, progressed || head_received_control) {
                if let Some(head) = consumer.head_stream() {
                    forget_refused_head_cursor(head, session_id);
                } else {
                    *cursor = None;
                    *replay_required = false;
                    *recovery_from = None;
                    *reconcile_worker = true;
                }
            }
            let code = match &closed {
                Err(subc_client_rs::CallError::Module(body)) => Some(body.code.as_str()),
                _ => None,
            };
            let retry = RetryPolicy::for_result(code, max_delay_ms, scope_wake);
            let reason = match consumer.subscription_context(&session_id) {
                SubscriptionEligibility::Ready(_) => match closed {
                    Ok(()) => "stream ended".to_string(),
                    Err(error) => error.to_string(),
                },
                SubscriptionEligibility::Ineligible => break,
                SubscriptionEligibility::Unknown(error) => {
                    format!("subscription context read failed after stream close: {error}")
                }
            };
            // Broca display events are live-only. A control cursor may resume, but display
            // continuity is deliberately discarded and marked before the new live edge.
            consumer.reattach_display(&session_id);
            if !self
                .retry_subscription(session_id, consumer, retries, &reason, retry)
                .await
            {
                break;
            }
        }
    }

    async fn retry_subscription(
        &self,
        session_id: &str,
        consumer: &Arc<dyn SubscriptionConsumer>,
        retries: &mut SubscriptionRetries,
        reason: &str,
        policy: RetryPolicy<'_>,
    ) -> bool {
        match consumer.subscription_context(session_id) {
            SubscriptionEligibility::Ready(_) | SubscriptionEligibility::Unknown(_) => {}
            SubscriptionEligibility::Ineligible => return false,
        }
        self.resubscribe_count.fetch_add(1, Ordering::Relaxed);
        let (delay, report) = retries.record_failure(&policy);
        #[cfg(any(test, feature = "test-support"))]
        self.retry_delays.lock().unwrap().push(delay);
        if let Some(report) = report {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: Broca subscribe for {session_id} closed ({reason}); {report} in {}ms",
                delay.as_millis()
            );
        }
        if policy.wait(delay).await {
            *retries = SubscriptionRetries::default();
        }
        match consumer.subscription_context(session_id) {
            SubscriptionEligibility::Ready(_) | SubscriptionEligibility::Unknown(_) => true,
            SubscriptionEligibility::Ineligible => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        subscription_frame_context, SubscriptionEligibility, SubscriptionFrameContext,
        SubscriptionHub, SubscriptionRetries, LLM_RUNNER_SUBSCRIPTION_CLOSED_MAX_MS,
        LLM_RUNNER_SUBSCRIPTION_HEALTHY, LLM_RUNNER_SUBSCRIPTION_TRANSIENT_MAX_MS,
        LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS,
    };
    use std::cell::Cell;

    #[tokio::test]
    async fn host_retry_waits_head_keeps_the_subscription_resume_cursor() {
        use super::{worker_reset_from_head, LlmRunnerSubscribeFrom};
        use crate::llm_runner_consumer::run_awaits_tests::host_retry_waits::{consumer, CAPTURES};

        for capture in &CAPTURES {
            let head: serde_json::Value = serde_json::from_slice(capture.head).unwrap();
            let from = worker_reset_from_head(
                &consumer(capture),
                std::path::Path::new("/synthetic"),
                capture.host,
            )
            .await
            .unwrap();
            assert_eq!(
                from,
                Some(LlmRunnerSubscribeFrom::AfterHead(head["head"].clone())),
                "{}",
                capture.host
            );
        }
    }

    #[test]
    fn display_deltas_skip_task_loads_while_control_frames_load_once_and_can_stop() {
        let task_row_loads = Cell::new(0usize);
        let display =
            br#"{"kind":"display","event":{"type":"text_delta","message_id":"msg-1","delta":"hi"}}"#;

        for _ in 0..32 {
            let result = subscription_frame_context(display, || {
                task_row_loads.set(task_row_loads.get() + 1);
                SubscriptionEligibility::Ready(false)
            })
            .unwrap();
            assert_eq!(result, SubscriptionFrameContext::Display);
        }
        assert_eq!(task_row_loads.get(), 0);

        let control =
            br#"{"kind":"control","cursor":{"wal_seq":7,"sub_index":2},"unit":{"type":"run_started"}}"#;
        let result = subscription_frame_context(control, || {
            task_row_loads.set(task_row_loads.get() + 1);
            SubscriptionEligibility::Ready(true)
        })
        .unwrap();
        assert_eq!(result, SubscriptionFrameContext::Ready(true));
        assert_eq!(task_row_loads.get(), 1);

        let result = subscription_frame_context(control, || {
            task_row_loads.set(task_row_loads.get() + 1);
            SubscriptionEligibility::<bool>::Ineligible
        })
        .unwrap();
        assert_eq!(result, SubscriptionFrameContext::Stop);
        assert_eq!(task_row_loads.get(), 2);
    }

    /// A subscription Broca accepts and then closes cleanly at once must keep
    /// backing off toward the cap; only one that advanced its resume point or
    /// stayed open for the healthy interval earns the base delay back.
    #[test]
    fn subscription_retry_resets_only_after_the_subscription_served() {
        let ms = |d: std::time::Duration| d.as_millis() as u64;
        let closed = LLM_RUNNER_SUBSCRIPTION_CLOSED_MAX_MS;
        let mut retries = SubscriptionRetries::default();
        // Jitter 50 scales the delay by exactly 1.0.
        let delays: Vec<u64> = (0..11)
            .map(|_| {
                retries.closed(false, std::time::Duration::from_millis(5), &Ok(()));
                ms(retries.next_delay(50, closed))
            })
            .collect();
        assert_eq!(
            delays,
            [200, 400, 800, 1600, 3200, 6400, 12800, 25600, 51200, 60000, 60000],
            "an accepted subscription that closed at once must not reset the backoff"
        );
        retries.closed(
            false,
            LLM_RUNNER_SUBSCRIPTION_HEALTHY - std::time::Duration::from_millis(1),
            &Ok(()),
        );
        assert_eq!(ms(retries.next_delay(50, closed)), 60000);
        retries.closed(true, std::time::Duration::ZERO, &Ok(()));
        assert_eq!(ms(retries.next_delay(50, closed)), 200);
        retries.closed(false, std::time::Duration::ZERO, &Ok(()));
        assert_eq!(ms(retries.next_delay(50, closed)), 400);
        retries.closed(false, LLM_RUNNER_SUBSCRIPTION_HEALTHY, &Ok(()));
        assert_eq!(ms(retries.next_delay(50, closed)), 200);
        // Jitter spans 80%..120% of the capped delay.
        for _ in 0..10 {
            retries.next_delay(50, closed);
        }
        assert_eq!(ms(retries.next_delay(0, closed)), 48000);
        assert_eq!(ms(retries.next_delay(100, closed)), 72000);
    }

    #[test]
    fn transient_stream_errors_back_off_even_after_cursor_progress() {
        let outcome = Err(subc_client_rs::CallError::Module(
            subc_protocol::ErrorBody::new("transient", "runner replay failed"),
        ));
        let mut retries = SubscriptionRetries::default();
        let delays: Vec<_> = (0..3)
            .map(|_| {
                let max_ms = retries.closed(true, std::time::Duration::from_millis(5), &outcome);
                retries.next_delay(50, max_ms).as_millis()
            })
            .collect();
        assert_eq!(
            delays,
            [200, 400, 800],
            "cursor progress before a transient error must not reset the backoff"
        );
    }

    #[test]
    fn transient_stream_retry_caps_with_jitter_and_resets_after_healthy_lifetime() {
        let outcome = Err(subc_client_rs::CallError::Module(
            subc_protocol::ErrorBody::new("transient", "runner replay failed"),
        ));
        let mut retries = SubscriptionRetries::default();
        for jitter in 0..=100 {
            let max_ms = retries.closed(
                true,
                LLM_RUNNER_SUBSCRIPTION_HEALTHY - std::time::Duration::from_millis(1),
                &outcome,
            );
            assert_eq!(max_ms, LLM_RUNNER_SUBSCRIPTION_TRANSIENT_MAX_MS);
            assert!(retries.next_delay(jitter, max_ms).as_millis() <= 36_000);
        }
        assert_eq!(
            retries
                .next_delay(0, LLM_RUNNER_SUBSCRIPTION_TRANSIENT_MAX_MS)
                .as_millis(),
            24_000
        );
        assert_eq!(
            retries
                .next_delay(100, LLM_RUNNER_SUBSCRIPTION_TRANSIENT_MAX_MS)
                .as_millis(),
            36_000
        );
        for progressed in [true, false] {
            let max_ms = retries.closed(progressed, LLM_RUNNER_SUBSCRIPTION_HEALTHY, &outcome);
            assert_eq!(retries.next_delay(50, max_ms).as_millis(), 200);
        }
    }

    #[test]
    fn transport_drop_keeps_progress_reset_and_closed_cap() {
        let outcome = Err(subc_client_rs::CallError::OutcomeUnknown(Box::new(
            std::io::Error::other("connection dropped"),
        )));
        let mut retries = SubscriptionRetries::default();
        let delays: Vec<_> = (0..11)
            .map(|_| {
                let max_ms = retries.closed(false, std::time::Duration::ZERO, &outcome);
                retries.next_delay(50, max_ms).as_millis()
            })
            .collect();
        assert_eq!(
            delays,
            [200, 400, 800, 1600, 3200, 6400, 12800, 25600, 51200, 60000, 60000]
        );
        let max_ms = retries.closed(true, std::time::Duration::ZERO, &outcome);
        assert_eq!(retries.next_delay(50, max_ms).as_millis(), 200);
    }

    /// A runner that can't be reached is usually restarting, so failed opens
    /// keep the short cap even after a long run of accepted-then-closed streams.
    #[test]
    fn unreachable_runner_retries_keep_the_short_cap() {
        let ms = |d: std::time::Duration| d.as_millis() as u64;
        let mut retries = SubscriptionRetries::default();
        for _ in 0..10 {
            retries.next_delay(50, LLM_RUNNER_SUBSCRIPTION_CLOSED_MAX_MS);
        }
        assert_eq!(
            ms(retries.next_delay(50, LLM_RUNNER_SUBSCRIPTION_UNREACHABLE_MAX_MS)),
            3000
        );
    }

    #[test]
    fn hub_starts_with_only_transport_observability() {
        let scratch = prefrontal_test_support::ScratchDir::new("subscription-hub");
        let hub = SubscriptionHub::new(scratch.join("broca-connection.json"));

        assert_eq!(hub.active_subscriptions(), 0);
        assert_eq!(hub.resubscribe_count(), 0);
    }
}
