//! Preserve typed SUBC route-open failures for callers that need to distinguish
//! a transient transport loss from a refusal.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use serde_json::Value;
use subc_client_rs::{
    CallError, CallOptions, CallReply, RouteCloseReason, RouteEndReason, RouteHandle,
    ScopeSelector, SubcConsumer, SubscribeOptions, Subscription,
};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

/// Why a provider route did not open, typed so every failure is sorted
/// into "retry shortly" or "fix the configuration" by
/// [`RouteOpenFailure::cause`], whose match has no catch-all arm: a new variant
/// does not compile until someone decides which it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteOpenFailure {
    /// The daemon refused the route.open and named the reason.
    Refused {
        code: String,
        message: String,
        detail: Option<Value>,
    },
    /// The daemon ended the route.open without a response and without an
    /// Error frame, so there is no refusal code (the subc client reports this
    /// as "route.open returned a non-response frame"). Which refusal it was is
    /// unknown.
    RefusedUncoded { message: String },
    /// The connection to the subc daemon could not be made, or dropped before
    /// the route.open was answered.
    ConnectionLost { message: String },
    /// The subc client rejected the route target itself, before asking the
    /// daemon (an unclaimed, ambiguous or malformed capability).
    TargetRejected { code: &'static str, message: String },
}

/// The refusal code behind a failed route open and whether retrying can help.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteOpenCause {
    pub code: String,
    pub retryable: bool,
    pub message: String,
}

/// `cause_code` of a route.open the daemon refused without a code; see
/// [`RouteOpenFailure::RefusedUncoded`].
pub const ROUTE_OPEN_REFUSED_UNCODED: &str = "route_open_refused_uncoded";
/// `cause_code` of a route.open that failed because the daemon connection failed.
pub const SUBC_CONNECTION_LOST: &str = "subc_connection_lost";

impl RouteOpenFailure {
    /// The original refusal code and its class. Transient: the daemon's
    /// retryable route-open codes (`module_warming`, `module_reloading`,
    /// `target_unavailable`, `module_timeout`), a lost connection, and an
    /// uncoded refusal. Terminal: every
    /// other daemon refusal (`admission_facts_not_permitted`, `unknown_module`,
    /// ...) and every local configuration failure.
    pub fn cause(&self) -> RouteOpenCause {
        let (code, retryable, message) = match self {
            Self::Refused { code, message, .. } => (
                code.clone(),
                // The daemon's own decision table: unknown codes are terminal.
                subc_protocol::error_codes::is_retryable_route_open(code),
                message.clone(),
            ),
            // Nothing says what went wrong, and a configuration refusal
            // retried a few times costs little, so this counts as transient.
            Self::RefusedUncoded { message } => (
                ROUTE_OPEN_REFUSED_UNCODED.to_string(),
                true,
                message.clone(),
            ),
            Self::ConnectionLost { message } => {
                (SUBC_CONNECTION_LOST.to_string(), true, message.clone())
            }
            Self::TargetRejected { code, message } => ((*code).to_string(), false, message.clone()),
        };
        RouteOpenCause {
            code,
            retryable,
            message,
        }
    }
}

/// What the subc client (subc-client-rs 0.18.6) reports, as `NotSent`, when the
/// daemon answers an admitted route.open with a terminal frame that is neither a
/// response nor an Error frame, so there is no refusal body and no code.
pub const UNCODED_REFUSAL_TEXT: &str = "route.open returned a non-response frame";

/// Sort a route.open failure from the subc client. The match deliberately has
/// no catch-all arm, so a new `CallError` variant must be handled here
/// explicitly before the crate compiles. A daemon refusal
/// keeps its code: the client returns it through
/// [`CallError::route_open_refusal`] (a `NotSent` carrying the Error frame's
/// body). Only a refusal with no body at all falls back to
/// [`RouteOpenFailure::RefusedUncoded`].
pub fn route_open_failure(error: CallError) -> RouteOpenFailure {
    let text = error.to_string();
    let refusal = refusal_body(&error).cloned();
    match error {
        CallError::DaemonTooOld { .. } => RouteOpenFailure::TargetRejected {
            code: "daemon_too_old",
            message: text,
        },
        CallError::Module(body) => RouteOpenFailure::Refused {
            code: body.code,
            message: body.message,
            detail: body.detail,
        },
        CallError::RouteDead(body)
            if crate::scope_owner::upgrade_readiness::is_upgrade_refusal(&body) =>
        {
            RouteOpenFailure::Refused {
                code: body.code,
                message: body.message,
                detail: body.detail,
            }
        }
        CallError::NotSent(_) if refusal.is_some() => {
            let body = refusal.expect("checked by the guard");
            RouteOpenFailure::Refused {
                code: body.code,
                message: body.message,
                detail: body.detail,
            }
        }
        CallError::NotSent(inner) if inner.to_string() == UNCODED_REFUSAL_TEXT => {
            RouteOpenFailure::RefusedUncoded {
                message: inner.to_string(),
            }
        }
        CallError::NotSent(inner) => RouteOpenFailure::ConnectionLost {
            message: format!("request not sent: {inner}"),
        },
        CallError::OutcomeUnknown(inner) => RouteOpenFailure::ConnectionLost {
            message: format!("no answer to route.open: {inner}"),
        },
        CallError::StaleRouteHandle(_)
        | CallError::SubscriptionBackpressure(_)
        | CallError::RouteDead(_) => RouteOpenFailure::ConnectionLost { message: text },
        CallError::CapabilityUnprovided { capability } => RouteOpenFailure::TargetRejected {
            code: "capability_unprovided",
            message: format!("no catalog claimant for {capability}"),
        },
        CallError::CapabilityAmbiguous {
            capability,
            claimants,
        } => RouteOpenFailure::TargetRejected {
            code: "capability_ambiguous",
            message: format!("multiple catalog claimants for {capability}: {claimants:?}"),
        },
        CallError::InvalidCapabilityIdentifier { capability } => RouteOpenFailure::TargetRejected {
            code: "invalid_capability_identifier",
            message: format!("malformed capability identifier {capability:?}"),
        },
    }
}

const SHARED_PROBE_BACKOFF: Duration = Duration::from_millis(100);
const SHARED_PROBE_BACKOFF_CAP: Duration = Duration::from_secs(5);

/// The process-wide restart state for one module. The SDK already shares an
/// opening for an identical route-cache key, but callers for interactive agent
/// sessions and background workers use different identities, scopes and connections.
/// This gate is used only while the catalog or a route.open refusal marks the
/// target as recovering; healthy opens stay concurrent.
struct TargetRestart {
    gate: Arc<tokio::sync::Mutex<()>>,
    recovery: Mutex<Recovery>,
}

#[derive(Default)]
struct Recovery {
    recovering: bool,
    catalog_backed: bool,
    next_probe: Option<tokio::time::Instant>,
    backoff: Option<Duration>,
    last_refusal: Option<ErrorBody>,
}

fn target_module(target: &RouteTarget) -> &str {
    match target {
        RouteTarget::ToolProvider { module_id }
        | RouteTarget::ManagementSurface { module_id }
        | RouteTarget::InternalService { module_id, .. } => module_id,
    }
}

fn target_restart(module: &str) -> Arc<TargetRestart> {
    static TARGETS: OnceLock<Mutex<HashMap<String, Arc<TargetRestart>>>> = OnceLock::new();
    let mut targets = TARGETS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(target) = targets.get(module) {
        return Arc::clone(target);
    }
    let target = Arc::new(TargetRestart {
        gate: Arc::new(tokio::sync::Mutex::new(())),
        recovery: Mutex::new(Recovery::default()),
    });
    targets.insert(module.to_owned(), Arc::clone(&target));
    target
}

/// Push a catalog observation into the target's existing recovery state. `None`
/// means the module disappeared from the catalog. Legacy entries with no state
/// are mapped to `Running` by the catalog follower before calling this function.
pub fn observe_module_state(module_id: &str, state: Option<subc_control::CatalogState>) {
    use subc_control::CatalogState;
    let recovering = !matches!(state, Some(CatalogState::Running));
    let target = target_restart(module_id);
    let mut recovery = target
        .recovery
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if recovering {
        if !recovery.recovering {
            recovery.recovering = true;
            recovery.next_probe = Some(tokio::time::Instant::now());
            recovery.backoff = None;
            recovery.last_refusal = None;
        }
        recovery.catalog_backed = true;
    } else if recovery.recovering {
        *recovery = Recovery::default();
    }
}

impl TargetRestart {
    fn recovering(&self) -> bool {
        self.recovery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .recovering
    }

    fn observe_open<T>(&self, result: &Result<T, CallError>, gated: bool) {
        let mut recovery = self
            .recovery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match result {
            Ok(_) if recovery.catalog_backed => {
                // An accepting drain can admit route.opens while the catalog
                // still says restarting. Let the next queued caller probe now,
                // but only a catalog running observation ends this recovery.
                recovery.next_probe = Some(tokio::time::Instant::now());
                recovery.backoff = None;
            }
            Ok(_) => *recovery = Recovery::default(),
            Err(error) => match restart_refusal(error) {
                Some(refusal) => {
                    let backoff = recovery.backoff.unwrap_or(SHARED_PROBE_BACKOFF);
                    if !recovery.recovering {
                        recovery.catalog_backed = false;
                    }
                    recovery.recovering = true;
                    recovery.next_probe = Some(tokio::time::Instant::now() + backoff);
                    recovery.backoff = Some((backoff * 2).min(SHARED_PROBE_BACKOFF_CAP));
                    recovery.last_refusal = Some(refusal.clone());
                }
                // A failed open that began while healthy must not erase a newer
                // catalog observation. A gated terminal answer can end only a
                // refusal-based outage; the catalog still owns its own state.
                None if gated && !recovery.catalog_backed => {
                    *recovery = Recovery::default();
                }
                None => {}
            },
        }
    }
}

#[cfg(test)]
pub(crate) fn recovery_active_for_test(module_id: &str) -> bool {
    target_restart(module_id).recovering()
}

struct ProbePermit {
    target: Arc<TargetRestart>,
    _gate: tokio::sync::OwnedMutexGuard<()>,
}

impl ProbePermit {
    fn finish<T>(self, result: &Result<T, CallError>) {
        self.target.observe_open(result, true);
    }
}

#[derive(Debug)]
struct SharedWaitRefusal {
    target: String,
    body: ErrorBody,
}

impl std::fmt::Display for SharedWaitRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "route.open failed for target {}: {}",
            self.target, self.body.code
        )?;
        if let Some(reason) = self
            .body
            .detail
            .as_ref()
            .and_then(|detail| detail.get("reason"))
            .and_then(serde_json::Value::as_str)
        {
            write!(formatter, " (reason {reason})")?;
        }
        write!(formatter, " ({})", self.body.message)
    }
}

impl std::error::Error for SharedWaitRefusal {}

/// The daemon's route-open refusal body, including one retained by the shared
/// probe when this caller's deadline elapsed while it waited for another caller.
pub fn refusal_body(error: &CallError) -> Option<&ErrorBody> {
    error.route_open_refusal().or_else(|| match error {
        CallError::NotSent(source) => source
            .downcast_ref::<SharedWaitRefusal>()
            .map(|refusal| &refusal.body),
        _ => None,
    })
}

fn restart_refusal(error: &CallError) -> Option<&ErrorBody> {
    let refusal = refusal_body(error).or_else(|| match error {
        // The direct open wrappers only return Module for a route.open Error
        // frame; request handlers run after the permit has been released.
        CallError::Module(body) => Some(body),
        _ => None,
    });
    refusal.filter(|body| subc_protocol::error_codes::is_retryable_route_open_refusal(body))
}

fn wait_error(module: &str, target: &TargetRestart) -> CallError {
    let refusal = target
        .recovery
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .last_refusal
        .clone();
    match refusal {
        // Keep the daemon's code, message and detail in a NotSent error when
        // this caller's own deadline expires behind another caller's probe.
        // `refusal_body` exposes it to the same retry and recovery classifiers
        // as a refusal returned directly by the SDK.
        Some(body) => CallError::NotSent(Box::new(SharedWaitRefusal {
            target: module.to_owned(),
            body,
        })),
        None => CallError::NotSent("call deadline elapsed waiting for route.open".into()),
    }
}

async fn acquire_probe(
    module: &str,
    target: &Arc<TargetRestart>,
    timeout: Duration,
) -> Result<Option<ProbePermit>, CallError> {
    // The common healthy path does not touch the async gate at all.
    if !target.recovering() {
        return Ok(None);
    }
    let deadline = tokio::time::Instant::now() + timeout;
    let gate = match tokio::time::timeout_at(deadline, Arc::clone(&target.gate).lock_owned()).await
    {
        Ok(gate) => gate,
        Err(_) => return Err(wait_error(module, target)),
    };
    // A prober that finished while this caller waited has already cleared the
    // outage. Do not serialize this caller's healthy open behind that success.
    if !target.recovering() {
        return Ok(None);
    }
    let next_probe = target
        .recovery
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .next_probe;
    if let Some(next_probe) = next_probe.filter(|next| *next > tokio::time::Instant::now()) {
        if tokio::time::timeout_at(deadline, tokio::time::sleep_until(next_probe))
            .await
            .is_err()
        {
            return Err(wait_error(module, target));
        }
    }
    if !target.recovering() {
        return Ok(None);
    }
    Ok(Some(ProbePermit {
        target: Arc::clone(target),
        _gate: gate,
    }))
}

async fn coordinate<T, F, Fut>(module: &str, options: CallOptions, open: F) -> Result<T, CallError>
where
    F: FnOnce(CallOptions) -> Fut,
    Fut: std::future::Future<Output = Result<T, CallError>>,
{
    let deadline = tokio::time::Instant::now() + options.timeout;
    let route_deadline = tokio::time::Instant::now() + options.route_retry_deadline;
    let target = target_restart(module);
    let permit = acquire_probe(
        module,
        &target,
        options.timeout.min(options.route_retry_deadline),
    )
    .await?;
    let mut options = options;
    options.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
    options.route_retry_deadline = route_deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(options.timeout);
    // Boxed so every wrapper adds one pointer, not the SDK's open future, to
    // its callers' frames; deep request paths otherwise overflow the stack.
    let result = Box::pin(open(options)).await;
    match permit {
        Some(permit) => permit.finish(&result),
        None => target.observe_open(&result, false),
    }
    result
}

/// Open an unscoped route directly while the target is healthy. During recovery,
/// one caller probes on behalf of all callers. The SDK retains its own deadline
/// and exponential backoff inside that probe; no provider request is gated.
pub async fn open_route(
    consumer: &SubcConsumer,
    target: RouteTarget,
    identity: BindIdentity,
    options: CallOptions,
) -> Result<RouteHandle, CallError> {
    let module = target_module(&target).to_owned();
    coordinate(&module, options, |options| async move {
        consumer.open_route(target, identity, options).await
    })
    .await
}

/// Scoped counterpart to [`open_route`]. Different scope selectors still share
/// one target's restart probe, but each successful caller gets its own route.
pub async fn open_route_scoped(
    consumer: &SubcConsumer,
    target: RouteTarget,
    identity: BindIdentity,
    selector: ScopeSelector,
    options: CallOptions,
) -> Result<RouteHandle, CallError> {
    let module = target_module(&target).to_owned();
    coordinate(&module, options, |options| async move {
        consumer
            .open_route_scoped(target, identity, selector, options)
            .await
    })
    .await
}

/// Ensure a managed call's route under the shared gate only while the target is
/// recovering, then let the SDK execute the call with its existing delivery and
/// resend policy. The second route lookup uses the SDK cache and emits no open.
pub async fn call(
    consumer: &SubcConsumer,
    target: RouteTarget,
    identity: BindIdentity,
    body: Vec<u8>,
    options: CallOptions,
) -> Result<Vec<u8>, CallError> {
    let deadline = tokio::time::Instant::now() + options.timeout;
    let route_deadline = tokio::time::Instant::now() + options.route_retry_deadline;
    match options.scope.clone() {
        Some(selector) => {
            open_route_scoped(
                consumer,
                target.clone(),
                identity.clone(),
                selector,
                options.clone(),
            )
            .await?
        }
        None => open_route(consumer, target.clone(), identity.clone(), options.clone()).await?,
    };
    let mut options = options;
    options.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
    options.route_retry_deadline = route_deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(options.timeout);
    Box::pin(consumer.call(target, identity, body, options)).await
}

/// Binary-reply companion to [`call`], with the same shared route admission.
pub async fn call_with_reply(
    consumer: &SubcConsumer,
    target: RouteTarget,
    identity: BindIdentity,
    body: Vec<u8>,
    options: CallOptions,
) -> Result<CallReply, CallError> {
    let deadline = tokio::time::Instant::now() + options.timeout;
    let route_deadline = tokio::time::Instant::now() + options.route_retry_deadline;
    match options.scope.clone() {
        Some(selector) => {
            open_route_scoped(
                consumer,
                target.clone(),
                identity.clone(),
                selector,
                options.clone(),
            )
            .await?
        }
        None => open_route(consumer, target.clone(), identity.clone(), options.clone()).await?,
    };
    let mut options = options;
    options.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
    options.route_retry_deadline = route_deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(options.timeout);
    Box::pin(consumer.call_with_reply(target, identity, body, options)).await
}

/// Ensure a subscription's route under the same recovery gate, then use the SDK's
/// managed subscription so its queueing and not-sent reconnect behavior stay unchanged.
pub async fn subscribe(
    consumer: &SubcConsumer,
    target: RouteTarget,
    identity: BindIdentity,
    body: Vec<u8>,
    options: SubscribeOptions,
) -> Result<Subscription, CallError> {
    let deadline = tokio::time::Instant::now() + options.route_open_timeout;
    let route_deadline = tokio::time::Instant::now() + options.route_retry_deadline;
    let route_options = CallOptions {
        scope: options.scope.clone(),
        timeout: options.route_open_timeout,
        priority: options.priority,
        admission_class: options.admission_class,
        route_retry: options.route_retry,
        route_retry_deadline: options.route_retry_deadline,
        consumer_identity: options.consumer_identity.clone(),
        reverse_requests: options.reverse_requests.clone(),
        role_versions: options.role_versions.clone(),
    };
    match options.scope.clone() {
        Some(selector) => {
            open_route_scoped(
                consumer,
                target.clone(),
                identity.clone(),
                selector,
                route_options,
            )
            .await?
        }
        None => open_route(consumer, target.clone(), identity.clone(), route_options).await?,
    };
    let mut options = options;
    options.route_open_timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
    options.route_retry_deadline = route_deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(options.route_open_timeout);
    Box::pin(consumer.subscribe(target, identity, body, options)).await
}

/// The daemon's wire word for a route-close reason (`crash`, `scope_ended`,
/// ...), or the unrecognised word as the daemon sent it.
fn close_reason_wire(reason: &RouteCloseReason) -> &str {
    match reason {
        RouteCloseReason::Reload => "reload",
        RouteCloseReason::Restart => "restart",
        RouteCloseReason::Disable => "disable",
        RouteCloseReason::Crash => "crash",
        RouteCloseReason::CapabilityDenied => "capability_denied",
        RouteCloseReason::ScopeEnded => "scope_ended",
        RouteCloseReason::ScopeCarrierRemoved => "scope_carrier_removed",
        RouteCloseReason::ScopeDelegationChanged => "scope_delegation_changed",
        RouteCloseReason::ScopeParentEnded => "scope_parent_ended",
        RouteCloseReason::AuthorityChanged => "authority_changed",
        RouteCloseReason::Unknown(wire) => wire,
        _ => "unknown",
    }
}

/// Why the route a failed call ran on ended, as the subc client reports it
/// (`CallError::close_reason`): the daemon's close reason when it closed the
/// route, otherwise who or what ended it. `None` when the failure is not a
/// route ending. This is a diagnostic only; it never makes a sent call safe to
/// resend.
pub fn route_end_reason(error: &CallError) -> Option<String> {
    Some(match error.close_reason()? {
        RouteEndReason::Daemon(reason) => {
            format!("closed by the daemon: {}", close_reason_wire(reason))
        }
        RouteEndReason::ClosedByCaller => "closed by this caller".to_string(),
        RouteEndReason::ConnectionLost => "connection to the daemon lost".to_string(),
        RouteEndReason::Unknown => "ended for an unknown reason".to_string(),
        other => format!("{other:?}"),
    })
}

/// A call failure's text with the route-end reason appended when the client
/// reports one, so the logs that record a lost route say why it closed.
pub fn describe_call_error(error: &CallError) -> String {
    match route_end_reason(error) {
        Some(reason) => format!("{error} (route {reason})"),
        None => error.to_string(),
    }
}

#[cfg(test)]
mod shared_restart_tests {
    use super::*;

    fn options(timeout: Duration, route_retry_deadline: Duration) -> CallOptions {
        CallOptions {
            timeout,
            route_retry_deadline,
            ..CallOptions::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_opens_run_concurrently_without_recovery() {
        const CALLERS: usize = 12;
        const OPEN: Duration = Duration::from_millis(200);

        let started = tokio::time::Instant::now();
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..CALLERS {
            callers.spawn(async {
                coordinate(
                    "shared-healthy-concurrency-test",
                    options(Duration::from_secs(10), Duration::from_secs(10)),
                    |_| async {
                        tokio::time::sleep(OPEN).await;
                        Ok::<_, CallError>(())
                    },
                )
                .await
            });
        }
        while let Some(result) = callers.join_next().await {
            result.unwrap().unwrap();
        }
        assert_eq!(
            started.elapsed(),
            OPEN,
            "healthy callers must open concurrently, not serially behind the recovery gate"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_healthy_open_does_not_delay_other_callers() {
        let hung = tokio::spawn(async {
            coordinate(
                "shared-healthy-hung-test",
                options(Duration::from_millis(500), Duration::from_millis(500)),
                |options| async move {
                    let _ =
                        tokio::time::timeout(options.timeout, std::future::pending::<()>()).await;
                    Err::<(), _>(CallError::NotSent("healthy open timed out".into()))
                },
            )
            .await
        });
        // Let the hung caller start its open before the independent caller arrives.
        tokio::task::yield_now().await;

        let quick_started = tokio::time::Instant::now();
        let quick = tokio::spawn(async {
            coordinate(
                "shared-healthy-hung-test",
                options(Duration::from_secs(1), Duration::from_secs(1)),
                |_| async { Ok::<_, CallError>(()) },
            )
            .await
        });
        quick.await.unwrap().unwrap();
        let quick_elapsed = quick_started.elapsed();
        assert!(hung.await.unwrap().is_err());
        assert_eq!(
            quick_elapsed,
            Duration::ZERO,
            "a healthy open with no restart evidence must not wait for another caller's timeout"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_restart_queues_later_callers_while_inflight_opens_finish() {
        let module = "shared-catalog-inflight-test";
        observe_module_state(module, Some(subc_control::CatalogState::Running));
        let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
        let inflight_release = Arc::new(tokio::sync::Barrier::new(3));
        let mut inflight = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let started_tx = started_tx.clone();
            let inflight_release = Arc::clone(&inflight_release);
            inflight.spawn(async move {
                coordinate(
                    module,
                    options(Duration::from_secs(10), Duration::from_secs(10)),
                    move |_| async move {
                        started_tx.send(()).unwrap();
                        inflight_release.wait().await;
                        Err::<(), _>(CallError::NotSent(
                            "in-flight open failed during restart".into(),
                        ))
                    },
                )
                .await
            });
        }
        started_rx.recv().await.unwrap();
        started_rx.recv().await.unwrap();

        observe_module_state(module, Some(subc_control::CatalogState::Restarting));
        let (prober_started_tx, prober_started_rx) = tokio::sync::oneshot::channel();
        let (prober_release_tx, prober_release_rx) = tokio::sync::oneshot::channel();
        let prober = tokio::spawn(async move {
            coordinate(
                module,
                options(Duration::from_secs(1), Duration::from_secs(1)),
                move |_| async move {
                    prober_started_tx.send(()).unwrap();
                    prober_release_rx.await.unwrap();
                    Ok::<_, CallError>(())
                },
            )
            .await
        });
        prober_started_rx.await.unwrap();

        let later_opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let later_seen = Arc::clone(&later_opened);
        let later = tokio::spawn(async move {
            coordinate(
                module,
                options(Duration::from_secs(1), Duration::from_secs(1)),
                move |_| async move {
                    later_seen.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok::<_, CallError>(())
                },
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(
            !later_opened.load(std::sync::atomic::Ordering::SeqCst),
            "the later caller queues behind the recovery prober"
        );

        // Failed opens that began before the catalog event finish normally and
        // must not erase the newer catalog-driven recovery observation.
        inflight_release.wait().await;
        while let Some(result) = inflight.join_next().await {
            assert!(result.unwrap().is_err());
        }
        assert!(recovery_active_for_test(module));

        prober_release_tx.send(()).unwrap();
        prober.await.unwrap().unwrap();
        later.await.unwrap().unwrap();
        assert!(later_opened.load(std::sync::atomic::Ordering::SeqCst));
        assert!(recovery_active_for_test(module));
        observe_module_state(module, Some(subc_control::CatalogState::Running));
        assert!(!recovery_active_for_test(module));
    }

    #[tokio::test(start_paused = true)]
    async fn accepting_drain_success_does_not_end_catalog_recovery() {
        const CALLERS: usize = 12;
        let module = "shared-catalog-accepting-drain-test";
        observe_module_state(module, Some(subc_control::CatalogState::Restarting));
        coordinate(
            module,
            options(Duration::from_secs(1), Duration::from_secs(1)),
            |_| async { Ok::<_, CallError>(()) },
        )
        .await
        .unwrap();

        let accepting = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let release = {
            let accepting = Arc::clone(&accepting);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                accepting.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..CALLERS {
            let accepting = Arc::clone(&accepting);
            let attempts = Arc::clone(&attempts);
            callers.spawn(async move {
                coordinate(
                    module,
                    options(Duration::from_secs(5), Duration::from_secs(5)),
                    move |_| async move {
                        // Model the SDK's hidden retry loop: refused attempts stay
                        // inside this open future rather than reaching coordinate.
                        loop {
                            attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            if accepting.load(std::sync::atomic::Ordering::SeqCst) {
                                return Ok::<_, CallError>(());
                            }
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    },
                )
                .await
            });
        }
        while let Some(result) = callers.join_next().await {
            result.unwrap().unwrap();
        }
        release.await.unwrap();

        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            15,
            "one prober makes four attempts, then eleven queued callers open once"
        );
        assert!(
            recovery_active_for_test(module),
            "successful accepting-drain opens do not override the catalog's restarting state"
        );
        observe_module_state(module, Some(subc_control::CatalogState::Running));
        assert!(!recovery_active_for_test(module));
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiters_own_deadline_returns_the_retained_retryable_refusal() {
        let module = "shared-restart-deadline-test";
        let mut refusal = ErrorBody::new("target_unavailable", "supervised_not_registered");
        refusal.detail = Some(serde_json::json!({"reason":"supervised_not_registered"}));
        let first = coordinate(
            module,
            options(Duration::from_secs(1), Duration::from_secs(1)),
            |_| async { Err::<(), _>(CallError::Module(refusal.clone())) },
        )
        .await;
        assert!(matches!(first, Err(CallError::Module(_))));

        let started = tokio::time::Instant::now();
        let mut opened = false;
        let error = coordinate(
            module,
            options(Duration::from_secs(1), Duration::from_millis(20)),
            |_| {
                opened = true;
                async { Ok::<_, CallError>(()) }
            },
        )
        .await
        .unwrap_err();
        assert!(
            !opened,
            "the caller waits rather than starting another probe"
        );
        assert_eq!(started.elapsed(), Duration::from_millis(20));
        assert!(matches!(error, CallError::NotSent(_)));
        assert_eq!(refusal_body(&error), Some(&refusal));
    }

    #[tokio::test(start_paused = true)]
    async fn a_terminal_refusal_does_not_latch_the_target_as_restarting() {
        let module = "shared-restart-terminal-test";
        let first = coordinate(
            module,
            options(Duration::from_secs(1), Duration::from_secs(1)),
            |_| async {
                Err::<(), _>(CallError::Module(ErrorBody::new(
                    "config_divergence",
                    "bind configuration was refused",
                )))
            },
        )
        .await;
        assert!(first.is_err());
        let second = coordinate(
            module,
            options(Duration::from_secs(1), Duration::from_secs(1)),
            |_| async { Ok::<_, CallError>(()) },
        )
        .await;
        assert!(second.is_ok());
    }
}
