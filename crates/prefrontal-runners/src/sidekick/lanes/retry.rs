//! Route attempts for one task session or review group: which route the next
//! attempt runs on, and how long it waits first.
//!
//! A transient provider failure (an HTTP 429, a 5xx, an Anthropic 529
//! overload, which Broca classes `transient`) asks the same
//! route again after a pause: the provider's `retry_after` when it names one,
//! otherwise 1 s, 4 s, then 16 s. After a route's second failure the next
//! attempt asks routing for another route, excluding every route tried so far.
//! Account refusals move to another provider at once. Typed caller and
//! content failures stop the request: changing models cannot fix caller
//! errors or turn the reader's own content into a transport failure.
//! A retryable refusal of a send before the runner started a run (a full
//! concurrency cap, for example) asks routing once for another model; without
//! one, the lane waits the time the refusal names and sends again on the same
//! session, for as long as the request lives.
//! A dated capacity refusal from route selection delays the next pick without
//! excluding a model or spending an attempt. While routing can't choose yet
//! (`routing_not_ready`), every pick asks again for up to 30 minutes in all.
//! Runner interruptions keep the selected route and do not spend the
//! provider-failure retry allowance. While the runner itself is away the slot
//! keeps asking it, a pause apart, for as long as it takes: only the daemon's
//! word that the runner is gone (`runner_gone`), a stop, or the caller's end
//! finishes that wait. A runner that answers but keeps losing its runs is not
//! away, so those interruptions share one wall-clock budget
//! ([`LOST_RUN_BUDGET`]). Once it is spent, or a runner's own start deadline
//! has passed, the slot asks routing once for a route on another runner, and
//! fails with `runner_unavailable` when there is none.

use std::time::Duration;

use cortexkit_role_routing::errors::{NoRouteReason, Refusal, RefusalCode};
use serde_json::Value;
#[cfg(test)]
use tokio::time::Instant;

use super::reply_declined::ANSWER_DECLINED;
use super::{
    InvalidReviewReply, LaneBackend, RouteChoice, RouteExhaustion, RouteSettlement, Slot,
    StageError, Transient, REPORT_ENTRY_LIMIT, SLOT_ATTEMPTS,
};
use crate::routing_wait::{RoutingWait, PROJECT_SETTINGS, ROUTING_NOT_READY};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod queued_refusal_tests {
    use super::*;
    use crate::broca_queued_refusal_samples::sample;

    #[test]
    fn host_refused_stops_without_runner_retry_or_route_fallback() {
        let error = StageError {
            detail: None,
            code: "host_refused".into(),
            message: "host_refused".into(),
            transient: None,
        };
        assert!(!error.runner_interruption());
        assert!(error.caller_or_content_failure());
    }

    #[tokio::test(start_paused = true)]
    async fn queued_refusal_retry_waits_for_hint() {
        let error = sample("after.run.status.json")["error"].clone();
        assert!(transient_failure(&error, 1_000).is_some());
        let mut timed = error.clone();
        timed["class"] = serde_json::json!("future_routing_class");
        timed["retry_after_secs"] = serde_json::json!(2.5);
        let stage = StageError {
            detail: None,
            code: "routing_unavailable".into(),
            message: String::new(),
            transient: transient_failure(&timed, 1_000),
        };
        assert!(!stage.caller_or_content_failure());
        assert!(
            stage.transient.is_some(),
            "a routing retry hint is authoritative"
        );
        let route = RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            model: super::super::ResearchModel {
                provider: "test".into(),
                model: "test".into(),
                variant: None,
            },
            service_tier: None,
            family: None,
            decision_id: None,
        };
        let mut plan = RoutePlan::new(Slot {
            task: 1,
            lane: super::super::Lane::Explore,
            group: None,
        });
        let start = Instant::now();
        assert!(plan.failed(&route, &stage).await);
        assert_eq!(start.elapsed(), Duration::from_millis(2_500));
    }

    #[test]
    fn queued_refusal_retry_permanent_selection_does_not_retry() {
        let mut permanent = sample("after.run.status.json")["error"].clone();
        permanent["class"] = serde_json::json!("permanent");
        permanent["provider_code"] = serde_json::json!("account_selection_refused");
        let stage = StageError {
            detail: None,
            code: "account_selection_refused".into(),
            message: String::new(),
            transient: transient_failure(&permanent, 1_000),
        };
        assert!(stage.transient.is_none());
        assert!(
            stage.caller_or_content_failure(),
            "permanent admission refusal must stop route attempts"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reader_0854_handover_failure_selects_another_route_without_a_same_route_retry() {
        for error in crate::llm_runner_consumer::reader_0854_tests::handover_errors() {
            let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
                serde_json::json!({"run_id":"sidekick-run", "state":"error", "error":error}),
            );
            let error = status.error.unwrap();
            let stage = StageError {
                detail: None,
                code: error["provider_code"].as_str().unwrap().into(),
                message: error["message"].as_str().unwrap().into(),
                transient: transient_failure(&error, 1_000),
            };
            assert!(!stage.caller_or_content_failure());
            assert!(!stage.runner_interruption());
            let route = RouteChoice {
                spend: Default::default(),
                decision_expires_at_ms: None,
                runner: None,
                account_route: None,
                model: super::super::ResearchModel {
                    provider: "test".into(),
                    model: "test".into(),
                    variant: None,
                },
                service_tier: None,
                family: None,
                decision_id: None,
            };
            let mut plan = RoutePlan::new(Slot {
                task: 1,
                lane: super::super::Lane::Explore,
                group: None,
            });
            let start = Instant::now();
            assert!(!plan.failed(&route, &stage).await);
            assert!(plan.again.is_none());
            assert_eq!(plan.on_route, 1);
            assert_eq!(start.elapsed(), Duration::ZERO);
        }
    }
}

/// Pauses before asking a route again after a transient failure, in order;
/// the last one repeats.
pub const BACKOFF: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(4),
    Duration::from_secs(16),
];
/// Failures one route may have before routing is asked for another route.
pub const FAILURES_PER_ROUTE: usize = 2;
/// A provider asking for a longer pause than this is treated as unavailable
/// for this call: another route answers sooner than the wait would end.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
/// How long one slot keeps sending on a route whose runner answers but keeps
/// losing the run: the routing-wait limit used elsewhere. Every such send can
/// start another paid run, so it needs an end. Time in which the runner was away
/// does not count.
pub const LOST_RUN_BUDGET: Duration =
    Duration::from_millis(crate::routing_wait::MAX_ROUTING_WAIT_MS as u64);
const UNANSWERED_DESCRIBE_BUDGET: Duration = Duration::from_secs(10 * 60);

/// The member of [`StageError::detail`] that says a serving runner lost the run.
const RUN_LOST: &str = "run_lost";

/// These typed codes describe an unusable account, not a bad request or a
/// content refusal. Waiting cannot top up a balance, grant an entitlement or
/// authorize an account, so another provider must be tried. Pool resets no
/// more than 60 seconds away can instead retry after the reported reset.
fn account_failure(code: &str, detail: Option<&Value>, now_ms: i64) -> Option<AccountFailure> {
    let code = detail
        .and_then(|detail| detail.get("routing_code"))
        .and_then(Value::as_str)
        .unwrap_or(code);
    match code {
        "billing_exhausted"
        | "insufficient_quota"
        | "credit_insufficient"
        | "ENTITLEMENT_ERROR"
        | "account_not_authorized"
        | "client_attestation_denied"
        | crate::llm_runner_consumer::credential_refusal::OAUTH_NOT_ALLOWED
        | "auth_required" => Some(AccountFailure::Reroute),
        "account_pool_exhausted" => {
            let reset = detail.and_then(|detail| {
                ["reset_at_ms", "resets_at_ms"]
                    .iter()
                    .find_map(|key| detail.get(*key).and_then(Value::as_i64))
                    .or_else(|| {
                        detail
                            .get("reset_at")
                            .and_then(Value::as_str)
                            .and_then(|at| {
                                chrono::DateTime::parse_from_rfc3339(at)
                                    .ok()
                                    .map(|at| at.timestamp_millis())
                            })
                    })
                    .filter(|at| *at > now_ms && *at - now_ms <= MAX_RETRY_AFTER.as_millis() as i64)
            });
            Some(match reset {
                Some(at) => AccountFailure::ResetAfter(Duration::from_millis((at - now_ms) as u64)),
                None => AccountFailure::Reroute,
            })
        }
        _ => None,
    }
}

enum AccountFailure {
    Reroute,
    ResetAfter(Duration),
}

pub fn account_refusal(code: &str, detail: Option<&Value>, now_ms: i64) -> bool {
    matches!(
        account_failure(code, detail, now_ms),
        Some(AccountFailure::Reroute)
    )
}

impl StageError {
    /// Capability discovery failed without a daemon verdict that the runner is away.
    pub fn with_unanswered_describe(mut self) -> Self {
        self.detail = Some(serde_json::json!({"unanswered_describe": true}));
        self
    }

    fn unanswered_describe(&self) -> bool {
        self.detail
            .as_ref()
            .is_some_and(|detail| detail["unanswered_describe"] == true)
    }

    fn runner_start_deadline_expired(&self) -> bool {
        self.code == "runner_unavailable"
            && self
                .detail
                .as_ref()
                .is_some_and(|detail| detail["send_outcome"] == "not_started")
    }

    /// Keep older error-code values here so persisted receipts replay with the same
    /// runner-wait policy as freshly observed interruptions.
    pub fn runner_interruption(&self) -> bool {
        matches!(
            self.code.as_str(),
            "runner_unavailable"
                | "llm_runner_unavailable"
                | "runner_consumer_timeout"
                | "run_missing"
                | "run_state_unknown"
                | "send_not_delivered"
        )
    }

    /// Mark a runner interruption that a serving runner reported itself: it
    /// answered, but the run or the session is lost.
    pub fn with_run_lost(mut self) -> Self {
        match &mut self.detail {
            Some(Value::Object(detail)) => {
                detail.insert(RUN_LOST.into(), true.into());
            }
            detail => *detail = Some(serde_json::json!({ RUN_LOST: true })),
        }
        self
    }

    /// Whether the runner answered this interruption, rather than being away.
    pub fn run_lost(&self) -> bool {
        matches!(
            self.code.as_str(),
            "run_missing" | "run_state_unknown" | "send_not_delivered"
        ) || self
            .detail
            .as_ref()
            .is_some_and(|detail| detail[RUN_LOST] == true)
    }

    pub(super) fn terminal_interruption(&self) -> bool {
        self.code == "interrupted"
    }

    /// Typed request and reader outcomes are not route availability failures;
    /// generic adapter failures keep their existing route fallback.
    pub(super) fn caller_or_content_failure(&self) -> bool {
        // A permanent admission decision applies before a model can run;
        // selecting another research route must not repeat the refused send.
        if self.code == "account_selection_refused" && self.transient.is_none() {
            return true;
        }
        matches!(
            self.code.as_str(),
            "request_invalid"
                | "host_refused"
                | "invalid_request"
                | "provider_refused"
                | "no_output"
                | "output_limit"
                | "unterminated_submit"
                | "tool_loop"
                | ANSWER_DECLINED
                | "max_steps"
                | "context_ceiling"
                | "context_ceiling_wait"
                | "budget_exhausted"
                | "reply_contract_error"
        )
    }

    pub(super) fn account_refusal(&self) -> bool {
        account_refusal(&self.code, None, 0)
            && !self.transient.as_ref().is_some_and(|t| t.same_route)
    }
}

/// Whether Broca's run error (`run.status.error`) is a transient provider
/// failure, and what it says about asking the same route again. Broca names
/// the class; a bare HTTP 429 or 5xx status (529 included) counts too, for
/// errors that carry only the status.
pub fn transient_failure(error: &Value, now_ms: i64) -> Option<Transient> {
    if let Some(reset) = crate::routing_wait::terminal_concurrency_full_reset(error) {
        return Some(Transient {
            capacity_reset_at_ms: Some(reset),
            ..Default::default()
        });
    }
    let code = error
        .get("provider_code")
        .or_else(|| error.get("providerCode"))
        .or_else(|| error.get("code"))
        .and_then(Value::as_str)
        .unwrap_or("");
    match account_failure(code, Some(error), now_ms) {
        Some(AccountFailure::Reroute) => return None,
        Some(AccountFailure::ResetAfter(pause)) => {
            return Some(Transient {
                retry_after: Some(pause),
                same_route: true,
                ..Default::default()
            })
        }
        None => {}
    }
    let class = error.get("class").and_then(Value::as_str).unwrap_or("");
    let status = ["status", "status_code", "statusCode", "http_status"]
        .iter()
        .find_map(|key| error.get(*key).and_then(Value::as_u64));
    let retry_after = error
        .get("retry_after_ms")
        .or_else(|| error.get("retryAfterMs"))
        .and_then(Value::as_f64)
        .map(|ms| ms / 1_000.0)
        .or_else(|| {
            [
                "retry_after_secs",
                "retryAfterSecs",
                "retry_after_s",
                "retry_after",
            ]
            .iter()
            .find_map(|key| error.get(*key).and_then(Value::as_f64))
        })
        .filter(|secs| secs.is_finite() && *secs > 0.0)
        .map(Duration::from_secs_f64);
    let transient = class.eq_ignore_ascii_case("transient")
        || matches!(status, Some(429) | Some(500..=599))
        || retry_after.is_some();
    if !transient {
        return None;
    }
    // A quota wall is classed transient too, but the account refills on the
    // provider's schedule, not within a short pause.
    let same_route = crate::llm_runner_consumer::broca_quota_exhaustion(error, now_ms).is_none();
    Some(Transient {
        retry_after,
        same_route,
        ..Default::default()
    })
}

/// What the next attempt does.
pub(super) enum Next {
    Run {
        route: RouteChoice,
        attempt: usize,
    },
    /// No route is left to ask.
    Exhausted,
}

/// Timing carried by a temporary route-pick refusal. Routing may quote a
/// check-in before the provider's reset; use the date routing gave us.
fn selection_reset(cause: &str, now: i64) -> Option<i64> {
    let refusal = crate::routing_cooldown::v1_select_refusal(cause)?;
    let reason = if matches!(
        refusal.code,
        RefusalCode::NoRoute | RefusalCode::PinUnavailable
    ) {
        refusal.detail.get("reason")?.as_str()?
    } else {
        refusal.code.as_str()
    };
    if !matches!(
        reason,
        "accounts_blocked"
            | "account_pool_exhausted"
            | "account_pool_reserve_limited"
            | crate::routing_wait::CONCURRENCY_FULL
    ) {
        return None;
    }
    refusal
        .wait_until_ms()
        .and_then(|reset| i64::try_from(reset).ok())
        .or_else(|| refusal.detail.get("reset_at_ms").and_then(Value::as_i64))
        .or_else(|| refusal.detail.get("resets_at_ms").and_then(Value::as_i64))
        .filter(|reset| *reset > 0)
        .or_else(|| {
            let detail = Value::Object(refusal.detail);
            let delay = crate::routing_wait::runner_retry_after_ms(&detail)
                .or_else(|| detail.get("retry_after_ms").and_then(Value::as_i64))?;
            (delay >= 0).then(|| now.saturating_add(delay))
        })
}

/// The adequate routes blocked only by this request's own route exclusions.
/// Older `no_available_model` refusals may label an excluded route `unavailable`;
/// a specific routing block or an account refusal still rules that route out.
fn request_excluded_adequate_routes<'a>(refusal: &'a Refusal, excluded: &[String]) -> Vec<&'a str> {
    if refusal.code != RefusalCode::NoRoute {
        return Vec::new();
    }
    let no_available_model = refusal.detail.get("reason").and_then(Value::as_str)
        == Some(NoRouteReason::NoAvailableModel.as_str());
    fn route_key(entry: &Value) -> Option<&str> {
        entry
            .get("routeKey")
            .or_else(|| entry.get("route"))
            .and_then(Value::as_str)
    }
    let mut adequate = Vec::new();
    let mut otherwise_blocked = std::collections::HashSet::new();
    for group in refusal
        .detail
        .get("blockingCauses")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let reason = group.get("reason").and_then(Value::as_str);
        let routes = group
            .get("adequateRoutes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .chain(std::iter::once(group))
            .filter_map(route_key);
        for key in routes {
            let own_exclusion = reason == Some("excluded")
                || (reason == Some("unavailable")
                    && no_available_model
                    && excluded.iter().any(|excluded| excluded == key));
            let provider_excluded = key
                .split_once('/')
                .is_some_and(|(provider, _)| excluded.iter().any(|excluded| excluded == provider));
            if own_exclusion && !provider_excluded {
                adequate.push(key);
            } else {
                otherwise_blocked.insert(key);
            }
        }
    }
    adequate.retain(|key| !otherwise_blocked.contains(key));
    adequate
}

/// With an adequate route blocked only by this request, the reset dates of the
/// other routes don't tell the caller when a new request can run.
fn clear_adequate_route_resets(refusal: &mut Refusal) {
    if let Some(groups) = refusal
        .detail
        .get_mut("blockingCauses")
        .and_then(Value::as_array_mut)
    {
        for group in groups {
            if let Some(routes) = group
                .get_mut("adequateRoutes")
                .and_then(Value::as_array_mut)
            {
                for route in routes.iter_mut().filter_map(Value::as_object_mut) {
                    route.remove("resetAtMs");
                }
            }
        }
    }
}

/// Where a slot stands on its one failover after the runner missed a deadline.
enum RunnerFailover {
    /// Neither has happened.
    NotNeeded,
    /// This runner gave no run in time; the next route is the failover pick.
    Pending {
        placement: prefrontal_core::manager::substrate::WorkerPlacement,
        refusal: StageError,
    },
    /// The failover pick was made; there is no second one.
    Used,
}

/// The runner a route runs on: its module (Broca unless routing names another)
/// and harness.
fn runner_placement(route: &RouteChoice) -> prefrontal_core::manager::substrate::WorkerPlacement {
    route
        .runner
        .as_ref()
        .map(crate::routing_wire::RunnerModel::placement)
        .unwrap_or_default()
}

/// The refusal a slot ends with when its runner gave it no run in time and
/// routing had no route on another runner.
fn runner_unavailable_refusal(
    route: &str,
    cause: &str,
    start_deadline_expired: bool,
) -> StageError {
    StageError {
        detail: None,
        code: "runner_unavailable".into(),
        message: if start_deadline_expired {
            format!("The send on {route} did not start by the runner's deadline, and routing had no route on another runner. Last runner error: {cause}")
        } else {
            format!("The runner for {route} stayed unreachable for 30 minutes, and routing had no route on another runner. Last runner error: {cause}")
        },
        transient: None,
    }
}

/// The attempt state of one slot.
pub(super) struct RoutePlan {
    pub(super) slot: Slot,
    excluded: Vec<String>,
    prior_exclusions: usize,
    /// One line per failed attempt, naming its route and error class: the first
    /// [`REPORT_ENTRY_LIMIT`], with later ones counted in `failures_omitted`.
    failures: Vec<String>,
    failures_omitted: usize,
    last_attempt_failure: Option<String>,
    incomplete_reply: Option<StageError>,
    pub(super) last_invalid_review: Option<InvalidReviewReply>,
    routing_reason: Option<String>,
    routes: usize,
    /// Picks include routes whose capacity failure gives the slot back its budget.
    pub(super) routes_tried: usize,
    again: Option<RouteChoice>,
    backstop_replacement: bool,
    on_route: usize,
    interruption_replays: std::collections::HashSet<String>,
    pauses: usize,
    attempts: usize,
    /// When routing refused to select a route, the time its refusal named
    /// for retrying, in Unix milliseconds, if no adequate route was blocked
    /// only by our own route exclusions.
    pub(super) routing_retry_at_ms: Option<u64>,
    /// When a failed attempt's error asked for a pause before the next send
    /// (the runner's or provider's `retry_after`), the failure's time plus that
    /// pause, in Unix milliseconds; the latest such time across the slot's
    /// failures. The refusal names it when the slot runs out of routes.
    failure_retry_at_ms: Option<u64>,
    /// Waits already spent on routing's account or concurrency-cap refusals,
    /// which space out the account rechecks.
    selection_waits: usize,
    /// Picks routing answered with `routing_not_ready`, which space out the next ones.
    not_ready_waits: i64,
    /// What is left of the time this slot waits for routing to be ready.
    not_ready_budget: Duration,
    terminal_admission_budget: Duration,
    terminal_capacity_reset: Option<i64>,
    /// What is left of [`LOST_RUN_BUDGET`].
    lost_run_budget: Duration,
    /// Since when time counts against `lost_run_budget`: the end of the last
    /// pause, once the slot has lost a run.
    lost_run_since: Option<tokio::time::Instant>,
    describe_budgets:
        std::collections::HashMap<prefrontal_core::manager::substrate::WorkerPlacement, Duration>,
    runner_failover: RunnerFailover,
    /// Set when the slot has to stop because its runner gave it no run in time.
    runner_refusal: Option<StageError>,
    /// The exclusion keys of the route the slot picked last.
    last_route_keys: Vec<String>,
    /// Set once the slot has given its last route back to routing after a
    /// refusal that blocked the route only because this request excluded it.
    readmitted_last_route: bool,
    /// Set once the slot has asked routing for another model after the runner
    /// refused a send before starting a run.
    admission_switch_asked: bool,
}

impl RoutePlan {
    pub(super) fn new(slot: Slot) -> Self {
        Self {
            slot,
            excluded: Vec::new(),
            prior_exclusions: 0,
            failures: Vec::new(),
            failures_omitted: 0,
            last_attempt_failure: None,
            incomplete_reply: None,
            last_invalid_review: None,
            routing_reason: None,
            routes: 0,
            routes_tried: 0,
            again: None,
            backstop_replacement: false,
            on_route: 0,
            interruption_replays: Default::default(),
            pauses: 0,
            attempts: 0,
            routing_retry_at_ms: None,
            failure_retry_at_ms: None,
            selection_waits: 0,
            not_ready_waits: 0,
            not_ready_budget: Duration::from_millis(
                crate::routing_wait::MAX_ROUTING_WAIT_MS as u64,
            ),
            terminal_admission_budget: Duration::from_millis(
                crate::routing_wait::MAX_ROUTING_WAIT_MS as u64,
            ),
            terminal_capacity_reset: None,
            lost_run_budget: LOST_RUN_BUDGET,
            lost_run_since: None,
            describe_budgets: Default::default(),
            runner_failover: RunnerFailover::NotNeeded,
            runner_refusal: None,
            last_route_keys: Vec::new(),
            readmitted_last_route: false,
            admission_switch_asked: false,
        }
    }

    /// The route of the next attempt: the same route when the last failure
    /// asked for it again, otherwise a new route routing selects without any
    /// route tried so far.
    pub(super) async fn next<B: LaneBackend + ?Sized>(&mut self, backend: &B) -> Next {
        if self.runner_refusal.is_some() {
            return Next::Exhausted;
        }
        if let Some(reset) = self.terminal_capacity_reset.take() {
            let delay = self.capacity_delay(reset, crate::routing_wait::now_ms());
            if delay >= self.terminal_admission_budget {
                self.routing_retry_at_ms = u64::try_from(reset).ok();
                return Next::Exhausted;
            }
            self.terminal_admission_budget -= delay;
            tokio::time::sleep(delay).await;
        }
        let route = match self.again.take() {
            Some(route) => route,
            None if matches!(self.runner_failover, RunnerFailover::Pending { .. }) => {
                match self.failover_route(backend).await {
                    Some(route) => route,
                    None => return Next::Exhausted,
                }
            }
            None => loop {
                if self.routes >= SLOT_ATTEMPTS {
                    return Next::Exhausted;
                }
                match self.pick(backend).await {
                    Ok(route) => {
                        self.take_route(&route);
                        break route;
                    }
                    Err(cause) => {
                        let now = crate::routing_wait::now_ms();
                        if let Some(reset) = selection_reset(&cause, now) {
                            // This pick didn't start a model. Ask again with the
                            // same exclusions so a recovered account can take it.
                            tokio::time::sleep(self.capacity_delay(reset, now)).await;
                            continue;
                        }
                        // Routing's typed refusal rides at the end of the raw error;
                        // read its retry time from there, never from its wording.
                        self.routing_retry_at_ms = None;
                        let cause = match crate::routing_cooldown::v1_select_refusal(&cause) {
                            Some(mut refusal) => {
                                let adequate =
                                    request_excluded_adequate_routes(&refusal, &self.excluded);
                                if self.readmit_last_route(&adequate).await {
                                    continue;
                                }
                                if adequate.is_empty() {
                                    self.routing_retry_at_ms = refusal.wait_until_ms();
                                    cause
                                } else {
                                    clear_adequate_route_resets(&mut refusal);
                                    crate::routing_cooldown::v1_select_refusal_error(&refusal)
                                }
                            }
                            None => cause,
                        };
                        // The raw error carries routing's whole refusal, which can list
                        // hundreds of set-aside routes; the agent reading this answer
                        // needs only why no model could run.
                        self.routing_reason =
                            Some(crate::routing_cooldown::readable_select_error(&cause));
                        return Next::Exhausted;
                    }
                }
            },
        };
        self.attempts += 1;
        Next::Run {
            route,
            attempt: self.attempts,
        }
    }

    /// Ask routing for a route without the ones this slot has tried. While routing
    /// answers that it can't choose yet, ask again on its backoff: that answer says
    /// nothing about models or accounts, and it ends without a change to the request.
    async fn pick<B: LaneBackend + ?Sized>(&mut self, backend: &B) -> Result<RouteChoice, String> {
        loop {
            let cause = match backend.select_route(self.slot, self.excluded.clone()).await {
                Ok(route) => return Ok(route),
                Err(cause) => cause,
            };
            let Some(delay) = self.not_ready_delay(&cause) else {
                return Err(cause);
            };
            tokio::time::sleep(delay).await;
        }
    }

    /// The pause before the next pick when `cause` is routing's `routing_not_ready`;
    /// `None` for every other refusal, and once the slot has used up its budget.
    fn not_ready_delay(&mut self, cause: &str) -> Option<Duration> {
        let now = crate::routing_wait::now_ms();
        let wait = RoutingWait::select_after(cause, now, i64::MAX, self.not_ready_waits)
            .filter(|wait| matches!(wait.reason.as_str(), ROUTING_NOT_READY | PROJECT_SETTINGS))?;
        let delay = Duration::from_millis(u64::try_from(wait.retry_at.saturating_sub(now)).ok()?);
        self.not_ready_budget = self.not_ready_budget.checked_sub(delay)?;
        self.not_ready_waits = wait.refused_probes;
        Some(delay)
    }

    /// Start using a route routing selected, excluding it from later picks.
    fn take_route(&mut self, route: &RouteChoice) {
        self.routes += 1;
        self.routes_tried += 1;
        self.on_route = 0;
        self.prior_exclusions = self.excluded.len();
        self.last_route_keys = route.exclusion_keys();
        for key in route.exclusion_keys() {
            if !self.excluded.contains(&key) {
                self.excluded.push(key);
            }
        }
    }

    pub(super) fn exclusions_before_route(&self) -> Vec<String> {
        self.excluded
            .iter()
            .take(self.prior_exclusions)
            .cloned()
            .collect()
    }

    /// Give the last route back after the usual pause if only this request's
    /// route exclusion blocks it. Do this once per slot: the original failure
    /// may have passed, but a route that keeps failing must not be readmitted again.
    async fn readmit_last_route(&mut self, adequate: &[&str]) -> bool {
        let last = &self.last_route_keys;
        if self.readmitted_last_route || !last.iter().any(|key| adequate.contains(&key.as_str())) {
            return false;
        }
        self.readmitted_last_route = true;
        self.excluded.retain(|key| !last.contains(key));
        let pause = BACKOFF[self.pauses.min(BACKOFF.len() - 1)];
        self.pauses += 1;
        tokio::time::sleep(pause).await;
        true
    }

    pub(super) fn reroute_to(&mut self, replacement: RouteChoice) {
        self.take_route(&replacement);
        self.again = Some(replacement);
    }

    pub(super) fn is_backstop_replacement(&self) -> bool {
        self.backstop_replacement
    }

    pub(super) fn take_backstop_replacement(&mut self, replacement: RouteChoice) {
        self.backstop_replacement = true;
        self.reroute_to(replacement);
    }

    /// Ask for the slot's one replacement after a tool loop or an admission
    /// refusal. If routing can't replace it, keep the runner's failure.
    pub(super) async fn reroute_tool_loop<B: LaneBackend + ?Sized>(
        &mut self,
        backend: &B,
        failed_route: &RouteChoice,
        error: &StageError,
    ) -> Option<String> {
        if self.backstop_replacement {
            return None;
        }
        let replacement = self.pick(backend).await.ok()?;
        if replacement
            .exclusion_keys()
            .iter()
            .any(|key| self.excluded.contains(key))
            || (replacement.model.provider == failed_route.model.provider
                && replacement.model.model == failed_route.model.model)
        {
            backend.settle_route(&replacement, RouteSettlement::NotReached(error.clone()));
            return None;
        }
        let key = replacement.model.route_key();
        self.take_backstop_replacement(replacement);
        Some(key)
    }

    /// After the runner refused a send before starting a run, ask routing once
    /// per slot for another model, as long as the slot hasn't used its one
    /// replacement. True when the replacement was taken: the slot's next
    /// attempt runs on it in a new session.
    pub(super) async fn admission_switch<B: LaneBackend + ?Sized>(
        &mut self,
        backend: &B,
        route: &RouteChoice,
        error: &StageError,
    ) -> bool {
        if self.admission_switch_asked {
            return false;
        }
        self.admission_switch_asked = true;
        self.reroute_tool_loop(backend, route, error)
            .await
            .is_some()
    }

    /// Whether the next attempt already has its route, taken while the last
    /// attempt was still running.
    pub(super) fn has_pending_route(&self) -> bool {
        self.again.is_some()
    }

    /// How long to wait before sending again on a session whose send the
    /// runner refused before starting a run: the time the refusal names,
    /// otherwise the next backoff pause. No cap: the wait lasts as long as
    /// routing says, and the request's own lifetime bounds it.
    pub(super) fn admission_pause(&mut self, transient: &Transient) -> Duration {
        transient.retry_after.unwrap_or_else(|| {
            let pause = BACKOFF[self.pauses.min(BACKOFF.len() - 1)];
            self.pauses += 1;
            pause
        })
    }

    /// Ask routing once after a runner misses a deadline, without the routes tried
    /// so far. A route on the same runner ends the slot like no route at all.
    async fn failover_route<B: LaneBackend + ?Sized>(
        &mut self,
        backend: &B,
    ) -> Option<RouteChoice> {
        let RunnerFailover::Pending { placement, refusal } =
            std::mem::replace(&mut self.runner_failover, RunnerFailover::Used)
        else {
            return None;
        };
        match self.pick(backend).await {
            Ok(route) if runner_placement(&route) != placement => {
                self.take_route(&route);
                Some(route)
            }
            Ok(route) => {
                // Settle the unused pick so routing doesn't wait on its outcome.
                backend.settle_route(&route, RouteSettlement::NotReached(refusal.clone()));
                self.runner_refusal = Some(refusal);
                None
            }
            Err(_) => {
                self.runner_refusal = Some(refusal);
                None
            }
        }
    }

    /// The next attempt number of a session reopened on the same route after a
    /// runner interruption. Each reopen counts as an attempt of the slot.
    pub(super) fn count_reopen(&mut self) -> usize {
        self.attempts += 1;
        self.attempts
    }

    fn end_runner_wait(&mut self, route: &RouteChoice, refusal: StageError) {
        match self.runner_failover {
            RunnerFailover::NotNeeded => {
                self.runner_failover = RunnerFailover::Pending {
                    placement: runner_placement(route),
                    refusal,
                };
            }
            RunnerFailover::Pending { .. } | RunnerFailover::Used => {
                self.runner_refusal = Some(refusal);
            }
        }
    }

    pub(super) async fn runner_open_pause(
        &mut self,
        route: &RouteChoice,
        error: &StageError,
        elapsed: Duration,
    ) -> bool {
        if !error.unanswered_describe() {
            return self.runner_pause(route, error).await;
        }
        // Charge the failed check and its retry wait, not checks that confirmed a
        // restart. Changing models on the same placement doesn't renew the budget.
        let remaining = self
            .describe_budgets
            .entry(runner_placement(route))
            .or_insert(UNANSWERED_DESCRIBE_BUDGET);
        let pause =
            BACKOFF[self.pauses.min(BACKOFF.len() - 1)].min(remaining.saturating_sub(elapsed));
        let started = tokio::time::Instant::now();
        if !pause.is_zero() {
            self.pauses = (self.pauses + 1).min(BACKOFF.len() - 1);
            tokio::time::sleep(pause).await;
        }
        *remaining = remaining.saturating_sub(elapsed + started.elapsed());
        if remaining.is_zero() {
            self.end_runner_wait(route, error.clone());
            return false;
        }
        // A subsequent lost run must not count this separate wait as a lost run.
        if self.lost_run_since.is_some() {
            self.lost_run_since = Some(tokio::time::Instant::now());
        }
        true
    }

    /// A runner interruption on `route`: its runner is away or lost the run. Wait
    /// the next backoff pause and answer true, so the same route can be asked
    /// again. An absent runner is asked for as long as the slot lives. Answer
    /// false once a serving runner's lost runs have spent [`LOST_RUN_BUDGET`], or
    /// a send missed the runner's own start deadline: the slot's next route is its
    /// one failover pick, and after that the slot fails with `runner_unavailable`.
    pub(super) async fn runner_pause(&mut self, route: &RouteChoice, error: &StageError) -> bool {
        let start_deadline_expired = error.runner_start_deadline_expired();
        let run_lost = error.run_lost();
        if run_lost {
            let counted = self
                .lost_run_since
                .map_or(Duration::ZERO, |at| at.elapsed());
            self.lost_run_budget = self.lost_run_budget.saturating_sub(counted);
        }
        if start_deadline_expired || (run_lost && self.lost_run_budget.is_zero()) {
            let cause = format!("{}: {}", error.code, short_line(&error.message, 350));
            let refusal = runner_unavailable_refusal(
                &route.model.route_key(),
                &cause,
                start_deadline_expired,
            );
            self.end_runner_wait(route, refusal);
            return false;
        }
        let mut pause = BACKOFF[self.pauses.min(BACKOFF.len() - 1)];
        if run_lost {
            pause = pause.min(self.lost_run_budget);
            self.lost_run_budget -= pause;
        }
        self.pauses = (self.pauses + 1).min(BACKOFF.len() - 1);
        tokio::time::sleep(pause).await;
        // Restarting the count after every pause leaves out the time the runner was away.
        if run_lost || self.lost_run_since.is_some() {
            self.lost_run_since = Some(tokio::time::Instant::now());
        }
        true
    }

    /// The refusal the slot ends with when its runner gave it no run in time.
    pub(super) fn runner_refusal(&self) -> Option<&StageError> {
        self.runner_refusal.as_ref()
    }

    /// One line per failed attempt, for the refusal text, with the attempts past
    /// the first [`REPORT_ENTRY_LIMIT`] summed up in a last line.
    pub(super) fn failure_lines(&self) -> Vec<String> {
        let mut lines = self.failures.clone();
        if self.failures_omitted > 0 {
            lines.push(format!(
                "{} more failed attempts are not listed.",
                self.failures_omitted
            ));
        }
        lines
    }

    fn note_failure(&mut self, line: String) {
        if self.failures.len() < REPORT_ENTRY_LIMIT {
            self.failures.push(line);
        } else {
            self.failures_omitted += 1;
        }
    }

    fn capacity_delay(&mut self, reset: i64, now: i64) -> Duration {
        let retry_at = if reset > now {
            reset
        } else {
            // A stale date can recur while routing catches up. Space out those
            // probes rather than asking in a tight loop.
            crate::routing_wait::account_recheck_at(now, i64::MAX, self.selection_waits as i64)
        };
        self.selection_waits = self.selection_waits.saturating_add(1);
        Duration::from_millis(u64::try_from(retry_at.saturating_sub(now)).unwrap_or(0))
    }

    /// Record a failed attempt on `route`. Returns true when the next attempt
    /// asks the same route again; the pause before it has then already been
    /// waited, and the route's settlement belongs to that next attempt.
    pub(super) async fn failed(&mut self, route: &RouteChoice, error: &StageError) -> bool {
        self.note_failure(describe(route, error));
        self.record_attempt_failure(error);
        if error.terminal_interruption() {
            if !self.interruption_replays.insert(route.model.route_key()) {
                return false;
            }
            tokio::time::sleep(BACKOFF[0]).await;
            self.again = Some(route.clone());
            return true;
        }
        if let Some(reset) = error
            .transient
            .as_ref()
            .and_then(|t| t.capacity_reset_at_ms)
        {
            // The run ended; settle its decision and select a new one. The same
            // route is eligible, but the next attempt gets its own send receipt.
            self.terminal_capacity_reset = Some(reset);
            self.excluded.truncate(self.prior_exclusions);
            self.routes -= 1;
            return false;
        }
        if error.runner_interruption() {
            if !self.runner_pause(route, error).await {
                return false;
            }
            self.again = Some(route.clone());
            return true;
        }
        self.on_route += 1;
        if error.account_refusal() {
            // Bare provider ids become routing/v1 exclude_providers, keeping
            // another model on the same refused account out of this request.
            if !self.excluded.contains(&route.model.provider) {
                self.excluded.push(route.model.provider.clone());
            }
            return false;
        }
        let Some(transient) = error.transient.as_ref().filter(|t| t.same_route) else {
            return false;
        };
        if self.on_route >= FAILURES_PER_ROUTE {
            return false;
        }
        let pause = transient
            .retry_after
            .unwrap_or(BACKOFF[self.pauses.min(BACKOFF.len() - 1)]);
        if pause > MAX_RETRY_AFTER {
            return false;
        }
        self.pauses += 1;
        tokio::time::sleep(pause).await;
        self.again = Some(route.clone());
        true
    }

    /// Record an attempt whose session never opened. The next attempt asks
    /// routing for another route.
    pub(super) fn not_reached(&mut self, route: &RouteChoice, error: &StageError) {
        self.on_route += 1;
        self.note_retry_hint(error);
        self.note_failure(describe(route, error));
    }

    pub(super) fn record_attempt_failure(&mut self, error: &StageError) {
        if error.is_incomplete_reply() {
            self.incomplete_reply = Some(error.clone());
        }
        self.note_retry_hint(error);
        let mut failure = format!(
            "{}: {}",
            short_line(&error.code, 80),
            short_line(&said(&error.message), 350),
        );
        // These accounts stay refused until the person changes something. An empty balance or
        // a used-up pool isn't among them: it may fill up again without the person.
        if matches!(
            error.code.as_str(),
            "ENTITLEMENT_ERROR"
                | "account_not_authorized"
                | "client_attestation_denied"
                | crate::llm_runner_consumer::credential_refusal::OAUTH_NOT_ALLOWED
        ) {
            if !failure.ends_with(['.', '!']) {
                failure.push('.');
            }
            failure.push_str(" The provider doesn't let this account run models this way. The person can sign the account out in Alfonso, or allow it again at the provider.");
        }
        self.last_attempt_failure = Some(failure);
    }

    pub(super) fn incomplete_reply(&self) -> Option<&StageError> {
        self.incomplete_reply.as_ref()
    }

    /// Prefer the incomplete reply that lost the answer, except when the
    /// replacement failed: its own failure is the reason the slot stopped.
    pub(super) fn final_failure(&mut self, error: StageError) -> StageError {
        if self.backstop_replacement {
            self.record_attempt_failure(&error);
            return error;
        }
        self.incomplete_reply().cloned().unwrap_or(error)
    }

    /// Whether the slot may still ask routing for another route after the
    /// current attempt fails. The cut log uses it to say whether the cut
    /// started a retry on another route.
    pub(super) fn has_route_attempt_left(&self) -> bool {
        self.routes < SLOT_ATTEMPTS && self.runner_refusal.is_none()
    }

    /// Remember when a failed attempt's error said the send may be tried again.
    fn note_retry_hint(&mut self, error: &StageError) {
        let Some(pause) = error.transient.as_ref().and_then(|t| t.retry_after) else {
            return;
        };
        let pause_ms = i64::try_from(pause.as_millis()).unwrap_or(i64::MAX);
        let Ok(at) = u64::try_from(crate::routing_wait::now_ms().saturating_add(pause_ms)) else {
            return;
        };
        self.failure_retry_at_ms = self.failure_retry_at_ms.max(Some(at));
    }

    /// The time the slot's refusal names for retrying, in Unix milliseconds.
    fn retry_at_ms(&self) -> Option<u64> {
        // When routing's time still applies, use the later of it and any
        // failed attempt's retry hint.
        self.routing_retry_at_ms.max(self.failure_retry_at_ms)
    }

    pub(super) fn exhaustion(&self) -> RouteExhaustion {
        RouteExhaustion {
            retry_at_ms: self.retry_at_ms(),
            last_attempt_failure: self.last_attempt_failure.clone(),
            routing_reason: self.routing_reason.clone(),
        }
    }

    pub(super) fn routing_retry(&self) -> Option<(Slot, u64)> {
        self.retry_at_ms().map(|at| (self.slot, at))
    }
}

fn describe(route: &RouteChoice, error: &StageError) -> String {
    let class = match &error.transient {
        Some(_) => "transient",
        None => "non-transient",
    };
    format!(
        "{} failed with a {class} error ({}): {}",
        route.model.route_key(),
        short_line(&error.code, 80),
        short_line(&said(&error.message), 350),
    )
}

/// A provider's error message with the sentence from its JSON body in place of the body.
fn said(message: &str) -> std::borrow::Cow<'_, str> {
    let sentence = message.find('{').and_then(|at| {
        let body = serde_json::Deserializer::from_str(&message[at..])
            .into_iter::<Value>()
            .next()?
            .ok()?;
        let sentence = [&body["error"]["message"], &body["message"]]
            .into_iter()
            .find_map(Value::as_str)
            .filter(|sentence| !sentence.trim().is_empty())?;
        Some(format!("{}{sentence}", &message[..at]))
    });
    sentence.map_or(message.into(), Into::into)
}

fn short_line(text: &str, max_bytes: usize) -> String {
    let mut line =
        crate::text_bounds::truncate_utf8_bytes(text, max_bytes).replace(['\r', '\n'], " ");
    if text.len() > max_bytes {
        line.push('…');
    }
    line
}
