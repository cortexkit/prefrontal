use super::*;
use crate::sidekick::lanes::{
    Lane, LaneSession, ResearchModel, SessionSpec, SourceRead, TaskContext, TaskResult,
};
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

/// Refuse the queued selections, then let the only model answer.
struct RefuseThenRoute {
    refusals: Mutex<VecDeque<String>>,
    selects: AtomicUsize,
}

impl RefuseThenRoute {
    fn new(refusals: impl IntoIterator<Item = String>) -> Self {
        Self {
            refusals: Mutex::new(refusals.into_iter().collect()),
            selects: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl LaneBackend for RefuseThenRoute {
    async fn select_route(&self, _: Slot, excluded: Vec<String>) -> Result<RouteChoice, String> {
        assert!(
            excluded.is_empty(),
            "no refused pick ran a model to exclude"
        );
        self.selects.fetch_add(1, Ordering::SeqCst);
        if let Some(cause) = self.refusals.lock().unwrap().pop_front() {
            return Err(cause);
        }
        Ok(RouteChoice {
            spend: Default::default(),
            decision_expires_at_ms: None,
            runner: None,
            account_route: None,
            service_tier: None,
            model: ResearchModel {
                provider: "fixture".into(),
                model: "test".into(),
                variant: None,
            },
            family: None,
            decision_id: None,
        })
    }

    async fn open_session(&self, _: SessionSpec) -> Result<Box<dyn LaneSession>, StageError> {
        struct Answer;
        #[async_trait]
        impl LaneSession for Answer {
            async fn send(&mut self, _: String) -> Result<String, StageError> {
                Ok("capacity recovered".into())
            }
        }
        Ok(Box::new(Answer))
    }

    async fn reads(&self, _: usize) -> Vec<SourceRead> {
        unreachable!("route selection does not read sources")
    }

    async fn run_task(&self, _: TaskContext) -> TaskResult {
        unreachable!("route selection does not run a task")
    }
}

fn plan() -> RoutePlan {
    RoutePlan::new(Slot {
        task: 1,
        lane: Lane::Map,
        group: None,
    })
}

fn account_refusal(reason: &str, reset_key: &str, reset: Option<i64>) -> String {
    let mut refusal = Refusal::no_route(NoRouteReason::AccountsBlocked, None);
    refusal.detail.insert("reason".into(), reason.into());
    if let Some(reset) = reset {
        refusal.detail.insert(reset_key.into(), reset.into());
    }
    crate::routing_cooldown::v1_select_refusal_error(&refusal)
}

#[tokio::test(start_paused = true)]
async fn a_lane_waits_through_three_hours_of_dated_quota_refusals_then_answers() {
    // Routing gives a new check-in every fifteen minutes while the account
    // remains blocked, even when its actual allowance resets hours away.
    let checks = 12;
    let mut refused = vec![account_refusal(
        "accounts_blocked",
        "reset_at_ms",
        Some(crate::routing_wait::now_ms() + 900_000),
    )];
    refused.extend((1..checks).map(|_| {
        let refusal = Refusal::with(
            RefusalCode::AccountPoolReserveLimited,
            "Check the account again later",
            &serde_json::json!({"retry_after_s": 900}),
        );
        crate::routing_cooldown::v1_select_refusal_error(&refusal)
    }));
    let backend = RefuseThenRoute::new(refused);
    let scratch = prefrontal_test_support::ScratchDir::new("sidekick-quota-check-ins");
    let context = TaskContext {
        position: 1,
        task: crate::sidekick::lanes::Task::Map {
            map: "find the source".into(),
            root: None,
        },
        binding: scratch.path().into(),
        limits: crate::sidekick::lanes::LeadLimits {
            capture: crate::changed_text::CaptureLimits {
                per_file_bytes: 1024,
                total_bytes: 1024,
            },
            hunk_budget_tokens: 100,
            max_groups: 1,
            map_inline_tokens: None,
        },
    };
    let mut report = crate::sidekick::lanes::TaskReport::default();
    let started = Instant::now();
    let answer =
        crate::sidekick::lanes::run_session(&backend, &context, None, "read".into(), &mut report)
            .await
            .unwrap();
    assert_eq!(answer, "capacity recovered");
    assert!(
        started.elapsed() >= Duration::from_secs(3 * 3600 - 1),
        "no early retry: {:?}",
        started.elapsed()
    );
    assert_eq!(backend.selects.load(Ordering::SeqCst), checks + 1);
    assert_eq!(report.sessions_opened, 1);
    assert!(report.failures.is_empty());
}

#[tokio::test(start_paused = true)]
async fn undated_capacity_refusal_fails_without_waiting() {
    let backend = RefuseThenRoute::new([account_refusal(
        "account_pool_exhausted",
        "reset_at_ms",
        None,
    )]);
    let mut plan = plan();
    let started = Instant::now();

    assert!(matches!(plan.next(&backend).await, Next::Exhausted));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(backend.selects.load(Ordering::SeqCst), 1);
    assert_eq!(plan.routing_retry_at_ms, None);
    assert!(plan.exhaustion().routing_reason.is_some());
}

#[tokio::test(start_paused = true)]
async fn non_account_no_route_fails_without_waiting() {
    let reset = crate::routing_wait::now_ms() + 1_000;
    let cause = crate::routing_cooldown::v1_select_refusal_error(&Refusal::no_route(
        NoRouteReason::AllInadequate,
        Some(reset as u64),
    ));
    let backend = RefuseThenRoute::new([cause]);
    let mut plan = plan();
    let started = Instant::now();

    assert!(matches!(plan.next(&backend).await, Next::Exhausted));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(backend.selects.load(Ordering::SeqCst), 1);
    assert!(plan.exhaustion().routing_reason.is_some());
}

#[tokio::test(start_paused = true)]
async fn account_availability_reasons_use_an_earlier_reset_with_either_spelling() {
    for reason in [
        "account_pool_reserve_limited",
        "account_pool_exhausted",
        "accounts_blocked",
        "concurrency_full",
    ] {
        for key in ["reset_at_ms", "resets_at_ms"] {
            let reset = crate::routing_wait::now_ms() + 1_000;
            let backend = RefuseThenRoute::new([account_refusal(reason, key, Some(reset))]);
            let mut plan = plan();
            let started = Instant::now();

            assert!(matches!(
                plan.next(&backend).await,
                Next::Run { attempt: 1, .. }
            ));
            assert!(started.elapsed() > Duration::ZERO, "{reason}, {key}");
            assert!(
                started.elapsed() <= Duration::from_secs(1),
                "{reason}, {key}: {:?}",
                started.elapsed()
            );
            assert_eq!(backend.selects.load(Ordering::SeqCst), 2);
        }
    }
}

fn not_ready() -> String {
    let refusal =
        serde_json::from_value(crate::routing_wait::refusal_fixture(ROUTING_NOT_READY)).unwrap();
    crate::routing_cooldown::v1_select_refusal_error(&refusal)
}

/// Routing answers this while it starts, or while it can't read what a choice depends on.
#[tokio::test(start_paused = true)]
async fn a_lookup_waits_until_routing_can_choose() {
    let backend = RefuseThenRoute::new((0..3).map(|_| not_ready()));
    let mut plan = plan();
    let started = Instant::now();

    assert!(matches!(
        plan.next(&backend).await,
        Next::Run { attempt: 1, .. }
    ));
    assert_eq!(started.elapsed(), Duration::from_secs(5 + 10 + 20));
    assert_eq!(backend.selects.load(Ordering::SeqCst), 4);

    let mut refusal = crate::routing_wait::refusal_fixture(ROUTING_NOT_READY);
    refusal["detail"]["reason"] = PROJECT_SETTINGS.into();
    let refusal = serde_json::from_value(refusal).unwrap();
    let backend =
        RefuseThenRoute::new([crate::routing_cooldown::v1_select_refusal_error(&refusal)]);
    assert!(matches!(
        self::plan().next(&backend).await,
        Next::Run { attempt: 1, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn a_lookup_says_why_when_routing_stays_unready() {
    let backend = RefuseThenRoute::new((0..100).map(|_| not_ready()));
    let mut plan = plan();
    let started = Instant::now();

    assert!(matches!(plan.next(&backend).await, Next::Exhausted));
    let waited = started.elapsed();
    assert!(
        waited > Duration::from_secs(28 * 60) && waited <= Duration::from_secs(30 * 60),
        "{waited:?}"
    );
    assert!(plan.exhaustion().routing_reason.is_some());
}

#[tokio::test(start_paused = true)]
async fn account_rechecks_back_off_when_the_dated_refusal_is_stale() {
    let reset = Some(crate::routing_wait::now_ms() - 1_000);
    let backend = RefuseThenRoute::new(
        (0..2).map(|_| account_refusal("accounts_blocked", "reset_at_ms", reset)),
    );
    let mut plan = plan();
    let started = Instant::now();

    assert!(matches!(
        plan.next(&backend).await,
        Next::Run { attempt: 1, .. }
    ));
    assert_eq!(started.elapsed(), Duration::from_secs(45));
    assert_eq!(backend.selects.load(Ordering::SeqCst), 3);
}

#[test]
fn only_the_requests_own_exclusions_count_as_excluded_blocks() {
    let refusal = |reason: NoRouteReason, groups: serde_json::Value| {
        let mut refusal = Refusal::no_route(reason, None);
        refusal.detail.insert("blockingCauses".into(), groups);
        refusal
    };
    let excluded = vec!["opencode-go/hy4-flash".to_string()];
    let only_excluded = refusal(
        NoRouteReason::NoAvailableModel,
        serde_json::json!([{"reason": "excluded", "count": 1,
            "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]}]),
    );
    assert_eq!(
        request_excluded_adequate_routes(&only_excluded, &excluded),
        ["opencode-go/hy4-flash"]
    );
    // A no_available_model refusal may label the route unavailable; the
    // request's own exclusion list still shows why it was left out.
    let listed = refusal(
        NoRouteReason::NoAvailableModel,
        serde_json::json!([{"reason": "unavailable", "count": 1,
            "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]}]),
    );
    assert_eq!(
        request_excluded_adequate_routes(&listed, &excluded),
        ["opencode-go/hy4-flash"]
    );
    assert!(request_excluded_adequate_routes(&listed, &[]).is_empty());
    let concurrency = refusal(
        NoRouteReason::ConcurrencyFull,
        serde_json::json!([{"reason": "concurrency_full", "count": 1,
            "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]}]),
    );
    assert!(request_excluded_adequate_routes(&concurrency, &excluded).is_empty());
    let mixed = refusal(
        NoRouteReason::NoAvailableModel,
        serde_json::json!([
            {"reason": "concurrency_full", "adequateRoutes": [{"routeKey": "other/x"}]},
            {"reason": "excluded", "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]}
        ]),
    );
    assert_eq!(
        request_excluded_adequate_routes(&mixed, &excluded),
        ["opencode-go/hy4-flash"]
    );
    // A routing setting that switches a route off is not this request's exclusion.
    let operator = refusal(
        NoRouteReason::NoAvailableModel,
        serde_json::json!([{"reason": "excluded_by_operator", "count": 1,
            "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]}]),
    );
    assert!(request_excluded_adequate_routes(&operator, &excluded).is_empty());
    let also_operator = refusal(
        NoRouteReason::NoAvailableModel,
        serde_json::json!([
            {"reason": "excluded", "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]},
            {"reason": "excluded_by_operator", "adequateRoutes": [{"routeKey": "opencode-go/hy4-flash"}]}
        ]),
    );
    assert!(request_excluded_adequate_routes(&also_operator, &excluded).is_empty());
    // Without adequate routes nothing shows the excluded route could serve.
    let unnamed = refusal(
        NoRouteReason::NoAvailableModel,
        serde_json::json!([{"reason": "excluded", "count": 3}]),
    );
    assert!(request_excluded_adequate_routes(&unnamed, &excluded).is_empty());
}
