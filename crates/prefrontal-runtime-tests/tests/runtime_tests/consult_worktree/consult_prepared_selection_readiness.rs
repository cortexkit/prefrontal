use super::consult::{create_runtime_consult, FakeRouteCooldownRecorder};
use crate::manager_runtime::{tests::runtime_with_cooldown_recorder, ManagerRuntime};
use crate::peer_presence::BoxFuture;
use crate::routing_cooldown::{
    v1_select_refusal_error, PinOnlySelection, RouteCooldownRecorder, RouteCooldownUpdate,
    RouteSelectInput, RouteSelectResult,
};
use crate::routing_wait::{refusal_fixture, RoutingWait, MAX_ROUTING_WAIT_MS};
use prefrontal_core::consult::{
    ConsultPhase, ConsultRecord, ConsultStore, LlmAttemptRecord, LlmAttemptState,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const ROUTE: &str = "kimi-for-coding/k2";
const CASES: [(&str, i64); 2] = [("catalog_withdrawn", 60_000), ("routing_not_ready", 5_000)];

struct ReadinessRouter {
    refusal: Mutex<Option<String>>,
    requests: Mutex<Vec<RouteSelectInput>>,
    ready: FakeRouteCooldownRecorder,
}

impl RouteCooldownRecorder for ReadinessRouter {
    fn record_cooldown(&self, _: RouteCooldownUpdate) -> BoxFuture<'_, Result<(), String>> {
        panic!("a model-list refusal must not mark an account or route unhealthy")
    }

    fn select_route(
        &self,
        _: RouteSelectInput,
    ) -> BoxFuture<'_, Result<RouteSelectResult, String>> {
        panic!("a frozen review seat must not fall back to another model")
    }

    fn select_route_pin_only(
        &self,
        input: RouteSelectInput,
    ) -> BoxFuture<'_, Result<PinOnlySelection, String>> {
        self.requests.lock().unwrap().push(input.clone());
        let refusal = self.refusal.lock().unwrap().clone();
        Box::pin(async move {
            match refusal {
                Some(error) => Err(error),
                None => self.ready.select_route_pin_only(input).await,
            }
        })
    }
}

fn fixture(
    reason: &str,
) -> (
    Arc<ManagerRuntime>,
    Arc<ReadinessRouter>,
    ConsultRecord,
    LlmAttemptRecord,
) {
    let refusal = serde_json::from_value(refusal_fixture(reason)).unwrap();
    let router = Arc::new(ReadinessRouter {
        refusal: Mutex::new(Some(v1_select_refusal_error(&refusal))),
        requests: Mutex::default(),
        ready: FakeRouteCooldownRecorder::default(),
    });
    let rt = runtime_with_cooldown_recorder(router.clone());
    let consult = create_runtime_consult(&rt, "ct-prepared-selection-readiness", &[]);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET phase='fanout',round=0 WHERE consult_id=?1",
        [&consult.consult_id],
    )
    .unwrap();
    let consult = rt.store.get_consult(&consult.consult_id).unwrap().unwrap();
    // Record the prepared seat without kicking the drive; the test supplies the admission clock.
    let input = rt
        .campaign
        .consult_attempt_input(
            rt.campaign_ports(),
            &consult,
            ConsultPhase::Fanout,
            0,
            &format!("slot0:{ROUTE}"),
            1,
            ROUTE,
            &json!({}),
            "review".into(),
            None,
            None,
            json!([]),
            None,
            None,
        )
        .unwrap();
    rt.store
        .prepare_llm_attempt(&input, input.next_action_at)
        .unwrap();
    let attempt = rt
        .store
        .get_llm_attempt(&input.attempt_id)
        .unwrap()
        .unwrap();
    (rt, router, consult, attempt)
}

async fn hold(
    rt: &Arc<ManagerRuntime>,
    consult: &ConsultRecord,
    mut attempt: LlmAttemptRecord,
    reason: &str,
    first_ms: i64,
) -> (LlmAttemptRecord, RoutingWait) {
    let now = attempt.next_action_at;
    assert!(
        !rt.campaign
            .admit_frozen_consult_attempt(rt.owned_campaign_ports(), consult, &mut attempt, now)
            .await
    );
    let stored = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.state,
        LlmAttemptState::Prepared,
        "{reason} must defer the prepared review seat"
    );
    assert_eq!(stored.send_id, attempt.send_id);
    assert_eq!(stored.next_action_at, now + first_ms);
    let wait = RoutingWait::from_error_json(stored.error_json.as_deref()).unwrap();
    assert_eq!(wait.reason, reason);
    assert_eq!(wait.retry_at, stored.next_action_at);
    assert_eq!(wait.deadline, now + MAX_ROUTING_WAIT_MS);
    (stored, wait)
}

#[tokio::test]
async fn prepared_review_waits_for_selection_readiness_and_readmits_the_same_seat() {
    for (reason, first_ms) in CASES {
        let (rt, router, consult, attempt) = fixture(reason);
        let (mut held, wait) = hold(&rt, &consult, attempt, reason, first_ms).await;
        *router.refusal.lock().unwrap() = None;
        assert!(
            !rt.campaign
                .admit_frozen_consult_attempt(
                    rt.owned_campaign_ports(),
                    &consult,
                    &mut held,
                    wait.retry_at - 1
                )
                .await
        );
        assert_eq!(
            router.requests.lock().unwrap().len(),
            1,
            "no admission before the durable retry time"
        );

        assert!(
            rt.campaign
                .admit_frozen_consult_attempt(
                    rt.owned_campaign_ports(),
                    &consult,
                    &mut held,
                    wait.retry_at
                )
                .await
        );
        let reread = rt.store.get_llm_attempt(&held.attempt_id).unwrap().unwrap();
        assert_eq!(reread.state, LlmAttemptState::Prepared);
        assert_eq!(reread.send_id, held.send_id);
        let context: Value =
            serde_json::from_str(reread.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["decisionId"], format!("pin-decision:{ROUTE}"));
        let requests = router.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests
            .iter()
            .all(|request| request.pin == Some(json!({"model": ROUTE}))
                && request.pin_fallback.is_none()));
    }
}

#[tokio::test]
async fn prepared_review_selection_readiness_expires_with_the_saved_refusal() {
    for (reason, first_ms) in CASES {
        let (rt, router, consult, attempt) = fixture(reason);
        let (mut held, wait) = hold(&rt, &consult, attempt, reason, first_ms).await;
        *router.refusal.lock().unwrap() = None;
        assert!(
            !rt.campaign
                .admit_frozen_consult_attempt(
                    rt.owned_campaign_ports(),
                    &consult,
                    &mut held,
                    wait.deadline + 1
                )
                .await,
            "{reason} must not admit the seat after its deadline"
        );
        let failed = rt.store.get_llm_attempt(&held.attempt_id).unwrap().unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        let evidence = failed.error_json.as_deref().unwrap();
        let error: Value = serde_json::from_str(evidence).unwrap();
        assert_eq!(error["code"], reason);
        assert_eq!(
            error["message"],
            format!("{reason}: routing wait cap reached")
        );
        assert_eq!(RoutingWait::from_error_json(Some(evidence)), Some(wait));
        assert_eq!(
            router.requests.lock().unwrap().len(),
            1,
            "do not ask Routing after the deadline"
        );
    }
}

/// The time for an unreachable Routing can run out while core is stopped, so the seat fails only
/// after one more question that Routing doesn't answer either.
#[tokio::test]
async fn a_prepared_seat_asks_an_unreachable_routing_once_more_past_the_limit() {
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};
    for answers in [true, false] {
        let (rt, router, consult, mut attempt) = fixture("routing_not_ready");
        let started = attempt.next_action_at;
        let outage = Refusal::with(
            RefusalCode::RoutingUnavailable,
            "Sample outage",
            &json!({"routing_outage_since_ms": started}),
        );
        *router.refusal.lock().unwrap() = Some(v1_select_refusal_error(&outage));
        let admit = |attempt: LlmAttemptRecord, now: i64| {
            let (rt, consult) = (&rt, &consult);
            async move {
                let mut attempt = attempt;
                rt.campaign
                    .admit_frozen_consult_attempt(
                        rt.owned_campaign_ports(),
                        consult,
                        &mut attempt,
                        now,
                    )
                    .await
            }
        };
        let id = attempt.attempt_id.clone();
        assert!(!admit(attempt, started).await);
        attempt = rt.store.get_llm_attempt(&id).unwrap().unwrap();
        let wait = RoutingWait::from_error_json(attempt.error_json.as_deref()).unwrap();
        assert_eq!(wait.reason, "routing_outage");
        assert_eq!(wait.deadline, started + 15 * 60_000);

        if answers {
            *router.refusal.lock().unwrap() = None;
        }
        assert_eq!(admit(attempt, wait.deadline + 5 * 60_000).await, answers);
        let state = rt.store.get_llm_attempt(&id).unwrap().unwrap().state;
        let expected = if answers {
            LlmAttemptState::Prepared
        } else {
            LlmAttemptState::Failed
        };
        assert_eq!(state, expected);
        assert_eq!(router.requests.lock().unwrap().len(), 2);
    }
}
