use super::*;
use crate::manager_runtime::tests::runtime;

#[test]
fn account_reprobe_health_ages_from_dispatch_not_from_quota_wait() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
    use subc_client_rs::HealthStatus;

    let rt = runtime();
    let now = now_ms();
    let created_at = now - 975_000;
    let retry_at = created_at + 900_000;
    let dispatch_at = retry_at + 1_000;
    let input = RecordIntentInput {
        effect_id: "account-reprobe-bg_health-run-sid-original".into(),
        task_id: None,
        effect_type: "prompt_session".into(),
        target_session: Some("session".into()),
        owner_provider: BROCA_SUBSTRATE_OWNER.into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    let reason = "account_pool_exhausted";
    let wait = json!({"code":reason,"routingWait":{"reason":reason,"retry_at":retry_at,"deadline":i64::MAX}}).to_string();
    rt.store
        .record_routing_retry_effect(&input, reason, &wait, retry_at, created_at)
        .unwrap();
    rt.refresh_health_store_snapshot(dispatch_at);
    assert_eq!(rt.domain_health_at(dispatch_at).status, HealthStatus::Ok);

    rt.store
        .release_routing_effect_hold(&input.effect_id, 0, dispatch_at)
        .unwrap();
    rt.store
        .bump_reconcile(&input.effect_id, now + 1_000)
        .unwrap();
    rt.refresh_health_store_snapshot(now);
    let health = rt.domain_health_at(now);
    assert_eq!(health.status, HealthStatus::Ok, "{:?}", health.detail);
    let metrics = health.metrics.unwrap();
    assert_eq!(metrics["criticalUnsettledPastFloor"], json!(0));
    assert_eq!(metrics["outcomeUnknownCritical"], json!(1));
    assert_eq!(
        metrics["criticalUnsettledIntents"][0]["backlogSince"],
        json!(dispatch_at)
    );

    let overdue = dispatch_at + CRITICAL_UNSETTLED_AGE_FLOOR_MS + 1;
    rt.refresh_health_store_snapshot(overdue);
    let health = rt.domain_health_at(overdue);
    assert_eq!(health.status, HealthStatus::Degraded);
    assert_eq!(
        health.metrics.unwrap()["criticalUnsettledPastFloor"],
        json!(1)
    );
}
