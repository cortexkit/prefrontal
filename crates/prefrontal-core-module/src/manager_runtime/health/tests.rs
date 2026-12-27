use super::*;
use crate::manager_runtime::tests::runtime;

#[test]
fn causes_baseline_store_health_findings() {
    use prefrontal_base::checkouts::preserve::WorktreePreservationFailureRow;
    use prefrontal_core::effects::store::UnsettledCriticalIntentRow;
    use prefrontal_core_store::OwnerHeldIntent;
    use subc_client_rs::HealthStatus;

    let rt = runtime();
    let now = 2_000_000;
    let base = HealthStoreSnapshot {
        computed_at: now,
        ..Default::default()
    };
    let cases = [
        (HealthStoreSnapshot { store_error: Some("read refused".into()), ..base.clone() },
         "Couldn't read its own store to check its health.", "store read failed on last health pass: read refused"),
        (HealthStoreSnapshot { worktree_preservation_failures: vec![WorktreePreservationFailureRow {
            task_id: "task".into(), path: "/checkout".into(), retry_count: 3, last_error: "disk is full".into(),
            error_code: None, next_retry_at: now, owner_wait_witness: None, terminal: false, terminal_at: 0,
        }], ..base.clone() },
         "Couldn't save a finished worker's checkout.", "worktree preservation failed 3 consecutive times for task: disk is full"),
        (HealthStoreSnapshot { owner_held: vec![OwnerHeldIntent {
            effect_id: "held".into(), effect_type: "prompt_session".into(), task_id: None,
            directory: "/project".into(), held_since: 1,
        }], ..base.clone() },
         "Agent wake-ups timed out because no chat host was available.", "1 wake(s) held for no host past their bound (settling undelivered): oldest held in /project held 1999s"),
        (HealthStoreSnapshot { critical_unsettled: vec![UnsettledCriticalIntentRow {
            effect_id: "message".into(), status: EffectStatus::SentPending, created_at: now - 121_000,
            reprobe_dispatched_at: None, backlog_since: now - 121_000,
        }], ..base.clone() },
         "Important messages to agents are queued up.", "1 critical unsettled intents past the 120s floor (delivery backlog): 1 sent_pending + 0 outcome_unknown [message sent_pending 121s]"),
        (HealthStoreSnapshot { memory_store_divergence_active: 1, memory_store_divergence_total: 2,
             memory_store_divergence_latest: Some("task".into()), ..base.clone() },
         "Its record of running work doesn't match what's saved.", "memory/store divergence active 1 (boot total 2, latest: task)"),
        (HealthStoreSnapshot { completing: 6, ..base.clone() },
         "Finished work is waiting to be recorded.", "6 tasks stuck completing (recovery not draining)"),
    ];
    let codes = [
        "own_store_unreadable",
        "task_folder_unsaved",
        "no_program_for_messages",
        "messages_waiting",
        "work_records_differ",
        "finished_work_waiting",
    ];
    for ((snap, summary, detail), code) in cases.into_iter().zip(codes) {
        *rt.checkouts.health().lock().unwrap() = snap;
        let assessment = rt.domain_health_assessment_at(now);
        let report = assessment.report;
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(report.summary.as_deref(), Some(summary));
        assert_eq!(report.detail.as_deref(), Some(detail));
        assert_eq!(assessment.causes.for_answer().unwrap().first().code, code);
    }
    *rt.checkouts.health().lock().unwrap() = HealthStoreSnapshot {
        computed_at: now - 660_000,
        completing: 6,
        ..base
    };
    let assessment = rt.domain_health_assessment_at(now);
    let report = assessment.report;
    assert_eq!(report.status, HealthStatus::Degraded);
    assert_eq!(
        report.summary.as_deref(),
        Some("Its saved health snapshot is out of date.")
    );
    assert_eq!(
        report.detail.as_deref(),
        Some("STALE-SNAPSHOT(11m): 6 tasks stuck completing (recovery not draining)")
    );
    assert_eq!(
        assessment
            .causes
            .for_answer()
            .unwrap()
            .into_iter()
            .map(|cause| cause.code)
            .collect::<Vec<_>>(),
        ["health_outdated", "finished_work_waiting"]
    );
}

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
