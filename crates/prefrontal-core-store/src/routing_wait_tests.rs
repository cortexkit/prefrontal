use super::*;
use prefrontal_core::effects::{
    store::EffectStore,
    types::{EffectStatus, IntentOutcome, RecordIntentInput},
};

#[test]
fn refused_cancelled_quota_move_is_settled_and_prunable() {
    let scratch = crate::ScratchDir::new("cancelled-quota-move");
    let descriptor = crate::dev_descriptor(
        "cancelled-quota-move",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                 VALUES('wi_cancelled','task','Cancelled slice','cancelled',1,2);
                 INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
                 VALUES('bg_previous','cancelled','cancelled',1,2);
                 INSERT INTO effect_intent(effect_id,task_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at,next_reconcile_at)
                 VALUES('move','bg_previous','quota_model_move','substrate:broca',0,
                        '{\"taskId\":\"bg_previous\",\"itemId\":\"wi_cancelled\"}','sent_pending',1,2);",
            )
        })
        .unwrap();

    assert!(store.refuse_cancelled_quota_move("move").unwrap());
    let intent = store.get_intent("move").unwrap().unwrap();
    assert_eq!(intent.status, EffectStatus::Superseded);
    assert!(
        intent.settled_at.is_some(),
        "the superseded quota move needs a settlement timestamp for retention"
    );
    assert_eq!(store.prune_settled_intents(i64::MAX).unwrap(), 1);
    assert!(store.get_intent("move").unwrap().is_none());
}

#[test]
fn mason_routing_wait_after_does_not_wait_for_the_writer() {
    let scratch = crate::ScratchDir::new("routing-wait-reader");
    let descriptor = crate::dev_descriptor(
        "routing-wait-reader",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = std::sync::Arc::new(crate::open_migrated_for_tests(&descriptor).unwrap());
    let held = store.hold_writer_for_test("routing-wait-reader");
    std::thread::scope(|scope| {
        let (sent, received) = std::sync::mpsc::channel();
        let store = std::sync::Arc::clone(&store);
        scope.spawn(move || {
            sent.send(store.mason_routing_wait_after("missing", None))
                .unwrap();
        });
        let result = received.recv_timeout(std::time::Duration::from_secs(2));
        drop(held);
        assert!(result
            .expect("routing-wait read waited for the writer")
            .unwrap()
            .is_none());
    });
}

#[test]
fn account_wait_is_held_across_reopen_until_the_retry_attempt() {
    let scratch = crate::ScratchDir::new("account-wait-hold");
    let path = scratch.path().join("core.sqlite");
    let descriptor = crate::dev_descriptor("account-wait", path.to_string_lossy());
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let input = RecordIntentInput {
        effect_id: "account-reprobe-held".into(),
        task_id: None,
        effect_type: "prompt_session".into(),
        target_session: Some("session".into()),
        owner_provider: "substrate:broca".into(),
        intent_epoch: 7,
        transport: None,
        payload_json: r#"{"send_id":"unchanged-send"}"#.into(),
        reconcile_deadline: None,
    };
    let wait = r#"{"code":"account_pool_exhausted","routingWait":{"reason":"account_pool_exhausted","retry_at":900001,"deadline":9223372036854775807}}"#;
    store
        .record_routing_retry_effect(&input, "account_pool_exhausted", wait, 900_001, 1)
        .unwrap();
    drop(store);
    let store = AlfonsoCoreStore::open(&descriptor).unwrap();
    let hold: (String, i64) = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT hold_reason,hold_recheck_at FROM effect_intent WHERE effect_id=?1",
                [&input.effect_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(hold, ("account_wait".into(), 900_001));
    assert_eq!(store.count_unsettled_intents().unwrap().outcome_unknown, 0);
    assert!(store.list_unsettled_critical_intents().unwrap().is_empty());
    assert!(store
        .diagnostics_stuck_effects(10_000_000, 300_000)
        .unwrap()
        .is_empty());
    assert!(store
        .list_intents_due_for_reconcile(900_000, 10)
        .unwrap()
        .is_empty());
    let due = store.list_intents_due_for_reconcile(900_001, 10).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].payload_json, input.payload_json);
    store
        .release_routing_effect_hold(&input.effect_id, 6, 900_001)
        .unwrap();
    store
        .release_routing_effect_hold(&input.effect_id, 7, 900_000)
        .unwrap();
    assert_eq!(store.count_unsettled_intents().unwrap().outcome_unknown, 0);
    store
        .release_routing_effect_hold(&input.effect_id, 7, 900_001)
        .unwrap();
    assert_eq!(store.count_unsettled_intents().unwrap().outcome_unknown, 1);
    assert_eq!(store.list_unsettled_critical_intents().unwrap().len(), 1);
    assert_eq!(
        store
            .diagnostics_stuck_effects(10_000_000, 300_000)
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .get_intent(&input.effect_id)
        .unwrap()
        .unwrap()
        .error_json
        .is_none());

    assert!(store
        .defer_routing_effect(&input.effect_id, 7, "account_pool_exhausted", wait, 900_001)
        .unwrap());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE effect_intent SET hold_reason=NULL,hold_recheck_at=NULL WHERE effect_id=?1",
                [&input.effect_id],
            )
        })
        .unwrap();
    assert_eq!(
        store.count_unsettled_intents().unwrap().outcome_unknown,
        0,
        "legacy structured waits are held without rewriting their rows"
    );
    assert!(store.list_unsettled_critical_intents().unwrap().is_empty());
    assert!(store
        .diagnostics_stuck_effects(10_000_000, 300_000)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .list_intents_due_for_reconcile(900_001, 10)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn concurrency_full_store_hold_uses_caller_schedule_not_raw_refusal_reset() {
    let scratch = crate::ScratchDir::new("concurrency-refusal-hold");
    let descriptor = crate::dev_descriptor(
        "concurrency-hold",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let raw =
        include_str!("../../../test-vectors/route-concurrency-full-v1/account-for.reply.json");
    let refusal: serde_json::Value = serde_json::from_str(raw).unwrap();
    assert_eq!(refusal["detail"]["reset_at_ms"], 1_800_000_060_000_i64);
    let input = RecordIntentInput {
        effect_id: "concurrency-held".into(),
        task_id: None,
        effect_type: "prompt_session".into(),
        target_session: Some("session".into()),
        owner_provider: "substrate:broca".into(),
        intent_epoch: 7,
        transport: None,
        payload_json: r#"{"send_id":"same-send"}"#.into(),
        reconcile_deadline: None,
    };
    store
        .record_routing_retry_effect(&input, "no_route", raw, 42, 1)
        .unwrap();
    drop(store);
    let store = AlfonsoCoreStore::open(&descriptor).unwrap();
    let hold: (String, i64) = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT hold_reason,hold_recheck_at FROM effect_intent WHERE effect_id=?1",
                [&input.effect_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(
        hold,
        ("account_wait".into(), 42),
        "the store does not classify routing reasons or read reset_at_ms"
    );
    assert!(store
        .list_intents_due_for_reconcile(41, 10)
        .unwrap()
        .is_empty());
    let due = store.list_intents_due_for_reconcile(42, 10).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].payload_json, input.payload_json);
    assert_eq!(due[0].error_json.as_deref(), Some(raw));
}

#[test]
fn provider_retry_health_tracks_the_live_account_reprobe_not_its_parent() {
    let scratch = crate::ScratchDir::new("provider-retry-account-reprobe-health");
    let descriptor = crate::dev_descriptor(
        "provider-retry-account-reprobe-health",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let task_id = "bg_provider_retry_health";
    let parent_id = format!("broca-provider-retry-{task_id}-run-before-retry");
    let reprobe_id = format!("account-reprobe-{task_id}-{parent_id}");
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: parent_id.clone(),
                task_id: Some(task_id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some("session".into()),
                owner_provider: "substrate:broca".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: r#"{"broca_provider_retry_run":"run-before-retry"}"#.into(),
                reconcile_deadline: None,
            },
            1_000,
        )
        .unwrap();
    store
        .settle_intent(&parent_id, 0, &IntentOutcome::OutcomeUnknown, 1_001)
        .unwrap();
    assert_eq!(
        store
            .count_unsettled_intents()
            .unwrap()
            .outcome_unknown_critical,
        1,
        "before the hand-off the old provider retry is an ordinary critical intent"
    );

    store
        .record_intent(
            &RecordIntentInput {
                effect_id: reprobe_id.clone(),
                task_id: Some(task_id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some("session".into()),
                owner_provider: "substrate:broca".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: r#"{"broca_account_retry_run":"run-after-retry"}"#.into(),
                reconcile_deadline: Some(3_000),
            },
            1_002,
        )
        .unwrap();
    let wait = r#"{"code":"account_limit_exhausted","routingWait":{"reason":"account_limit_exhausted","retry_at":2000,"deadline":3000}}"#;
    assert!(store
        .defer_routing_effect(&reprobe_id, 0, "account_limit_exhausted", wait, 2_000)
        .unwrap());

    assert_eq!(
        store
            .count_unsettled_intents()
            .unwrap()
            .outcome_unknown_critical,
        0,
        "the live account reprobe owns the wait, so neither row is a delivery backlog"
    );
    assert!(store.list_unsettled_critical_intents().unwrap().is_empty());

    store
        .release_routing_effect_hold(&reprobe_id, 0, 3_001)
        .unwrap();
    let critical = store.list_unsettled_critical_intents().unwrap();
    assert_eq!(
        critical.iter().map(|row| row.effect_id.as_str()).collect::<Vec<_>>(),
        [reprobe_id.as_str()],
        "an overdue reprobe whose outcome is unknown remains visible; its parent does not duplicate it"
    );
    assert_eq!(
        store
            .count_unsettled_intents()
            .unwrap()
            .outcome_unknown_critical,
        1
    );

    store
        .resolve_reconciled_intent(
            &reprobe_id,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            3_002,
        )
        .unwrap();
    let critical = store.list_unsettled_critical_intents().unwrap();
    assert_eq!(
        critical
            .iter()
            .map(|row| row.effect_id.as_str())
            .collect::<Vec<_>>(),
        [parent_id.as_str()],
        "settling the reprobe returns the parent to ordinary reconciliation"
    );
}
