use super::*;
use crate::inbox::*;
use prefrontal_core::{
    ask::{store::AskStore, types::RecordAskInput},
    effects::{store::EffectStore, types::RecordIntentInput},
    manager::{store::ManagerTaskStore, task_record::RecordTaskInput},
};
use serde_json::json;

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("delivery-currentness");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "delivery-currentness-test",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}
fn record(store: &AlfonsoCoreStore, id: &str, kind: &str, task: Option<&str>, payload: Value) {
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: id.into(),
                task_id: task.map(str::to_owned),
                effect_type: kind.into(),
                target_session: Some("head".into()),
                owner_provider: "provider".into(),
                intent_epoch: 1,
                transport: Some("live_server".into()),
                payload_json: payload.to_string(),
                reconcile_deadline: None,
            },
            100,
        )
        .unwrap();
}

#[test]
fn direct_dispatch_and_still_current_agree_on_delivery_table() {
    let (_dir, store) = fixture();
    store.record(&serde_json::from_value::<RecordAskInput>(json!({"requestID":"open-ask","recipientKind":"parent_session","askerSessionID":"child","parentSessionID":"head","question":"Continue?","askedAt":100})).unwrap()).unwrap();
    store.record(&serde_json::from_value::<RecordAskInput>(json!({"requestID":"answered-ask","recipientKind":"parent_session","askerSessionID":"child","parentSessionID":"head","question":"Continue?","askedAt":100})).unwrap()).unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE ask_requests SET answered_at=200 WHERE request_id='answered-ask'",
                [],
            )
        })
        .unwrap();
    for (id, ask) in [
        ("reminder-open", "open-ask"),
        ("reminder-answered", "answered-ask"),
    ] {
        record(
            &store,
            id,
            "renudge_parent",
            None,
            json!({"parts":[{"type":"text","text":"Continue?"}],"ask_reminder":{"asks":[{"ask_id":ask,"revision":1,"full":true}]}}),
        );
    }
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "completion-task".into(),
                parent_session_id: Some("head".into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            200,
        )
        .unwrap();
    for run in [100, 200] {
        record(
            &store,
            &format!("notify-completion-task-r{run}"),
            "notify_parent",
            Some("completion-task"),
            json!({"parts":[{"type":"text","text":"Finished."}]}),
        );
    }
    record(
        &store,
        "live",
        "prompt_session",
        None,
        json!({"parts":[{"type":"text","text":"Live."}]}),
    );
    let cases = [
        ("live", "prompt_session", DeliveryCurrentness::Current),
        (
            "reminder-open",
            "renudge_parent",
            DeliveryCurrentness::Current,
        ),
        (
            "reminder-answered",
            "renudge_parent",
            DeliveryCurrentness::Withdrawn,
        ),
        (
            "notify-completion-task-r100",
            "notify_parent",
            DeliveryCurrentness::Superseded,
        ),
        (
            "notify-completion-task-r200",
            "notify_parent",
            DeliveryCurrentness::Current,
        ),
    ];
    for (id, kind, expected) in cases {
        let before = store.get_intent(id).unwrap();
        assert_eq!(
            store.delivery_still_current(id, "head", 300).unwrap(),
            expected,
            "{id}"
        );
        assert_eq!(
            store.get_intent(id).unwrap(),
            before,
            "a query must not rewrite or retire {id}"
        );
        let direct = match kind {
            "renudge_parent" => matches!(
                store
                    .recheck_ask_reminder(id, 300, true, |_| "checked reminder".into())
                    .unwrap(),
                crate::AskReminderRecheck::Pending(_)
            ),
            "notify_parent" => store.recheck_completion_notice(id, 300).unwrap(),
            _ => store
                .with_conn(|c| {
                    Ok(
                        delivery_recheck_conn(c, RecheckTarget::Intent(id), 300, false)?
                            .currentness()
                            == DeliveryCurrentness::Current,
                    )
                })
                .unwrap(),
        };
        assert_eq!(
            direct,
            expected == DeliveryCurrentness::Current,
            "direct dispatch and query disagree for {id}"
        );
    }
    assert_eq!(
        store
            .delivery_still_current("unknown", "head", 300)
            .unwrap(),
        DeliveryCurrentness::UnknownEffect
    );
    assert_eq!(
        store
            .delivery_still_current("live", "another-session", 300)
            .unwrap(),
        DeliveryCurrentness::SessionGone
    );
}

const REFUSAL_EFFECT: &str = "notify-bg_refused-r100";

fn launch_refusal_with_queued_retry(store: &AlfonsoCoreStore) -> (String, InboxClaim) {
    use prefrontal_core::work_graph::{
        store::WorkGraphStore,
        types::{CreateWorkItemInput, WorkItemType},
    };

    store
        .register_inbox_test_head("head-agent", "opencode", "head")
        .unwrap();
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "Retry"))
        .unwrap();
    let record_pending = |task_id: &str, now| {
        store
            .record_task_with_work_item_execution(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    parent_session_id: Some("head".into()),
                    task_state: Some("pending".into()),
                    status_snapshot: "pending".into(),
                    ..Default::default()
                },
                &item.id,
                now,
            )
            .unwrap();
    };
    record_pending("bg_refused", 100);
    store.with_conn(|c| c.execute(
        "UPDATE manager_task SET task_state='error',status_snapshot='error',terminal_reason='routing_launch_refused'
         WHERE background_task_id='bg_refused'", [],
    )).unwrap();
    assert!(store
        .finalize_unlaunched("bg_refused", "routing_launch_refused", 110)
        .unwrap());
    let target = InboxTarget::Head("head-agent".into());
    let payload = json!({
        "source_task_id": "bg_refused", "source_work_item_id": item.id,
        "parts":[{"type":"text","text":"Background task bg_refused failed (routing_launch_refused: no_route)."}]
    });
    let CoreNoticeOutcome::Inserted { item_id, .. } = store
        .inbox_insert_core_notice(
            &target,
            &legacy_prompt_notice(
                WORKER_COMPLETION,
                WORKER_COMPLETION_TEMPLATE,
                "worker_completion:bg_refused:100".into(),
                &payload.to_string(),
                "work show".into(),
                worker_completion_source("bg_refused", 100),
            ),
            110,
        )
        .unwrap()
    else {
        panic!("the refusal was not queued")
    };
    record(
        store,
        REFUSAL_EFFECT,
        "notify_parent",
        Some("bg_refused"),
        payload,
    );
    let claim = InboxClaim {
        expected_residence_epoch: store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap()
            .epoch,
        target,
        candidate_ids: vec![item_id.clone()],
        trigger: ClaimTrigger::Wake,
        observation: ActivityObservation {
            boot_id: "boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: 400,
    };

    record_pending("bg_retry", 200);
    (item_id, claim)
}

fn start_retry(store: &AlfonsoCoreStore, now: i64) {
    store.with_conn(|c| c.execute(
        "UPDATE manager_task SET task_state='running',status_snapshot='running',started_at=?1,session_id='retry-session'
         WHERE background_task_id='bg_retry'", [now],
    )).unwrap();
}

#[test]
fn queued_launch_refusal_is_obsolete_after_a_successor_starts() {
    use cortexkit_role_agent_inbox::read::ItemState;

    let (_dir, store) = fixture();
    let (item_id, claim) = launch_refusal_with_queued_retry(&store);
    assert!(store.inbox_claim_would_select(&claim).unwrap());
    assert!(store
        .recheck_completion_notice(REFUSAL_EFFECT, 200)
        .unwrap());
    start_retry(&store, 300);

    assert_eq!(
        store.inbox_claim(&claim).unwrap(),
        ClaimReply::NothingClaimable
    );
    let retired = store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(retired.retired_reason.as_deref(), Some("obsolete"));
    assert!(!store
        .recheck_completion_notice(REFUSAL_EFFECT, 400)
        .unwrap());
}

#[test]
fn frozen_launch_refusal_cannot_be_sent_after_a_successor_starts() {
    use cortexkit_role_agent_inbox::read::ItemState;

    let (_dir, store) = fixture();
    let (item_id, mut claim) = launch_refusal_with_queued_retry(&store);
    claim.now_ms = 250;
    let send = freeze_refusal(&store, &claim, &item_id);
    start_retry(&store, 300);

    assert!(
        !store.inbox_mark_sending(&send, 400).unwrap(),
        "the head must not be sent the frozen refusal after the retry starts"
    );
    let retired = store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(retired.retired_reason.as_deref(), Some("obsolete"));
}

#[test]
fn runner_queued_launch_refusal_is_retractable_after_a_successor_starts() {
    use cortexkit_role_agent_inbox::read::ItemState;

    let (_dir, store) = fixture();
    let (item_id, mut claim) = launch_refusal_with_queued_retry(&store);
    store
        .record_runner_head_plan(
            &crate::runner_head::RunnerHeadBinding {
                agent_id: "head-agent".into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode".into(),
                native_session: "head".into(),
                project_root: "/fixture".into(),
                model: json!({"provider":"anthropic", "id":"claude"}),
                plan: json!({"identity":"plan-a"}),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(store
        .mark_runner_head_adopted("head-agent", "plan-a", 1)
        .unwrap());
    claim.expected_residence_epoch = store
        .inbox_target_residence(&claim.target)
        .unwrap()
        .unwrap()
        .epoch;
    claim.now_ms = 70_000;
    let send = freeze_refusal(&store, &claim, &item_id);
    assert!(store.inbox_mark_sending(&send, 70_100).unwrap());
    store.inbox_mark_send_returned(&send, 70_200).unwrap();
    assert_eq!(
        store.inbox_runner_head_queue_state(&send).unwrap(),
        Some(true)
    );

    start_retry(&store, 70_300);

    assert_eq!(
        store.inbox_runner_head_queue_state(&send).unwrap(),
        Some(false)
    );
    store.inbox_runner_head_retracted(&send, 70_400).unwrap();
    let retired = store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(retired.retired_reason.as_deref(), Some("obsolete"));
}

fn freeze_refusal(store: &AlfonsoCoreStore, claim: &InboxClaim, item_id: &str) -> String {
    let ClaimReply::Claimed(claimed) = store.inbox_claim(claim).unwrap() else {
        panic!("the refusal should still be current before the retry starts")
    };
    let send = claimed.attempt.attempt_id;
    let text = "Work wi_retry failed (routing_launch_refused: no_route).";
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: send.clone(),
                members: vec![RenderedMember {
                    item_id: item_id.into(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                }],
                bytes: text.as_bytes().to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({"text": text}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: claim.now_ms,
            })
            .unwrap(),
        BytesReply::Ready
    );
    send
}

#[test]
fn held_completion_warning_table_requires_frozen_settlement_without_changing_direct_rewrite() {
    use prefrontal_core::work_graph::{
        store::WorkGraphStore,
        types::{CreateWorkItemInput, WorkItemType},
    };
    for normalized in [false, true] {
        let (_dir, store) = fixture();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "warning-task".into(),
                    parent_session_id: Some("head".into()),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                200,
            )
            .unwrap();
        let item = store
            .create_item(&CreateWorkItemInput::new(
                WorkItemType::Task,
                "Retained warning",
            ))
            .unwrap();
        store.link_execution(&item.id, "warning-task").unwrap();
        store.with_conn(|c| c.execute("UPDATE work_items SET status='done',delivery_execution_id='warning-task',completed_at=300 WHERE id=?1", [&item.id])).unwrap();
        let expected_text = format!("<system-reminder>\nWork item {} is settled; no outcome re-check is needed for warning-task.\nUnseen warning from that attempt:\nWarning: retained edits.\n</system-reminder>", item.id);
        let held_text = if normalized {
            expected_text.as_str()
        } else {
            "Stale completion advice: inspect and retry the old run."
        };
        let id = "notify-warning-task-r200";
        let payload = json!({"parts":[{"type":"text","text":held_text}],"completion_warning":"Warning: retained edits."});
        record(
            &store,
            id,
            "notify_parent",
            Some("warning-task"),
            payload.clone(),
        );
        let frozen =
            json!({"payload":{"parts":payload["parts"],"composed_text":[held_text]}}).to_string();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE effect_intent SET host_effect_params_json=?2 WHERE effect_id=?1",
                    params![id, frozen],
                )
            })
            .unwrap();
        let before = store.get_intent(id).unwrap();
        let expected = if normalized {
            DeliveryCurrentness::Current
        } else {
            DeliveryCurrentness::Superseded
        };
        assert_eq!(
            store.delivery_still_current(id, "head", 400).unwrap(),
            expected,
            "normalized={normalized}"
        );
        assert_eq!(
            store.get_intent(id).unwrap(),
            before,
            "held rechecks never rewrite the stored payload"
        );
        assert!(
            store.recheck_completion_notice(id, 400).unwrap(),
            "direct dispatch retains its unseen-warning rewrite"
        );
        let after: Value =
            serde_json::from_str(&store.get_intent(id).unwrap().unwrap().payload_json).unwrap();
        assert_eq!(after["parts"][0]["text"], expected_text);
        assert_eq!(
            store.host_effect_params(id).unwrap().as_deref(),
            Some(frozen.as_str())
        );
        assert_eq!(
            store.delivery_still_current(id, "head", 400).unwrap(),
            expected,
            "rewriting mutable payload must not make old frozen bytes current"
        );
    }
}
