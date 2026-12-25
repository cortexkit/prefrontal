async fn reject_slice_delivery(rt: &ManagerRuntime, task: &str, demand: Value) -> Value {
    let mut params = json!({
        "backgroundTaskId": task, "outcome": "rejected", "workQuality": 10,
        "notes": "The delivery misses its acceptance criteria.",
    });
    params.as_object_mut().unwrap().extend(demand.as_object().unwrap().clone());
    let reply = rt.work.task_lifecycle_discard_op(rt.work_context().ports, params).await.unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    reply
}

/// Dispatch the slice and return its newest attempt with the demand it routes by.
async fn dispatch_slice(rt: &Arc<ManagerRuntime>, slice: &str, snapshot: &ConsultSnapshot) -> (WorkDispatchIntent, Value) {
    assert!(rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), snapshot).await.unwrap());
    let intent = rt.store.list_dispatch_attempts(slice, 1).unwrap().pop().unwrap();
    let payload: Value = serde_json::from_str(&intent.launch_payload_json).unwrap();
    (intent, payload["routing"]["requirements"].clone())
}

#[tokio::test]
async fn a_rejected_slice_asks_for_15_more_iq_and_an_exhausted_one_keeps_it_for_a_rearm() {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("reject-raises-iq");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, "ct_reject_raises_iq", &repo);

    let (first, requirements) = dispatch_slice(&rt, &slice, &snapshot).await;
    assert_eq!(requirements, json!({"iq": 70, "eq": 0}));
    finished_slice_delivery(&rt, &slice, &first);
    let reply = reject_slice_delivery(&rt, &first.bg_task_id, json!({})).await;
    assert_eq!(reply["next"], "The slice runs again at iq 85.", "{reply}");

    let (second, requirements) = dispatch_slice(&rt, &slice, &snapshot).await;
    assert_eq!(requirements, json!({"iq": 85, "eq": 0}));
    finished_slice_delivery(&rt, &slice, &second);
    let reply = reject_slice_delivery(&rt, &second.bg_task_id, json!({})).await;
    assert_eq!(reply["campaignRecovery"]["status"], "slice_exhausted", "{reply}");
    assert!(reply.get("next").is_none(), "an exhausted slice does not run again: {reply}");
    assert_eq!(rt.store.slice_owner_demand(&slice).unwrap().unwrap().iq, Some(100));
}

#[tokio::test]
async fn a_rejected_slice_never_asks_for_more_than_100_iq() {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("reject-caps-iq");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, "ct_reject_caps_iq", &repo);
    let owner = snapshot.consult.caller_session.as_deref().unwrap();
    assert!(rt.store.amend_slice_owner(&slice, owner, "", Some(95), None, None, now_ms()).unwrap());
    let (first, requirements) = dispatch_slice(&rt, &slice, &snapshot).await;
    assert_eq!(requirements["iq"], 95);
    finished_slice_delivery(&rt, &slice, &first);
    let reply = reject_slice_delivery(&rt, &first.bg_task_id, json!({})).await;
    assert_eq!(reply["next"], "The slice runs again at iq 100.", "{reply}");
}

/// A failed first attempt was already charged, and the rejection takes the last
/// ordinal, so the slice reopens but the campaign has no attempt left to run it.
#[tokio::test]
async fn a_reopened_slice_without_an_attempt_left_promises_no_run() {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("reject-no-attempt");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, "ct_reject_no_attempt", &repo);
    let (task, _) = dispatch_slice(&rt, &slice, &snapshot).await;
    finished_slice_delivery(&rt, &slice, &task);
    rt.store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE work_dispatch_intent SET ordinal=2 WHERE bg_task_id=?1", [&task.bg_task_id])
    }).unwrap();

    let reply = reject_slice_delivery(&rt, &task.bg_task_id, json!({"iq": 90})).await;
    assert_eq!(reply["campaignRecovery"]["status"], "reopened", "{reply}");
    assert!(reply.get("next").is_none(), "{reply}");
    rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    let newest = rt.store.list_dispatch_attempts(&slice, 1).unwrap().pop().unwrap();
    assert_eq!(newest.ordinal, 3, "only the rejection's own row follows the rejected run");
}

#[tokio::test]
async fn a_rejected_slice_runs_again_at_the_iq_and_eq_its_owner_names() {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("reject-names-iq");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, "ct_reject_names_iq", &repo);
    let (first, _) = dispatch_slice(&rt, &slice, &snapshot).await;
    finished_slice_delivery(&rt, &slice, &first);

    for demand in [json!({"iq": 101}), json!({"eq": -1}), json!({"iq": "90"})] {
        let mut params = json!({"backgroundTaskId": first.bg_task_id, "outcome": "rejected", "notes": "no"});
        params.as_object_mut().unwrap().extend(demand.as_object().unwrap().clone());
        let error = rt.work.task_lifecycle_discard_op(rt.work_context().ports, params).await.unwrap_err();
        assert!(error.message.ends_with("must be an integer 0-100"), "{demand}: {}", error.message);
        assert!(rt.store.get_task(&first.bg_task_id).unwrap().unwrap().finalized_at.is_none());
    }

    let reply = reject_slice_delivery(&rt, &first.bg_task_id, json!({"iq": 60, "eq": 40})).await;
    assert_eq!(reply["next"], "The slice runs again at iq 60.", "{reply}");
    let (_, requirements) = dispatch_slice(&rt, &slice, &snapshot).await;
    assert_eq!(requirements, json!({"iq": 60, "eq": 40}));
}

/// A worker that ended in an error can still leave a delivery to reject. Its slice
/// reopens at the campaign's next pass, which must keep what the owner named.
#[tokio::test]
async fn reopening_an_errored_slice_later_keeps_the_iq_named_at_its_rejection() {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("reject-errored-iq");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, "ct_reject_errored_iq", &repo);
    let (first, _) = dispatch_slice(&rt, &slice, &snapshot).await;
    finished_slice_delivery(&rt, &slice, &first);
    rt.store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE manager_task SET task_state='error',status_snapshot='error' WHERE background_task_id=?1", [&first.bg_task_id])
    }).unwrap();

    let reply = reject_slice_delivery(&rt, &first.bg_task_id, json!({"iq": 75})).await;
    assert_eq!(reply["next"], "The slice runs again at iq 75.", "{reply}");
    let (second, requirements) = dispatch_slice(&rt, &slice, &snapshot).await;
    assert_ne!(second.bg_task_id, first.bg_task_id);
    assert_eq!(requirements["iq"], 75);
}

#[tokio::test]
async fn rejecting_other_work_refuses_iq_and_eq_and_records_nothing() {
    let rt = runtime();
    rt.store.record_task(&RecordTaskInput {
        background_task_id: "bg_plain_reject".into(),
        task_state: Some("completed".into()),
        status_snapshot: "completed".into(),
        ..Default::default()
    }, now_ms()).unwrap();
    for name in ["iq", "eq"] {
        let mut params = json!({"backgroundTaskId": "bg_plain_reject", "outcome": "rejected", "notes": "no"});
        params[name] = json!(80);
        let error = rt.work.task_lifecycle_discard_op(rt.work_context().ports, params).await.unwrap_err();
        assert_eq!(error.message, format!("work reject does not accept {name}."));
    }
    assert!(rt.store.get_task("bg_plain_reject").unwrap().unwrap().finalized_at.is_none());
    assert!(rt.store.get_evaluation("bg_plain_reject").unwrap().is_none());
    let reply = reject_slice_delivery(&rt, "bg_plain_reject", json!({})).await;
    assert!(reply.get("next").is_none(), "{reply}");
}
