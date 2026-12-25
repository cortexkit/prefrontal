fn finished_slice_delivery(rt: &ManagerRuntime, slice: &str, intent: &WorkDispatchIntent) {
    rt.store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            slice,
            now_ms(),
        )
        .unwrap();
    rt.store.mark_dispatch_launched(&intent.intent_id).unwrap();
}

#[tokio::test]
async fn discarded_slice_dispatch_uses_fresh_brief_and_can_complete() {
    use prefrontal_core::manager::store::FinalizeDisposition;

    let rt = runtime();
    let campaign = "ct_discard_slice_retry";
    let repo = rt.core_ctx.project_root.join("discard-slice-retry");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, campaign, &repo);
    let addendum = "Keep the existing fixture names.";
    crate::manager_runtime::work_delivery_items::campaign_prompt_with_addendum(
        rt.store.as_ref(), &slice, "parent", addendum,
    ).unwrap().unwrap();

    let drive = || rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot);
    assert!(drive().await.unwrap());
    let first = rt.store.list_dispatch_attempts(&slice, 1).unwrap().pop().unwrap();
    finished_slice_delivery(&rt, &slice, &first);
    let reply = rt.work.task_lifecycle_discard_op(rt.work_context().ports, json!({
        "backgroundTaskId": first.bg_task_id, "outcome": "discarded", "notes": "Do not repeat this delivery."
    })).await.unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["sliceReopened"], true, "{reply}");
    assert_eq!(reply["next"], "This campaign slice reopens: its campaign dispatches a fresh attempt. To drop the slice instead, cancel it.");
    assert_eq!(rt.store.get_item(&slice).unwrap().unwrap().status, WorkItemStatus::Open);

    assert!(drive().await.unwrap());
    let second = rt.store.list_dispatch_attempts(&slice, 1).unwrap().pop().unwrap();
    assert_eq!(second.ordinal, 2);
    assert_ne!(second.bg_task_id, first.bg_task_id);
    let payload: Value = serde_json::from_str(&second.launch_payload_json).unwrap();
    let brief = payload["prompt"].as_str().unwrap();
    assert!(brief.contains(addendum), "{brief}");
    assert!(!brief.contains("Do not repeat this delivery."), "{brief}");
    assert!(!brief.contains("preserved previous attempt"), "{brief}");
    finished_slice_delivery(&rt, &slice, &second);
    rt.store.mark_finalized_if_terminal(&second.bg_task_id, FinalizeDisposition::Accept, now_ms()).unwrap();
    assert!(drive().await.unwrap());
    assert_eq!(rt.store.get_campaign(campaign).unwrap().unwrap().phase, CampaignPhase::Done);
}

#[tokio::test]
async fn discarded_slice_dispatch_repairs_a_preexisting_stranded_delivery() {
    use prefrontal_core::manager::task_record::RecordTaskEvaluationInput;

    let rt = runtime();
    let campaign = "ct_stranded_discard_slice";
    let repo = rt.core_ctx.project_root.join("stranded-discard-slice");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, campaign, &repo);
    let drive = || rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot);
    assert!(drive().await.unwrap());
    let first = rt.store.list_dispatch_attempts(&slice, 1).unwrap().pop().unwrap();
    finished_slice_delivery(&rt, &slice, &first);
    let now = now_ms();
    rt.store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE manager_task SET finalized_at=?2 WHERE background_task_id=?1", rusqlite::params![first.bg_task_id, now])?;
        conn.execute("UPDATE work_dispatch_intent SET state='failed',failure_reason='delivery_discarded',settled_at=?2,superseded_at=?2 WHERE intent_id=?1", rusqlite::params![first.intent_id, now])
    }).unwrap();
    let task = rt.store.get_task(&first.bg_task_id).unwrap().unwrap();
    let evaluation: RecordTaskEvaluationInput = crate::manager_runtime::work_service::WorkService::finalize_eval_input(&task, &json!({}), "discarded", now);
    ManagerTaskStore::record_evaluation(rt.store.as_ref(), &evaluation).unwrap();
    assert_eq!(rt.store.get_item(&slice).unwrap().unwrap().status, WorkItemStatus::InProgress);
    assert!(rt.store.list_dispatch_reconciliation(campaign).unwrap().is_empty());
    assert!(drive().await.unwrap());
    let second = rt.store.list_dispatch_attempts(&slice, 1).unwrap().pop().unwrap();
    assert_eq!(second.ordinal, 2);
    assert_ne!(second.bg_task_id, first.bg_task_id);
    assert_eq!(second.state, DispatchIntentState::Pending);
    let writes = rt.store.writer_access_call_count();
    assert!(!rt.campaign.repair_spec_dispatch_deliveries(rt.campaign_ports(), campaign).await.unwrap());
    assert_eq!(rt.store.writer_access_call_count(), writes, "the retired discard must not keep taking the writer");
}

#[tokio::test]
async fn discarded_slice_dispatch_does_not_restore_an_owner_cancelled_slice() {
    let rt = runtime();
    let campaign = "ct_cancel_discard_slice";
    let repo = rt.core_ctx.project_root.join("cancel-discard-slice");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, campaign, &repo);
    let drive = || rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot);
    assert!(drive().await.unwrap());
    let first = rt.store.list_dispatch_attempts(&slice, 1).unwrap().pop().unwrap();
    finished_slice_delivery(&rt, &slice, &first);
    assert!(rt.store.cancel_campaign_item_closure(&slice).unwrap().cancelled.contains(&slice));
    let reply = rt.work.task_lifecycle_discard_op(rt.work_context().ports, json!({
        "backgroundTaskId": first.bg_task_id, "outcome": "discarded"
    })).await.unwrap();
    // Cancelling the slice finished its ended worker already.
    assert_eq!(reply["code"], "already_finalized", "{reply}");
    assert!(reply.get("sliceReopened").is_none(), "{reply}");
    assert!(reply.get("next").is_none(), "{reply}");

    drive().await.unwrap();
    assert_eq!(rt.store.get_item(&slice).unwrap().unwrap().status, WorkItemStatus::Cancelled);
    assert!(rt.store.list_dispatch_attempts(&slice, 1).unwrap().is_empty());
}
