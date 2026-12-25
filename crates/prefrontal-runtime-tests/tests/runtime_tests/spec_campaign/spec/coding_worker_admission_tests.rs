#[tokio::test]
async fn coding_worker_admission_campaign_dispatch_records_workspace_head_refusal() {

    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("workspace-head-dispatch-repo");
    let (slice, snapshot) = seed_folded_spec_dispatch(&rt, "ct_workspace_head_dispatch", &repo);
    let session = snapshot.consult.caller_session.as_deref().unwrap();
    let workspace_head = format!("head-{session}");
    rt.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE agent SET role='workspace_head', project_id=NULL, workspace_id='test-workspace' WHERE agent_id=?1",
        [&workspace_head],
    )).unwrap();
    assert!(rt
        .campaign
        .spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let intent = rt
        .store
        .list_dispatch_attempts(&slice, 1)
        .unwrap()
        .pop()
        .unwrap();
    let payload: Value = serde_json::from_str(&intent.launch_payload_json).unwrap();
    assert_eq!(payload["parentSessionId"], session);

    assert!(!rt
        .campaign
        .spec_reconcile_dispatch_intent_seam(rt.owned_campaign_ports(), &snapshot, &intent)
        .await
        .unwrap());
    let after = rt
        .store
        .get_dispatch_intent(&intent.intent_id)
        .unwrap()
        .unwrap();
    let refusal: Value = serde_json::from_str(after.failure_reason.as_deref().unwrap()).unwrap();
    assert_eq!(
        refusal,
        json!({
            "kind":"launch_refusal", "code":"workspace_head_no_coding_workers", "strikes":1,
        })
    );
    assert!(rt.store.get_task(&intent.bg_task_id).unwrap().is_none());
    assert!(rt.store.executions(&slice).unwrap().is_empty());
}
