use super::*;

/// What a slice's provider refused goes to no other worker by itself: neither the slice nor the
/// one that needs it becomes ready, in the running program and after its next start.
#[test]
fn a_refused_slice_and_its_dependents_stay_closed_after_a_restart() {
    let (dir, store) = fresh_store();
    let campaign = "ct_policy_refusal_restart";
    prepare_spec_dispatch(&store, campaign);
    mint_spec_graph(&store, campaign);
    let first = store
        .list_campaign_items(campaign)
        .unwrap()
        .into_iter()
        .find(|item| item.campaign_role.as_deref() == Some("s1"))
        .unwrap()
        .item;
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: first.id.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                scope_workdir: Some("/launch".into()),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET task_state='error',status_snapshot='error',
                    terminal_reason='provider_policy_refusal' WHERE background_task_id=?1",
                [&intent.bg_task_id],
            )
        })
        .unwrap();
    let outcome = store
        .reconcile_dispatch_failure(
            &intent.intent_id,
            &intent.bg_task_id,
            "provider_policy_refusal: provider openai: cyber_policy",
        )
        .unwrap();
    let DispatchFailureOutcome::Exhausted(failure) = outcome else {
        panic!("a refused input must wait for the owner: {outcome:?}")
    };
    assert_eq!(failure.attempt_ordinal, 1);

    let closed = |store: &AlfonsoCoreStore| {
        let slices = format!("wi:{campaign}:4:s");
        let ready = store.list_ready_spec_slices(campaign, 4, &slices).unwrap();
        assert!(ready.is_empty(), "{ready:?}");
        assert_eq!(
            store.get_item(&first.id).unwrap().unwrap().status,
            WorkItemStatus::Cancelled
        );
        assert_eq!(store.list_dispatch_attempts(&first.id, 4).unwrap().len(), 1);
    };
    closed(&store);
    drop(store);
    let descriptor = dev_descriptor(
        "prefrontal-core-work-graph-src-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    closed(&crate::open_migrated_for_tests(&descriptor).unwrap());
}
