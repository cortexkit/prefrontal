use super::*;

pub(super) const AFTER_GRACE: i64 = 8 * 24 * 60 * 60 * 1000;

#[tokio::test]
async fn failed_revoke_survives_retention_until_reader_reconciliation() {
    let f = voice_fixture().await;
    let store = &f.backend.store;
    f.call(GRANT, Some("call"), 100).await.unwrap();
    *f.backend.port.fail.lock().unwrap() = true;
    f.call(END, Some("call"), 200).await.unwrap_err();
    let row = store.head_reader_list(Some(HEAD)).unwrap().remove(0);
    assert_eq!(row.ended_at, Some(200));
    assert!(!row.revoked_on_runner);
    assert_eq!(f.binding().plan["fork_callers"], json!([READER]));
    assert_eq!(
        store
            .prune_ended_head_reader_leases(AFTER_GRACE, 10)
            .unwrap(),
        0
    );

    *f.backend.port.fail.lock().unwrap() = false;
    let leases = store.head_reader_reconcile_leases().unwrap();
    f.runtime
        .reconcile_head_reader_permissions_using(AFTER_GRACE, &voice_modules(), &f.backend, &leases)
        .await;
    let plan = f.binding().plan;
    assert_eq!(plan["readers"], json!(["app-server", "context-provider"]));
    assert!(plan.get("senders").is_none());
    assert!(plan.get("fork_callers").is_none());
    assert_eq!(store.head_reader_list(Some(HEAD)).unwrap(), vec![row]);
    assert_eq!(
        store
            .prune_ended_head_reader_leases(AFTER_GRACE, 10)
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn replaced_call_and_grant_time_expiry_leave_prunable_rows() {
    let f = voice_fixture().await;
    let store = &f.backend.store;
    f.call(GRANT, Some("first"), 100).await.unwrap();
    f.call(GRANT, Some("second"), 200).await.unwrap();
    assert_eq!(f.refreshes(), 1);

    // A read grant keeps the reader but must strip the overdue call's sender
    // and fork permissions in the same runner refresh.
    f.grant(120_200).await;
    let plan = f.binding().plan;
    assert_eq!(
        plan["readers"],
        json!(["app-server", "context-provider", READER])
    );
    assert!(plan.get("senders").is_none());
    assert!(plan.get("fork_callers").is_none());
    assert_eq!(
        store
            .prune_ended_head_reader_leases(AFTER_GRACE, 10)
            .unwrap(),
        2
    );
    let rows = store.head_reader_list(Some(HEAD)).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].purpose, Purpose::Read);
    assert_eq!(rows[0].ended_at, None);
}

#[tokio::test]
async fn restart_cleanup_prunes_an_admission_that_never_reached_the_runner() {
    let f = fixture();
    let store = &f.backend.store;
    store
        .head_reader_grant(
            HEAD,
            READER,
            AppRoute::Phone,
            100,
            "thalamus-harness",
            SESSION,
            3,
        )
        .unwrap()
        .unwrap();
    store.head_reader_restart(200).unwrap();
    let leases = store.head_reader_reconcile_leases().unwrap();
    f.runtime
        .reconcile_head_reader_permissions_using(201, &modules(), &f.backend, &leases)
        .await;
    assert_eq!(f.refreshes(), 0);
    assert_eq!(
        store
            .prune_ended_head_reader_leases(AFTER_GRACE, 10)
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn retiring_the_head_releases_pending_cleanup_even_if_revoke_failed() {
    let f = fixture();
    let store = &f.backend.store;
    f.grant(100).await;
    *f.backend.port.fail.lock().unwrap() = true;
    f.op(END, json!({"agent_id":HEAD}), Some(AppRoute::Phone), 200)
        .await
        .unwrap_err();
    assert_eq!(
        store
            .prune_ended_head_reader_leases(AFTER_GRACE, 10)
            .unwrap(),
        0
    );
    store.dispose_agent(HEAD, 201).unwrap();
    let row = store.head_reader_list(Some(HEAD)).unwrap().remove(0);
    assert_eq!(row.end_reason.as_deref(), Some("ended"));
    assert!(!row.revoked_on_runner);
    assert_eq!(
        store
            .prune_ended_head_reader_leases(AFTER_GRACE, 10)
            .unwrap(),
        1
    );
}
