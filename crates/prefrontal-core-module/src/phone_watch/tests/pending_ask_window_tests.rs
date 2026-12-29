use super::*;

#[tokio::test]
async fn terminal_ask_read_failure_does_not_consume_the_live_or_replay_answer() {
    use std::sync::atomic::Ordering;

    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(162).await;
    let watch = "ask.watch_pending_for_user";
    let corr = rig.send(phone, watch, json!({})).await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    let journal = state.store.watch_journal(JournalOp::PendingAsks);
    journal.evaluate_now(|_| ()).unwrap();
    let id = "ask-terminal-retry";
    record_user_ask(&state, id, "ses_a");
    let pending = rig.next(phone, corr).await.notice();
    journal.evaluate_now(|_| ()).unwrap();

    ask_rows::FAIL_NEXT_TERMINAL_READ.store(true, Ordering::SeqCst);
    state.store.persist_answer(id, "yes", 2000).unwrap();
    let answer = |notice: Value| {
        assert_eq!(changed_ids(&notice), [id], "{notice}");
        assert_eq!(notice["changed"][0]["row"]["answeredAt"], 2000);
        assert_eq!(notice["ids"], json!([]));
    };
    // Wait for the production retry interval without another commit to wake the stream.
    answer(rig.next(phone, corr).await.notice());
    assert!(!ask_rows::FAIL_NEXT_TERMINAL_READ.load(Ordering::SeqCst));
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));

    ask_rows::FAIL_NEXT_TERMINAL_READ.store(true, Ordering::SeqCst);
    let resume = json!({"cursor": pending["cursor"]});
    let failed = rig.send(phone, watch, resume.clone()).await;
    assert!(matches!(rig.next(phone, failed).await, Reply::Error(code) if code == "store_error"));
    let recovered = rig.send(phone, watch, resume).await;
    answer(rig.next(phone, recovered).await.notice());
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_projects_only_changed_scoped_rows() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    record_user_ask(&state, "ask-cost-a", "ses_a");
    record_user_ask(&state, "ask-cost-b", "ses_a");
    record_user_ask(&state, "ask-cost-other-scope", "ses_b");
    let phone = rig.phone(162).await;
    let corr = rig
        .send(
            phone,
            "ask.watch_pending_for_user",
            json!({"askerSessionID":"ses_a"}),
        )
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    let before = state.store.ask_list_projected_row_count();

    state.store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO effect_intent(effect_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
         VALUES('unrelated','notify_parent','test',1,'{}','sent_pending',0)",
    )).unwrap();
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    assert_eq!(state.store.ask_list_projected_row_count() - before, 0);

    state.store.with_board_write_for_test(|conn| conn.execute_batch(
        "UPDATE ask_requests SET question='Changed question?' WHERE request_id IN ('ask-cost-a','ask-cost-other-scope')",
    )).unwrap();
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&changed), ["ask-cost-a"]);
    assert_eq!(state.store.ask_list_projected_row_count() - before, 1);
    rig.module.shutdown().await;
}

/// Inbox, send-attempt and effect commits change only a parent-session ask's
/// record, so while the window holds none the watch answers them without
/// reading the window. Once it holds one, the same commit reads again; that
/// half also shows such a commit does wake the watch.
#[tokio::test]
async fn pending_ask_watch_reads_nothing_on_receipt_only_commits() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    record_user_ask(&state, "ask-receipt-a", "ses_a");
    let phone = rig.phone(162).await;
    let watch = "ask.watch_pending_for_user";
    let corr = rig
        .send(phone, watch, json!({"askerSessionID":"ses_a"}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    let effect = |id: &str| {
        state.store.with_board_write_for_test(|conn| conn.execute(
            "INSERT INTO effect_intent(effect_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
             VALUES(?1,'notify_parent','test',1,'{}','sent_pending',0)",
            [id],
        )).unwrap();
    };

    let reads = state.store.ask_watch_page_read_count();
    effect("receipt-1");
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    assert_eq!(state.store.ask_watch_page_read_count() - reads, 0);

    let parent: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
        "requestID": "ask-receipt-parent", "recipientKind": "parent_session",
        "askerSessionID": "ses_child", "parentSessionID": "ses_a",
        "question": "Which plan?", "askedAt": 1001
    }))
    .unwrap();
    prefrontal_core::ask::store::AskStore::record(&*state.store, &parent).unwrap();
    let entered = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&entered), ["ask-receipt-parent"]);
    let reads = state.store.ask_watch_page_read_count();
    effect("receipt-2");
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    assert_eq!(state.store.ask_watch_page_read_count() - reads, 1);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn newest_ask_window_displaces_and_backfills_on_live_updates_and_resume() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    for index in 0..=200 {
        record_user_ask(&state, &format!("ask-window-{index:03}"), "ses_a");
    }
    let phone = rig.phone(162).await;
    let watch = "ask.watch_pending_for_user";
    let read = "ask.list_pending_for_user";
    let corr = rig.send(phone, watch, json!({})).await;
    let mut model = PhoneModel::default();
    let first = rig.next(phone, corr).await.notice();
    apply(&mut rig, phone, &mut model, &first).await;
    assert_eq!(model.pending().len(), 200);
    assert!(!model.pending().contains_key("ask-window-000"));
    assert!(model.pending().contains_key("ask-window-200"));

    // The smaller id still enters the window because its timestamp is newer.
    crate::dispatch::dispatch(
        "ask.record",
        json!({"requestID": "ask-newest", "recipientKind": "user", "askerSessionID": "ses_a", "question": "New ask?", "askedAt": 1100}),
        &state.store,
        None,
    )
    .unwrap();
    let newest = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&newest), ["ask-newest"]);
    let fresh = rig.read(phone, read, json!({})).await.unwrap();
    assert_eq!(fresh[0]["requestID"], "ask-window-002");
    assert_eq!(fresh[199]["requestID"], "ask-newest");
    apply(&mut rig, phone, &mut model, &newest).await;
    assert_eq!(model.pending(), read_pending(&fresh));

    state
        .store
        .persist_answer("ask-newest", "yes", 2000)
        .unwrap();
    let backfill = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&backfill), ["ask-window-001", "ask-newest"]);
    assert_eq!(backfill["changed"][1]["row"]["answeredAt"], 2000);
    apply(&mut rig, phone, &mut model, &backfill).await;
    assert!(model.pending().contains_key("ask-window-001"));
    assert!(!model.pending().contains_key("ask-newest"));

    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    state
        .store
        .persist_answer("ask-window-200", "yes", 2100)
        .unwrap();
    let corr = rig
        .send(phone, watch, json!({"cursor": backfill["cursor"]}))
        .await;
    let resumed = rig.next(phone, corr).await.notice();
    assert_eq!(resumed["kind"], "resync");
    apply(&mut rig, phone, &mut model, &resumed).await;
    assert!(model.pending().contains_key("ask-window-000"));
    assert!(!model.pending().contains_key("ask-window-200"));
    let fresh = rig.read(phone, read, json!({})).await.unwrap();
    assert_eq!(model.pending(), read_pending(&fresh));
    rig.module.shutdown().await;
}
