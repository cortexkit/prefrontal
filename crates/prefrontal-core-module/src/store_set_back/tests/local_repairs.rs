use super::*;
use prefrontal_core_store::runner_head::{follow_newest::Phase, RunnerHeadBinding};

fn bind(store: &AlfonsoCoreStore, agent: &str, session: &str) {
    store
        .register_inbox_test_head(agent, "opencode2", session)
        .unwrap();
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: agent.into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: session.into(),
                project_root: prefrontal_test_support::test_absolute_path!("/project").into(),
                model: serde_json::json!({"provider":"test","model":"a"}),
                plan: serde_json::json!({}),
                plan_identity: session.into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            T0,
        )
        .unwrap();
    store.mark_runner_head_adopted(agent, session, T0).unwrap();
}

fn rollback_store(dir: &Path, newer: &AlfonsoCoreStore) -> Arc<AlfonsoCoreStore> {
    let first = start(newer, dir, None, Some("box"), T0).unwrap();
    first.clock.note(newer, T0).unwrap();
    let older = Arc::new(copy_rewind_store(dir));
    newer.save_module_config("later", "1", T0 + HOUR).unwrap();
    first.clock.note(newer, T0 + HOUR).unwrap();
    older.set_entorhinal_residence_current(true);
    older
}

fn sql(store: &AlfonsoCoreStore, statement: &str) {
    store
        .with_board_write_for_test(|conn| conn.execute_batch(statement))
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn frozen_heads_are_checked_after_thaw_even_after_the_rollback_clock_catches_up() {
    let dir = ScratchDir::new("rollback-frozen-head");
    let newer = open_store(&dir);
    bind(&newer, "ready", "ses_ready");
    bind(&newer, "frozen", "ses_frozen");
    sql(
        &newer,
        "INSERT INTO agent_move_cut (cut_id,agent_id,refs_json,step,last_request_at_ms)
         VALUES ('cut','frozen','{}','prepared',0);
         INSERT INTO agent_move_freeze VALUES ('frozen','cut',0,1);",
    );
    let store = rollback_store(&dir, &newer);
    let now = T0 + 2 * HOUR;
    let started = start(&store, &dir, None, Some("box"), now).unwrap();
    let ready = store.follow_newest_attempt("ready").unwrap().unwrap();
    assert_eq!(ready.phase, Phase::CheckRollback);
    assert!(store.follow_newest_attempt("frozen").unwrap().is_none());
    store
        .complete_follow_newest_check("ready", &ready, now)
        .unwrap();

    let task = tokio::spawn(run(
        manager_for(&store, &dir),
        store.clone(),
        started,
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(store.store_time().unwrap().unwrap().at, now);
    task.abort();
    task.await.unwrap_err();

    let restored_path = store.test_scratch_guard().unwrap().join("store.db");
    let reopen = prepare_store_restart(&store, REWIND_STORE_OWNER, &restored_path);
    drop(store);
    let store = Arc::new(reopen());
    let started = start(&store, &dir, None, Some("box"), now).unwrap();
    assert!(started.clock.went_back().is_none());
    let task = tokio::spawn(run(
        manager_for(&store, &dir),
        store.clone(),
        started,
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    sql(&store, "DELETE FROM agent_move_freeze WHERE cut_id='cut'");
    tokio::time::sleep(Duration::from_secs(120)).await;
    let thawed = store.follow_newest_attempt("frozen").unwrap().unwrap();
    assert_eq!(thawed.phase, Phase::CheckRollback);
    assert!(thawed.holds_delivery());
    assert!(store.follow_newest_attempt("ready").unwrap().is_none());
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn a_failed_countdown_reset_blocks_defaults_and_does_not_skip_other_repairs() {
    let dir = ScratchDir::new("rollback-countdown-retry");
    let newer = open_store(&dir);
    bind(&newer, "ready", "ses_ready");
    newer
        .note_bus_reader_positions(&[(ReaderStream::Wake, 5)])
        .unwrap();
    newer.record(&serde_json::from_value::<RecordAskInput>(serde_json::json!({
        "requestID": "ask", "recipientKind": "user", "askerSessionID": "ses_ready",
        "question": "?", "defaultDecision": "yes",
        "silencePolicy": {"mode": "veto_window", "waitUntil": T0 + HOUR, "effectiveAutonomy": 0.5},
        "askedAt": T0 - HOUR,
    })).unwrap()).unwrap();
    let store = rollback_store(&dir, &newer);
    let now = T0 + 2 * HOUR;
    assert_eq!(store.due_user_veto_request_ids(now, 8).unwrap(), ["ask"]);
    sql(
        &store,
        "CREATE TRIGGER fail_countdown BEFORE UPDATE OF updated_at ON ask_requests
         WHEN OLD.request_id='ask' BEGIN SELECT RAISE(ABORT, 'countdown fixture'); END;",
    );
    let started = start(&store, &dir, None, Some("box"), now);
    assert!(store
        .proceed_elapsed_veto("ask", now, None)
        .unwrap()
        .is_none());
    assert_eq!(
        store.pending_bus_reader_rewinds().unwrap(),
        [(ReaderStream::Wake, 5)]
    );
    assert!(store.follow_newest_attempt("ready").unwrap().is_some());
    let task = tokio::spawn(run(
        manager_for(&store, &dir),
        store.clone(),
        started.unwrap(),
        watch::channel(None).1,
        move || now,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(store.store_time().unwrap().unwrap().at, T0);
    sql(&store, "DROP TRIGGER fail_countdown");
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(store.store_time().unwrap().unwrap().at, now);
    assert!(store
        .proceed_elapsed_veto("ask", now, None)
        .unwrap()
        .is_none());
    assert!(store
        .proceed_elapsed_veto("ask", now + 2 * HOUR, None)
        .unwrap()
        .is_some());
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn a_reader_keeps_checking_when_startup_cannot_stage_its_rewind_yet() {
    let dir = ScratchDir::new("rollback-rewind-retry");
    let newer = open_store(&dir);
    bind(&newer, "ready", "ses_ready");
    newer
        .note_bus_reader_positions(&[(ReaderStream::Wake, 5)])
        .unwrap();
    let store = rollback_store(&dir, &newer);
    let now = T0 + 2 * HOUR;
    sql(
        &store,
        "CREATE TRIGGER fail_rewind BEFORE UPDATE OF rewind_after ON bus_reader_position
         WHEN NEW.rewind_after IS NOT NULL BEGIN SELECT RAISE(ABORT, 'rewind fixture'); END;",
    );
    let started = start(&store, &dir, None, Some("box"), now).unwrap();
    assert!(store.follow_newest_attempt("ready").unwrap().is_some());
    let holds: i64 = store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT count(*) FROM runner_head_session_hold WHERE agent_id='ready'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(holds, 1);
    let repairs = tokio::spawn(run(
        manager_for(&store, &dir),
        store.clone(),
        started,
        watch::channel(None).1,
        move || now,
    ));
    let route = Arc::new(TestRewind {
        declared: true.into(),
        ..Default::default()
    });
    let reader = {
        let (store, route) = (store.clone(), route.clone());
        tokio::spawn(async move {
            rewind_readers(&store, &route).await;
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!reader.is_finished());
    assert!(route.calls.lock().unwrap().is_empty());
    sql(&store, "DROP TRIGGER fail_rewind");
    tokio::time::sleep(Duration::from_secs(120)).await;
    reader.await.unwrap();
    assert_eq!(*route.calls.lock().unwrap(), [(ReaderStream::Wake, 5)]);
    assert_eq!(store.store_time().unwrap().unwrap().at, now);
    repairs.abort();
    repairs.await.unwrap_err();
}
