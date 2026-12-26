fn record_delivery_revision(rt: &Arc<ManagerRuntime>, id: &str, revision: i64) {
    record_pending_user_clarification_ask(rt, id, "ses_answered_user", "prov-enqueue-test");
    if revision > 1 {
        rt.store.update_user_ask(&prefrontal_core_store::UpdateUserAskInput {
            request_id: id.into(),
            asker_session_id: "ses_answered_user".into(),
            question: "Which implementation should ship on all three hosts?".into(),
            context: None, why_it_matters: None, reversibility: None, scope: None,
            material_damage: None, default_decision: None, options: None,
            answer_kind: None, urgency: None, silence_policy: None,
            attachments: None, artifact_ids: None, at: 2_000,
        }, 0).unwrap();
    }
    let ask = rt.store.get(id).unwrap().unwrap();
    assert_eq!(rt.store.ask_wire_projection(&ask).unwrap()["revision"].as_i64().unwrap_or(1), revision);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_inbox_scheduler_pass_does_not_take_writer_with_active_dnd() {
    let rt = enqueue_operation_runtime("ses_idle_inbox");
    rt.recover_inbox_on_boot();
    let now = now_ms();
    rt.store.inbox_dnd_set(
        &prefrontal_core_store::inbox::DndLayerKey::UserFleet,
        now + 60_000,
        now,
    ).unwrap().unwrap();
    let held = rt.store.hold_writer_for_test("test.idle_inbox_writer_holder");
    let runtime = rt.clone();
    let mut pass = tokio::spawn(async move { runtime.run_inbox_scheduler_pass().await });
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), &mut pass).await;
    drop(held);
    if result.is_err() {
        pass.await.unwrap();
    }
    assert_eq!(result.expect("an idle scheduler pass must finish while the writer is held").unwrap(), 0);
}

#[tokio::test]
async fn inbox_scheduler_recovers_after_a_transient_boot_fault() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let rt = enqueue_operation_runtime("ses_inbox_boot_retry");
    assert!(!rt.inbox.is_recovered());
    rt.store.deny_sql_table_read("inbox_attempt", &DENIED);
    rt.recover_inbox_on_boot();
    rt.store.clear_sql_fault();
    assert!(DENIED.load(Ordering::SeqCst) > 0);
    assert!(
        !rt.inbox.is_recovered(),
        "delivery must wait for boot recovery"
    );

    rt.run_inbox_scheduler_pass().await;
    assert!(
        rt.inbox.is_recovered(),
        "a healthy inbox pass should retry boot recovery"
    );
}

#[test]
fn quiet_runner_head_recovery_reads_candidates_once_per_pass() {
    use prefrontal_core_store::inbox::read_metrics::measure_inbox_reads;

    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rt = executor.block_on(async { enqueue_operation_runtime("ses_quiet_inbox") });
    assert!(rt.recover_inbox_on_boot());
    assert!(rt.inbox.recovered_sends().is_some());
    for _ in 0..2 {
        let ((rows, _, failed), reads) =
            measure_inbox_reads(|| executor.block_on(rt.run_inbox_scheduler_pass_checked()));
        assert_eq!(rows, 0);
        assert!(!failed);
        assert_eq!(reads.get(&("inbox".into(), "runner_orphans")).unwrap().calls, 1);
        assert!(!reads.contains_key(&("inbox".into(), "runner_orphans_exists")));
    }
}

#[tokio::test(start_paused = true)]
async fn runner_inbox_wake_retries_boot_recovery_after_backoff() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let rt = enqueue_operation_runtime("ses_runner_inbox_boot_retry");
    rt.store.deny_sql_table_read("inbox_attempt", &DENIED);
    assert!(!rt.recover_inbox_on_boot());
    let denials = DENIED.load(Ordering::SeqCst);
    assert!(denials > 0);
    rt.run_runner_head_inbox_wake_pass(&[]);
    assert_eq!(DENIED.load(Ordering::SeqCst), denials);
    rt.store.clear_sql_fault();
    assert!(!rt.inbox.is_recovered());

    tokio::time::advance(Duration::from_secs(30)).await;
    rt.run_runner_head_inbox_wake_pass(&[]);
    assert!(rt.inbox.is_recovered(), "a healthy wake should retry recovery");

    let recovered = rt.inbox.recovered_sends().unwrap();
    rt.store.deny_sql_table_read("inbox_attempt", &DENIED);
    assert!(rt.recover_inbox_on_boot());
    rt.store.clear_sql_fault();
    assert_eq!(DENIED.load(Ordering::SeqCst), denials);
    assert_eq!(rt.inbox.recovered_sends(), Some(recovered));
}

/// A clock set back before the restart makes an interrupted send look as if it
/// started after the recovery. It still belongs to the previous process, so the
/// runner is asked about it.
#[tokio::test]
async fn a_cut_send_dated_after_the_restart_is_still_followed() {
    let rt = enqueue_operation_runtime("ses_answered_user");
    let mut stream = subscribe_runner_head(&rt, "ses_answered_user");
    set_pi_head_idle(&rt, "ses_answered_user", true);
    let id = "ask-clock-set-back";
    record_delivery_revision(&rt, id, 1);
    rt.store
        .persist_answer_by_at_revision(id, "Ship it", 3_000, None, Some(1))
        .unwrap();
    rt.work.deliver_answered_user_asks(now_ms()).await;
    let sent = next_inbox_notice(&rt, &mut stream).await;
    let returned_at = || {
        rt.store
            .inbox_attempt(&sent.attempt_id)
            .unwrap()
            .unwrap()
            .send_returned_at_ms
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while returned_at().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the send returns");

    let sent_at = now_ms();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE inbox_attempt SET sending_at_ms=?2,send_returned_at_ms=NULL WHERE attempt_id=?1",
            rusqlite::params![sent.attempt_id, sent_at],
        )
        .unwrap();
    let restarted = crate::inbox_service::InboxService::new(Arc::clone(&rt.core_ctx));
    assert!(restarted.recover_on_boot(false, || Ok(sent_at - 60_000)));
    let sender = rt.test_head_sender.lock().unwrap().clone().unwrap();
    let an_hour_later = sent_at + 3_600_000;
    crate::inbox::runner_head::RunnerHeadAdapter::new(Arc::clone(&rt.store), sender)
        .with_recovered_sends(restarted.recovered_sends())
        .recover_unreturned(an_hour_later)
        .await
        .unwrap();
    assert_eq!(returned_at(), Some(an_hour_later));
}

#[tokio::test]
async fn inbox_scheduler_starts_despite_an_unadmittable_peer_message() {
    let session = "ses_peer_boot_head";
    let rt = enqueue_operation_runtime(session);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,
           status_snapshot,time_created,time_updated)
         VALUES('finished-peer-worker','ses_finished_peer_worker','broca','completed','completed',1,1)",
        [],
    )
    .unwrap();
    rt.store
        .register_inbox_test_head("finished-peer-agent", "opencode", "ses_finished_peer_worker")
        .unwrap();
    let head: String = conn
        .query_row(
            "SELECT agent_id FROM agent WHERE json_extract(residence_address_json,'$.session')=?1",
            [session],
            |row| row.get(0),
        )
        .unwrap();
    let now = now_ms();
    conn.execute(
        "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id) VALUES
           ('bad-peer','sender','worker','text',?1,'finished-peer-agent'),
           ('good-peer','sender','head','text',?1+1,?2)",
        rusqlite::params![now, head],
    )
    .unwrap();

    assert!(!rt.inbox.is_recovered());
    let (_, _, failed) = rt.run_inbox_scheduler_pass_checked().await;
    assert!(rt.inbox.is_recovered(), "a refused row must not block recovery");
    assert!(!failed, "the scheduler pass must proceed after adoption");
    let adopted = |id| {
        conn.query_row(
            "SELECT count(*) FROM inbox_peer_message WHERE message_id=?1",
            [id],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(adopted("bad-peer"), 0);
    assert_eq!(adopted("good-peer"), 1, "the following peer row is still adopted");
}







/// A legacy Pi answer intent left terminal by a not_idle refusal, for an
/// answer the inbox also holds, is driven by the inbox alone: the legacy
/// recovery leaves it terminal and exactly one delivery reaches the head.
#[tokio::test]
async fn an_answer_with_an_inbox_item_is_not_also_recovered_on_its_legacy_intent() {
    let rt = enqueue_operation_runtime("ses_answered_user");
    let mut stream = subscribe_runner_head(&rt, "ses_answered_user");
    set_pi_head_idle(&rt, "ses_answered_user", true);
    let id = "ask-legacy-busy";
    let effect_id = format!("ask-answer-{id}");
    record_delivery_revision(&rt, id, 1);
    rt.store
        .persist_answer_by_at_revision(id, "Ship it", 3_000, None, Some(1))
        .unwrap();
    rt.store
        .seed_legacy_busy_ask_answer_intent(&effect_id, "ses_answered_user", 1)
        .unwrap();
    assert_eq!(rt.store.get_intent(&effect_id).unwrap().unwrap().status, EffectStatus::Terminal);
    rt.work.deliver_answered_user_asks(now_ms()).await;
    let notice = next_inbox_notice(&rt, &mut stream).await;
    assert!(notice.text.contains("Ship it"), "{}", notice.text);
    acknowledge_inbox_notice(&rt, &notice);
    rt.work.deliver_answered_user_asks(now_ms()).await;
    flush_inbox(&rt).await;
    assert!(stream.try_recv().is_err(), "one delivery for the answer");
}

/// The drains cadence that records an answer also delivers it: one drains
/// pass reaches the head without waiting for the slow recovery cadence's
/// inbox pass, and a second pass sends nothing more.
#[tokio::test]
async fn one_drains_pass_delivers_a_recorded_answer_once() {
    let rt = enqueue_operation_runtime("ses_answered_user");
    let mut stream = subscribe_runner_head(&rt, "ses_answered_user");
    set_pi_head_idle(&rt, "ses_answered_user", true);
    rt.recover_inbox_on_boot();
    let id = "ask-drains-answer";
    record_delivery_revision(&rt, id, 1);
    rt.store
        .persist_answer_by_at_revision(id, "Ship it", 3_000, None, Some(1))
        .unwrap();
    rt.run_drains().await;
    let notice = stream
        .recv().await
        .expect("the drains pass delivers the answer");
    assert!(notice.text.contains("Ship it"), "{}", notice.text);
    rt.run_drains().await;
    assert!(stream.try_recv().is_err(), "the answer is delivered once");
}

#[tokio::test]
async fn answer_recovery_enqueues_a_user_answer_after_130_skipped_asks() {
    let rt = enqueue_operation_runtime("ses_answered_user");
    let id = "ask-behind-consents";
    record_delivery_revision(&rt, id, 1);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch(
        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<130)
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,
                                  asked_at,answered_at,purpose)
         SELECT 'answered-consent-'||x,'user','ses_answered_user','Consent?',0,x,'provider_consent'
         FROM n;",
    ).unwrap();
    // Model an answer whose producer did not write an inbox item.
    conn.execute(
        "UPDATE ask_requests SET answer='Ship it', answered_at=3000 WHERE request_id=?1",
        [id],
    ).unwrap();
    let inbox_count = || conn.query_row(
        "SELECT count(*) FROM inbox_item WHERE family='user_answer' AND json_extract(source_json,'$.key')=?1",
        [id],
        |r| r.get::<_, i64>(0),
    ).unwrap();
    assert_eq!(inbox_count(), 0);

    rt.work.deliver_answered_user_asks(now_ms()).await;

    assert_eq!(inbox_count(), 1, "the skipped asks must not fill the recovery page");
}

/// The drains pass and the recovery cadence's pass may run at the same
/// time. Claims are compare-and-set in the store, so two concurrent passes
/// over the same due answer deliver it exactly once.
#[tokio::test]
async fn concurrent_drains_and_recovery_passes_deliver_an_answer_once() {
    let rt = enqueue_operation_runtime("ses_answered_user");
    let mut stream = subscribe_runner_head(&rt, "ses_answered_user");
    set_pi_head_idle(&rt, "ses_answered_user", true);
    rt.recover_inbox_on_boot();
    let id = "ask-concurrent-answer";
    record_delivery_revision(&rt, id, 1);
    rt.store
        .persist_answer_by_at_revision(id, "Ship it", 3_000, None, Some(1))
        .unwrap();
    let drains = rt.clone();
    let recovery = rt.clone();
    tokio::join!(
        async move { drains.run_drains().await },
        async move { recovery.run_inbox_scheduler_pass().await },
    );
    let notice = stream
        .recv().await
        .expect("one of the passes delivers the answer");
    assert!(notice.text.contains("Ship it"), "{}", notice.text);
    assert!(stream.try_recv().is_err(), "the other pass found nothing to claim");
    rt.run_drains().await;
    assert!(stream.try_recv().is_err(), "the answer is delivered once");
}
