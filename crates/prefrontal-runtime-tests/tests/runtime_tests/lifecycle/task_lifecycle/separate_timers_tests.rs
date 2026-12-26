use prefrontal_core_store::AlfonsoCoreStore;

/// Start the background timers, and stop them once `done` holds or the time is up.
async fn timers_reach(
    rt: &Arc<ManagerRuntime>,
    within: Duration,
    mut done: impl FnMut() -> bool,
) -> bool {
    let (fast, slow, recovery, drains) = rt.spawn_cadence();
    let reached = tokio::time::timeout(within, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    for timer in [fast, slow, recovery, drains] {
        timer.abort();
        let _ = timer.await;
    }
    reached
}

/// The drains start with worker reports, whose reads can be slow. Meanwhile a person's elapsed
/// time to object and an expired flow go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_worker_report_holds_up_no_user_deadline() {
    let (rt, _stream) = runner_enqueue_operation_runtime("ses_answered_user");
    rt.store.set_cadence_silence_loops_enabled(1).unwrap();
    record_runtime_form(
        &rt,
        "veto-elapsed",
        Some(prefrontal_core::ask::AskSilencePolicy {
            mode: SilencePolicyMode::VetoWindow,
            wait_until: Some(now_ms() - 1),
            effective_autonomy: 0.5,
        }),
    );
    let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    db.execute(
        "INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state)
         SELECT 'flow-elapsed','fixture-template',1,agent_id,1,1,'live' FROM agent LIMIT 1",
        [],
    )
    .unwrap();
    let store: &AlfonsoCoreStore = rt.store.as_ref();
    store.set_next_store_read_delay_under_label_for_test(
        "drains:mason_report_recovery:projection",
        4_000,
    );
    let reached = timers_reach(&rt, Duration::from_secs(3), || {
        let expired: bool = db
            .query_row(
                "SELECT state='expired' FROM flow_template_instance WHERE flow_id='flow-elapsed'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let ask = store.get("veto-elapsed").unwrap().unwrap();
        expired && ask.auto_proceeded_at.is_some()
    })
    .await;
    assert!(reached, "the user deadlines waited for the worker report");
}

/// Starting queued workers can wait, for example for an explicit retry that holds the queue.
/// Finished workers are found all the same.
#[tokio::test]
async fn a_held_up_queue_does_not_stop_the_search_for_finished_workers() {
    let rt = runtime();
    let session = "ses_finished";
    seed_running_broca_task(&rt, "bg_finished", session);
    let _queue = rt.work.queue_promotion.lock().await;
    let started = std::time::Instant::now();
    let mut idle = false;
    let reached = timers_reach(&rt, Duration::from_secs(5), || {
        // Past the first tick, so a tick that waits for the queue would show.
        if !idle && started.elapsed() >= Duration::from_millis(1_300) {
            let mut candidacy = SessionCandidacy::new(1_000, BROCA_SUBSTRATE_OWNER.into(), None);
            candidacy.last_status = CanonicalStatus::Idle;
            rt.work
                .candidacy
                .lock()
                .unwrap()
                .insert(session.into(), candidacy);
            rt.work
                .candidacy_tick_cursor
                .store(0, std::sync::atomic::Ordering::Relaxed);
            idle = true;
        }
        idle && rt
            .work
            .candidacy_tick_cursor
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    })
    .await;
    assert!(reached, "a finished worker waited for the queue");
}
