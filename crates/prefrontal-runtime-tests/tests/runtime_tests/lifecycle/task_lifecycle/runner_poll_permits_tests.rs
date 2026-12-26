use crate::manager_runtime::work_launch_items::MAX_POLLS_PER_RUNNER;

/// Workers of every runner carry one stored owner. Reads that a slow runner holds up must still
/// leave the other runner's workers their own places, in the sweep and after a run event.
#[tokio::test]
async fn slow_status_reads_on_one_runner_do_not_hold_up_another_runner() {
    for from_event in [false, true] {
        let rt = runtime();
        let (slow, quick) = ("ses_slow_runner", "ses_quick_runner");
        seed_running_broca_task(&rt, "bg_slow_runner", slow);
        seed_running_broca_task(&rt, "bg_quick_runner", quick);
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET model_json=json_set(model_json,'$.runner',
                   json('{\"module\":\"thalamus-harness\",\"harness\":\"opencode\"}'))
                 WHERE background_task_id='bg_slow_runner'",
                [],
            )
            .unwrap();
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":"active","run_id":"run-a"}),
            ),
        );
        // Reading a worker's status starts with its entry in the candidacy map.
        rt.work.candidacy.lock().unwrap().clear();
        let read = |session: &str| rt.work.candidacy.lock().unwrap().contains_key(session);
        let places = rt
            .work
            .runner_poll_sem(slow, BROCA_SUBSTRATE_OWNER)
            .acquire_many_owned(MAX_POLLS_PER_RUNNER as u32)
            .await
            .unwrap();

        let served = Arc::clone(&rt);
        let reads = tokio::spawn(async move {
            if from_event {
                served.serve_broca_run_event_wakes().await;
            } else {
                served.run_status_sweep().await.unwrap();
            }
        });
        if from_event {
            for (task_id, session) in [("bg_slow_runner", slow), ("bg_quick_runner", quick)] {
                let task = rt.store.get_task(task_id).unwrap().unwrap();
                let session_ref = crate::bus::broca_run_events::worker_session_ref(
                    &prefrontal_core::manager::substrate::WorkerPlacement::for_task(
                        task.model_json.as_deref(),
                        task.substrate.as_deref(),
                    ),
                    &task_project_root(&rt.core_ctx.project_root, &task),
                    session,
                );
                let events = &rt.core_ctx.broca_run_events;
                events.note_worker(&session_ref, session, BROCA_SUBSTRATE_OWNER);
                events.subscription_status_changed(&session_ref);
            }
        }
        let until_read = |session: &'static str| async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !read(session) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{session} was not read (event: {from_event})"));
        };
        until_read(quick).await;
        assert!(!read(slow), "a fifth read on the slow runner has to wait");
        drop(places);
        until_read(slow).await;
        reads.abort();
    }
}
