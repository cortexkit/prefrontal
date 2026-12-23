#[tokio::test]
async fn broca_runaway_loop_runner_head_subscribe_finishes_without_false_success() {
    for sample in crate::broca_runaway_loop_samples::SAMPLES {
        let (scratch, store, binding) = fixture_on_runner("broca", "broca");
        let rt = runtime(store.clone(), scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        let status = sample.status_answer();
        // This sample set has no run.result body. The head port needs that separate
        // reply after the captured run_finished frame, so carry over the run identity,
        // terminal state and exact error from run.status without changing those facts.
        let mut result = json!({
            "run_id": sample.run_id,
            "state": status["state"],
            "error": status["error"],
        });
        if sample.case == crate::broca_runaway_loop_samples::Case::RecoveredCut {
            result["final_message"] = json!({"ordinal":1,"mid":"answer","text":"done"});
        }
        *port.result_response.lock().unwrap() = Some(result);
        for _ in 0..2 {
            subscription
                .consume(serde_json::from_slice(sample.subscribe).unwrap())
                .await
                .unwrap();
        }
        let reading = subscription.observation.lock().unwrap().latest.clone();
        assert_eq!(reading.busy, Some(false), "{}", sample.name);
        assert_eq!(reading.current_run, None, "{}", sample.name);
        assert_eq!(
            reading.last_finished_run.as_deref(),
            Some(sample.run_id),
            "{}",
            sample.name
        );
        assert!(
            reading.account_wait_continuation.is_none(),
            "{}",
            sample.name
        );
        assert_eq!(reading.account_wait_ends, 0, "{}", sample.name);
        assert_eq!(
            port.results.lock().unwrap().len(),
            1,
            "{}: replay is idempotent",
            sample.name
        );

        let failures: i64 = rusqlite::Connection::open(Path::new(&binding.project_root).join("core.sqlite"))
            .unwrap()
            .query_row(
                "SELECT COALESCE((SELECT consecutive_errors FROM runner_head_turn_failures WHERE agent_id=?1),0)",
                [&binding.agent_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            failures,
            i64::from(sample.case != crate::broca_runaway_loop_samples::Case::RecoveredCut),
            "{}",
            sample.name
        );
    }
}
