use super::provider_retry::RetryRouting;
use super::*;

const RUN: &str = "quiet-run";

fn quiet_replies() -> Replies {
    Replies {
        send_reply: Some(json!({"state":"active", "run_id":RUN})),
        follow: json!({"state":"active", "run_id":RUN}),
        run_status: json!({"state":"active", "run_id":RUN}),
        live_lineage: true,
        assistant_content: Some(json!([])),
        ..Replies::default()
    }
}

fn routing(alternative: bool) -> Arc<RetryRouting> {
    Arc::new(RetryRouting {
        alternative,
        provider: "openai",
        inputs: Mutex::default(),
    })
}

fn assert_cancelled_run(frames: &Mutex<Vec<Value>>) {
    let frames = frames.lock().unwrap();
    let cancels: Vec<_> = frames
        .iter()
        .filter(|frame| frame["method"] == "run.cancel")
        .map(|frame| frame["params"]["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(cancels, [RUN]);
}

#[tokio::test(start_paused = true)]
async fn silent_sidekick_reroutes_once_after_four_minutes() {
    let captured = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    let routing = routing(true);
    let probe = probe_with_routing(quiet_replies(), Some(routing.clone())).await;
    let backend = TurnRetryBackend::new(probe.session);
    let mut turn = Box::pin(run_probe_turn(&backend, &probe.shared));

    assert!(tokio::time::timeout(Duration::from_secs(239), &mut turn)
        .await
        .is_err());
    assert!(!probe
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|m| m == "run.cancel"));
    let (answer, report) = tokio::time::timeout(Duration::from_secs(5), turn)
        .await
        .expect("a silent sidekick must finish on the replacement route");
    assert_eq!(answer.unwrap(), r#"{"flags":[]}"#);
    assert_eq!(report.sessions_opened, 2);
    assert!(report.failures[0].cause.starts_with("silent_run:"));
    assert_eq!(*backend.selections.lock().unwrap(), [Vec::<String>::new()]);
    let inputs = routing.inputs.lock().unwrap();
    assert_eq!(inputs.len(), 1);
    assert!(inputs[0]
        .exclude_route_keys
        .iter()
        .any(|key| key == "openai/gpt-6-luna"));
    assert_cancelled_run(&probe.frames);
    let (level, event) = captured
        .entries()
        .into_iter()
        .find(|(_, event)| event.contains("sidekick silent run"))
        .expect("silence reroutes should be countable");
    assert_eq!(level, tracing::Level::INFO);
    for field in [
        "request_id=\"sk_poll_probe\"",
        "task=1",
        "lane=\"review\"",
        "route=\"openai/gpt-6-luna/xhigh\"",
        "silent_for_ms=",
        "replacement=\"openai/gpt-6.1-sol\"",
    ] {
        assert!(event.contains(field), "{field} in {event}");
    }
}

#[tokio::test(start_paused = true)]
async fn silent_sidekick_with_an_in_flight_tool_keeps_running() {
    let routing = routing(true);
    let mut probe = probe_with_routing(
        Replies {
            assistant_content: Some(json!([
                {"type":"tool_call", "name":"read", "state":"running", "tool_call_id":"call-1"}
            ])),
            ..quiet_replies()
        },
        Some(routing.clone()),
    )
    .await;
    probe.session.allow_silent_reroute(true);
    let result = tokio::time::timeout(
        Duration::from_secs(11 * 60),
        probe.session.send("probe".into()),
    );
    tokio::pin!(result);
    assert!((&mut result).await.is_err());
    let calls = probe.calls.lock().unwrap();
    assert!(calls.iter().filter(|m| *m == "run.status").count() > 1);
    assert!(!calls.iter().any(|m| m == "run.cancel"));
    assert!(routing.inputs.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn silent_sidekick_does_not_interrupt_admission_or_reported_provider_backoff() {
    let now = now_ms();
    for replies in [
        Replies {
            send_reply: None,
            follow: json!({"state":"pending", "submission_id":"queued-probe"}),
            session_state: "active",
            ..quiet_replies()
        },
        Replies {
            run_status: json!({
                "state":"active", "run_id":RUN, "awaits": {
                    "party":"provider", "reason":"provider_retry", "since_ms":now,
                    "next_ms":now + 900_000
                }
            }),
            ..quiet_replies()
        },
    ] {
        let routing = routing(true);
        let mut probe = probe_with_routing(replies, Some(routing.clone())).await;
        probe.session.allow_silent_reroute(true);
        // The provider-retry policy has no allowance left for this task.
        probe
            .shared
            .provider_retry_reroutes
            .lock()
            .unwrap()
            .insert(1, 2);
        let mut turn = Box::pin(probe.session.send("probe".into()));
        assert!(
            tokio::time::timeout(Duration::from_secs(11 * 60), &mut turn)
                .await
                .is_err()
        );
        let calls = probe.calls.lock().unwrap();
        assert!(calls.iter().filter(|m| *m == "run.status").count() > 1);
        assert!(!calls.iter().any(|m| m == "run.cancel"));
        assert!(routing.inputs.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn silent_sidekick_cannot_reroute_after_a_tool_loop_replacement() {
    use prefrontal_base::thalamus_output_limit_samples::{answer, RUN_ID, RUN_RESULTS};

    let (_, tool_loop) = RUN_RESULTS
        .iter()
        .find(|(code, _)| *code == "tool_loop")
        .unwrap();
    let first = probe(Replies {
        follow: json!({"state":"finished", "run_id":RUN_ID, "reason":"error"}),
        run_status: answer(tool_loop),
        ..Replies::default()
    })
    .await;
    let routing = routing(true);
    let replacement = probe_with_routing(quiet_replies(), Some(routing.clone())).await;
    let backend = TurnRetryBackend::new(first.session);
    *backend.replacement.lock().unwrap() = Some(replacement.session);

    let mut turn = Box::pin(run_probe_turn(&backend, &first.shared));
    assert!(
        tokio::time::timeout(Duration::from_secs(17 * 60), &mut turn)
            .await
            .is_err()
    );
    assert_eq!(backend.replacements.lock().unwrap().len(), 1);
    assert_eq!(backend.selections.lock().unwrap().len(), 2);
    assert!(routing.inputs.lock().unwrap().is_empty());
    assert!(!replacement
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|m| m == "run.cancel"));
}

#[tokio::test(start_paused = true)]
async fn silent_sidekick_replacement_keeps_running_without_another_reroute() {
    let first_routing = routing(true);
    let first = probe_with_routing(quiet_replies(), Some(first_routing.clone())).await;
    let replacement_routing = routing(true);
    let replacement = probe_with_routing(quiet_replies(), Some(replacement_routing.clone())).await;
    let backend = TurnRetryBackend::new(first.session);
    *backend.replacement.lock().unwrap() = Some(replacement.session);

    let mut turn = Box::pin(run_probe_turn(&backend, &first.shared));
    assert!(
        tokio::time::timeout(Duration::from_secs(26 * 60), &mut turn)
            .await
            .is_err()
    );
    assert_eq!(backend.replacements.lock().unwrap().len(), 1);
    assert_eq!(first_routing.inputs.lock().unwrap().len(), 1);
    assert!(replacement_routing.inputs.lock().unwrap().is_empty());
    assert_cancelled_run(&first.frames);
    assert!(!replacement
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|m| m == "run.cancel"));
}

#[tokio::test(start_paused = true)]
async fn silent_sidekick_without_an_alternative_does_not_cancel_or_keep_asking() {
    let routing = routing(false);
    let mut probe = probe_with_routing(quiet_replies(), Some(routing.clone())).await;
    probe.session.allow_silent_reroute(true);
    let mut turn = Box::pin(probe.session.send("probe".into()));
    assert!(
        tokio::time::timeout(Duration::from_secs(25 * 60), &mut turn)
            .await
            .is_err()
    );
    assert_eq!(routing.inputs.lock().unwrap().len(), 1);
    assert!(!probe
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|m| m == "run.cancel"));
}
