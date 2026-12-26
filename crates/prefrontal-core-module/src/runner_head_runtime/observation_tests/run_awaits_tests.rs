use super::*;
use crate::llm_runner_consumer::run_awaits_tests::host_retry_waits::CAPTURES;
use crate::llm_runner_consumer::run_awaits_tests::{cases, head_body, terminal, without_awaits};

#[tokio::test]
async fn host_retry_waits_session_head_keeps_the_current_run_busy() {
    for capture in &CAPTURES {
        let (scratch, store, binding) = fixture();
        let rt = runtime(store, scratch.path());
        let (port, _) = port();
        *port.head_response.lock().unwrap() = Ok(serde_json::from_slice(capture.head).unwrap());
        let subscription = chat_subscription(&rt, &binding, &port);
        let reading = subscription.reconcile_activity().await.unwrap();
        assert_eq!(reading.busy, Some(true), "{}", capture.host);
        assert_eq!(
            reading.current_run.as_deref(),
            Some(capture.run_id),
            "{}",
            capture.host
        );
        assert_eq!(
            reading.latest_started_run.as_deref(),
            Some(capture.run_id),
            "{}",
            capture.host
        );
        assert!(reading.last_turn_end_ms.is_none(), "{}", capture.host);
        assert!(
            reading.account_wait_continuation.is_none(),
            "{}",
            capture.host
        );
    }
}

#[tokio::test]
async fn thalamus_capacity_pause_keeps_runner_head_busy_with_or_without_next_check() {
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/thalamus-routing-capacity-v1/run.status.paused.json"
    ));
    // The capture is run.status, not session.head. Add the run identity and
    // put the status in the head reply's last_run_state slot.
    let mut run: Value = serde_json::from_slice(bytes).unwrap();
    run["run_id"] = json!("capacity-run");
    let mut past_reset = run.clone();
    past_reset["awaits"]
        .as_object_mut()
        .unwrap()
        .remove("next_ms");
    let (scratch, store, binding) = fixture();
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);

    for status in [run, past_reset] {
        *port.head_response.lock().unwrap() = Ok(head_body(&status));
        let reading = subscription.reconcile_activity().await.unwrap();
        assert_eq!(reading.busy, Some(true));
        assert_eq!(reading.current_run.as_deref(), Some("capacity-run"));
        assert_eq!(reading.latest_started_run.as_deref(), Some("capacity-run"));
        assert!(reading.last_turn_end_ms.is_none());
        assert!(reading.account_wait_continuation.is_none());
    }
}

#[tokio::test]
async fn restart_samples_keep_runner_head_busy_until_the_run_ends() {
    use prefrontal_base::runner_restart_resume_samples as samples;

    for (bytes, run_id, busy) in [
        (samples::RUN_STATUS, samples::RUN_ID, true),
        (samples::BROCA_PAUSED_STATUS, samples::BROCA_RUN_ID, true),
        (samples::BROCA_ORPHAN_STATUS, samples::BROCA_RUN_ID, true),
        (
            samples::BROCA_COMPLETED_STATUS,
            samples::BROCA_RUN_ID,
            false,
        ),
        (
            samples::BROCA_CANCELLED_STATUS,
            samples::BROCA_RUN_ID,
            false,
        ),
        (
            samples::BROCA_INTERRUPTED_STATUS,
            samples::BROCA_RUN_ID,
            false,
        ),
    ] {
        let mut run: Value = serde_json::from_slice(bytes).unwrap();
        // The run.status body omits its request's run ID; session.head includes it.
        run["run_id"] = json!(run_id);
        let (scratch, store, binding) = fixture();
        let rt = runtime(store, scratch.path());
        let (port, _) = port();
        *port.head_response.lock().unwrap() = Ok(head_body(&run));
        let reading = chat_subscription(&rt, &binding, &port)
            .reconcile_activity()
            .await
            .unwrap();
        assert_eq!(reading.busy, Some(busy), "{run}");
        assert_eq!(reading.current_run.as_deref(), busy.then_some(run_id));
        assert_eq!(reading.latest_started_run.as_deref(), Some(run_id));
        if busy {
            assert!(reading.last_turn_end_ms.is_none());
        }
        assert!(reading.account_wait_continuation.is_none());
    }
}

fn without_capture_metadata(
    mut reading: prefrontal_core_store::runner_head::RunnerHeadObservation,
) -> prefrontal_core_store::runner_head::RunnerHeadObservation {
    // Independent captures have unrelated clocks and write-ahead log positions.
    // Compare the activity and terminal decisions, not where they were captured.
    reading.observed_at_ms = None;
    reading.last_turn_end_ms = None;
    if let Some(outage) = &mut reading.outage {
        outage.since_ms = 0;
    }
    if let Some(turn_end) = &mut reading.turn_end {
        turn_end.position = None;
    }
    // The earlier recordings call a run with a held tool paused, the later ones active.
    reading.paused_run = reading
        .paused_run
        .filter(|pause| pause.reason != "tool_held");
    if let Some(pause) = &mut reading.paused_run {
        // Only `awaits` says since when a run waits and when it goes on.
        pause.since_ms = 0;
        pause.next_ms = None;
    }
    reading
}

#[tokio::test]
async fn run_awaits_head_preserves_runner_activity_and_account_continuation() {
    for case in cases() {
        let name = case["name"].as_str().unwrap();
        let mut readings = Vec::new();
        for run in [case["head"].clone(), without_awaits(&case["head"])] {
            let (scratch, store, binding) = fixture();
            let rt = runtime(store, scratch.path());
            let (port, _) = port();
            *port.head_response.lock().unwrap() = Ok(head_body(&run));
            let subscription = chat_subscription(&rt, &binding, &port);
            let reading = subscription
                .reconcile_activity()
                .await
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(reading.busy, Some(!terminal(&case)), "{name}");
            assert_eq!(
                reading.current_run.as_deref(),
                (!terminal(&case)).then(|| case["head"]["run_id"].as_str().unwrap()),
                "{name}"
            );
            assert_eq!(
                reading.latest_started_run.as_deref(),
                case["head"]["run_id"].as_str(),
                "{name}"
            );
            assert!(reading.observed_at_ms.is_some(), "{name}");
            assert_eq!(
                reading.account_wait_continuation, None,
                "{name}: no last_run_error in head sample"
            );
            readings.push(without_capture_metadata(reading));
        }
        assert_eq!(readings[0], readings[1], "{name}");
    }
}

#[tokio::test]
async fn run_awaits_subscribe_preserves_runner_head_controls() {
    use cortexkit_role_llm_runner::{live::LiveEvent, subscribe::SubscribeEvent};

    for case in cases() {
        let name = case["name"].as_str().unwrap();
        let mut frames = vec![(
            case["subscribe"].clone(),
            without_awaits(&case["subscribe"]),
            false,
        )];
        if let Some(paused) = case.get("run_paused") {
            let mut event = paused.clone();
            event["type"] = json!("run_paused");
            // Live controls put the run summary in event rather than at the top level.
            let frame = |event: Value| json!({"kind":"control","cursor":case["subscribe"]["cursor"],"event":event});
            assert_eq!(
                LiveEvent::decode_strict(&event).is_ok(),
                LiveEvent::decode_strict(&without_awaits(&event)).is_ok(),
                "{name}"
            );
            frames.push((frame(event.clone()), frame(without_awaits(&event)), true));
        }
        for (with, without, event_control) in frames {
            let mut readings = Vec::new();
            for frame in [with, without] {
                let (scratch, store, binding) = fixture();
                let rt = runtime(store, scratch.path());
                let (port, _) = port();
                let subscription = chat_subscription(&rt, &binding, &port);
                let decoded: SubscribeEvent =
                    serde_json::from_slice(&serde_json::to_vec(&frame).unwrap())
                        .unwrap_or_else(|error| panic!("{name}: {error}"));
                assert_eq!(
                    decoded.cursor.as_ref().unwrap().get("seq"),
                    case["subscribe"]["cursor"].get("seq"),
                    "{name}"
                );
                subscription
                    .consume(decoded)
                    .await
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
                let reading = subscription.observation.lock().unwrap().latest.clone();
                assert_eq!(
                    reading.cursor,
                    Some(case["subscribe"]["cursor"].clone()),
                    "{name}"
                );
                assert_eq!(reading.busy, event_control.then_some(true), "{name}");
                assert_eq!(
                    reading.current_run.as_deref(),
                    event_control.then(|| case["head"]["run_id"].as_str().unwrap()),
                    "{name}"
                );
                readings.push(without_capture_metadata(reading));
            }
            assert_eq!(
                readings[0], readings[1],
                "{name}: event_control={event_control}"
            );
        }
    }
}

#[tokio::test]
async fn broca_run_awaits_head_pairs_preserve_busy_and_account_continuation() {
    use crate::broca_run_awaits_samples as samples;

    for scenario in samples::SCENARIOS {
        let mut readings = Vec::new();
        for head in samples::pair(scenario, "session.head") {
            let (scratch, store, binding) = fixture();
            let rt = runtime(store, scratch.path());
            let (port, _) = port();
            *port.head_response.lock().unwrap() = Ok(head);
            let subscription = chat_subscription(&rt, &binding, &port);
            let before_read = crate::clock::now_ms();
            let mut reading = subscription.reconcile_activity().await.unwrap();
            assert_eq!(
                reading.busy,
                Some(!samples::terminal(scenario)),
                "{scenario}"
            );
            assert_eq!(
                reading.current_run.as_deref(),
                (!samples::terminal(scenario)).then_some("r1"),
                "{scenario}"
            );
            if let Some(wait) = &mut reading.account_wait_continuation {
                let after_read = crate::clock::now_ms();
                assert!(
                    (before_read + 300_000..=after_read + 300_000).contains(&wait.due_at_ms),
                    "{scenario}: unchanged five-minute initial backoff"
                );
                assert_eq!(wait.run_id, "r1", "{scenario}");
                // The retry deadline is measured against this core's local receipt clock.
                wait.due_at_ms = 0;
            }
            readings.push(without_capture_metadata(reading));
        }
        assert_eq!(readings[0], readings[1], "{scenario}");
    }
}

#[tokio::test]
async fn broca_run_awaits_subscribe_pairs_and_display_lane_preserve_head_controls() {
    use crate::broca_run_awaits_samples as samples;
    use cortexkit_role_llm_runner::subscribe::SubscribeEvent;

    let mut readings = std::collections::BTreeMap::new();
    let (scratch, store, template) = fixture();
    let rt = runtime(store.clone(), scratch.path());
    for (index, name) in samples::json_names()
        .into_iter()
        .filter(|name| name.contains("subscribe"))
        .enumerate()
    {
        // A new head and session keep each frame's durable observation and
        // runtime activity separate without opening a new store for every frame.
        let binding = adopt_fixture_head(
            &store,
            &RunnerHeadBinding {
                agent_id: format!("head-observed-{index}"),
                native_session: format!("ses_observed_{index}"),
                adopted_at_ms: None,
                ..template.clone()
            },
        );
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        let frame = samples::body(&name);
        let decoded: SubscribeEvent = serde_json::from_slice(&samples::bytes(&name))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        subscription
            .consume(decoded)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let mut reading = subscription.observation.lock().unwrap().latest.clone();
        if frame["kind"] == "display" {
            assert!(
                reading.cursor.is_none(),
                "{name}: display must not advance the durable cursor"
            );
            assert!(
                reading.busy.is_none(),
                "{name}: display must not change lifecycle state"
            );
            assert!(reading.current_run.is_none(), "{name}");
        } else {
            assert_eq!(reading.cursor, Some(frame["cursor"].clone()), "{name}");
        }
        reading.cursor = None;
        if let Some(wait) = &mut reading.account_wait_continuation {
            wait.due_at_ms = 0;
        }
        readings.insert(name, without_capture_metadata(reading));
    }
    for (name, reading) in &readings {
        if name.contains(".after.") {
            if let Some(before) = readings.get(&name.replace(".after.", ".before.")) {
                assert_eq!(reading, before, "{name}: unchanged head control decisions");
            }
        }
    }
}
