use super::*;

const FILES: &[(&str, &[u8])] = &[
    ("01-session-send-status.json", include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/01-session-send-status.json")),
    ("02-run-status.json", include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/02-run-status.json")),
    ("03-run-result.json", include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/03-run-result.json")),
    ("04-session-run-finished-event.json", include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/04-session-run-finished-event.json")),
    ("05-same-send-id-replay.json", include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/05-same-send-id-replay.json")),
    ("README.md", include_bytes!("../../../../test-vectors/host-unavailable-runner-v1/README.md")),
];

pub fn sample(name: &str) -> Value {
    serde_json::from_slice(FILES.iter().find(|(file, _)| *file == name).unwrap().1).unwrap()
}

#[test]
fn host_unavailable_runner_v1_captures_keep_verified_source_bytes() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../../test-vectors/host-unavailable-runner-v1/SHA256SUMS");
    // Pin the independently supplied manifest, not just each file against a mutable manifest.
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "8c6db0db8ea9463746fd592e9599a190a6931ca68bde0bab3d0ab055db5dd727"
    );
    let entries: Vec<_> = sums
        .lines()
        .map(|line| line.split_once("  ").unwrap())
        .collect();
    assert_eq!(entries.len(), FILES.len());
    for (file, bytes) in FILES {
        let expected = entries
            .iter()
            .find_map(|(hash, name)| (*name == *file).then_some(*hash))
            .unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{file}");
    }
    assert_eq!(
        FILES[0].1, FILES[4].1,
        "same-ID replay preserves the final reply exactly"
    );
}

#[tokio::test]
async fn host_unavailable_runner_v1_02_03_live_status_and_result_are_failed_not_account_wait() {
    let broca = crate::test_support::runner::ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                OP_RUN_STATUS => sample("02-run-status.json"),
                OP_RUN_RESULT => sample("03-run-result.json"),
                other => panic!("unexpected reader call {other}"),
            })
        })
    }));
    let consumer = broca.consumer();
    let scratch = prefrontal_test_support::ScratchDir::new("captured-host-unavailable-result");
    let run = sample("03-run-result.json")["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let status = consumer
        .status_snapshot(scratch.path(), "worker", Some(&run))
        .await
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
    assert_eq!(status.run_id.as_deref(), Some(run.as_str()));
    assert_eq!(status.undelivered_steers, Some(vec![]));
    assert!(status.pause_reason.is_none());
    assert!(status.resume_not_before_ms.is_none());
    assert!(status.auth.is_none());
    assert!(status.context_ceiling.is_none());
    let result = consumer
        .run_result(scratch.path(), "worker", &run)
        .await
        .unwrap();
    assert_eq!(result.state, LlmRunnerLineageRunState::Error);
    assert_eq!(result.run_id, run);
    assert!(result.final_message.is_none());
    for error in [
        status.error.as_ref().unwrap(),
        result.error.as_ref().unwrap(),
    ] {
        assert_eq!(error["class"], "host_unavailable");
        assert_eq!(error["cause"], "host_unreachable");
        assert_eq!(error["provider_code"], "provider_error");
        assert_eq!(error["message"], "the prompt was never handed to the host");
    }
    assert_eq!(status.usage, result.usage);
    assert_eq!(result.usage.as_ref().unwrap()["steps"], 0);
    assert_eq!(result.usage.as_ref().unwrap()["by_model"], json!([]));
    assert!(
        broca_usage_from_value(result.usage.as_ref()).is_none(),
        "no provider token measurement was reported"
    );
    let calls = broca.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, call)| call["method"] == OP_RUN_STATUS)
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, call)| call["method"] == OP_RUN_RESULT)
            .count(),
        1
    );
    assert!(!calls.iter().any(|(_, _, call)| matches!(
        call["method"].as_str(),
        Some(OP_SESSION_SEND | OP_RUN_CANCEL | OP_SESSION_RETRACT)
    )));
}

#[test]
fn host_unavailable_runner_v1_01_05_live_receipt_recorders_are_idempotent() {
    for resend in [false, true] {
        for delivery in [SendDelivery::Steer, SendDelivery::Queue] {
            let run = sample("01-session-send-status.json")["run_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let mut state = LlmRunnerRunState {
                active_run_id: Some(run.clone()),
                latest_run_id: Some(run.clone()),
                usage: Some(BrocaUsage {
                    input_tokens: 7,
                    output_tokens: 11,
                    ..Default::default()
                }),
                ..Default::default()
            };
            state.record_send_reply(
                "same-send-id",
                delivery,
                LlmRunnerSendResponse::Pending {
                    submission_id: Some("held-submission".into()),
                    send_awaits: None,
                },
            );
            let mut once = None;
            for (method, file) in [
                ("session.send_status", "01-session-send-status.json"),
                ("session.send", "05-same-send-id-replay.json"),
            ] {
                let reply = decode_send_reply_envelope(
                    method,
                    &serde_json::to_vec(&json!({"result":sample(file)})).unwrap(),
                )
                .unwrap();
                assert!(matches!(
                    reply.response,
                    LlmRunnerSendResponse::NotDelivered { .. }
                ));
                assert!(reply.response.run_id().is_none());
                assert!(reply.delivered.is_none());
                if resend {
                    state.record_resend_response("same-send-id", delivery, reply.response);
                } else {
                    state.record_send_reply("same-send-id", delivery, reply.response);
                }
                let value = serde_json::to_value(&state).unwrap();
                if let Some(previous) = once.as_ref() {
                    assert_eq!(&value, previous, "{file}");
                }
                once = Some(value);
            }
            assert_eq!(state.active_run_id.as_deref(), Some(run.as_str()));
            assert_eq!(state.latest_run_id.as_deref(), Some(run.as_str()));
            assert!(state.queued_send_ids.is_empty() && state.queued_submission_ids.is_empty());
            assert!(state.run_sends.is_empty());
            assert!(state.completed_steers.is_empty());
            assert!(state.ended_run.is_none());
            let usage = state.usage.unwrap();
            assert_eq!(usage.input_tokens, 7);
            assert_eq!(usage.output_tokens, 11);
        }
    }
}

#[test]
fn host_unavailable_runner_v1_04_live_finished_event_is_error_for_only_its_run() {
    let body = FILES
        .iter()
        .find(|(name, _)| *name == "04-session-run-finished-event.json")
        .unwrap()
        .1;
    let event = parse_subscription_event("worker", body, false).unwrap();
    let run = sample("03-run-result.json")["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(event.run_id.as_deref(), Some(run.as_str()));
    assert!(!event.run_start);
    assert!(event.display_flush);
    let cursor = event.cursor.as_ref().unwrap();
    assert_eq!(cursor.wal_seq, 8);
    assert_eq!(cursor.sub_index, 0);
    let outcome = event.run_outcome.as_ref().unwrap();
    assert_eq!(outcome.run_id.as_deref(), Some(run.as_str()));
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Error);
    assert_ne!(
        event.run_observation,
        Some(HarnessRunObservation::Completed)
    );
    let mut own = LlmRunnerRunState {
        active_run_id: Some(run.clone()),
        latest_run_id: Some(run.clone()),
        ..Default::default()
    };
    assert!(own.observe_run(&run, event.run_observation));
    assert!(own.active_run_id.is_none());
    let once = serde_json::to_value(&own).unwrap();
    assert!(own.observe_run(&run, event.run_observation));
    assert_eq!(
        serde_json::to_value(&own).unwrap(),
        once,
        "duplicate control cannot count another run"
    );
    let mut other = LlmRunnerRunState {
        active_run_id: Some("another-open-run".into()),
        latest_run_id: Some("another-open-run".into()),
        ..Default::default()
    };
    assert!(!other.observe_run(&run, event.run_observation));
    assert_eq!(other.active_run_id.as_deref(), Some("another-open-run"));
    assert!(other.ended_run.is_none());
}
