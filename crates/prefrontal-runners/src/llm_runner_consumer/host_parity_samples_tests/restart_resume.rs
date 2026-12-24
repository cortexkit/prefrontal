use super::*;
use crate::runner_restart_resume_samples as samples;

fn broca(name: &str) -> Value {
    sample(BROCA_RESUME, name)
}

fn wire(replies: &[(&str, Value)]) -> Arc<LlmRunnerConsumer> {
    let replies: BTreeMap<_, _> = replies
        .iter()
        .map(|(op, body)| (op.to_string(), body.clone()))
        .collect();
    ScriptedBroca::new(Arc::new(move |_, request| {
        assert_eq!(request["params"]["run_id"], samples::BROCA_RUN_ID);
        let reply = replies[request["method"].as_str().unwrap()].clone();
        Box::pin(async move { Ok(reply) })
    }))
    .consumer()
}

#[tokio::test]
async fn broca_restart_samples_status_and_result_readers_preserve_run_outcomes() {
    use LlmRunnerLineageRunState::{Completed, Interrupted, Paused};

    for (name, state, reason, steps, text) in [
        ("01-paused", Paused, Some("restart"), 0, None),
        ("03-completed", Completed, None, 1, Some("the whole answer")),
        ("05-crash-orphan", Paused, Some("restart"), 0, None),
        (
            "06-restart-loop",
            Interrupted,
            Some("restart_loop"),
            0,
            None,
        ),
    ] {
        let consumer = wire(&[
            (OP_RUN_STATUS, broca(&format!("{name}.run_status"))),
            (OP_RUN_RESULT, broca(&format!("{name}.run_result"))),
        ]);
        let run = samples::BROCA_RUN_ID;
        let status = consumer
            .status_snapshot(root(), SESSION, Some(run))
            .await
            .unwrap();
        let result = consumer.run_result(root(), SESSION, run).await.unwrap();
        assert_eq!(status.run_id.as_deref(), Some(run), "{name}");
        assert_eq!(result.run_id, run, "{name}");
        assert_eq!(status.state, Some(state), "{name}");
        assert_eq!(result.state, state, "{name}");
        assert_eq!(result.reason.as_deref(), reason, "{name}");
        if state == Interrupted {
            // Restart-loop exhaustion is a crash: retrying would keep cutting the same step.
            assert_eq!(
                map_status_snapshot(&status, false),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed
                }
            );
            assert_eq!(status.reason.as_deref(), Some("restart_loop"));
            assert_eq!(
                status.error.as_ref().unwrap()["provider_code"],
                "restart_loop"
            );
        }
        assert_eq!(status.usage.unwrap()["steps"], steps, "{name}");
        assert_eq!(result.usage.unwrap()["steps"], steps, "{name}");
        assert_eq!(
            result
                .final_message
                .as_ref()
                .map(|message| message.text.as_str()),
            text,
            "{name}"
        );
        assert_eq!(run_state_has_ended(status.state), state != Paused, "{name}");
    }
}

#[tokio::test]
async fn broca_restart_samples_cancel_ack_is_followed_by_terminal_cancelled_status() {
    let consumer = wire(&[
        (OP_RUN_CANCEL, broca("04-cancel.run_cancel")),
        (OP_RUN_STATUS, broca("04-cancel.run_status")),
    ]);
    let run = samples::BROCA_RUN_ID;
    assert_eq!(
        consumer.cancel(root(), SESSION, run).await.unwrap(),
        LlmRunnerCancelOutcome::Stopped
    );
    let status = consumer
        .status_snapshot(root(), SESSION, Some(run))
        .await
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Cancelled));
    assert!(run_state_has_ended(status.state));
    assert_eq!(status.usage.unwrap()["steps"], 0);
}

#[test]
fn broca_restart_samples_subscribe_replays_pause_and_completion() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    use LlmRunnerLineageRunState::{Completed, Paused};

    for (name, outcomes, displays) in [
        ("cut-process", &[Paused][..], 3),
        ("resumed-process", &[Paused, Completed][..], 2),
    ] {
        let capture = broca(&format!("07-subscribe.{name}"));
        let mut observed = Vec::new();
        let mut display_count = 0;
        for frame in capture.as_array().unwrap() {
            let bytes = serde_json::to_vec(frame).unwrap();
            let event = parse_subscription_event(SESSION, &bytes, false).unwrap();
            if frame["kind"] == "display" {
                if frame["event"]["type"] == "tool_input_delta" {
                    assert!(matches!(
                        LiveEvent::decode_strict(&frame["event"]).unwrap(),
                        LiveEvent::ToolInputDelta(delta) if delta.delta == "{\"pa"
                    ));
                    assert!(
                        event.display.is_none(),
                        "partial tool input is not transcript text"
                    );
                } else {
                    assert!(event.display.is_some(), "{frame}");
                }
                assert!(event.cursor.is_none());
                assert!(event.run_observation.is_none());
                display_count += 1;
            } else {
                assert!(event.cursor.is_some(), "{frame}");
            }
            if let Some(outcome) = event.run_outcome {
                assert_eq!(outcome.run_id.as_deref(), Some(samples::BROCA_RUN_ID));
                if outcome.state == Paused {
                    assert_eq!(outcome.pause_reason, Some(LlmRunnerPauseReason::Restart));
                }
                observed.push(outcome.state);
            }
        }
        assert_eq!(observed, outcomes, "{name}");
        assert_eq!(display_count, displays, "{name}");
    }
}
