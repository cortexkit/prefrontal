use super::*;

pub fn sample(name: &str) -> Value {
    let samples: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/llm-runner-0854/reader-samples.json"
    ))
    .unwrap();
    samples.get(name).unwrap().clone()
}

pub fn handover_errors() -> Vec<Value> {
    sample("handover_errors").as_array().unwrap().clone()
}

#[cfg(test)]
#[test]
fn reader_0854_handover_errors_keep_class_provider_code_and_top_level_cause() {
    for error in handover_errors() {
        let wire = json!({"run_id":"run-8", "state":"error", "error":error});
        let snapshot = decode_run_status_reply_for_test(wire.clone());
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
        assert_eq!(snapshot.error, Some(error.clone()));
        let result: LlmRunnerRunResult = parse_envelope(
            OP_RUN_RESULT,
            &serde_json::to_vec(&json!({"result":wire})).unwrap(),
        )
        .unwrap();
        assert_eq!(result.state, LlmRunnerLineageRunState::Error);
        assert_eq!(result.error, Some(error.clone()));
        for lane in ["event", "unit"] {
            let mut frame = json!({"kind":"control"});
            frame[lane] = json!({
                "type":"run_finished", "run_id":"run-8", "reason":"error", "error":error
            });
            let parsed =
                parse_subscription_event("worker", &serde_json::to_vec(&frame).unwrap(), false)
                    .unwrap();
            assert!(parsed.events.iter().any(|event| matches!(event,
            CanonicalEvent::SessionError { message, .. } if message == "Broca run finished with reason error"
        )));
            assert!(!parsed.events.iter().any(|event| matches!(
                event,
                CanonicalEvent::TurnEnded {
                    stop_reason: StopReason::Aborted,
                    ..
                }
            )));
        }
        let frame = json!({"kind":"control", "unit":{"type":"error", "error":error}});
        let parsed =
            parse_subscription_event("worker", &serde_json::to_vec(&frame).unwrap(), false)
                .unwrap();
        assert!(parsed.events.iter().any(|event| matches!(event,
            CanonicalEvent::SessionError { name, message, .. }
                if name == "provider_error" && message == "prompt hand-over failed"
        )));
    }
}
