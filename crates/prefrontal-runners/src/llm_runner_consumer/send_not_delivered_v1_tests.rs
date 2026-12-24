use super::*;

pub fn sample(file: &str) -> Value {
    let body = match file {
        "01" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/01-send-reply-pending.json"),
        "02" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/02-send-status-not-delivered-handover-failed.json"),
        "03" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/03-send-resend-same-id-not-delivered.json"),
        "04" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/04-run-status-handover-failed.json"),
        "05" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/05-run-result-handover-failed.json"),
        "06" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/06-run-ended-event-handover-failed.json"),
        "07" => include_str!("../../../../test-vectors/runner-send-not-delivered-v1/07-send-status-not-delivered-withdrawn.json"),
        _ => panic!("unknown runner not-delivered fixture: {file}"),
    };
    serde_json::from_str(body).unwrap()
}

#[test]
fn send_not_delivered_v1_01_pending_needs_no_run_id() {
    let value = sample("01");
    assert!(value.get("run_id").is_none());
    let role: SendReply = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(SendState::parse(&role.state), SendState::Pending);
    assert!(role.run_id.is_none());
    for method in ["session.send", "session.send_status"] {
        let reply = decode_send_reply_envelope(
            method,
            &serde_json::to_vec(&json!({"result":value})).unwrap(),
        )
        .unwrap();
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Pending {
                submission_id: Some("[\"prefrontal-core\",\"never-handed\"]".into()),
                send_awaits: None,
            }
        );
        assert_eq!(reply.response.run_id(), None);
        assert!(reply.delivered.is_none());
    }
}

#[test]
fn send_not_delivered_v1_02_03_07_preserve_refusal_reasons() {
    for (file, method, reason) in [
        ("02", "session.send_status", "handover_failed"),
        ("03", "session.send", "handover_failed"),
        ("07", "session.send_status", "withdrawn"),
    ] {
        let value = sample(file);
        let role: SendReply = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(SendState::parse(&role.state), SendState::NotDelivered);
        assert_eq!(role.reason.as_deref(), Some(reason));
        let reply = decode_send_reply_envelope(
            method,
            &serde_json::to_vec(&json!({"result":value})).unwrap(),
        )
        .unwrap();
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::NotDelivered {
                reason: reason.into()
            },
            "file {file}"
        );
        assert_eq!(reply.response.run_id(), None);
        assert!(!reply.response.queued());
        assert!(reply.delivered.is_none());
    }
}

#[test]
fn send_not_delivered_v1_04_05_06_decode_as_failed_run_not_completion() {
    let status = decode_run_status_reply_for_test(sample("04"));
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
    let result: Value = parse_envelope(
        OP_RUN_RESULT,
        &serde_json::to_vec(&json!({"result":sample("05")})).unwrap(),
    )
    .unwrap();
    let result: LlmRunnerRunResult = serde_json::from_value(result).unwrap();
    assert_eq!(result.state, LlmRunnerLineageRunState::Error);
    assert_eq!(result.run_id, "run_ab7fd675779cf1c22289bc02");
    assert!(result.final_message.is_none());
    assert_eq!(result.usage.as_ref().unwrap()["steps"], 0);
    for error in [
        status.error.as_ref().unwrap(),
        result.error.as_ref().unwrap(),
    ] {
        assert_eq!(error["class"], "handover_failed");
        assert_eq!(error["cause"], "nothing_written");
        assert_eq!(error["provider_code"], "provider_error");
        assert_eq!(error["message"], "the prompt was never handed to the host");
    }
    let event =
        parse_subscription_event("s1", &serde_json::to_vec(&sample("06")).unwrap(), false).unwrap();
    assert_eq!(event.run_id.as_deref(), Some(result.run_id.as_str()));
    let outcome = event.run_outcome.expect("run_finished must end the run");
    assert_eq!(outcome.run_id.as_deref(), Some(result.run_id.as_str()));
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Error);
}
