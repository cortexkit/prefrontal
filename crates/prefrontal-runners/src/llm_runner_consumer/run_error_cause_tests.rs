use super::*;
#[cfg(test)]
use crate::broca_run_error_cause_samples::{errors, RESULT, STATUS, SUBSCRIBE_ERROR};

/// Decode the original Response body, without unwrapping and reserializing it.
pub fn status(bytes: &[u8]) -> LlmRunnerStatusSnapshot {
    status_snapshot_from_advertised_envelope(parse_envelope(OP_RUN_STATUS, bytes).unwrap(), false)
}

#[test]
fn spending_placement_changed_survives_the_runner_readers() {
    macro_rules! sample {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../test-vectors/broca-spending-placement-v1/",
                $name
            ))
        };
    }
    use refusal_rule::{
        spending_placement_run_error as run_changed,
        spending_placement_send_refusal as send_changed,
    };
    let direct: subc_protocol::ErrorBody =
        serde_json::from_slice(sample!("placement.session.send.reply.json")).unwrap();
    assert!(send_changed(&direct.code, direct.detail.as_ref()));
    let mut unknown = direct.detail.unwrap();
    unknown["cause"] = json!("future_cause");
    assert!(!send_changed(&direct.code, Some(&unknown)));

    for (status_bytes, result_bytes) in [
        (
            &sample!("placement.run.status.reply.json")[..],
            &sample!("placement.run.result.reply.json")[..],
        ),
        (
            &sample!("resumed.run.status.reply.json")[..],
            &sample!("resumed.run.result.reply.json")[..],
        ),
    ] {
        let snapshot = status(status_bytes);
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
        assert!(snapshot.error.as_ref().is_some_and(run_changed));
        let result: LlmRunnerRunResult = parse_envelope(OP_RUN_RESULT, result_bytes).unwrap();
        assert_eq!(result.state, LlmRunnerLineageRunState::Error);
        assert!(result.error.as_ref().is_some_and(run_changed));
    }

    let head =
        |bytes: &[u8]| decode_head_reply(parse_envelope("session.head", bytes).unwrap()).unwrap();
    let previous = head(sample!("placement.session.head.reply.json"));
    assert_eq!(previous["last_run_state"]["state"], "completed");
    let resumed = head(sample!("resumed.session.head.reply.json"));
    assert!(run_changed(&resumed["last_run_error"]));
    assert_eq!(resumed["last_run_state"]["run_id"], "saved-admission-run");

    let stream = std::str::from_utf8(sample!("placement.session.subscribe.frames.jsonl")).unwrap();
    let mut saw_error = false;
    for line in stream.lines() {
        let parsed = parse_subscription_event("s1", line.as_bytes(), false).unwrap();
        saw_error |= parsed.events.iter().any(|event| {
            matches!(event,
            CanonicalEvent::SessionError { name, message, .. } if name == "spending_placement_changed" && message.is_empty())
        });
    }
    assert!(saw_error);
}

#[cfg(test)]
#[test]
fn spending_placement_changed_survives_thalamus_readers() {
    macro_rules! case {
        ($case:literal) => {{
            let sample = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).unwrap();
            macro_rules! file {
                ($suffix:literal) => {
                    include_bytes!(concat!(
                        "../../../../test-vectors/thalamus-spending-placement-v1/",
                        $case,
                        ".",
                        $suffix
                    ))
                };
            }
            (
                sample(file!("run-status.reply.json")),
                sample(file!("run-result.reply.json")),
                sample(file!("session-head.reply.json")),
                sample(file!("session-send_status.reply.json")),
                &file!("run-finished.frame.json")[..],
            )
        }};
    }
    use refusal_rule::spending_placement_run_error as run_changed;
    let envelope = |body: Value| serde_json::to_vec(&json!({"result": body})).unwrap();
    for (status_body, result_body, head_body, send_body, finish) in
        [case!("first-question"), case!("after-a-pause")]
    {
        let snapshot = status(&envelope(status_body));
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
        assert!(snapshot.error.as_ref().is_some_and(run_changed));

        let result: LlmRunnerRunResult =
            parse_envelope(OP_RUN_RESULT, &envelope(result_body)).unwrap();
        assert_eq!(result.state, LlmRunnerLineageRunState::Error);
        assert!(result.error.as_ref().is_some_and(run_changed));

        let head = decode_head_reply(parse_envelope("session.head", &envelope(head_body)).unwrap())
            .unwrap();
        assert!(run_changed(&head["last_run_error"]));
        assert_eq!(head["last_run_state"]["run_id"], result.run_id);
        assert_eq!(head["last_run_state"]["state"], "error");

        let send = decode_send_reply_envelope("session.send_status", &envelope(send_body)).unwrap();
        assert!(
            matches!(send.response, LlmRunnerSendResponse::Finished { run_id, .. } if run_id == result.run_id)
        );
        assert_eq!(send.delivered, Some(LlmRunnerDeliveredAs::Turn));

        let live_end = parse_subscription_event("s1", finish, false).unwrap();
        assert_eq!(live_end.run_id.as_deref(), Some(result.run_id.as_str()));
        assert_eq!(
            live_end.run_outcome.unwrap().state,
            LlmRunnerLineageRunState::Error
        );
        assert!(!live_end.events.iter().any(|event| matches!(event,
            CanonicalEvent::SessionError { name, .. } if name == "spending_placement_changed")));
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_run_status_reader() {
    for &(name, bytes) in STATUS {
        let snapshot = status(bytes);
        assert_eq!(
            snapshot.state,
            Some(LlmRunnerLineageRunState::Error),
            "{name}"
        );
        assert_eq!(
            map_status_snapshot(&snapshot, false),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed
            },
            "{name}"
        );
        assert!(!snapshot.runner_wait_at(1_000), "{name}");
        assert!(!snapshot.is_account_limit_pause(), "{name}");
        let raw: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(
            snapshot.error.as_ref(),
            Some(&raw["result"]["error"]),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_run_result_reader() {
    for &(name, bytes) in RESULT {
        // run_result_answer reads the role envelope as Value, then uses this Deserialize.
        let answer: Value = parse_envelope(OP_RUN_RESULT, bytes).unwrap();
        let result: LlmRunnerRunResult = serde_json::from_value(answer.clone()).unwrap();
        assert_eq!(result.run_id, "sample", "{name}");
        assert_eq!(result.state, LlmRunnerLineageRunState::Error, "{name}");
        assert!(result.final_message.is_none(), "{name}");
        assert_eq!(result.error.as_ref(), Some(&answer["error"]), "{name}");
        assert_eq!(
            map_status_snapshot(
                &LlmRunnerStatusSnapshot {
                    state: Some(result.state),
                    error: result.error,
                    ..Default::default()
                },
                false
            ),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed
            },
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_pinned_role_readers() {
    use cortexkit_role_llm_runner::{
        run::{RunResult, RunStatus},
        subscribe::SubscribeEvent,
    };
    for &(name, bytes) in STATUS {
        let decoded: RunStatus = parse_envelope(OP_RUN_STATUS, bytes).unwrap();
        assert_eq!(decoded.state, "error", "{name}");
        let error = decoded.error.unwrap();
        assert_eq!(error.class, "permanent", "{name}");
        assert_eq!(error.provider_code, "request_invalid", "{name}");
        assert_eq!(error.status, Some(400), "{name}");
    }
    for &(name, bytes) in RESULT {
        let decoded: RunResult = parse_envelope(OP_RUN_RESULT, bytes).unwrap();
        assert_eq!(decoded.state, "error", "{name}");
        let error = decoded.error.unwrap();
        assert_eq!(error.class, "permanent", "{name}");
        assert_eq!(error.provider_code, "request_invalid", "{name}");
    }
    for &(name, bytes) in SUBSCRIBE_ERROR {
        let decoded: SubscribeEvent = serde_json::from_slice(bytes).unwrap();
        assert_eq!(decoded.kind, "control", "{name}");
        assert_eq!(
            decoded.body["unit"]["error"]["class"], "permanent",
            "{name}"
        );
        let original: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(decoded.body["unit"], original["unit"], "{name}");
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_lineage_error_reader() {
    let mut previous = None;
    for (name, error) in errors() {
        let typed: LlmRunnerLineageError = serde_json::from_value(error).unwrap();
        assert_eq!(typed.class, "permanent", "{name}");
        assert_eq!(
            typed.provider_code.as_deref(),
            Some("request_invalid"),
            "{name}"
        );
        assert!(typed.retry_after_secs.is_none(), "{name}");
        if let Some(previous) = &previous {
            assert_eq!(&typed, previous, "{name}");
        }
        previous = Some(typed);
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_account_limit_reader() {
    for (name, error) in errors() {
        assert!(account_scoped_limit(&error).is_none(), "{name}");
        assert!(broca_quota_exhaustion(&error, 1_000).is_none(), "{name}");
        assert!(
            !crate::routing_wait::terminal_account_limit(&error),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_stream_control_reader() {
    let mut previous = None;
    for &(name, bytes) in SUBSCRIBE_ERROR {
        let parsed = parse_subscription_event("s1", bytes, false).unwrap();
        assert_eq!(parsed.events.len(), 1, "{name}");
        assert!(
            matches!(&parsed.events[0], CanonicalEvent::SessionError { session_id, name, .. }
            if session_id == "s1" && name == "request_invalid"),
            "{name}"
        );
        assert!(!parsed.status_changed, "not an account pause: {name}");
        assert!(!parsed.run_start, "{name}");
        if let Some(previous) = &previous {
            assert_eq!(&parsed.events, previous, "{name}");
        }
        previous = Some(parsed.events);
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_stream_retry_reader() {
    for (name, error) in errors() {
        assert!(!broca_stream_cut(&error, false), "{name}");
        assert!(!broca_stream_cut(&error, true), "{name}");
        assert!(!is_response_deadline(&error), "{name}");
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_routing_outcome_and_policy_readers() {
    let mut previous = None;
    for (name, error) in errors() {
        let outcome = crate::routing_cooldown::provider_error_outcome(&error).unwrap();
        assert_eq!(outcome.error_class.as_deref(), Some("permanent"), "{name}");
        assert_eq!(
            outcome.provider_code.as_deref(),
            Some("request_invalid"),
            "{name}"
        );
        assert_eq!(outcome.account_ref, "", "{name}");
        assert!(outcome.credential_id.is_none(), "{name}");
        let value = serde_json::to_value(outcome).unwrap();
        if let Some(previous) = &previous {
            assert_eq!(&value, previous, "{name}");
        }
        previous = Some(value);
        assert!(
            prefrontal_core::manager::provider_policy::ProviderPolicyRefusal::from_error(
                "anthropic",
                &error,
                1_000
            )
            .is_none(),
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn signed_reasoning_cause_error_notice_reader() {
    let mut previous = None;
    for (name, error) in errors() {
        let detail = describe_broca_run_error(&error).unwrap();
        assert!(detail.contains("class permanent"), "{name}: {detail}");
        assert!(
            detail.contains("provider code request_invalid"),
            "{name}: {detail}"
        );
        assert!(detail.contains("HTTP 400"), "{name}: {detail}");
        if let Some(previous) = &previous {
            assert_eq!(&detail, previous, "{name}");
        }
        previous = Some(detail);
    }
}
