use super::*;
#[cfg(test)]
use cortexkit_role_llm_runner::send::{SendReply, SendState};

#[path = "send_not_delivered_v1_tests.rs"]
pub mod send_not_delivered_v1_tests;

#[path = "host_unavailable_runner_v1_tests.rs"]
pub mod host_unavailable_runner_v1_tests;

#[path = "vault_wait_v1_tests.rs"]
pub mod vault_wait_v1_tests;

pub fn sample(name: &str) -> Value {
    let samples: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/llm-runner-send-terminal-0853/send.json"
    ))
    .unwrap();
    samples["replies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == name)
        .unwrap_or_else(|| panic!("missing upstream send vector: {name}"))["reply"]
        .clone()
}

pub fn pending_sample() -> Value {
    sample("idle-session send is durable before host hand-over")
}

pub fn host_unavailable_sample() -> Value {
    host_unavailable_runner_v1_tests::sample("01-session-send-status.json")
}

pub fn not_delivered_samples() -> Vec<Value> {
    [
        "own run ended before hand-over with durable proof the prompt was never handed to a host",
        "routing refused the account before any provider attempt",
        "future not-delivered reason survives",
    ]
    .into_iter()
    .map(sample)
    .chain(std::iter::once(super::reader_0854_tests::sample(
        "withdrawn_send",
    )))
    .chain(std::iter::once(host_unavailable_sample()))
    .chain(std::iter::once(host_unavailable_runner_v1_tests::sample(
        "05-same-send-id-replay.json",
    )))
    .chain(vault_wait_v1_tests::not_delivered())
    .collect()
}

pub fn host_refused_samples() -> Vec<Value> {
    ["send.json", "send-status.json"]
        .into_iter()
        .map(|file| {
            let samples: Value =
                serde_json::from_str(cortexkit_role_llm_runner::vectors::file(file).unwrap())
                    .unwrap();
            let matching: Vec<_> = samples["replies"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|case| case["reply"]["reason"] == "host_refused")
                .collect();
            assert_eq!(matching.len(), 1, "{file}");
            matching[0]["reply"].clone()
        })
        .collect()
}

#[cfg(test)]
#[test]
fn send_terminal_0853_typed_readers_keep_pending_allocation_separate_from_admission() {
    let value = pending_sample();
    let role: SendReply = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(SendState::parse(&role.state), SendState::Pending);
    assert_eq!(role.run_id.as_deref(), Some("run-8"));
    assert!(role.delivered.is_none());
    for method in ["session.send", "session.send_status"] {
        let reply = decode_send_reply_envelope(
            method,
            &serde_json::to_vec(&json!({"result":value})).unwrap(),
        )
        .unwrap();
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Pending {
                submission_id: Some("sub-4".into()),
                send_awaits: None,
            }
        );
        assert_eq!(reply.response.run_id(), None);
        assert!(reply.delivered.is_none());
    }
}

#[cfg(test)]
#[test]
fn send_terminal_0853_typed_readers_preserve_open_not_delivered_reasons() {
    for value in not_delivered_samples()
        .into_iter()
        .chain(host_refused_samples())
    {
        let role: SendReply = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(SendState::parse(&role.state), SendState::NotDelivered);
        assert!(role.delivered.is_none());
        for method in ["session.send", "session.send_status"] {
            let reply = decode_send_reply_envelope(
                method,
                &serde_json::to_vec(&json!({"result":value})).unwrap(),
            )
            .unwrap();
            assert_eq!(
                reply.response,
                LlmRunnerSendResponse::NotDelivered {
                    reason: role.reason.clone().unwrap()
                }
            );
            assert_eq!(reply.response.run_id(), None);
            assert!(!reply.response.queued());
            assert!(reply.delivered.is_none());
        }
    }
}

#[cfg(test)]
#[test]
fn send_terminal_0858_host_refused_run_samples_are_failed_turns_not_account_waits() {
    let samples: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("run-result.json").unwrap())
            .unwrap();
    let cases: Vec<_> = samples["answers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["answer"]["error"]["class"] == "host_refused")
        .collect();
    assert_eq!(cases.len(), 4);
    for case in cases {
        let wire = &case["answer"];
        let result: LlmRunnerRunResult = parse_envelope(
            OP_RUN_RESULT,
            &serde_json::to_vec(&json!({"result":wire})).unwrap(),
        )
        .unwrap();
        assert_eq!(
            result.state,
            LlmRunnerLineageRunState::Error,
            "{}",
            case["name"]
        );
        assert_eq!(result.error.as_ref(), Some(&wire["error"]));
        let status = decode_run_status_reply_for_test(wire.clone());
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
        assert_eq!(status.error.as_ref(), Some(&wire["error"]));
        let code = wire["error"]["provider_code"].as_str().unwrap();
        assert!(!super::refusal_rule::account_wait_code(code));
        assert!(!super::refusal_rule::retryable_refusal_code(code));
        eprintln!("PASS kit run-result.json {}", case["name"]);
    }
}
