use crate::llm_runner_consumer::{
    decode_run_status_reply_for_test, decode_send_reply_envelope, parse_subscription_event,
    LlmRunnerDeliveredAs, LlmRunnerLineageRunState, LlmRunnerRunResult, LlmRunnerSendResponse,
};
use crate::runner_send_early_samples::{self as samples, Outcome};
use cortexkit_role_llm_runner::send::{SendReply, SendState};
use serde_json::json;

#[test]
fn runner_send_early_typed_readers_keep_allocation_separate_from_delivery() {
    for sample in samples::sends() {
        let role: SendReply = serde_json::from_slice(sample.bytes).unwrap();
        for method in ["session.send", "session.send_status"] {
            let reply = decode_send_reply_envelope(
                method,
                &serde_json::to_vec(&json!({"result":sample.value()})).unwrap(),
            )
            .unwrap();
            match sample.outcome {
                Outcome::Pending => {
                    assert!(
                        matches!(reply.response, LlmRunnerSendResponse::Pending { .. }),
                        "{}/{}",
                        sample.set,
                        sample.file
                    );
                    assert_eq!(reply.response.run_id(), None);
                    assert!(reply.delivered.is_none());
                    assert_eq!(SendState::parse(&role.state), SendState::Pending);
                }
                Outcome::NotDelivered => {
                    assert_eq!(
                        reply.response,
                        LlmRunnerSendResponse::NotDelivered {
                            reason: sample.value()["reason"].as_str().unwrap().into()
                        }
                    );
                    assert_eq!(reply.response.run_id(), None);
                    assert!(reply.delivered.is_none());
                    assert!(role.run_id.is_some());
                }
                Outcome::Unknown => {
                    assert_eq!(reply.response, LlmRunnerSendResponse::Unknown);
                    assert!(reply.delivered.is_none());
                }
                Outcome::Active => assert!(matches!(
                    reply.response,
                    LlmRunnerSendResponse::Active { .. }
                )),
                Outcome::Delivered => assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Turn)),
                _ => unreachable!(),
            }
        }
    }
}

#[test]
fn runner_send_early_v4_run_status_result_and_event_remain_failed_not_completed() {
    let status = decode_run_status_reply_for_test(samples::sample("send-not-delivered-v4", "04"));
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
    let result: LlmRunnerRunResult =
        serde_json::from_value(samples::sample("send-not-delivered-v4", "05")).unwrap();
    assert_eq!(result.state, LlmRunnerLineageRunState::Error);
    assert!(result.final_message.is_none());
    assert_eq!(result.usage.as_ref().unwrap()["steps"], 0);
    for error in [
        status.error.as_ref().unwrap(),
        result.error.as_ref().unwrap(),
    ] {
        assert_eq!(error["class"], "handover_failed");
        assert_eq!(error["cause"], "nothing_written");
        assert_eq!(error["provider_code"], "provider_error");
    }
    let event = parse_subscription_event(
        "s1",
        &serde_json::to_vec(&samples::sample("send-not-delivered-v4", "06")).unwrap(),
        false,
    )
    .unwrap();
    let outcome = event.run_outcome.unwrap();
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Error);
    assert_eq!(outcome.run_id.as_deref(), Some(result.run_id.as_str()));
}

#[test]
fn runner_send_early_prompt_requires_a_landed_receipt_not_an_allocated_run() {
    for sample in samples::sends() {
        let result = crate::runner_head_runtime::prompt_delivery_result(Ok(sample.value()));
        assert_eq!(
            result.is_ok(),
            sample.outcome == Outcome::Delivered,
            "{}/{}: {result:?}",
            sample.set,
            sample.file
        );
        if sample.outcome == Outcome::Pending {
            assert!(result.unwrap_err().contains("still pending"));
        }
    }
    for as_ in ["step", "turn"] {
        assert!(crate::runner_head_runtime::prompt_delivery_result(Ok(
            json!({"state":"active","run_id":"run","delivered":{"as":as_}})
        ))
        .is_ok());
    }
}
