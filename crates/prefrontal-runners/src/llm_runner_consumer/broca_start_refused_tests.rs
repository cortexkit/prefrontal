//! Model Runner's recorded answers for a queued send whose own run is refused before its first
//! step (`test-vectors/broca-wait-for-account-v1`).

use super::*;
use serde_json::json;

macro_rules! sample {
    ($name:literal) => {
        serde_json::from_str::<Value>(include_str!(concat!(
            "../../../../test-vectors/broca-wait-for-account-v1/",
            $name,
            ".json"
        )))
        .unwrap()
    };
}

#[test]
fn a_refused_start_reads_as_the_failed_run_it_names() {
    for (receipt, run) in [
        (
            sample!("ordinary-transient-send-status"),
            sample!("ordinary-transient-run-result"),
        ),
        (
            sample!("ordinary-transient-send-repeat"),
            sample!("ordinary-transient-run-result"),
        ),
        (
            sample!("ordinary-permanent-send-status"),
            sample!("ordinary-permanent-run-result"),
        ),
        (
            sample!("ordinary-permanent-send-repeat"),
            sample!("ordinary-permanent-run-result"),
        ),
    ] {
        let reply: LlmRunnerSendReply = serde_json::from_value(receipt.clone()).unwrap();
        // The form in which earlier runners answer the same refusal.
        let mut finished = receipt.clone();
        finished["state"] = json!("finished");
        finished["reason"] = json!("error");
        assert_eq!(reply, serde_json::from_value(finished).unwrap());
        assert_eq!(reply.response.run_id(), run["run_id"].as_str());
        assert_eq!(reply.unreceipted_run_id.as_deref(), run["run_id"].as_str());
        assert!(reply.delivered.is_none());
    }
}

#[test]
fn a_refused_start_without_a_run_stays_undelivered() {
    let reply: LlmRunnerSendReply =
        serde_json::from_value(json!({"state":"not_delivered","reason":"start_refused"})).unwrap();
    assert!(matches!(
        reply.response,
        LlmRunnerSendResponse::NotDelivered { reason } if reason == "start_refused"
    ));
}

#[test]
fn a_send_that_waits_for_an_account_is_an_ordinary_pending_send() {
    for pending in [
        sample!("send-pending-account_limit"),
        sample!("send-pending-account_free"),
        sample!("send-pending-auth_required"),
        sample!("send-pending-concurrency_full"),
        sample!("send-pending-routing_hold"),
        sample!("send-status-pending"),
    ] {
        let reply: LlmRunnerSendReply = serde_json::from_value(pending).unwrap();
        assert!(reply.response.queued());
        assert!(reply.response.runner_wait().is_none());
    }
}
