//! Model Runner's recorded answers while spending limits can't be checked: what waits, what was
//! never delivered, and what was delivered although its run ended.
use super::*;
use crate::llm_runner_consumer::{status_snapshot_from_envelope, LlmRunnerLineageRunState};
use cortexkit_role_llm_runner::read::HeadMeta;

macro_rules! recorded {
    ($name:literal) => {
        serde_json::from_slice::<Value>(include_bytes!(concat!(
            "../../../../test-vectors/broca-spend-check-v1/",
            $name,
            ".json"
        )))
        .unwrap()
    };
}

fn send_reply(result: Value) -> LlmRunnerSendReply {
    let envelope = serde_json::to_vec(&serde_json::json!({ "result": result })).unwrap();
    super::super::decode_send_reply_envelope("session.send_status", &envelope).unwrap()
}

#[test]
fn a_queued_message_waits_and_only_an_unstarted_one_goes_out_again() {
    for result in [
        recorded!("queued.session.send"),
        recorded!("queued.session.send_status"),
    ] {
        let reply = send_reply(result);
        assert_eq!(reply.delivered, None);
        let wait = reply
            .response
            .runner_wait()
            .expect("the runner names its wait");
        assert!(wait.is_spend_check());
        assert_eq!(wait.deadline_ms, Some(1_797_940_860_000));
    }

    let unstarted = send_reply(recorded!("unstarted.session.send_status"));
    assert_eq!(unstarted.delivered, None);
    assert!(unstarted.spend_check_not_delivered());

    let started = send_reply(recorded!("started.session.send_status"));
    assert_eq!(started.delivered, Some(LlmRunnerDeliveredAs::Turn));
    assert_eq!(started.response.run_id(), Some("example-run"));
    assert!(!started.spend_check_not_delivered());
}

#[test]
fn a_run_pauses_without_an_end_or_ends_without_blame_for_its_model() {
    let snapshot =
        |result: Value| status_snapshot_from_envelope(serde_json::from_value(result).unwrap());
    for result in [
        recorded!("paused.run.status"),
        recorded!("bounded.run.status"),
    ] {
        let status = snapshot(result);
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Paused));
        assert!(status.is_spend_check_pause());
        assert!(
            status.runner_wait_at(i64::MAX),
            "a passed deadline doesn't prove that the run goes on"
        );
    }
    for head in [
        recorded!("paused.session.head"),
        recorded!("bounded.session.head"),
    ] {
        let head: HeadMeta = serde_json::from_value(head).unwrap();
        assert!(head.last_run_state.is_some());
    }
    for result in [
        recorded!("started.run.status"),
        recorded!("started.run.result"),
        recorded!("unstarted.run.status"),
        recorded!("unstarted.run.result"),
    ] {
        assert_eq!(result["state"], "error");
        assert!(super::super::refusal_rule::spend_check_run_error(
            &result["error"]
        ));
    }
}
