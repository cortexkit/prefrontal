//! Third-Party Harnesses' recorded answers while spending limits can't be checked. They have
//! to mean here what Model Runner's mean, the live frame and the refused side question included.
use super::*;
use crate::llm_runner_consumer::{status_snapshot_from_envelope, LlmRunnerLineageRunState};
use cortexkit_role_llm_runner::read::HeadMeta;

macro_rules! recorded {
    ($name:literal) => {
        serde_json::from_slice::<Value>(include_bytes!(concat!(
            "../../../../test-vectors/thalamus-spend-check-v1/",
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
fn a_harness_chat_waits_and_ends_like_one_of_model_runner() {
    for result in [
        recorded!("queued.session-send.reply"),
        recorded!("queued.session-send-status.reply"),
    ] {
        let reply = send_reply(result);
        assert_eq!(reply.delivered, None);
        let wait = reply.response.runner_wait().expect("a named wait");
        assert!(wait.is_spend_check());
        assert_eq!(wait.deadline_ms, Some(1_060_000));
    }
    let unstarted = send_reply(recorded!("unstarted.session-send-status.reply"));
    assert_eq!(unstarted.delivered, None);
    assert!(unstarted.spend_check_not_delivered());

    let paused = recorded!("paused.run-status.reply");
    let status = status_snapshot_from_envelope(serde_json::from_value(paused).unwrap());
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Paused));
    assert!(status.is_spend_check_pause());
    let frame = recorded!("paused.run-paused.frame");
    assert_eq!(
        status.pause_reason,
        Some(super::super::pause::wire_pause_reason(
            frame["event"]["reason"].as_str(),
            None
        )),
        "the live frame names the same pause"
    );
    let head: HeadMeta = serde_json::from_value(recorded!("paused.session-head.reply")).unwrap();
    assert!(head.last_run_state.is_some());

    for result in [
        recorded!("started.run-status.reply"),
        recorded!("started.run-result.reply"),
        recorded!("unstarted.run-status.reply"),
        recorded!("unstarted.run-result.reply"),
    ] {
        assert_eq!(result["state"], "error");
        assert!(super::super::refusal_rule::spend_check_run_error(
            &result["error"]
        ));
    }
    assert_eq!(
        recorded!("side-question.refusal")["code"],
        super::super::refusal_rule::SPEND_CHECK_UNAVAILABLE
    );
}
