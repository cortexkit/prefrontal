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
        assert_eq!(wait.spending_wait(), Some(SpendingWait::CheckUnavailable));
        assert_eq!(wait.deadline_ms, Some(1_060_000));
    }
    let unstarted = send_reply(recorded!("unstarted.session-send-status.reply"));
    assert_eq!(unstarted.delivered, None);
    assert_eq!(
        unstarted.spending_wait_not_delivered(),
        Some(SpendingWait::CheckUnavailable)
    );

    let paused = recorded!("paused.run-status.reply");
    let status = status_snapshot_from_envelope(serde_json::from_value(paused).unwrap());
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Paused));
    assert_eq!(
        status.spending_wait_pause(),
        Some(SpendingWait::CheckUnavailable)
    );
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
        assert_eq!(
            SpendingWait::from_run_error(&result["error"]),
            Some(SpendingWait::CheckUnavailable)
        );
    }
    let refused = recorded!("side-question.refusal");
    assert_eq!(
        SpendingWait::from_code(refused["code"].as_str().unwrap()),
        Some(SpendingWait::CheckUnavailable)
    );
}
