//! Recorded runner answers for both spending waits, including delivered turns that ended in error.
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

fn unsettled() -> Value {
    serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spending-unsettled.json").unwrap(),
    )
    .unwrap()
}

#[test]
fn a_queued_message_waits_and_only_an_unstarted_one_goes_out_again() {
    let unsettled = unsettled();
    for (kind, queued, unstarted) in [
        (
            SpendingWait::CheckUnavailable,
            vec![
                recorded!("queued.session.send"),
                recorded!("queued.session.send_status"),
            ],
            recorded!("unstarted.session.send_status"),
        ),
        (
            SpendingWait::Unsettled,
            vec![unsettled["pending_send"].clone()],
            unsettled["send_status"].clone(),
        ),
    ] {
        for result in queued {
            let reply = send_reply(result);
            assert_eq!(reply.delivered, None);
            let wait = reply
                .response
                .runner_wait()
                .expect("the runner names its wait");
            assert_eq!(wait.spending_wait(), Some(kind));
            assert_eq!(
                wait.deadline_ms,
                Some(
                    wait.since_ms
                        + if kind == SpendingWait::Unsettled {
                            30_000
                        } else {
                            60_000
                        }
                )
            );
        }

        let unstarted = send_reply(unstarted);
        assert_eq!(unstarted.delivered, None);
        assert_eq!(unstarted.spending_wait_not_delivered(), Some(kind));

        let mut started = recorded!("started.session.send_status");
        let reply = send_reply(started.clone());
        assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Turn));
        assert_eq!(reply.response.run_id(), Some("example-run"));
        assert_eq!(reply.spending_wait_not_delivered(), None);
        // Even a conflicting state cannot revoke a delivery receipt.
        started["state"] = serde_json::json!("not_delivered");
        started["reason"] = serde_json::json!(kind.code());
        assert_eq!(send_reply(started).spending_wait_not_delivered(), None);
    }
}

#[test]
fn a_run_pauses_without_an_end_or_ends_without_blame_for_its_model() {
    let snapshot =
        |result: Value| status_snapshot_from_envelope(serde_json::from_value(result).unwrap());
    let unsettled = unsettled();
    for (kind, result) in [
        (
            SpendingWait::CheckUnavailable,
            recorded!("paused.run.status"),
        ),
        (
            SpendingWait::CheckUnavailable,
            recorded!("bounded.run.status"),
        ),
        (SpendingWait::Unsettled, unsettled["paused"].clone()),
    ] {
        let status = snapshot(result);
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Paused));
        assert_eq!(status.spending_wait_pause(), Some(kind));
        assert!(
            status.runner_wait_at(i64::MAX),
            "a passed deadline doesn't prove that the run goes on"
        );
    }
    for head in [
        recorded!("paused.session.head"),
        recorded!("bounded.session.head"),
        unsettled["head"].clone(),
    ] {
        let head: HeadMeta = serde_json::from_value(head).unwrap();
        assert!(head.last_run_state.is_some());
    }
    for (kind, result) in [
        (
            SpendingWait::CheckUnavailable,
            recorded!("started.run.status"),
        ),
        (
            SpendingWait::CheckUnavailable,
            recorded!("started.run.result"),
        ),
        (
            SpendingWait::CheckUnavailable,
            recorded!("unstarted.run.status"),
        ),
        (
            SpendingWait::CheckUnavailable,
            recorded!("unstarted.run.result"),
        ),
        (SpendingWait::Unsettled, unsettled["run_result"].clone()),
    ] {
        assert_eq!(result["state"], "error");
        assert_eq!(SpendingWait::from_run_error(&result["error"]), Some(kind));
    }
}
