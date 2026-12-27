//! Third-Party Harnesses' recorded answers while a chat waits for the Spending Tracker. They
//! have to mean here what Model Runner's mean, the live frame and the refused side question
//! included.
use super::*;
use crate::llm_runner_consumer::{status_snapshot_from_envelope, LlmRunnerLineageRunState};
use cortexkit_role_llm_runner::read::HeadMeta;

fn recorded(set: &str, name: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set)
        .join(format!("{name}.json"));
    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap()
}

fn send_reply(result: Value) -> LlmRunnerSendReply {
    let envelope = serde_json::to_vec(&serde_json::json!({ "result": result })).unwrap();
    super::super::decode_send_reply_envelope("session.send_status", &envelope).unwrap()
}

#[test]
fn a_harness_chat_waits_and_ends_like_one_of_model_runner() {
    for (set, wait, deadline, paused, ended) in [
        (
            "thalamus-spend-check-v1.1",
            SpendingWait::CheckUnavailable,
            1_060_000,
            &["paused"][..],
            &["started", "unstarted"][..],
        ),
        (
            "thalamus-spending-unsettled-v1.1",
            SpendingWait::Unsettled,
            1_030_000,
            &["paused", "bounded"],
            &["started", "unstarted", "undelivered"],
        ),
    ] {
        let recorded = |name: &str| recorded(set, name);
        for name in [
            "queued.session-send.reply",
            "queued.session-send-status.reply",
        ] {
            let reply = send_reply(recorded(name));
            assert_eq!(reply.delivered, None);
            let named = reply.response.runner_wait().expect("a named wait");
            assert_eq!(named.spending_wait(), Some(wait), "{set} {name}");
            assert_eq!(named.deadline_ms, Some(deadline));
        }
        let unstarted = send_reply(recorded("unstarted.session-send-status.reply"));
        assert_eq!(unstarted.delivered, None);
        assert_eq!(unstarted.spending_wait_not_delivered(), Some(wait), "{set}");

        let frame = recorded("paused.run-paused.frame");
        for run in paused {
            let status = recorded(&format!("{run}.run-status.reply"));
            let status = status_snapshot_from_envelope(serde_json::from_value(status).unwrap());
            assert_eq!(status.state, Some(LlmRunnerLineageRunState::Paused));
            assert_eq!(status.spending_wait_pause(), Some(wait), "{set} {run}");
            assert_eq!(
                status.pause_reason,
                Some(super::super::pause::wire_pause_reason(
                    frame["event"]["reason"].as_str(),
                    None
                )),
                "the live frame names the same pause"
            );
            let head = recorded(&format!("{run}.session-head.reply"));
            let head: HeadMeta = serde_json::from_value(head).unwrap();
            assert!(head.last_run_state.is_some());
        }
        for run in ended {
            for read in ["run-status", "run-result"] {
                let result = recorded(&format!("{run}.{read}.reply"));
                assert_eq!(result["state"], "error");
                assert_eq!(
                    SpendingWait::from_run_error(&result["error"]),
                    Some(wait),
                    "{set} {run}"
                );
            }
        }
        let refused = recorded("side-question.refusal");
        let code = refused["code"].as_str().unwrap();
        assert_eq!(SpendingWait::from_code(code), Some(wait), "{set}");
    }
}

/// The message never went out, and the same send would be refused again until the chat's
/// folder is there or another one is named.
#[test]
fn a_send_for_a_missing_folder_is_refused_for_good_with_the_runners_reason() {
    use crate::llm_runner_consumer::refusal_rule::admission_run_refusal;
    const SET: &str = "thalamus-follows-folder-v1.1";

    let send = recorded(SET, "queued.send-status.reply");
    assert_eq!(send["state"], "not_delivered");
    let run = recorded(SET, "queued.run-result.reply");
    assert_eq!(send["run_id"], run["run_id"]);
    let queued = admission_run_refusal(&run["error"]).unwrap();
    assert_eq!(queued.detail.as_ref().unwrap()["class"], "permanent");
    let direct: subc_protocol::ErrorBody =
        serde_json::from_value(recorded(SET, "direct-refusal.error")).unwrap();
    for refusal in [queued, direct] {
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(
            refusal.detail.as_ref().unwrap()["problem"],
            "workdir_missing"
        );
        let reply = Err(refusal);
        let refusal = crate::inbox::runner_head::final_refusal(&reply).unwrap();
        assert_eq!(
            refusal.message,
            "This chat's working folder cannot be opened on this computer."
        );
    }
}
