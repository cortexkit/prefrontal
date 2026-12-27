//! Model Runner's recorded answers while a waiting message is moved into the
//! running turn (`session.promote`, which another module calls): whatever core
//! reads of that chat still names the right state and run.
use super::*;
use crate::llm_runner_consumer::{
    fixture_decoders::read_page_from_wire_value, parse_subscription_event,
};
use cortexkit_role_llm_runner::{read::HeadMeta, wire::read_reply};
use std::path::PathBuf;

fn recorded(suffix: &str) -> Vec<(String, Vec<u8>)> {
    recorded_in("broca-send-promote-v1", suffix)
}

fn recorded_in(set: &str, suffix: &str) -> Vec<(String, Vec<u8>)> {
    let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set);
    let mut files: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap())
        .map(|entry| (entry.file_name().into_string().unwrap(), entry.path()))
        .filter(|(name, _)| name.ends_with(suffix))
        .map(|(name, path)| (name, std::fs::read(path).unwrap()))
        .collect();
    files.sort();
    files
}

#[test]
fn a_promoted_message_waits_and_then_names_the_run_that_took_it() {
    let mut delivered = Vec::new();
    for (name, bytes) in recorded(".session.send_status.reply.json") {
        let reply = super::super::decode_send_reply_envelope("session.send_status", &bytes)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        match reply.response {
            LlmRunnerSendResponse::Pending {
                submission_id,
                send_awaits,
            } => {
                assert_eq!(submission_id.as_deref(), Some("sub-run-of-waits"), "{name}");
                assert!(send_awaits.is_none(), "{name}");
            }
            LlmRunnerSendResponse::Finished { run_id, .. } => {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    receipted_run(&value["result"]),
                    LlmRunnerSendResponse::Active {
                        run_id: run_id.clone()
                    },
                    "{name}"
                );
                delivered.push((name.split('.').next().unwrap().to_owned(), run_id));
            }
            other => panic!("{name}: {other:?}"),
        }
    }
    let expected = [
        ("next-step", "run-of-opening"),
        ("next-turn", "run-of-waits"),
        ("not-moved", "run-of-waits"),
        ("refused", "run-of-opening"),
        ("repeat", "run-of-opening"),
    ];
    assert_eq!(
        delivered,
        expected.map(|(scenario, run)| (scenario.to_owned(), run.to_owned()))
    );
}

#[test]
fn heads_pages_and_frames_of_a_promoted_message_decode() {
    let heads = recorded(".session.head.reply.json");
    assert!(!heads.is_empty());
    for (name, bytes) in heads {
        let head: HeadMeta = read_reply(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert!(head.last_run_state.is_some(), "{name}");
    }
    let pages = recorded(".session.read.reply.json");
    assert_eq!(pages.len(), 5);
    for (name, bytes) in pages {
        let page = serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone();
        let raw = page["messages"].as_array().unwrap().clone();
        let promoted = raw.iter().filter(|row| row["send_id"] == "waits").count();
        assert_eq!(promoted, 1, "{name}");
        let page = read_page_from_wire_value(page).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(page.messages.len(), raw.len(), "{name}");
    }
    let streams = recorded(".session.subscribe.frames.jsonl");
    assert_eq!(streams.len(), 6);
    for (name, bytes) in streams {
        for line in std::str::from_utf8(&bytes).unwrap().lines() {
            parse_subscription_event("worker", line.as_bytes(), false)
                .unwrap_or_else(|error| panic!("{name}: {error}: {line}"));
        }
    }
}

/// Model Runner's receipts that name the stored message a step took, as other
/// runners' do. Workers and heads still find the run and the delivery in them.
#[test]
fn a_receipt_that_names_the_stored_message_leaves_the_run_and_the_delivery_as_they_were() {
    use crate::inbox::runner_head::{awaiting_delivery_receipt, delivery_receipt};
    use prefrontal_core_store::inbox::ReceiptOutcome;
    const SET: &str = "broca-delivered-message-v1";

    let (mut waiting, mut delivered) = (0, 0);
    for method in ["session.send", "session.send_status"] {
        for (name, bytes) in recorded_in(SET, &format!(".{method}.reply.json")) {
            let reply = super::super::decode_send_reply_envelope(method, &bytes)
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let value = serde_json::from_slice::<Value>(&bytes).unwrap()["result"].take();
            if value.get("delivered").is_none() {
                waiting += 1;
                assert_eq!(reply.delivered, None, "{name}");
                assert!(delivery_receipt(&value).is_none(), "{name}");
                assert!(awaiting_delivery_receipt(&value), "{name}");
                continue;
            }
            delivered += 1;
            assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Step), "{name}");
            assert_eq!(reply.response.run_id(), Some("run-of-opening"), "{name}");
            assert_eq!(
                receipted_run(&value),
                LlmRunnerSendResponse::Active {
                    run_id: "run-of-opening".into()
                },
                "{name}"
            );
            assert_ne!(value["delivered"]["ref"], value["run_id"], "{name}");
            assert!(
                matches!(delivery_receipt(&value), Some(ReceiptOutcome::Landed)),
                "{name}"
            );
        }
    }
    assert_eq!((waiting, delivered), (4, 19));

    // A queued message's own status names no run any more. Its reader keeps the
    // id that it asked about, and never takes the stored message for a run.
    let statuses = recorded_in(SET, ".run.status.reply.json");
    assert_eq!(statuses.len(), 3);
    for (name, bytes) in statuses {
        let status: super::super::RunStatusEnvelope =
            parse_envelope("run.status", &bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(status.run_id, None, "{name}");
        assert_eq!(status.undelivered_steers, Some(Vec::new()), "{name}");
    }
}

/// Model Runner's two ways to say that a run ended because the chat's scope
/// stayed ended. Both read as an interruption with that reason.
#[test]
fn a_run_that_ended_with_its_scope_reads_the_same_in_both_forms() {
    use super::super::LlmRunnerLineageRunState as State;
    const SET: &str = "broca-scope-ended-v1";
    let statuses = recorded_in(SET, ".run.status.reply.json");
    let results = recorded_in(SET, ".run.result.reply.json");
    assert_eq!((statuses.len(), results.len()), (2, 2));
    for (name, bytes) in statuses {
        let status = super::super::status_snapshot_from_envelope(
            parse_envelope("run.status", &bytes).unwrap_or_else(|e| panic!("{name}: {e}")),
        );
        assert_eq!(status.state, Some(State::Interrupted), "{name}");
        assert_eq!(status.reason.as_deref(), Some("scope_ended"), "{name}");
        assert_eq!(status.error, None, "{name}");
    }
    for (name, bytes) in results {
        let result = super::super::run_awaits::decode_run_result(
            parse_envelope("run.result", &bytes).unwrap_or_else(|e| panic!("{name}: {e}")),
        )
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .result;
        assert_eq!(result.state, State::Interrupted, "{name}");
        assert_eq!(result.reason.as_deref(), Some("scope_ended"), "{name}");
        assert_eq!(result.error, None, "{name}");
    }
}

/// A message that waits for its account is neither delivered nor lost, whether its time is
/// still to come or is due. Its turn is its one receipt, also after a restart.
#[test]
fn a_message_that_waits_for_its_account_is_pending_until_its_turn() {
    macro_rules! recorded {
        ($($name:literal),*) => {
            [$(($name, &include_bytes!(concat!(
                "../../../../test-vectors/broca-account-wait-v1/", $name))[..])),*]
        };
    }
    let decode = |name: &str, bytes: &[u8]| {
        let result: Value = serde_json::from_slice(bytes).unwrap();
        let envelope = serde_json::to_vec(&serde_json::json!({ "result": result })).unwrap();
        super::super::decode_send_reply_envelope("session.send_status", &envelope)
            .unwrap_or_else(|error| panic!("{name}: {error}"))
    };
    for (name, bytes) in recorded!(
        "01-pending.json",
        "02-repeat.json",
        "03-status-before.json",
        "05-reopened.json",
        "06-due-before-drain.json"
    ) {
        let reply = decode(name, bytes);
        assert_eq!(reply.delivered, None, "{name}");
        // Core never asks a runner to wait for an account, so it keeps no wait of its own here.
        assert!(
            matches!(&reply.response, LlmRunnerSendResponse::Pending { submission_id, send_awaits: None }
                if submission_id.as_deref() == Some("sub-run-account_limit")),
            "{name}: {:?}",
            reply.response
        );
    }
    for (name, bytes) in recorded!("07-finished.json", "09-finished-reopened.json") {
        let reply = decode(name, bytes);
        assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Turn), "{name}");
        assert_eq!(reply.response.run_id(), Some("run-account_limit"), "{name}");
    }
}
