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
    let folder =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-send-promote-v1");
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
