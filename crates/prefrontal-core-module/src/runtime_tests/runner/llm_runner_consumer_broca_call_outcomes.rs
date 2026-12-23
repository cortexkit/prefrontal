//! Reader check for Model Runner's `call_outcomes`: a call carries its finish
//! time, outcome and output size as soon as it ends, while slower calls of the
//! same step still run and no row with results exists yet.

use std::path::{Path, PathBuf};

use cortexkit_role_llm_runner::live::LiveEvent;
use serde_json::Value;

use crate::llm_runner_consumer::{
    decode_head_reply, parse_envelope, read_envelope_to_canonical, read_page_from_wire_value,
    LlmRunnerReadEnvelope,
};
use crate::worker_liveness::stall_watchdog::in_flight_tool;

const CASES: [(&str, &[&str]); 2] = [
    (
        "finished",
        &[
            "1-all-running",
            "2-read-finished",
            "3-say-failed",
            "4-bash-finished",
            "5-turn-ended",
            "after_restart",
        ],
    ),
    (
        "stopped",
        &["1-read-finished", "2-turn-stopped", "after_restart"],
    ),
];

fn folder(case: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-call-outcomes-v1")
        .join(case)
}

fn sample(case: &str, name: &str) -> Vec<u8> {
    std::fs::read(folder(case).join(name)).unwrap()
}

#[test]
fn the_samples_match_their_checksums() {
    use sha2::{Digest, Sha256};

    for (case, _) in CASES {
        let sums = String::from_utf8(sample(case, "SHA256SUMS")).unwrap();
        for line in sums.lines() {
            let (expected, name) = line.split_once("  ").unwrap();
            let found = format!("{:x}", Sha256::digest(sample(case, name)));
            assert_eq!(found, expected, "{case}/{name}");
        }
    }
}

#[test]
fn every_reply_and_event_with_call_outcomes_decodes() {
    for (case, moments) in CASES {
        for moment in moments {
            for op in ["session.read", "session.history"] {
                let name = format!("{op}.{moment}.reply.json");
                let reply: Value = parse_envelope(op, &sample(case, &name))
                    .unwrap_or_else(|error| panic!("{case}/{name}: {error}"));
                if op == "session.read" {
                    let page = read_page_from_wire_value(reply)
                        .unwrap_or_else(|error| panic!("{case}/{name}: {error}"));
                    assert!(page.messages.len() >= 3, "{case}/{name}");
                }
            }
            let name = format!("session.head.{moment}.reply.json");
            let head: Value = parse_envelope("session.head", &sample(case, &name)).unwrap();
            decode_head_reply(head).unwrap_or_else(|error| panic!("{case}/{name}: {error}"));
        }
        let frames = String::from_utf8(sample(case, "session.subscribe.frames.jsonl")).unwrap();
        for (line, frame) in frames.lines().enumerate() {
            let frame: Value = serde_json::from_str(frame).unwrap();
            if frame["event"].is_object() {
                LiveEvent::decode_strict(&frame["event"])
                    .unwrap_or_else(|error| panic!("{case} frame {}: {error}", line + 1));
            }
        }
    }
}

/// The call that `work show` and the stall alert name must be one that still
/// runs, although the finished ones have no result row yet.
#[test]
fn only_an_unfinished_call_counts_as_running() {
    let running = |case: &str, moment: &str| {
        let bytes = sample(case, &format!("session.read.{moment}.reply.json"));
        let envelope: LlmRunnerReadEnvelope = parse_envelope("session.read", &bytes).unwrap();
        in_flight_tool(&read_envelope_to_canonical(envelope)).map(|tool| tool.name)
    };
    assert!(running("finished", "1-all-running").is_some());
    assert_eq!(running("finished", "3-say-failed").as_deref(), Some("bash"));
    assert_ne!(
        running("stopped", "1-read-finished").as_deref(),
        Some("read")
    );
    for (case, moment) in [
        ("finished", "4-bash-finished"),
        ("finished", "5-turn-ended"),
        ("stopped", "2-turn-stopped"),
        ("stopped", "after_restart"),
    ] {
        assert_eq!(running(case, moment), None, "{case}/{moment}");
    }
}
