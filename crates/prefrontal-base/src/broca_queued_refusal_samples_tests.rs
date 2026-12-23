//! Exact live-serve responses for queued account-admission refusal.

use serde_json::Value;

pub const SAMPLES: &[(&str, &[u8])] = &[
    (
        "before.send.status.json",
        include_bytes!("../../../test-vectors/broca-queued-refusal-v1/before.send.status.json"),
    ),
    (
        "after.send.status.json",
        include_bytes!("../../../test-vectors/broca-queued-refusal-v1/after.send.status.json"),
    ),
    (
        "before.run.status.json",
        include_bytes!("../../../test-vectors/broca-queued-refusal-v1/before.run.status.json"),
    ),
    (
        "after.run.status.json",
        include_bytes!("../../../test-vectors/broca-queued-refusal-v1/after.run.status.json"),
    ),
];

pub fn sample(name: &str) -> Value {
    let (_, bytes) = SAMPLES.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice::<Value>(bytes).unwrap()["result"].clone()
}

#[test]
fn queued_refusal_captured_bytes_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-queued-refusal-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 4);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
    }
}

#[test]
fn queued_refusal_run_status_is_a_crash_with_routing_error_intact() {
    use crate::llm_runner_consumer::{
        decode_run_status_reply_for_test, map_status_snapshot, run_state_has_ended,
    };
    use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind};
    let before = decode_run_status_reply_for_test(sample("before.run.status.json"));
    assert!(!run_state_has_ended(before.state));
    assert!(!matches!(
        map_status_snapshot(&before, false),
        CanonicalStatus::Idle | CanonicalStatus::Terminal { .. }
    ));
    let after = decode_run_status_reply_for_test(sample("after.run.status.json"));
    assert!(run_state_has_ended(after.state));
    assert!(!after.runner_wait());
    assert_eq!(
        map_status_snapshot(&after, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    assert_eq!(
        after.error,
        Some(sample("after.run.status.json")["error"].clone())
    );
    let mut timed = sample("after.run.status.json");
    timed["error"]["retry_after_secs"] = serde_json::json!(2.5);
    timed["error"]["resets_at_ms"] = serde_json::json!(1793836800000_i64);
    let decoded = decode_run_status_reply_for_test(timed.clone());
    assert_eq!(decoded.error, Some(timed["error"].clone()));
}
