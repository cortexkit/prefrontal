//! Replies of Broca 0.10.40 and Thalamus that every reader has to accept.

use prefrontal_base::llm_runner_consumer::session_retention::conditional_release_refusal;
use serde_json::Value;

pub const SAMPLES: &[(&str, &[u8])] = &[
    (
        "README.md",
        include_bytes!("../../../../../test-vectors/llm-runner-reader-checks/0.10.40/README.md"),
    ),
    (
        "send-receipts.json",
        include_bytes!(
            "../../../../../test-vectors/llm-runner-reader-checks/0.10.40/send-receipts.json"
        ),
    ),
    (
        "session-retention.json",
        include_bytes!(
            "../../../../../test-vectors/llm-runner-reader-checks/0.10.40/session-retention.json"
        ),
    ),
];

/// THALAMUS's `thalamus-turn-receipt-v1` samples: real `session.send` and
/// `session.send_status` replies from the Third-Party Harnesses runner for a
/// send that starts its own turn on an idle session. Upstream `SHA256SUMS`
/// hashes the other four files and is pinned by its own digest.
pub const THALAMUS_SAMPLES: &[(&str, &[u8])] = &[
    (
        "README.md",
        include_bytes!("../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/README.md"),
    ),
    (
        "first-send.json",
        include_bytes!(
            "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/first-send.json"
        ),
    ),
    (
        "idle-delivery-list-idle-start.json",
        include_bytes!(
            "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/idle-delivery-list-idle-start.json"
        ),
    ),
    (
        "legacy-queue-on-idle.json",
        include_bytes!(
            "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/legacy-queue-on-idle.json"
        ),
    ),
];

/// Each Thalamus turn-receipt file with its replies by step name.
pub fn thalamus_turn_receipts() -> Vec<(&'static str, Vec<(String, Value)>)> {
    THALAMUS_SAMPLES
        .iter()
        .filter(|(name, _)| name.ends_with(".json"))
        .map(|(name, bytes)| {
            let file: Value = serde_json::from_slice(bytes).unwrap();
            let steps = file["steps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|step| {
                    (
                        step["step"].as_str().unwrap().to_owned(),
                        step["reply"].clone(),
                    )
                })
                .collect();
            (*name, steps)
        })
        .collect()
}

pub fn sample(name: &str) -> Value {
    let bytes = SAMPLES.iter().find(|(path, _)| *path == name).unwrap().1;
    serde_json::from_slice(bytes).unwrap()
}

/// The cases of one `send-receipts.json` group.
pub fn send_cases(group: &str) -> Vec<Value> {
    sample("send-receipts.json")[group]
        .as_array()
        .unwrap()
        .clone()
}

/// The refusals `session-retention.json` samples for a conditional release.
pub fn conditional_release_refusals() -> Vec<Value> {
    sample("session-retention.json")["refusals"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|refusal| conditional_release_refusal(refusal["code"].as_str().unwrap()))
        .cloned()
        .collect()
}
