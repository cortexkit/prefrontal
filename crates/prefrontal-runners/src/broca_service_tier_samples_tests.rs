//! Unmodified Broca service-tier captures and independent expectations for their readers.

use crate::llm_runner_consumer::{
    LlmRunnerLineageRunState, LlmRunnerRunResult, LlmRunnerStatusSnapshot,
};
use serde_json::Value;

macro_rules! sample {
    ($name:literal) => {
        (
            $name,
            include_bytes!(concat!(
                "../../../test-vectors/broca-service-tier-v1/",
                $name
            ))
            .as_slice(),
        )
    };
}

pub const RUN_SAMPLES: &[(&str, &[u8])] = &[
    sample!("run.result-stated.json"),
    sample!("run.result-absent.json"),
    sample!("run.result-conflicting.json"),
    sample!("run.status-stated.json"),
    sample!("run.status-absent.json"),
    sample!("run.status-conflicting.json"),
];

const OTHER_SAMPLES: &[(&str, &[u8])] = &[
    sample!("role.describe.json"),
    sample!("unsupported-level.json"),
    sample!("compaction-tier-change-ride.json"),
    sample!("fast-request.json"),
];

pub fn bytes(name: &str) -> &'static [u8] {
    RUN_SAMPLES
        .iter()
        .chain(OTHER_SAMPLES)
        .find(|(file, _)| *file == name)
        .unwrap()
        .1
}

pub fn run_id(name: &str) -> &'static str {
    if name.contains("-stated") {
        "run-sid-Example0000000000003e8"
    } else if name.contains("-absent") {
        "run-sid-Example0000000000003e9"
    } else {
        assert!(name.contains("-conflicting"));
        "run-sid-Example000000000003e8"
    }
}

pub fn assert_usage(name: &str, usage: &Value) {
    assert_eq!(usage["service_tier_applied"], "fast", "{name}");
    assert_eq!(
        usage.get("service_tier_served").and_then(Value::as_str),
        name.contains("-stated").then_some("standard"),
        "{name}"
    );
    let conflicting = name.contains("-conflicting");
    assert_eq!(
        usage["input_tokens"],
        if conflicting {
            4
        } else if name.contains("-absent") {
            1
        } else {
            2
        },
        "{name}"
    );
    assert_eq!(
        usage["output_tokens"],
        if conflicting { 2 } else { 1 },
        "{name}"
    );
    assert_eq!(usage["steps"], if conflicting { 2 } else { 1 }, "{name}");
    let generation = usage["generation"].as_array().unwrap();
    assert_eq!(generation.len(), if conflicting { 2 } else { 1 }, "{name}");
    for (index, entry) in generation.iter().enumerate() {
        assert_eq!(entry["model"], "test-ultrafast", "{name}");
        assert_eq!(entry["output_tokens"], 1, "{name}");
        assert_eq!(
            entry.get("service_tier").and_then(Value::as_str),
            if name.contains("-absent") {
                None
            } else {
                Some(if index == 0 { "default" } else { "priority" })
            },
            "{name}"
        );
    }
}

pub fn assert_status(name: &str, status: &LlmRunnerStatusSnapshot) {
    assert_eq!(
        status.state,
        Some(LlmRunnerLineageRunState::Completed),
        "{name}"
    );
    assert_eq!(status.error, None, "{name}");
    assert_eq!(
        status.final_step_finish_reason.as_deref(),
        name.starts_with("run.status").then_some("stop"),
        "{name}"
    );
    assert_usage(name, status.usage.as_ref().unwrap());
}

pub fn assert_result(name: &str, result: &LlmRunnerRunResult) {
    assert_eq!(result.run_id, run_id(name), "{name}");
    assert_eq!(result.state, LlmRunnerLineageRunState::Completed, "{name}");
    let message = result.final_message.as_ref().unwrap();
    assert_eq!(message.text, "done", "{name}");
    assert_eq!(
        message.ordinal,
        if name.contains("-conflicting") { 3 } else { 1 },
        "{name}"
    );
    assert_usage(name, result.usage.as_ref().unwrap());
}

#[test]
fn broca_service_tier_samples_match_manifest() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-service-tier-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "3f3f556c5ec372cab80ac69059c584295914987f1034146461eb169cd1c53277"
    );
    assert_eq!(
        sums.lines().count(),
        RUN_SAMPLES.len() + OTHER_SAMPLES.len()
    );
    for &(name, bytes) in RUN_SAMPLES.iter().chain(OTHER_SAMPLES) {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
    }
}
