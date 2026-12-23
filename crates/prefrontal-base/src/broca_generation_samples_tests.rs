//! Unmodified Broca replies with optional per-model generation timing.

use serde_json::{json, Value};

pub const SAMPLES: &[(&str, &[u8])] = &[
    (
        "run-result.json",
        include_bytes!("../../../test-vectors/broca-generation-v1/run-result.json"),
    ),
    (
        "run-status.json",
        include_bytes!("../../../test-vectors/broca-generation-v1/run-status.json"),
    ),
    (
        "missing-last-content.json",
        include_bytes!("../../../test-vectors/broca-generation-v1/missing-last-content.json"),
    ),
    (
        "no-generation.json",
        include_bytes!("../../../test-vectors/broca-generation-v1/no-generation.json"),
    ),
];

pub fn expected_usage(name: &str) -> Value {
    let steps = if name == "missing-last-content.json" {
        2
    } else {
        1
    };
    json!({
        "steps": steps, "unreported_steps": 0,
        "output_tokens": 30 * steps, "reasoning_tokens": 10 * steps,
        "by_model": [{"provider":"fake", "model":"fake", "steps":steps,
            "unreported_steps":0, "output_tokens":30 * steps, "reasoning_tokens":10 * steps}]
    })
}

pub fn assert_usage(name: &str, usage: &Value) {
    let mut existing = usage.clone();
    existing.as_object_mut().unwrap().remove("generation");
    assert_eq!(existing, expected_usage(name), "{name}");
}

pub fn assert_status(name: &str, status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot) {
    use crate::llm_runner_consumer::LlmRunnerLineageRunState;
    assert_eq!(
        status.state,
        Some(LlmRunnerLineageRunState::Completed),
        "{name}"
    );
    assert_eq!(status.reason, None, "{name}");
    assert_eq!(status.error, None, "{name}");
    assert_eq!(status.structured_output, None, "{name}");
    assert_eq!(
        status.final_step_finish_reason.as_deref(),
        (name == "run-status.json").then_some("stop"),
        "{name}"
    );
    assert_eq!(
        status.undelivered_steers,
        (name == "run-status.json").then(Vec::new),
        "{name}"
    );
    assert_usage(name, status.usage.as_ref().unwrap());
}

pub fn assert_result(name: &str, result: &crate::llm_runner_consumer::LlmRunnerRunResult) {
    use crate::llm_runner_consumer::LlmRunnerLineageRunState;
    assert_eq!(result.run_id, "sample", "{name}");
    assert_eq!(result.state, LlmRunnerLineageRunState::Completed, "{name}");
    assert_eq!(result.reason, None, "{name}");
    assert_eq!(result.error, None, "{name}");
    assert_eq!(result.structured_output, None, "{name}");
    let ordinal = if name == "missing-last-content.json" {
        2
    } else {
        1
    };
    let message = result.final_message.as_ref().unwrap();
    assert_eq!(message.ordinal, ordinal, "{name}");
    assert_eq!(message.mid, format!("m{ordinal}"), "{name}");
    assert_eq!(message.text, "answer", "{name}");
    assert_usage(name, result.usage.as_ref().unwrap());
}

#[test]
fn broca_generation_samples_match_sha256sums_and_preserve_totals() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-generation-v1/SHA256SUMS");
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
        let reply: Value = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        assert_eq!(reply["state"], "completed", "{name}");
        assert_usage(name, &reply["usage"]);
        if *name == "no-generation.json" {
            assert!(reply["usage"].get("generation").is_none());
        } else {
            assert_eq!(
                reply["usage"]["generation"],
                json!([{
                    "model":"fake", "service_tier":"standard", "speed":"fast",
                    "model_calls":1, "output_tokens":30, "reasoning_tokens":10,
                    "sent_to_last_content_ms":100, "first_to_last_content_ms":60
                }]),
                "{name}"
            );
        }
        if *name == "run-status.json" {
            assert_eq!(reply["final_step_finish_reason"], "stop");
            assert_eq!(reply["undelivered_steers"], json!([]));
            assert_eq!(reply["retries_used"], 0);
        } else {
            let ordinal = if *name == "missing-last-content.json" {
                2
            } else {
                1
            };
            assert_eq!(reply["run_id"], "sample");
            assert_eq!(
                reply["final_message"],
                json!({"ordinal":ordinal, "mid":format!("m{ordinal}"), "text":"answer"})
            );
        }
    }
}
