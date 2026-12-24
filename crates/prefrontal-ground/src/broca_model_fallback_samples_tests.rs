//! Broca's exact before/after model-fallback serializer bodies.

use prefrontal_core::manager::canonical::CanonicalMessage;
use serde_json::{json, Value};

pub const READS: [&str; 2] = ["session-read.json", "session-read-with-display-facts.json"];

pub fn body(version: &str, name: &str) -> Value {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-model-fallback-v1");
    serde_json::from_slice(&std::fs::read(root.join(version).join(name)).unwrap()).unwrap()
}

pub fn messages(messages: &[CanonicalMessage]) -> Value {
    Value::Array(
        messages
            .iter()
            .map(|m| json!({"role": m.role, "parts": m.parts}))
            .collect(),
    )
}

pub fn assert_text_only(value: &Value) {
    let text = value.to_string();
    for marker in ["model_fallback", "stub/m", "stub/claude-opus-4-8"] {
        assert!(
            !text.contains(marker),
            "metadata leaked into output: {marker}"
        );
    }
}

#[test]
fn broca_model_fallback_sample_hashes_and_fact() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-model-fallback-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    assert_eq!(sums.lines().count(), 6);
    for version in ["before", "after"] {
        for name in [
            "session-read.json",
            "session-read-with-display-facts.json",
            "session-history.json",
        ] {
            let bytes = std::fs::read(root.join(version).join(name)).unwrap();
            assert!(sums
                .lines()
                .any(|line| line == format!("{:x}  {version}/{name}", Sha256::digest(&bytes))));
            let sample: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(sample["messages"].as_array().unwrap().len(), 4);
            let fact = if name == "session-history.json" {
                &sample["messages"][3]["row"]["model_fallback"]
            } else {
                &sample["messages"][3]["model_fallback"]
            };
            if version == "after" && name != "session-read.json" {
                assert_eq!(
                    fact,
                    &json!({"requested":"stub/m", "answered":"stub/claude-opus-4-8"})
                );
            } else {
                assert!(fact.is_null());
            }
        }
    }
}
