//! Captured Broca replies shared by the consumer compatibility tests.
#![cfg(any(test, feature = "test-support"))]

use serde_json::Value;

macro_rules! sample {
    ($name:expr) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-contract-0748-v1/",
            $name
        ))
        .as_slice()
    };
}

macro_rules! finish_samples {
    ($($family:literal),+ $(,)?) => {
        &[$((
            $family,
            sample!(concat!("finish-sender-samples/finish/", $family, "/run-result.json")),
            sample!(concat!("finish-sender-samples/finish/", $family, "/run-status.json"))
        )),+]
    };
}

pub const FINISH: &[(&str, &[u8], &[u8])] = finish_samples!(
    "AnthropicMessages",
    "BedrockConverse",
    "Gemini",
    "GoogleCodeAssist",
    "OpenAiChat",
    "OpenAiResponses",
    "OpenAiResponsesChatgpt",
);

pub const DEFAULT_READ: &[u8] = sample!("display-facts-samples/default-read.json");
pub const DISPLAY_READ: &[u8] = sample!("display-facts-samples/opt-in-read.json");
pub const DESCRIBES: &[(&str, &[u8])] = &[
    ("reader", sample!("role-describe/role_describe_reader.json")),
    ("writers", sample!("role-describe/role_describe.json")),
    (
        "head-additions",
        sample!("role-describe/role_describe.head_additions.json"),
    ),
];
pub const CAPABILITIES: &[&str] = &[
    "read_display_facts",
    "finish_reason",
    "sender_succession",
    "message_senders",
];

pub fn envelope(bytes: &[u8]) -> Vec<u8> {
    let body: Value = serde_json::from_slice(bytes).unwrap();
    serde_json::to_vec(&if body.get("result").is_some() {
        body
    } else {
        serde_json::json!({"result": body})
    })
    .unwrap()
}

pub fn result(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(&envelope(bytes)).unwrap()
}

pub fn run_id(bytes: &[u8]) -> String {
    result(bytes)["run_id"].as_str().unwrap().to_owned()
}

pub fn assert_status(status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot) {
    assert_eq!(
        status.state,
        Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Completed)
    );
    assert_eq!(status.reason, None);
    assert_eq!(status.error, None);
    assert_eq!(status.usage.as_ref().unwrap()["steps"], 1);
    assert_eq!(status.usage.as_ref().unwrap()["unreported_steps"], 1);
}

pub fn assert_result(result: &crate::llm_runner_consumer::LlmRunnerRunResult) {
    assert_eq!(
        result.state,
        crate::llm_runner_consumer::LlmRunnerLineageRunState::Completed
    );
    let message = result.final_message.as_ref().unwrap();
    assert_eq!(message.mid, "m1");
    assert_eq!(message.ordinal, 1);
    assert_eq!(message.text, "provider-limited reply");
    assert_eq!(result.usage.as_ref().unwrap()["unreported_steps"], 1);
}

#[test]
fn broca_contract_0748_checksums() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-contract-0748-v1");
    let sums = std::fs::read_to_string(root.join("ALL-SHA256SUMS")).unwrap();
    let mut directories = std::collections::BTreeSet::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let path = root.join(name);
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest, "{name}");
        directories.insert(path.parent().unwrap().to_owned());
    }
    assert_eq!(sums.lines().count(), 46);
    assert_eq!(directories.len(), 11);
    let mut checked = 0;
    for directory in directories {
        let sums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
        for line in sums.lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(directory.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest, "{name}");
            checked += 1;
        }
    }
    assert_eq!(checked, 46);
}
