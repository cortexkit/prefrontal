//! Byte-pinned serializer bodies shared by the worker and runner-head reader tests.

use serde_json::Value;
use std::path::PathBuf;

pub const SCENARIOS: &[&str] = &[
    "account-limit",
    "auth-required",
    "held",
    "message-runner",
    "message-withheld",
    "restart",
    "retry",
    "terminal-account",
    "terminal-final",
    "terminal-retryable",
    "terminal-sign-in",
    "terminal-unknown-code",
];

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-run-awaits-v1")
}

pub fn bytes(name: &str) -> Vec<u8> {
    std::fs::read(directory().join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

pub fn body(name: &str) -> Value {
    serde_json::from_slice(&bytes(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

pub fn pair(scenario: &str, surface: &str) -> [Value; 2] {
    ["before", "after"].map(|version| body(&format!("{scenario}.{version}.{surface}.json")))
}

pub fn json_names() -> Vec<String> {
    include_str!("../../../test-vectors/broca-run-awaits-v1/SHA256SUMS")
        .lines()
        .filter_map(|line| {
            let (_, name) = line.split_once("  ").unwrap();
            name.ends_with(".json").then(|| name.to_owned())
        })
        .collect()
}

pub fn terminal(scenario: &str) -> bool {
    scenario.starts_with("terminal-") || scenario.starts_with("message-")
}

#[test]
fn broca_run_awaits_samples_match_every_producer_checksum() {
    use sha2::{Digest, Sha256};

    let manifest = include_bytes!("../../../test-vectors/broca-run-awaits-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "cb7363ed0205d7bbae3fe6c03153d8215fe4ee7efd4e0439b57211fc1876a34c"
    );
    let manifest = std::str::from_utf8(manifest).unwrap();
    assert_eq!(manifest.lines().count(), 121);
    assert_eq!(json_names().len(), 120);
    for line in manifest.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes(name))),
            digest,
            "{name}"
        );
    }
}
