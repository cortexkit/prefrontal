//! Exact Broca response bodies for testing the added read-envelope `role` member.

use serde_json::Value;

macro_rules! captures {
    ($($name:literal),+ $(,)?) => {
        pub const CAPTURES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!(
                "../../../test-vectors/broca-read-role-v1/after.read-role.", $name, ".json"
            ))),
        )+];
    };
}

captures!(
    "read-default",
    "read-head",
    "read-range",
    "read-page-1",
    "read-page-2",
    "read-page-3",
    "read-page-4",
    "read-facts",
    "read-descriptors",
    "history-raw",
    "history-display",
    "head-control",
    "run-result-control",
    "subscribe-control-0",
    "subscribe-control-1",
    "subscribe-control-2",
    "subscribe-control-3",
    "subscribe-control-4",
    "subscribe-control-5",
    "subscribe-control-6",
    "subscribe-control-7",
    "subscribe-control-8",
    "subscribe-control-9",
    "subscribe-control-10",
    "subscribe-control-11",
    "subscribe-control-12",
    "subscribe-control-13",
    "subscribe-control-14",
    "subscribe-control-15",
);

pub fn bytes(name: &str) -> &'static [u8] {
    CAPTURES.iter().find(|(key, _)| *key == name).unwrap().1
}

pub fn answer(name: &str) -> Value {
    let body: Value = serde_json::from_slice(bytes(name)).unwrap();
    body["result"].clone()
}

pub fn reads() -> impl Iterator<Item = (&'static str, Value)> {
    CAPTURES
        .iter()
        .filter(|(name, _)| name.starts_with("read-") || *name == "history-raw")
        .map(|(name, _)| (*name, answer(name)))
}

/// Remove only the new envelope member, keeping the same session, cursor and times.
/// The pre-change captures came from a separate session, so their generated
/// identities and timestamps differ from those in the post-change captures.
pub fn without_roles(mut answer: Value) -> Value {
    for entry in answer["messages"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("role");
    }
    answer
}

#[test]
fn broca_read_role_samples_match_checksums_and_literal_roles() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-read-role-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut checked = 0;
    for line in sums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
        checked += 1;
    }
    assert_eq!(checked, 61);
    assert_eq!(CAPTURES.len(), 29);
    assert_eq!(reads().count(), 10);
    for (name, answer) in reads() {
        for entry in answer["messages"].as_array().unwrap() {
            let expected = match entry["ordinal"].as_u64().unwrap() {
                1 => "user",
                2 | 4 => "assistant",
                3 => "tool",
                ordinal => panic!("unexpected ordinal {ordinal}: {name}"),
            };
            assert_eq!(entry["role"], expected, "{name}");
            assert_eq!(entry["message"]["role"], expected, "{name}");
        }
    }
}
