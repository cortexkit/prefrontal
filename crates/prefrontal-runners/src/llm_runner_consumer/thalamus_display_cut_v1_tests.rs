use super::parse_envelope;
use cortexkit_role_llm_runner::{display::DisplayPage, wire::read_reply};
use serde_json::{json, Value};
use std::path::Path;

pub const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-reader-checks/display-cut-v1"
);
pub const HISTORY: &str = "session.history";

pub fn sample(name: &str) -> Vec<u8> {
    std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

pub fn manifest_entries(manifest: &str) -> impl Iterator<Item = (&str, &str)> {
    manifest.lines().map(|line| line.split_once("  ").unwrap())
}

pub fn result_parts(page: &Value) -> impl Iterator<Item = (&Value, usize, &Value)> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .filter(|(_, part)| part["type"] == "tool_result")
                .map(move |(index, part)| (entry, index, part))
        })
}

pub fn envelope(body: &[u8]) -> Vec<u8> {
    // The producer captured the result body, not the unary reply envelope.
    [b"{\"result\":".as_slice(), body, b"}"].concat()
}

#[test]
fn sample_integrity() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeSet;

    let manifest = sample("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "0523a73713c3c0030be504435762903e855f384bd78d783507ddb26f32936a04"
    );
    let mut names = BTreeSet::new();
    for (digest, name) in manifest_entries(std::str::from_utf8(&manifest).unwrap()) {
        assert!(names.insert(name), "duplicate fixture: {name}");
        assert_eq!(
            format!("{:x}", Sha256::digest(sample(name))),
            digest,
            "{name}"
        );
    }
    assert_eq!(names.len(), 72);
}

#[test]
fn display_projection_accepts_cuts_and_keeps_text_and_error_status() {
    let manifest = String::from_utf8(sample("SHA256SUMS")).unwrap();
    for (_, name) in manifest_entries(&manifest) {
        let body = sample(name);
        let captured: Value = serde_json::from_slice(&body).unwrap();
        let bytes = envelope(&body);
        let wire: Value = read_reply(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(wire, captured, "{name}: raw runner transport");

        let typed: DisplayPage =
            parse_envelope(HISTORY, &bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        let projected = serde_json::to_value(typed).unwrap();
        assert_eq!(
            projected["messages"].as_array().unwrap().len(),
            captured["messages"].as_array().unwrap().len(),
            "{name}: row count"
        );
        let [(entry, _, result)] = result_parts(&captured)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let [(projected_entry, _, part)] = result_parts(&projected)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        assert_eq!(projected_entry["ordinal"], entry["ordinal"], "{name}");
        assert_eq!(
            projected_entry["row"]["role"], entry["row"]["role"],
            "{name}"
        );

        let expected_error = name.contains("-error-");
        let expected_preview = name.contains("-bytes-") && name.ends_with("-limited.json");
        let expected_cut = if !name.starts_with("on-") {
            Value::Null
        } else if name.contains("-bytes-") {
            json!({"lines_omitted": 0, "bytes_omitted": 1})
        } else if name.contains("-lines-") {
            json!({"lines_omitted": 1, "bytes_omitted": 3})
        } else {
            json!({"lines_omitted": 0, "bytes_omitted": 18800})
        };
        assert_eq!(result["cut"], expected_cut, "{name}: wire cut");
        assert_eq!(
            result["truncated"].as_bool().unwrap_or(false),
            expected_preview,
            "{name}: wire preview"
        );
        assert_eq!(part["tool_call_id"], result["tool_call_id"], "{name}");
        assert_eq!(
            part["content"].as_str().unwrap(),
            result["content"].as_str().unwrap(),
            "{name}"
        );
        assert_eq!(
            part["is_error"].as_bool().unwrap_or(false),
            expected_error,
            "{name}: error status"
        );
        assert_eq!(
            part["truncated"].as_bool().unwrap_or(false),
            expected_preview,
            "{name}: preview status"
        );
    }
}
