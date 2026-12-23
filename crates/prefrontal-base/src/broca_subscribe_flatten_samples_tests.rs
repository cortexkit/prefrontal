//! Exact before/after subscribe captures shared by every control-frame reader test.

use serde_json::Value;

macro_rules! samples {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!("../../../test-vectors/broca-subscribe-flatten-v1/", $name))),
        )+];
    };
}

samples!(
    "before.responses.live.json",
    "after.responses.live.json",
    "before.responses.replay.json",
    "after.responses.replay.json",
    "before.gemini.live.json",
    "after.gemini.live.json",
    "before.gemini.replay.json",
    "after.gemini.replay.json",
);

pub const PAIRS: &[(&str, &str)] = &[
    ("before.responses.live.json", "after.responses.live.json"),
    (
        "before.responses.replay.json",
        "after.responses.replay.json",
    ),
    ("before.gemini.live.json", "after.gemini.live.json"),
    ("before.gemini.replay.json", "after.gemini.replay.json"),
];

pub fn bytes(name: &str) -> &'static [u8] {
    SAMPLES.iter().find(|(file, _)| *file == name).unwrap().1
}

pub fn frame(name: &str) -> Value {
    serde_json::from_slice(bytes(name)).unwrap()
}

fn value_length(bytes: &[u8]) -> usize {
    let mut values = serde_json::Deserializer::from_slice(bytes).into_iter::<Value>();
    values.next().unwrap().unwrap();
    values.byte_offset()
}

/// Locate a member in these compact captures without normalizing its JSON bytes.
pub fn raw_member<'a>(bytes: &'a [u8], key: &str) -> &'a [u8] {
    let marker = format!("\"{key}\":");
    let start = std::str::from_utf8(bytes).unwrap().find(&marker).unwrap() + marker.len();
    &bytes[start..start + value_length(&bytes[start..])]
}

#[test]
fn subscribe_flatten_captures_match_sha256sums_and_only_replace_stateful_text() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-subscribe-flatten-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 8);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
    }
    for (before, after) in PAIRS {
        let original = bytes(before);
        let marker = "\"content\":[";
        let start = std::str::from_utf8(original).unwrap().find(marker).unwrap() + marker.len();
        let end = start + value_length(&original[start..]);
        let mut expected = original[..start].to_vec();
        expected.extend_from_slice(br#"{"type":"text","text":"answer"}"#);
        expected.extend_from_slice(&original[end..]);
        assert_eq!(
            expected,
            bytes(after),
            "only the first part may change: {before}"
        );
        assert_eq!(
            raw_member(original, "event"),
            br#"{"type":"message_finished","mid":"m1"}"#
        );
        assert_eq!(
            raw_member(original, "event"),
            raw_member(bytes(after), "event")
        );
        let before_frame = frame(before);
        assert_eq!(
            before_frame["unit"]["message"]["content"][0]["type"],
            "text_with_state"
        );
        assert_eq!(
            before_frame["unit"]["message"]["content"][0]["text"],
            "answer"
        );
        assert!(before_frame["unit"]["message"]["content"][0]["provider_state"].is_object());
        assert!(!std::str::from_utf8(bytes(after))
            .unwrap()
            .contains("provider_state"));
    }
    for provider in ["responses", "gemini"] {
        for generation in ["before", "after"] {
            let live = format!("{generation}.{provider}.live.json");
            let replay = format!("{generation}.{provider}.replay.json");
            assert_eq!(
                raw_member(bytes(&live), "unit"),
                raw_member(bytes(&replay), "unit")
            );
            assert_eq!(frame(&live)["seq"], 8);
            assert_eq!(frame(&replay)["seq"], 5);
        }
    }
}
