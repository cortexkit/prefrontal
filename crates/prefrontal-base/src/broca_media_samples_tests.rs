//! Unmodified Broca serve-path replies shared by media reader regressions.

use serde_json::Value;

macro_rules! captures {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &[u8])] = &[$((
            $name,
            include_bytes!(concat!("../../../test-vectors/broca-media-v1/", $name)),
        )),+];
    };
}

captures!(
    "off-describe.jsonl",
    "off-family-matrix.jsonl",
    "off-media-read-refusal.jsonl",
    "off-media-read-success.jsonl",
    "off-session-history.jsonl",
    "off-session-read-descriptors.jsonl",
    "off-session-read.jsonl",
    "off-subscribe-live.jsonl",
    "off-subscribe-replay.jsonl",
    "on-describe.jsonl",
    "on-family-matrix.jsonl",
    "on-media-read-refusal.jsonl",
    "on-media-read-success.jsonl",
    "on-run-result.jsonl",
    "on-run-status.jsonl",
    "on-session-history-default.jsonl",
    "on-session-history.jsonl",
    "on-session-read-default.jsonl",
    "on-session-read-descriptors.jsonl",
    "on-session-read.jsonl",
    "on-subscribe-live.jsonl",
    "on-subscribe-replay.jsonl",
);

pub const PERSON_PLACEHOLDER: &str = "[media not shown: kind=image mime=image/png bytes=3592 sha256=2d317c5c185e reason=not_requested]";
pub const IMAGE_PLACEHOLDER: &str = "[media not shown: kind=image mime=image/png bytes=4749 sha256=2bb3f6f7eb60 reason=not_requested]";
pub const PDF_PLACEHOLDER: &str = "[media not shown: kind=document mime=application/pdf bytes=584 sha256=b7442ba422ac reason=not_requested]";

pub fn default_tool_text() -> String {
    [
        "before-media",
        IMAGE_PLACEHOLDER,
        PDF_PLACEHOLDER,
        "after-media",
    ]
    .join("\n")
}

pub fn bytes(name: &str) -> &'static [u8] {
    SAMPLES.iter().find(|(file, _)| *file == name).unwrap().1
}

pub fn reply(name: &str) -> Value {
    let reply: Value = serde_json::from_slice(bytes(name)).unwrap();
    reply["result"].clone()
}

pub fn read_answers() -> impl Iterator<Item = (&'static str, Value)> {
    SAMPLES
        .iter()
        .filter(|(name, _)| name.contains("session-read") || name.contains("session-history"))
        .map(|(name, _)| (*name, reply(name)))
        .filter(|(_, answer)| answer["messages"][0].get("message").is_some())
}

pub fn assert_messages(messages: &[prefrontal_core::manager::canonical::CanonicalMessage]) {
    use prefrontal_core::manager::canonical::CanonicalPart;
    assert_eq!(messages.len(), 6);
    let text: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            CanonicalPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        text.iter()
            .copied()
            .filter(|text| *text != PERSON_PLACEHOLDER)
            .collect::<Vec<_>>(),
        ["ready", "ready", "look", "seen"]
    );
    assert!(
        matches!(&messages[3].parts[0], CanonicalPart::ToolCall { name, call_id: Some(id), .. }
        if name == "work" && id == "photo")
    );
    assert!(matches!(
        &messages[4].parts[0],
        CanonicalPart::ToolResult {
            is_error: false,
            ..
        }
    ));
}

pub fn frames() -> impl Iterator<Item = (&'static str, &'static [u8])> {
    SAMPLES
        .iter()
        .filter(|(name, _)| name.contains("subscribe-"))
        .flat_map(|(name, bytes)| {
            bytes
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(move |line| (*name, line))
        })
}

pub fn assert_no_media_dump(text: &str) {
    // Default reads already contain these short producer-authored text placeholders.
    // Full media metadata and payloads must never reach a text renderer.
    let text = [PERSON_PLACEHOLDER, IMAGE_PLACEHOLDER, PDF_PLACEHOLDER]
        .iter()
        .fold(text.to_string(), |text, placeholder| {
            text.replace(placeholder, "")
        });
    for marker in [
        "sha256",
        "byte_size",
        "media_ref",
        "JVBER",
        "iVBOR",
        "\"kind\":\"media\"",
    ] {
        assert!(
            !text.contains(marker),
            "media leaked into text: {marker}: {text}"
        );
    }
}

#[test]
fn broca_media_captured_bytes_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-media-v1/SHA256SUMS");
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}",
        );
        for line in bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
        {
            serde_json::from_slice::<Value>(line).unwrap();
        }
    }
}

#[test]
fn broca_media_chunk_and_refusals_are_pinned_without_a_media_consumer() {
    use base64::Engine;
    use sha2::{Digest, Sha256};
    let chunk = reply("on-media-read-success.jsonl");
    let data = base64::engine::general_purpose::STANDARD
        .decode(chunk["data"].as_str().unwrap())
        .unwrap();
    assert_eq!(chunk["mime"], "image/png");
    assert_eq!(chunk["size"], 4749);
    assert_eq!(data.len(), 4749);
    assert_eq!(
        format!("{:x}", Sha256::digest(&data)),
        "2bb3f6f7eb60006453f46d1a1f6fb72cb30be54fbe604d29a31a8a41cc0a5fe7"
    );
    for name in [
        "on-media-read-refusal.jsonl",
        "off-media-read-refusal.jsonl",
        "off-media-read-success.jsonl",
    ] {
        let refusal: Value = serde_json::from_slice(bytes(name)).unwrap();
        assert_eq!(
            refusal["code"],
            if name.starts_with("on-") {
                "unknown_media"
            } else {
                "unknown_method"
            }
        );
        assert!(refusal.get("data").is_none());
        assert!(refusal.get("result").is_none());
    }
}
