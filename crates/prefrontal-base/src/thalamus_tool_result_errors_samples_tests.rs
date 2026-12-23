use serde_json::Value;

macro_rules! file {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/thalamus-tool-result-errors-v1/",
            $name
        ))
    };
}

const SAMPLES: [(&str, &[u8]); 8] = [
    ("opencode2-chat-false", file!("opencode2-chat-false.json")),
    ("opencode2-chat-true", file!("opencode2-chat-true.json")),
    (
        "opencode2-messages-false",
        file!("opencode2-messages-false.json"),
    ),
    (
        "opencode2-messages-true",
        file!("opencode2-messages-true.json"),
    ),
    ("pi-chat-false", file!("pi-chat-false.json")),
    ("pi-chat-true", file!("pi-chat-true.json")),
    ("pi-messages-false", file!("pi-messages-false.json")),
    ("pi-messages-true", file!("pi-messages-true.json")),
];

pub const RESULT_TEXT: &str = "Approval needed 🪄\nCall again with {\"resume_id\":\"probe\"}.";

pub fn samples() -> impl Iterator<Item = (&'static str, Value)> {
    SAMPLES.into_iter().map(|(name, bytes)| {
        let body = serde_json::from_slice(bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        (name, body)
    })
}

#[test]
fn thalamus_tool_result_errors_sample_checksums() {
    use sha2::{Digest, Sha256};

    let sums = file!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "6564e129028f583a45533a043e39f716cb932793fbb5ec138559b699c84f9669"
    );
    let manifest = std::str::from_utf8(sums).unwrap();
    assert_eq!(manifest.lines().count(), SAMPLES.len() + 1);
    for (name, bytes) in SAMPLES
        .into_iter()
        .map(|(name, bytes)| (format!("{name}.json"), bytes))
        .chain([(String::from("README.md"), file!("README.md").as_slice())])
    {
        let expected = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(manifest.lines().any(|line| line == expected), "{name}");
    }
}
