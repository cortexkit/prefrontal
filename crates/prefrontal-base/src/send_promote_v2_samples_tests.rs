use serde_json::Value;

pub const SAMPLES: [(&str, &[u8]); 3] = [
    (
        "claude-code",
        include_bytes!("../../../test-vectors/send-promote-v2/claude-code.json"),
    ),
    (
        "opencode2",
        include_bytes!("../../../test-vectors/send-promote-v2/opencode2.json"),
    ),
    (
        "pi",
        include_bytes!("../../../test-vectors/send-promote-v2/pi.json"),
    ),
];

pub fn samples() -> impl Iterator<Item = (&'static str, Value)> {
    SAMPLES
        .iter()
        .map(|(host, bytes)| (*host, serde_json::from_slice(bytes).unwrap()))
}

#[test]
fn send_promote_v2_recorded_bytes_are_pinned() {
    use sha2::{Digest, Sha256};

    let manifest = include_str!("../../../test-vectors/send-promote-v2/SHA256SUMS");
    let readme = include_bytes!("../../../test-vectors/send-promote-v2/README.md");
    for (file, bytes) in SAMPLES
        .iter()
        .map(|(host, bytes)| (format!("{host}.json"), *bytes))
        .chain(std::iter::once(("README.md".into(), readme.as_slice())))
    {
        let expected = manifest
            .lines()
            .find_map(|line| {
                let (digest, path) = line.split_once("  ")?;
                (path == file).then_some(digest)
            })
            .unwrap_or_else(|| panic!("missing checksum for {file}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{file}");
    }
}
