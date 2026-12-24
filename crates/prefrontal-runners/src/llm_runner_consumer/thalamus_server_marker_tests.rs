use super::parse_subscription_event;
use cortexkit_role_llm_runner::subscribe::SubscribeEvent;
use serde_json::{json, Value};
use std::path::Path;

pub const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-reader-checks/server-marker-display-v1"
);
pub const HOSTS: [&str; 2] = ["opencode-v2", "pi"];

pub fn capture(name: &str) -> Value {
    let bytes =
        std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn pinned_capture_checksums() {
    use sha2::{Digest, Sha256};

    let root = Path::new(ROOT);
    let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "80f39f15d9870add617e9cd9c27b24f2957831affc2470aaca5d42f19bd170ee"
    );
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(root.join(name)).unwrap())
            ),
            digest,
            "{name}"
        );
    }
}

#[test]
fn live_display_reader_skips_rows_with_or_without_markers() {
    for host in HOSTS {
        let name = format!("{host}-display.json");
        let row = capture(&name);
        let mut plain = row.clone();
        plain.as_object_mut().unwrap().remove("model_fallback");
        for part in plain["parts"].as_array_mut().unwrap() {
            let fields = part.as_object_mut().unwrap();
            fields.remove("host");
            fields.remove("host_code");
        }
        // The bundle has history rows, not captured stream events. Wrapping a
        // row checks the live boundary without claiming that the runner emits it.
        for member in ["unit", "event"] {
            let decode = |row: &Value| {
                let mut frame = json!({"kind":"display"});
                frame[member] = row.clone();
                let typed: SubscribeEvent = serde_json::from_value(frame.clone()).unwrap();
                assert_eq!(serde_json::to_value(typed).unwrap(), frame, "{name}");
                parse_subscription_event(host, &serde_json::to_vec(&frame).unwrap(), false)
                    .unwrap_or_else(|error| panic!("{name} in {member}: {error}"))
            };
            let marked = decode(&row);
            assert_eq!(marked, decode(&plain), "{name} in {member}");
            assert!(marked.display.is_none(), "{name} in {member}");
            assert!(marked.events.is_empty(), "{name} in {member}");
        }
    }
}
