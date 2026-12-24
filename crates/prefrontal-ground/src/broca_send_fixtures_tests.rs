//! Captured Broca send replies shared by unit and integration tests.

use serde_json::Value;

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-session-change-v1/",
            $name
        ))
        .as_slice()
    };
}

pub const SENDS: &[(&str, &[u8])] = &[
    (
        "admission.before",
        sample!("send-reply-goldens/send_reply.admission.json.before"),
    ),
    (
        "admission.after",
        sample!("send-reply-goldens/send_reply.admission.json.after"),
    ),
    (
        "session_class.before",
        sample!("send-reply-goldens/send_reply.session_class.json.before"),
    ),
    (
        "session_class.after",
        sample!("send-reply-goldens/send_reply.session_class.json.after"),
    ),
];

pub const MISMATCH: &[u8] = sample!("session.refresh.plan_model_mismatch.json");

pub fn envelope(bytes: &[u8]) -> Vec<u8> {
    let body: Value = serde_json::from_slice(bytes).unwrap();
    serde_json::to_vec(&if body.get("result").is_some() {
        body
    } else {
        serde_json::json!({"result": body})
    })
    .unwrap()
}

#[test]
fn broca_session_change_sample_checksums() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-session-change-v1");
    for (directory, expected) in [(root.clone(), 9), (root.join("send-reply-goldens"), 8)] {
        let sums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
        let mut checked = 0;
        for line in sums.lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(directory.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest, "{name}");
            checked += 1;
        }
        assert_eq!(checked, expected, "{}", directory.display());
    }
}
