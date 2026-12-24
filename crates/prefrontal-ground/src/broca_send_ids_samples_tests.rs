//! Broca serializer bodies; the test transport adds the normal role reply envelope.

use serde_json::{json, Value};

pub const READS: [&str; 4] = [
    "wal.session.read.json",
    "wal.session.history.json",
    "store.session.read.json",
    "store.session.history.json",
];

pub fn root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-send-ids-v1")
}

pub fn body(version: &str, name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(root().join(version).join(name)).unwrap()).unwrap()
}

pub fn reply(version: &str, name: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"result": body(version, name)})).unwrap()
}

pub fn without_send_ids(mut body: Value) -> Value {
    for message in body["messages"].as_array_mut().unwrap() {
        message.as_object_mut().unwrap().remove("send_id");
    }
    body
}

/// Store captures came from separate sessions. Compare their content without
/// equating independently generated snapshot incarnations and head digests.
pub fn stable_identity(name: &str, mut value: Value) -> Value {
    if name.starts_with("store.") {
        value["incarnation"] = json!("<store-session>");
        if let Some(head) = value.get_mut("head").and_then(Value::as_object_mut) {
            for key in ["incarnation", "digest"] {
                if head.contains_key(key) {
                    head.insert(key.into(), json!("<store-snapshot>"));
                }
            }
        }
    }
    value
}
