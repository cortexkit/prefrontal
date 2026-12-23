//! Unmodified serve-loop captures, shared by the tests at each production reader.

use serde_json::Value;

macro_rules! samples {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!("../../../test-vectors/broca-0.7-v1/", $name))),
        )+];
    };
}

samples!(
    "approved.run.tool_calls.json",
    "approved.session.history.json",
    "approved.session.read.json",
    "approved.tool_finished.frame.json",
    "approved.tool_finished.json",
    "approved.tool_started.frame.json",
    "approved.tool_started.json",
    "role.describe.after.json",
    "role.describe.before.json",
    "run.event.get.json",
    "run.event.json",
    "run.skipped.get.json",
    "run.skipped.json",
    "session.head.completed.json",
    "session.head.error.fractional.json",
    "session.head.error.missing-delay.json",
    "session.history.json",
    "tool_finished.frame.json",
    "tool_finished.json",
    "tool_started.frame.json",
    "tool_started.json",
);

pub fn bytes(name: &str) -> &'static [u8] {
    SAMPLES.iter().find(|(file, _)| *file == name).unwrap().1
}

pub fn reply(name: &str) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes(name)).unwrap()
}

pub const APPROVED_KEY: &str = "8fc1fdb7-1e03-4f62-a690-6bcfe91075b6:5";
pub const CALL_KEY: &str = "c8c23877-e802-48af-866c-5fed9060ab6e:5";
pub const SCHEMA_PIN: &str =
    "tp1:work:a2c799262a3ce3c19ef5cdd983bf3d12b43ab3c426227091b909dcb7054738c0:7";
pub const SESSION_REF: &str = "34349cf777aef683ba6537834dcea841";

#[test]
fn broca_0_7_captured_bytes_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-0.7-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 21);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        let expected = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(sums.lines().any(|line| line == expected), "{name}");
        serde_json::from_slice::<Value>(bytes).unwrap();
    }
}
