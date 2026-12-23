//! Unmodified broca producer captures of a tool call whose provider module was
//! restarting. Shared by the tests at each core reader of broca tool results.
//!
//! The tool error keeps `message: "tool plane unavailable"` and adds five optional
//! sibling fields (`module`, `code`, `detail`, `nothing_sent`, `retry`). Each reader
//! must still decode the captures, and the readers that recognise the outage by
//! its message must still recognise it.

use serde_json::{json, Value};

macro_rules! samples {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!("../../../test-vectors/broca-tool-outage-v1/", $name))),
        )+];
    };
}

samples!(
    "session_history.row.json",
    "session_read.reply.json",
    "tool_finished.event.json",
    "tool_finished.frame.json",
    "tool_result.record.json",
);

pub fn bytes(name: &str) -> &'static [u8] {
    SAMPLES.iter().find(|(file, _)| *file == name).unwrap().1
}

/// The `session.read` answer inside the captured reply's `{"result": ...}` envelope,
/// the shape `read_page_from_wire_value` and `read_snapshot_from_wire_value` take.
pub fn read_answer() -> Value {
    let reply: Value = serde_json::from_slice(bytes("session_read.reply.json")).unwrap();
    reply["result"].clone()
}

/// The captured history row as the only message of a read answer, so it goes
/// through the same row decoder a `session.read` page uses.
pub fn history_row_answer() -> Value {
    let row: Value = serde_json::from_slice(bytes("session_history.row.json")).unwrap();
    json!({"messages": [row], "lineage_state": {}})
}

/// The tool call the captured run made, and the ordinal of the message holding it.
pub const CALL_ID: &str = "call-1";
pub const CALL_ORDINAL: u64 = 1;
pub const RESULT_ORDINAL: u64 = 2;

/// The exact tool-error body every capture carries.
pub fn outage_error() -> Value {
    json!({
        "kind": "error",
        "message": "tool plane unavailable",
        "module": "aft",
        "code": "target_unavailable",
        "detail": "supervised_not_registered",
        "nothing_sent": true,
        "retry": "the module is restarting or unavailable; retry the call in a minute"
    })
}

/// The five fields broca adds next to `kind` and `message` for a restarting module.
pub const NEW_FIELDS: [&str; 5] = ["module", "code", "detail", "nothing_sent", "retry"];

#[test]
fn broca_tool_outage_captured_bytes_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-tool-outage-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 5);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        let expected = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(sums.lines().any(|line| line == expected), "{name}");
        serde_json::from_slice::<Value>(bytes).unwrap();
    }
}

#[test]
fn broca_tool_outage_captures_carry_the_extended_error_with_the_unchanged_message() {
    let read = read_answer();
    let history: Value = serde_json::from_slice(bytes("session_history.row.json")).unwrap();
    let frame: Value = serde_json::from_slice(bytes("tool_finished.frame.json")).unwrap();
    for output in [
        &read["messages"][RESULT_ORDINAL as usize]["message"]["content"][0]["output"],
        &history["message"]["content"][0]["output"],
        &frame["unit"]["result"]["output"],
    ] {
        assert_eq!(output, &outage_error());
        assert_eq!(output["message"], "tool plane unavailable");
    }
}
