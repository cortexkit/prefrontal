//! Byte-preserved Broca open-refusal bodies, including the unchanged permanent control.

use serde_json::{json, Value};

pub struct Pair {
    pub name: &'static str,
    pub before: &'static [u8],
    pub after: &'static [u8],
    pub after_retryable: bool,
}

impl Pair {
    pub fn bodies(&self) -> [(&'static [u8], bool); 2] {
        [(self.before, false), (self.after, self.after_retryable)]
    }
}

macro_rules! pair {
    ($name:literal, $retryable:literal) => {
        Pair {
            name: $name,
            before: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-open-transient-1113/before/",
                $name,
                ".json"
            )),
            after: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-open-transient-1113/after/",
                $name,
                ".json"
            )),
            after_retryable: $retryable,
        }
    };
}

pub const SEND: &[Pair] = &[
    pair!("send-key-unavailable", true),
    pair!("send-permanent-unchanged", false),
];
pub const READ: Pair = pair!("read-temporary-wal-read", true);
pub const IMPORT: Pair = pair!("import-unreadable-reservation", true);
pub const QUEUED: &[Pair] = &[
    pair!("queued-lease-held", true),
    pair!("queued-panicked", true),
];

pub fn value(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

pub fn refusal(bytes: &[u8]) -> subc_protocol::ErrorBody {
    serde_json::from_slice(bytes).unwrap()
}

pub fn status(bytes: &[u8]) -> crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
    crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
        "run_id":"run-provider-1", "state":"error", "error":value(bytes),
    }))
}
