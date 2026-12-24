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

#[test]
fn open_transient_1113_bytes_and_contract_codes() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-open-transient-1113/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "373574e4f1e201b3ffeebd6695d8f08093ae71c00bb3e617e1eda819663a3d30"
    );
    let mut count = 0;
    for pair in SEND.iter().chain([&READ, &IMPORT]).chain(QUEUED) {
        let before = value(pair.before);
        let after = value(pair.after);
        assert_eq!(before["message"], after["message"], "{}", pair.name);
        for (phase, bytes) in [("before", pair.before), ("after", pair.after)] {
            let line = format!("{:x}  {phase}/{}.json", Sha256::digest(bytes), pair.name);
            assert!(sums.lines().any(|sum| sum == line), "{line}");
            count += 1;
        }
        if before.get("code").is_some() {
            assert_eq!(before["detail"]["class"], after["detail"]["class"]);
            let body = refusal(pair.after);
            assert_eq!(
                cortexkit_role_llm_runner::errors::is_retryable(&body.code),
                pair.after_retryable
            );
            assert!(!cortexkit_role_llm_runner::errors::is_account_wait(
                &body.code
            ));
        } else {
            assert_eq!(before["provider_code"], "open_failed");
            assert_eq!(after["provider_code"], "transient");
            assert_eq!(before["class"], "transient");
            assert_eq!(after["class"], "transient");
        }
    }
    assert_eq!(count, 12);
    assert_eq!(SEND[0].after_retryable, true);
    assert_eq!(value(SEND[0].after)["detail"]["cause"], "key_unavailable");
    for pair in [&READ, &IMPORT] {
        assert_eq!(value(pair.after)["detail"]["cause"], "open_failed");
    }
    assert_eq!(SEND[1].before, SEND[1].after);
}
