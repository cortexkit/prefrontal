//! Exact Agent Runner captures, shared by the live-reader compatibility tests.
#![cfg(any(test, feature = "test-support"))]

use serde_json::{json, Value};

pub struct Sample {
    pub name: &'static str,
    pub class: &'static str,
    pub code: &'static str,
    pub cause: Option<&'static str>,
    pub proven_not_delivered: bool,
    pub send_first: &'static [u8],
    pub send_repeat: &'static [u8],
    pub send_status: &'static [u8],
    pub status: &'static [u8],
    pub result: &'static [u8],
    pub head: &'static [u8],
    pub finished: &'static [u8],
    pub turn_body: &'static [u8],
    pub turn_notice: &'static [u8],
    pub events_get: &'static [u8],
}

impl Sample {
    pub fn value(body: &[u8]) -> Value {
        serde_json::from_slice(body).unwrap()
    }

    pub fn reply(body: &[u8]) -> Vec<u8> {
        // Captures contain operation results; the management transport adds this envelope.
        serde_json::to_vec(&json!({"result": Self::value(body)})).unwrap()
    }
}

macro_rules! body {
    ($case:literal, $surface:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/not-delivered-step2-v1/",
            $case,
            "--",
            $surface,
            ".json"
        ))
    };
}

macro_rules! sample {
    ($name:literal, $class:literal, $code:literal, $cause:expr, $proven:literal) => {
        Sample {
            name: $name,
            class: $class,
            code: $code,
            cause: $cause,
            proven_not_delivered: $proven,
            send_first: body!($name, "send-first"),
            send_repeat: body!($name, "send-repeat"),
            send_status: body!($name, "send-status"),
            status: body!($name, "run.status"),
            result: body!($name, "run.result"),
            head: body!($name, "session.head"),
            finished: body!($name, "run-finished"),
            turn_body: body!($name, "turn-ended-body"),
            turn_notice: body!($name, "turn-ended-notice"),
            events_get: body!($name, "events-get"),
        }
    };
}

pub const SAMPLES: &[Sample] = &[
    sample!(
        "host_unreachable",
        "handover_failed",
        "provider_error",
        Some("host_unreachable"),
        true
    ),
    sample!(
        "not_forwarded",
        "handover_failed",
        "provider_error",
        Some("not_forwarded"),
        true
    ),
    sample!(
        "nothing_written",
        "handover_failed",
        "provider_error",
        Some("nothing_written"),
        true
    ),
    sample!(
        "no_stdin",
        "handover_failed",
        "provider_error",
        Some("no_stdin"),
        true
    ),
    sample!(
        "blocked",
        "handover_failed",
        "provider_error",
        Some("blocked"),
        true
    ),
    sample!(
        "attachment_unreadable",
        "handover_failed",
        "provider_error",
        Some("attachment_unreadable"),
        false
    ),
    sample!(
        "host_configuration_invalid",
        "host_relaunch_failed",
        "provider_error",
        Some("host_configuration_invalid"),
        false
    ),
    sample!(
        "host_version_unsupported",
        "host_relaunch_failed",
        "provider_error",
        Some("host_version_unsupported"),
        false
    ),
    sample!(
        "host_policy_refused",
        "runner",
        "host_policy_refused",
        None,
        false
    ),
    sample!(
        "future-permanent",
        "provider",
        "future-permanent",
        None,
        false
    ),
];

#[test]
fn not_delivered_step2_copied_samples_match_manifest() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/not-delivered-step2-v1");
    let manifest = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut count = 0;
    for line in manifest.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest, "{name}");
        count += 1;
    }
    assert_eq!(count, 100);
}
