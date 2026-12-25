//! Byte-pinned Broca serializer answers, wrapped only at the role RESPONSE boundary.

use crate::llm_runner_consumer::{
    LlmRunnerLineageRunState, LlmRunnerRunResult, LlmRunnerStatusSnapshot,
};
use serde_json::{json, Value};

pub struct Sample {
    pub name: &'static str,
    pub status: &'static [u8],
    pub result: &'static [u8],
    routing_code: Option<&'static str>,
    until_ms: Option<i64>,
}

macro_rules! sample {
    ($name:literal, $routing_code:expr, $until_ms:expr) => {
        Sample {
            name: $name,
            status: include_bytes!(concat!(
                "../../../test-vectors/broca-account-continue-v1/",
                $name,
                ".run.status.json"
            )),
            result: include_bytes!(concat!(
                "../../../test-vectors/broca-account-continue-v1/",
                $name,
                ".run.result.json"
            )),
            routing_code: $routing_code,
            until_ms: $until_ms,
        }
    };
}

pub const SAMPLES: &[Sample] = &[
    sample!("before", None, None),
    sample!(
        "after-hold-with-until",
        Some("no_compatible_account"),
        Some(1_794_457_783_960)
    ),
    sample!(
        "after-hold-without-until",
        Some("no_compatible_account"),
        None
    ),
    sample!("after-refusal", Some("account_pinned"), None),
];

pub fn body(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

pub fn response(bytes: &[u8]) -> Vec<u8> {
    // Broca's serializers return the answer; the role transport adds this envelope.
    [b"{\"result\":".as_slice(), bytes, b"}"].concat()
}

impl Sample {
    pub fn expected_error(&self) -> Value {
        let mut error = json!({
            "class": "transient",
            "message": "the account's usage window is spent",
            "status": 429,
            "provider_code": "account_limit_exhausted",
            "resets_at_ms": 1_900_000_000_000_i64,
            "limit_window": "seven_day"
        });
        if let Some(code) = self.routing_code {
            error["account_continue"] = json!({"routing_code": code});
            if let Some(until) = self.until_ms {
                error["account_continue"]["until_ms"] = json!(until);
                error["retry_after_secs"] = json!(3600.0);
            }
        }
        error
    }

    pub fn assert_status(&self, status: &LlmRunnerStatusSnapshot) {
        assert_eq!(
            status.state,
            Some(LlmRunnerLineageRunState::Error),
            "{}",
            self.name
        );
        assert_eq!(
            status.error.as_ref(),
            Some(&self.expected_error()),
            "{}",
            self.name
        );
    }

    pub fn assert_result(&self, result: &LlmRunnerRunResult) {
        assert_eq!(result.run_id, "r1", "{}", self.name);
        assert_eq!(
            result.state,
            LlmRunnerLineageRunState::Error,
            "{}",
            self.name
        );
        assert_eq!(
            result.error.as_ref(),
            Some(&self.expected_error()),
            "{}",
            self.name
        );
    }
}
