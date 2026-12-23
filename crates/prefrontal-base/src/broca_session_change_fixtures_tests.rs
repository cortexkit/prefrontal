//! Broca's captured serve replies include RPC envelopes; its golden bodies do not.
//! Wrap only the golden bodies so transport tests exercise the normal RPC reader.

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

#[path = "broca_send_fixtures_tests.rs"]
mod send_fixtures;
pub use send_fixtures::{envelope, MISMATCH, SENDS};

pub const BASELINES: &[(&str, &[u8])] = &[
    ("initial", sample!("session.baseline.initial.json")),
    ("pending", sample!("session.baseline.pending.json")),
    ("applied", sample!("session.baseline.applied.json")),
    (
        "applied-effective",
        sample!("session.baseline.applied-effective.json"),
    ),
    (
        "cache.before",
        sample!("send-reply-goldens/session_baseline.cache.json.before"),
    ),
    (
        "cache.after",
        sample!("send-reply-goldens/session_baseline.cache.json.after"),
    ),
    (
        "ready.before",
        sample!("send-reply-goldens/session_baseline.ready.json.before"),
    ),
    (
        "ready.after",
        sample!("send-reply-goldens/session_baseline.ready.json.after"),
    ),
];

pub const DESCRIBE: &[u8] = sample!("role.describe.session_change.json");
pub const REFRESH: &[u8] = sample!("session.refresh.json");
/// Broca 0.3.296's `session.baseline` after an `immediately` refresh applied
/// without a rebuild: the top level keeps the prefix, `effective` names the
/// applied refresh with its own `composition_digest` and `absent_items`.
pub const BASELINE_APPLIED_EFFECTIVE: &[u8] = sample!("session.baseline.applied-effective.json");
pub const REFRESH_POLICY: &[u8] = sample!("session.refresh_policy.json");
pub const FLUSH_PREFIX: &[u8] = sample!("session.flush_prefix.json");

pub fn result(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(&envelope(bytes)).unwrap()
}
