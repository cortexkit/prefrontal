//! Broca's description of itself before and after it announced step events.

use serde_json::Value;

pub const BEFORE: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-describe-step-events-v1/before-role-describe.json"
);

pub const AFTER: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-describe-step-events-v1/after-role-describe.json"
);

pub fn pair() -> [Value; 2] {
    [BEFORE, AFTER].map(|bytes| serde_json::from_slice(bytes).unwrap())
}
