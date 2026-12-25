//! Broca's serializer bodies, wrapped only by the test transport's RPC envelope.

use super::*;

// Source: fork-answer-1112/role-describe/role-describe-before.json.
const BEFORE: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-fork-answer-v1/role-describe/role-describe-before.json"
);
// Source: fork-answer-1112/role-describe/role-describe-after.json.
const AFTER: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-fork-answer-v1/role-describe/role-describe-after.json"
);
// Source: fork-answer-1112/role-describe/role-describe-service-tier-before.json.
const TIER_BEFORE: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-fork-answer-v1/role-describe/role-describe-service-tier-before.json"
);
// Source: fork-answer-1112/role-describe/role-describe-service-tier-after.json.
const TIER_AFTER: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-fork-answer-v1/role-describe/role-describe-service-tier-after.json"
);

pub fn pairs() -> [(&'static str, [Value; 2]); 2] {
    [
        ("default", [BEFORE, AFTER]),
        ("service-tier", [TIER_BEFORE, TIER_AFTER]),
    ]
    .map(|(name, pair)| {
        (
            name,
            pair.map(|bytes| serde_json::from_slice(bytes).unwrap()),
        )
    })
}

pub fn unchanged<T: PartialEq + std::fmt::Debug>(project: impl Fn(&Value) -> T) {
    for (name, [before, after]) in pairs() {
        assert_eq!(project(&before), project(&after), "{name}");
    }
}

pub fn existing_groups(description: &Value) -> Vec<&str> {
    description["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group.as_str().unwrap())
        .chain(
            cortexkit_role_llm_runner::capabilities::GROUPS
                .iter()
                .map(|(name, _)| *name),
        )
        .chain([
            "app_readers",
            "tool_upfront",
            "refresh_relaunch",
            "plan_notes",
            "harness.host_start",
            "unknown_group",
        ])
        .filter(|group| *group != "fork_answer")
        .collect()
}
