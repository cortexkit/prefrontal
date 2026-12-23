//! Broca's serializer bodies, wrapped only by the test transport's RPC envelope.

use super::*;
#[cfg(test)]
use cortexkit_role_llm_runner::describe::{check_describe, RoleDescribe};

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

#[cfg(test)]
#[test]
fn fork_answer_describe_samples_have_only_the_announced_delta() {
    use sha2::{Digest, Sha256};
    let manifest = include_bytes!("../../../../test-vectors/broca-fork-answer-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "c8a151e6e8c949d23bdc2815a1de648fdf853dd2c9bbf08ef0da67069bd49814"
    );
    for (path, bytes) in [
        ("role-describe-before.json", BEFORE),
        ("role-describe-after.json", AFTER),
        ("role-describe-service-tier-before.json", TIER_BEFORE),
        ("role-describe-service-tier-after.json", TIER_AFTER),
    ] {
        let entry = format!("{:x}  ./role-describe/{path}", Sha256::digest(bytes));
        assert!(
            std::str::from_utf8(manifest)
                .unwrap()
                .lines()
                .any(|line| line == entry),
            "{path}"
        );
    }
    for (name, [before, mut after]) in pairs() {
        assert_eq!(
            after.as_object_mut().unwrap().remove("fork_idle_s"),
            Some(json!(600)),
            "{name}"
        );
        let groups = after["capabilities"].as_array_mut().unwrap();
        assert_eq!(
            groups
                .iter()
                .filter(|group| *group == "fork_answer")
                .count(),
            1
        );
        groups.retain(|group| group != "fork_answer");
        let ops = after["majors"][0]["ops"].as_array_mut().unwrap();
        let fork_ops = [
            "session.fork_prepare",
            "session.fork_ask",
            "session.fork_end",
        ];
        assert_eq!(
            ops.iter()
                .filter(|op| fork_ops.iter().any(|name| *op == name))
                .cloned()
                .collect::<Vec<_>>(),
            json!(fork_ops).as_array().unwrap().clone()
        );
        ops.retain(|op| !fork_ops.iter().any(|name| op == name));
        assert_eq!(before, after, "{name}");
    }
}

#[cfg(test)]
#[test]
fn fork_answer_typed_describe_preserves_delivery_and_host_start() {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    unchanged(|description| {
        let typed: RoleDescribe = serde_json::from_value(description.clone()).unwrap();
        let checked = check_describe(description).unwrap();
        let modes = [
            Mode::ToolResult,
            Mode::TurnSystem,
            Mode::Steer,
            Mode::IdleStart,
        ]
        .map(|mode| mode.is_declared_by(&checked));
        assert_eq!(modes, [true; 4]);
        let host_start = cortexkit_role_llm_runner::host_start::advertises_host_start(&typed);
        assert!(!host_start);
        (modes, host_start)
    });
}

#[cfg(test)]
struct Describe(Value);

#[cfg(test)]
impl RawCallTransport for Describe {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["method"],
            "role.describe"
        );
        let envelope = serde_json::to_vec(&json!({"result": self.0})).unwrap();
        Box::pin(async move { Ok(envelope) })
    }
}

#[cfg(test)]
#[tokio::test]
async fn fork_answer_consumer_envelope_cache_and_capabilities() {
    for (name, [before, after]) in pairs() {
        let mut projected = Vec::new();
        for description in [&before, &after] {
            let envelope = serde_json::to_vec(&json!({"result": description})).unwrap();
            let typed: RoleDescribe = parse_envelope("role.describe", &envelope).unwrap();
            assert_eq!(
                typed.capabilities,
                serde_json::from_value::<RoleDescribe>(description.clone())
                    .unwrap()
                    .capabilities
            );
            let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                Describe(description.clone()),
            ));
            assert_eq!(
                core.read_role_description().await.unwrap(),
                *description,
                "{name}"
            );
            core.prepare_inbox_capabilities().await.unwrap();
            assert_eq!(core.cached_role_description().as_deref(), Some(description));
            core.require_plans_admission().await.unwrap();
            let mut decisions = Vec::new();
            for group in existing_groups(&before) {
                let advertised = core.mode3_feature_advertised(group).await;
                assert_eq!(
                    advertised,
                    mode3_capability_advertised(description, group),
                    "{name} {group}"
                );
                decisions.push(advertised);
            }
            // Raw group enumeration may grow; decisions for existing groups must not.
            let mut groups = core.advertised_groups().await;
            assert_eq!(groups, advertised_groups_of(description));
            groups.retain(|group| group != "fork_answer");
            assert_eq!(groups, before["capabilities"].as_array().unwrap().clone());
            projected.push((
                decisions,
                core.plans_advertised().await,
                core.optional_tools_advertised().await,
                core.system_text_default_advertised().await,
                core.tool_upfront_advertised().await,
                core.submit_tool_advertised().await,
                core.step_hooks_advertised().await,
            ));
        }
        assert_eq!(projected[0], projected[1], "{name}");
        let mut diffs = Vec::new();
        super::broca_role_describe_0_3_261::compare_pair(
            &mut diffs,
            name,
            &before,
            &after,
            &["fork_answer"],
        );
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    }
}
