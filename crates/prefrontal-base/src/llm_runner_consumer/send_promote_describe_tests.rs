//! Agent Runner bodies from `test-vectors/runner-describe-send-promote-v1`.
//! Derived controls remove only `send_promote` and `session.promote`.

use super::*;
#[cfg(test)]
use cortexkit_role_llm_runner::describe::{check_describe, RoleDescribe};

const BODIES: [(&str, &[u8]); 3] = [
    (
        "10-role-describe-opencode2.json",
        include_bytes!("../../../../test-vectors/runner-describe-send-promote-v1/10-role-describe-opencode2.json"),
    ),
    (
        "11-role-describe-pi.json",
        include_bytes!("../../../../test-vectors/runner-describe-send-promote-v1/11-role-describe-pi.json"),
    ),
    (
        "12-role-describe-claude-code.json",
        include_bytes!("../../../../test-vectors/runner-describe-send-promote-v1/12-role-describe-claude-code.json"),
    ),
];

pub fn pairs() -> [(&'static str, [Value; 2]); 3] {
    BODIES.map(|(name, bytes)| {
        let after: Value = serde_json::from_slice(bytes).unwrap();
        let mut before = after.clone();
        before["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|group| group != "send_promote");
        for major in before["majors"].as_array_mut().unwrap() {
            major["ops"]
                .as_array_mut()
                .unwrap()
                .retain(|op| op != "session.promote");
        }
        (name, [before, after])
    })
}

pub fn unchanged<T: PartialEq + std::fmt::Debug>(project: impl Fn(&Value) -> T) {
    for (name, [before, after]) in pairs() {
        assert_eq!(project(&before), project(&after), "{name}");
    }
}

pub fn existing_groups(description: &Value) -> Vec<&str> {
    super::broca_fork_answer_tests::existing_groups(description)
        .into_iter()
        .chain(["fork_answer"])
        .filter(|group| *group != "send_promote")
        .collect()
}

#[cfg(test)]
#[test]
fn send_promote_describe_sample_bytes_are_pinned() {
    use sha2::{Digest, Sha256};
    let manifest =
        include_bytes!("../../../../test-vectors/runner-describe-send-promote-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "9fb1c1ac8d07dd502a46291efbe58875ba43bd409f320dd95fcf37cd660e9e73"
    );
    let readme =
        include_bytes!("../../../../test-vectors/runner-describe-send-promote-v1/README.md");
    for (name, bytes) in BODIES.into_iter().chain([("README.md", readme.as_slice())]) {
        let entry = format!("{:x}  {name}", Sha256::digest(bytes));
        assert!(
            std::str::from_utf8(manifest)
                .unwrap()
                .lines()
                .any(|line| line == entry),
            "{name}"
        );
    }
    for (name, [before, after]) in pairs() {
        assert!(!before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("send_promote")));
        assert_eq!(
            after["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|group| *group == "send_promote")
                .count(),
            1,
            "{name}"
        );
        assert_eq!(
            after["majors"][0]["ops"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|op| *op == "session.promote")
                .count(),
            1,
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn send_promote_typed_describe_preserves_delivery_and_host_start() {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    // llm-runner 0.8.58 names the group; the describe readers below must keep
    // reading delivery and host start the same way with it declared.
    assert!(cortexkit_role_llm_runner::capabilities::GROUPS
        .iter()
        .any(|(name, _)| *name == "send_promote"));
    for (name, [before, after]) in pairs() {
        let inspect = |description: &Value| {
            let typed: RoleDescribe = serde_json::from_value(description.clone())
                .unwrap_or_else(|error| panic!("{name} RoleDescribe: {error}"));
            let checked = check_describe(description)
                .unwrap_or_else(|error| panic!("{name} check_describe: {error:?}"));
            assert_eq!(
                serde_json::to_value(&typed).unwrap()["session_capabilities_from"],
                "admission",
                "{name}"
            );
            let modes = [
                Mode::ToolResult,
                Mode::TurnSystem,
                Mode::Steer,
                Mode::IdleStart,
            ]
            .map(|mode| mode.is_declared_by(&checked));
            let host_start = cortexkit_role_llm_runner::host_start::advertises_host_start(&typed);
            (modes, host_start)
        };
        let expected = (
            [true, name.contains("claude-code"), true, true],
            !name.contains("-pi."),
        );
        assert_eq!(inspect(&after), expected, "{name}");
        assert_eq!(inspect(&before), inspect(&after), "{name}");
    }
}

#[cfg(test)]
#[test]
fn send_promote_value_capability_readers_and_send_projections() {
    for (name, [before, after]) in pairs() {
        let mut diffs = Vec::new();
        super::broca_role_describe_0_3_261::compare_pair(
            &mut diffs,
            name,
            &before,
            &after,
            &["send_promote"],
        );
        assert!(diffs.is_empty(), "{name}: {}", diffs.join("\n"));
    }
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
async fn send_promote_consumer_envelope_cache_and_capabilities() {
    for (name, [before, after]) in pairs() {
        let mut projected = Vec::new();
        for description in [&before, &after] {
            let envelope = serde_json::to_vec(&json!({"result": description})).unwrap();
            let _: RoleDescribe = parse_envelope("role.describe", &envelope).unwrap();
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
            let epoch = core.connection_epoch();
            assert_eq!(
                *core.role_description_result(epoch).await.unwrap(),
                *description,
                "{name}"
            );
            assert_eq!(
                *core.role_description_fresh(epoch).await.unwrap(),
                *description,
                "{name}"
            );
            assert_eq!(
                *core.role_description(epoch).await.unwrap(),
                *description,
                "{name}"
            );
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
            let mut groups = core.advertised_groups().await;
            assert_eq!(groups, advertised_groups_of(description));
            groups.retain(|group| group != "send_promote");
            assert_eq!(groups, before["capabilities"].as_array().unwrap().clone());
            projected.push((
                decisions,
                core.plans_advertised().await,
                core.optional_tools_advertised().await,
                core.system_text_default_advertised().await,
                core.tool_upfront_advertised().await,
                core.submit_tool_advertised().await,
                core.step_hooks_advertised().await,
                core.send_delivery_advertised().await,
                core.step_boundary_cancel_advertised().await,
            ));
        }
        assert_eq!(projected[0], projected[1], "{name}");
    }
}
