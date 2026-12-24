//! Thalamus `role.describe` bodies with the `retract_own_send` group
//! (`test-vectors/thalamus-describe-retract-1208`).
//! The group is additive: the previous answer is the same body without it, and
//! no op changes (the group reuses `session.retract`).

use super::*;
#[cfg(test)]
use cortexkit_role_llm_runner::describe::{check_describe, RoleDescribe};

const BODIES: [(&str, &[u8]); 3] = [
    (
        "opencode2.json",
        include_bytes!("../../../../test-vectors/thalamus-describe-retract-1208/opencode2.json"),
    ),
    (
        "pi.json",
        include_bytes!("../../../../test-vectors/thalamus-describe-retract-1208/pi.json"),
    ),
    (
        "claude-code.json",
        include_bytes!("../../../../test-vectors/thalamus-describe-retract-1208/claude-code.json"),
    ),
];

pub fn pairs() -> [(&'static str, [Value; 2]); 3] {
    BODIES.map(|(name, bytes)| {
        let after: Value = serde_json::from_slice(bytes).unwrap();
        let mut before = after.clone();
        before["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|group| group != "retract_own_send");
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
        .chain(["fork_answer", "send_promote"])
        .filter(|group| *group != "retract_own_send")
        .collect()
}

#[cfg(test)]
#[test]
fn thalamus_describe_retract_sample_bytes_are_pinned() {
    use sha2::{Digest, Sha256};
    let manifest =
        include_bytes!("../../../../test-vectors/thalamus-describe-retract-1208/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "229a064b4f8db9be51a1c81dd7d1a45e1f53c734f43efca6d5b6cefcf4761c34"
    );
    for (name, bytes) in BODIES {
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
        assert!(
            !before["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("retract_own_send")),
            "{name}"
        );
        assert_eq!(
            after["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|group| *group == "retract_own_send")
                .count(),
            1,
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn thalamus_describe_retract_typed_describe_decodes() {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    // llm-runner §9.2 names the group; the describe readers below must keep
    // reading delivery and host start the same way with it declared.
    assert!(cortexkit_role_llm_runner::capabilities::GROUPS
        .iter()
        .any(|(name, _)| *name == "retract_own_send"));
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
        assert_eq!(
            inspect(&after),
            ([true, true, true, true], !name.contains("pi")),
            "{name}"
        );
        assert_eq!(inspect(&before), inspect(&after), "{name}");
    }
}

#[cfg(test)]
#[test]
fn thalamus_describe_retract_value_capability_readers() {
    for (name, [before, after]) in pairs() {
        let mut diffs = Vec::new();
        super::broca_role_describe_0_3_261::compare_pair(
            &mut diffs,
            name,
            &before,
            &after,
            &["retract_own_send"],
        );
        assert!(diffs.is_empty(), "{name}: {}", diffs.join("\n"));
    }
}

#[cfg(test)]
#[test]
fn thalamus_describe_retract_plan_cache_account_delivery_readers() {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    for (name, [before, after]) in pairs() {
        // Runner capability checks: the generic predicates read every group
        // the same apart from the added one, which only the new answer has.
        for group in [
            "plan_view",
            "retract",
            "cache_policy",
            "delivery_order",
            "steer",
            "admission_reports",
            "routed_accounts",
            "account_route",
        ] {
            assert_eq!(
                mode3_capability_advertised(&before, group),
                mode3_capability_advertised(&after, group),
                "{name} {group}"
            );
            assert_eq!(
                crate::runner_head::declares_group(&before, group),
                crate::runner_head::declares_group(&after, group),
                "{name} {group}"
            );
        }
        assert!(
            !mode3_capability_advertised(&before, "retract_own_send"),
            "{name}"
        );
        assert!(
            mode3_capability_advertised(&after, "retract_own_send"),
            "{name}"
        );
        assert!(
            !crate::runner_head::declares_group(&before, "retract_own_send"),
            "{name}"
        );
        assert!(
            crate::runner_head::declares_group(&after, "retract_own_send"),
            "{name}"
        );
        // plan_view has no feature-specific core reader (it rides the generic
        // capability checks above); the contract check in the typed test
        // validates its shape, and the declaration itself reads the same.
        assert!(
            crate::runner_head::declares_group(&after, "plan_view"),
            "{name}"
        );
        // cache_policy: no new answer declares it, so the send projection
        // strips a plan cache on both.
        let mut old_request = json!({"plan": {"cache": {"ttl": "long"}}});
        let mut new_request = old_request.clone();
        crate::cache_policy::project_continuation(&mut old_request, Some(&before));
        crate::cache_policy::project_continuation(&mut new_request, Some(&after));
        assert_eq!(old_request, new_request, "{name}");
        assert!(old_request["plan"].get("cache").is_none(), "{name}");
        // Account routing: neither answer routes accounts, so ownership reads
        // the same admission-report declaration on both. Account-limit waits
        // themselves decode from run status and refusals, not the describe.
        assert_eq!(
            super::account_routing::AccountOwnership::from_sources(
                "thalamus".into(),
                Some(&before),
                None
            ),
            super::account_routing::AccountOwnership::from_sources(
                "thalamus".into(),
                Some(&after),
                None
            ),
            "{name}"
        );
        // Delivery: the contract's declared modes read the same with the
        // group added.
        let modes = |description: &Value| {
            let checked = check_describe(description)
                .unwrap_or_else(|error| panic!("{name} check_describe: {error:?}"));
            [
                Mode::ToolResult,
                Mode::TurnSystem,
                Mode::Steer,
                Mode::IdleStart,
            ]
            .map(|mode| mode.is_declared_by(&checked))
        };
        assert_eq!(modes(&before), modes(&after), "{name}");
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
async fn thalamus_describe_retract_consumer_envelope_cache_and_capabilities() {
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
            groups.retain(|group| group != "retract_own_send");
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
