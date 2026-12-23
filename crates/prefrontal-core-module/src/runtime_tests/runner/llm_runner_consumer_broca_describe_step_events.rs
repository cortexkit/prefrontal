use crate::llm_runner_consumer::{
    account_routing, mode3_capability_advertised, send_delivery, send_policy, LlmRunnerConsumer,
};
use cortexkit_role_llm_runner::describe::{check_describe, RoleDescribe};
use serde_json::{json, Value};

pub(crate) const BEFORE: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-describe-step-events-v1/before-role-describe.json"
);
pub(crate) const AFTER: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-describe-step-events-v1/after-role-describe.json"
);

pub(crate) fn pair() -> [Value; 2] {
    [BEFORE, AFTER].map(|bytes| serde_json::from_slice(bytes).unwrap())
}

#[test]
fn step_events_captures_have_only_the_announced_additions() {
    use sha2::{Digest, Sha256};
    for (bytes, digest) in [
        (
            BEFORE,
            "b7ab050d2afb45fd99b94af8d8c9d8ad0b2b409ed37f8703de6f65cf671dd8e8",
        ),
        (
            AFTER,
            "2b0c12edf930a42f049665f1ab6f3c84d1c913a5a7beb5e5247a5f798107df85",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest);
    }
    let [before, mut after] = pair();
    assert!(before.get("step_events").is_none());
    assert_eq!(
        after.as_object_mut().unwrap().remove("step_events"),
        Some(json!({"granularity": "per_attempt", "history_key": "step_ref"}))
    );
    let groups = after["capabilities"].as_array_mut().unwrap();
    assert_eq!(
        groups
            .iter()
            .filter(|group| *group == "step_events")
            .count(),
        1
    );
    groups.retain(|group| group != "step_events");
    assert_eq!(before, after);
}

#[test]
fn step_events_typed_describe_and_head_admission() {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    let [before, after] = pair();
    let inspect = |description: &Value| {
        let typed: RoleDescribe = serde_json::from_value(description.clone())
            .unwrap_or_else(|error| panic!("RoleDescribe decode: {error}"));
        let checked =
            check_describe(description).unwrap_or_else(|error| panic!("check_describe: {error:?}"));
        crate::runner_head_runtime::check_runner_head_describe("broca", Ok(description.clone()))
            .unwrap();
        (
            cortexkit_role_llm_runner::host_start::advertises_host_start(&typed),
            [
                Mode::ToolResult,
                Mode::TurnSystem,
                Mode::Steer,
                Mode::IdleStart,
            ]
            .map(|mode| mode.is_declared_by(&checked)),
        )
    };
    assert_eq!(inspect(&before), (false, [true; 4]));
    assert_eq!(inspect(&before), inspect(&after));
}

#[test]
fn step_events_value_capability_readers_and_send_projections() {
    let [before, after] = pair();
    let mut diffs = Vec::new();
    crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
        &mut diffs,
        "Broca step_events",
        &before,
        &after,
        &["step_events"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));

    // Adding step_events must not advertise other mode3 or runner-head features,
    // including features absent from both captured descriptions.
    for group in before["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .chain([
            "cache_policy",
            "notice_yield",
            "notice_keep",
            "call_yield",
            "tag_read",
            "harness.host_start",
            "adopt",
            "refresh_relaunch",
            "plan_notes",
            "service_tier",
            "user_commands",
            "tool_upfront",
            "app_readers",
            "session_retention",
        ])
    {
        assert_eq!(
            mode3_capability_advertised(&before, group),
            mode3_capability_advertised(&after, group),
            "mode3 {group}"
        );
        assert_eq!(
            crate::runner_head::declares_group(&before, group),
            crate::runner_head::declares_group(&after, group),
            "head {group}"
        );
    }
    use crate::fetch_plan::admission;
    for reader in [
        admission::describe_advertises_system_text_default,
        admission::describe_advertises_tool_upfront,
        admission::describe_advertises_app_readers,
        admission::describe_advertises_sender_succession,
    ] {
        assert_eq!(reader(&before), reader(&after));
    }
    for opens in [false, true] {
        for seed in [
            json!({"session":"s", "prompt":"hello", "cache":"5m", "keep_warm":true}),
            json!({"session":"s", "prompt":"hello", "plan":{"cache":"5m"}}),
        ] {
            let project = |description: &Value| {
                let mut request = seed.clone();
                crate::cache_policy::project_send(
                    &mut request,
                    Some(description),
                    opens,
                    cortexkit_role_llm_runner::cache::Cache::new(),
                );
                request
            };
            assert_eq!(project(&before), project(&after), "cache opens={opens}");
            assert!(project(&after).pointer("/plan/cache").is_none());
        }
    }
    for group in ["h", "r"] {
        for keep in [false, true] {
            let request = json!({
                "session":"s", "prompt":"hello", "model":{"provider":"p","model":"m"},
                "_core_inbox_delivery":group, "_core_inbox_keep":keep,
                "core_worker_notice_urgent":true,
            });
            let projected = crate::runner_head::core_send_request(request.clone(), &after);
            assert_eq!(
                crate::runner_head::core_send_request(request, &before),
                projected
            );
            assert!(projected.get("yield").is_none());
            assert!(projected.get("keep").is_none());
            assert!(projected.get("model").is_none());
        }
    }
}

#[test]
fn step_events_account_ownership_and_substrate_policy() {
    let [before, after] = pair();
    for follows in [None, Some(false), Some(true)] {
        let ownership = |description: &Value| {
            account_routing::AccountOwnership::from_sources(
                "broca".into(),
                Some(description),
                follows,
            )
        };
        assert_eq!(ownership(&before), ownership(&after));
        assert!(ownership(&after).admission_reports);
        for method in ["apikey", "oauth", "chatgpt", "unknown"] {
            let request = json!({
                "session":"s", "prompt":"hello", "auth":{"method":method,"account":"a"},
                "account_route":{"provider":"p","model":"m"}, "route_decision_id":"d",
                "service_tier":"priority",
            });
            let project = |description: &Value| {
                let owner = ownership(description);
                let mut frozen_description = Some(description.clone());
                owner.project_description(&mut frozen_description);
                let mut params = request.clone();
                LlmRunnerConsumer::project_send_capabilities(
                    "s",
                    &mut params,
                    frozen_description,
                    true,
                )
                .unwrap();
                (
                    owner.routes_method(method),
                    owner.reports_admissions_for(&params),
                    params,
                )
            };
            assert_eq!(
                project(&before),
                project(&after),
                "method={method} follows={follows:?}"
            );
            assert!(project(&after).2.get("service_tier").is_none());
        }
    }
    use prefrontal_core::manager::WorkerSubstrate;
    for substrate in [
        WorkerSubstrate::Broca,
        WorkerSubstrate::Pi,
        WorkerSubstrate::ThalamusOpencode,
    ] {
        for admitting in [false, true] {
            let project = |description: &Value| {
                let mut request = json!({
                    "send_id":"s", "prompt":"hello", "model":{"provider":"p","model":"m"},
                    "tools":[], "stop_when":{"max_steps":2}, "directives":["wake"],
                    "structured_output":{"mode":"final_text","schema":{"type":"object"}},
                    "plan":{"tool_items":[], "system_text_items":[], "interactive":true},
                });
                let dropped = send_policy::apply_substrate_send_policy(
                    &mut request,
                    substrate,
                    Some(description),
                    admitting,
                )
                .unwrap();
                (dropped, request)
            };
            assert_eq!(
                project(&before),
                project(&after),
                "{substrate:?} admitting={admitting}"
            );
        }
    }
}

#[test]
fn step_events_frozen_substrate_admission_policy() {
    use prefrontal_core::manager::WorkerSubstrate;
    let [before, after] = pair();
    for admitting in [false, true] {
        let prepare = |description: &Value| {
            let mut request = json!({
                "send_id":"s", "prompt":"hello", "tools":[], "stop_when":{"max_steps":2},
                "model":{"provider":"p","model":"m"},
                "plan":{"tool_items":[], "system_text_items":[]},
            });
            send_policy::prepare_substrate_send_policy(
                &mut request,
                WorkerSubstrate::Pi,
                Some(description),
                admitting,
            )
            .unwrap();
            request
        };
        let old = prepare(&before);
        let mut new = prepare(&after);
        let groups = new["core_non_broca_send_policy"]["description"]["capabilities"]
            .as_array_mut()
            .unwrap();
        assert!(groups.contains(&json!("step_events")));
        groups.retain(|group| group != "step_events");
        assert_eq!(old, new, "frozen parameters admitting={admitting}");
    }
}

#[tokio::test]
async fn step_events_tag_read_attestation_admission() {
    use crate::attestation::{TagReadPort, TagReadReply, TagReadRequest};
    struct NoTagRead(Value);
    #[async_trait::async_trait]
    impl TagReadPort for NoTagRead {
        fn description(&self) -> &Value {
            &self.0
        }
        fn plan(&self) -> &Value {
            panic!("unsupported tag reads must not inspect a plan")
        }
        async fn read_tag(
            &self,
            _: TagReadRequest,
        ) -> Result<TagReadReply, subc_protocol::ErrorBody> {
            panic!("unsupported tag reads must not call the runner")
        }
    }
    for description in pair() {
        assert!(!crate::attestation::declares_tag_read(&description));
        let error = crate::attestation::resolve_tag(1, Some("call"), Some(&NoTagRead(description)))
            .await
            .unwrap_err();
        assert_eq!(error.code, "attest_tag_read_unsupported");
    }
}

#[test]
fn step_events_fetch_plan_items_and_model_selection() {
    use crate::fetch_plan::plan::*;
    let [before, after] = pair();
    let model = crate::runner_head::ModelRef {
        provider: "p".into(),
        model: "m".into(),
        variant: None,
        service_tier: None,
    };
    let manifests = Manifests {
        core: vec![ComposedTool::new("notify", &["core.notify"])],
        aft: Some(vec![ComposedTool::new("read", &["file.read"])]),
        ..Default::default()
    };
    for kind in [
        SessionKind::Head,
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
        SessionKind::Reader,
    ] {
        let compose = |description: &Value| {
            let caps = crate::runner_head_runtime::runner_capabilities(description);
            assert_eq!(caps.step_hooks, StepHooks::ALL);
            let mut spec = session_spec(
                kind,
                PlanItem::new("core", "head", json!({})),
                &manifests,
                caps,
            );
            spec.tool_items[0].item.optional = true;
            spec.step_transform_items.push(StepItem {
                item: PlanItem::new("transform", "default", json!({})),
                subscriptions: vec![json!({
                    "hook":"pre_user", "ops":["prepend"], "on_unavailable":"pass", "budget_ms":100,
                })],
            });
            let mut plan = build_plan(&spec).unwrap();
            crate::runner_head::select_plan_model(&mut plan, description, &model).unwrap();
            assert!(!plan.value["tool_items"].as_array().unwrap().is_empty());
            assert!(!plan.value["step_transform_items"]
                .as_array()
                .unwrap()
                .is_empty());
            assert_eq!(plan.value["model"], model.selection());
            (caps, plan.value, plan.identity)
        };
        assert_eq!(compose(&before), compose(&after), "{kind:?}");
    }
}

#[tokio::test]
async fn step_events_consumer_describe_transport_caches_and_gates() {
    let [before, after] = pair();
    let old =
        crate::llm_runner_consumer::broca_generation_tests::consumer_with_description(b"", BEFORE);
    let new =
        crate::llm_runner_consumer::broca_generation_tests::consumer_with_description(b"", AFTER);
    for (consumer, expected) in [(&old, &before), (&new, &after)] {
        let epoch = consumer.connection_epoch();
        assert!(consumer.cached_role_description().is_none());
        assert_eq!(consumer.read_role_description().await.unwrap(), *expected);
        assert_eq!(
            *consumer.role_description_result(epoch).await.unwrap(),
            *expected
        );
        assert_eq!(*consumer.cached_role_description().unwrap(), *expected);
        assert_eq!(
            *consumer.role_description_fresh(epoch).await.unwrap(),
            *expected
        );
        assert_eq!(*consumer.role_description(epoch).await.unwrap(), *expected);
        consumer.require_plans_admission().await.unwrap();
    }
    assert_eq!(old.apikey_ownership().await, new.apikey_ownership().await);
    assert_eq!(old.plans_advertised().await, new.plans_advertised().await);
    assert_eq!(
        old.optional_tools_advertised().await,
        new.optional_tools_advertised().await
    );
    assert_eq!(
        old.system_text_default_advertised().await,
        new.system_text_default_advertised().await
    );
    assert_eq!(
        old.tool_upfront_advertised().await,
        new.tool_upfront_advertised().await
    );
    assert_eq!(
        old.submit_tool_advertised().await,
        new.submit_tool_advertised().await
    );
    assert_eq!(
        old.step_hooks_advertised().await,
        new.step_hooks_advertised().await
    );
    assert_eq!(
        old.send_delivery_advertised().await,
        new.send_delivery_advertised().await
    );
    assert_eq!(
        old.step_boundary_cancel_advertised().await,
        new.step_boundary_cancel_advertised().await
    );
    for group in [
        "cache_policy",
        "notice_yield",
        "notice_keep",
        "tag_read",
        "admission_reports",
        "head_selection",
        "session_change",
        "send_status",
        "held_calls",
    ] {
        assert_eq!(
            old.mode3_feature_advertised(group).await,
            new.mode3_feature_advertised(group).await,
            "{group}"
        );
    }
    for method in ["apikey", "oauth", "chatgpt", "unknown"] {
        assert_eq!(
            old.routes_account_method(method).await,
            new.routes_account_method(method).await
        );
    }
    let mut new_groups = new.advertised_groups().await;
    new_groups.retain(|group| group != "step_events");
    assert_eq!(old.advertised_groups().await, new_groups);

    let cache = send_delivery::RoleDescribeCacheCell::default();
    assert_eq!(
        *cache
            .description_result(1, || async { Ok(before.clone()) })
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        *cache
            .description_result(1, || async { panic!("fresh cache must not probe") })
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        *cache
            .refresh_result(1, || async { Ok(after.clone()) })
            .await
            .unwrap(),
        after
    );
    assert_eq!(*cache.cached(1).unwrap(), after);
    assert!(cache.cached(2).is_none());
}
