use crate::fetch_plan::plan::build_plan;
use crate::fetch_plan::plan::head_persona_item;
use crate::fetch_plan::plan::worker_role_item;
use crate::fetch_plan::plan::PlanError;
use crate::fetch_plan::plan::PlanSpec;
use crate::fetch_plan::plan::RunnerCapabilities;
use crate::fetch_plan::plan::SessionKind;
use crate::fetch_plan::preflight::Preflighter;
use crate::fetch_plan::production::HeadCompaction;
use crate::runtime_tests::others::fetch_plan::opus;
use crate::runtime_tests::others::fetch_plan::FakeProviders;
use crate::runtime_tests::others::fetch_plan::MAGIC_CONTEXT_PROVIDER;
use crate::runtime_tests::others::fetch_plan_compaction::context_modules;
use crate::runtime_tests::others::fetch_plan_compaction::magic_context_preflighter;
use crate::runtime_tests::others::fetch_plan_compaction::replacement_context_preflighter;
use crate::runtime_tests::others::fetch_plan_compaction::MagicContextPort;
use crate::runtime_tests::others::fetch_plan_compaction::TEST_BENCHMARKED_RUNNER;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

async fn compose_upfront(
    preflighter: &Preflighter<MagicContextPort>,
    provider: &str,
    kind: SessionKind,
    compacting: bool,
    declared: bool,
) -> PlanSpec {
    let description = json!({
        "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}],
        "capabilities": if declared { vec!["plans", "tool_upfront"] } else { vec!["plans"] },
    });
    let capabilities = RunnerCapabilities {
        declares_compaction: true,
        declares_tool_upfront: crate::fetch_plan::admission::describe_advertises_tool_upfront(
            &description,
        ),
        ..Default::default()
    };
    assert_eq!(capabilities.declares_tool_upfront, declared);
    let benchmarked = [(TEST_BENCHMARKED_RUNNER, provider)];
    crate::fetch_plan::production::compose_session_with_worker_params(
        TEST_BENCHMARKED_RUNNER,
        preflighter,
        &context_modules(&[provider]),
        Path::new("/project"),
        kind,
        if kind == SessionKind::Head {
            head_persona_item(&opus())
        } else {
            worker_role_item("mason")
        },
        capabilities,
        false,
        None,
        compacting,
        compacting.then_some(HeadCompaction {
            runner_module: TEST_BENCHMARKED_RUNNER,
            benchmarked: &benchmarked,
        }),
    )
    .await
    .unwrap()
}

fn check_upfront_items(spec: &PlanSpec, plan: &Value) {
    // The contract's whole-plan check walks core's `tool_items` itself.
    cortexkit_role_llm_runner::upfront::check_plan(
        plan,
        spec.runner_capabilities.declares_tool_upfront,
    )
    .unwrap();
    for (item, wire) in spec
        .tool_items
        .iter()
        .zip(plan["tool_items"].as_array().unwrap())
    {
        if let Some(names) = wire.get("upfront") {
            let names: Vec<String> = serde_json::from_value(names.clone()).unwrap();
            assert_eq!(
                cortexkit_role_llm_runner::upfront::resolve(
                    &item.item.provider,
                    &names,
                    item.tools.iter().map(|tool| tool.name.as_str()),
                )
                .unwrap(),
                names,
            );
        }
    }
    for list in ["system_text_items", "step_transform_items"] {
        assert!(plan[list]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item.get("upfront").is_none()));
    }
    assert!(plan["compaction_item"].get("upfront").is_none());
}

#[tokio::test]
async fn tool_upfront_is_gated_and_tracks_only_composed_context_tools() {
    for provider in [MAGIC_CONTEXT_PROVIDER, "replacement-context"] {
        let (preflighter, requests) = if provider == MAGIC_CONTEXT_PROVIDER {
            magic_context_preflighter(true, false)
        } else {
            replacement_context_preflighter()
        };
        for compacting in [false, true] {
            let plain_spec =
                compose_upfront(&preflighter, provider, SessionKind::Head, compacting, false).await;
            let plain = build_plan(&plain_spec).unwrap();
            assert!(plain_spec.tool_upfront.is_empty());
            assert!(!plain.value.to_string().contains("upfront"));
            check_upfront_items(&plain_spec, &plain.value);

            let spec =
                compose_upfront(&preflighter, provider, SessionKind::Head, compacting, true).await;
            let built = build_plan(&spec).unwrap();
            // Every context tool the provider composed for this head, in its order.
            let expected = json!(spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == provider)
                .unwrap()
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>());
            assert_eq!(
                expected.as_array().unwrap().len(),
                if compacting { 5 } else { 3 }
            );
            for item in built.value["tool_items"].as_array().unwrap() {
                if item["provider"] == provider {
                    assert_eq!(item["upfront"], expected);
                } else {
                    assert!(item.get("upfront").is_none());
                }
            }
            let composition = built.value["composition"]["providers"].as_array().unwrap();
            assert_eq!(
                composition
                    .iter()
                    .find(|item| item["provider"] == provider)
                    .unwrap()["upfront"],
                expected
            );
            check_upfront_items(&spec, &built.value);
            assert_eq!(
                built.tool_names, plain.tool_names,
                "display hints do not grant tools"
            );
            assert_ne!(built.identity, plain.identity);
            assert_ne!(built.composition_digest, plain.composition_digest);

            let mut without_hint = spec.clone();
            without_hint.tool_upfront.clear();
            let without_hint = build_plan(&without_hint).unwrap();
            assert_eq!(
                serde_json::to_vec(&without_hint.value).unwrap(),
                serde_json::to_vec(&plain.value).unwrap()
            );

            let mut reordered = spec.clone();
            reordered.tool_upfront.get_mut(provider).unwrap().reverse();
            let reordered = build_plan(&reordered).unwrap();
            assert_ne!(built.identity, reordered.identity);
            assert_ne!(built.composition_digest, reordered.composition_digest);
        }
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| !request.to_string().contains("upfront")));
    }
}

#[tokio::test]
async fn tool_upfront_never_marks_workers_even_when_the_runner_declares_it() {
    let (preflighter, _) = magic_context_preflighter(true, false);
    for kind in [
        SessionKind::Worker,
        SessionKind::Reader,
        SessionKind::ReadOnlyWorker,
    ] {
        for compacting in [false, true] {
            let spec =
                compose_upfront(&preflighter, MAGIC_CONTEXT_PROVIDER, kind, compacting, true).await;
            let built = build_plan(&spec).unwrap();
            assert!(spec.tool_upfront.is_empty());
            assert!(!built.value.to_string().contains("upfront"));
            check_upfront_items(&spec, &built.value);
        }
    }
}

/// Core marks every tool the context provider composed for the head, under
/// whatever names that provider gives them; it keeps no list of tool names.
#[tokio::test]
async fn tool_upfront_marks_every_composed_context_tool_by_provider_names() {
    for offered in [
        vec!["ctx_note", "other_context_tool", "ctx_search"],
        vec!["other_context_tool"],
    ] {
        let fake = Arc::new(FakeProviders::default());
        fake.serve("aft", vec!["read"]);
        let offered_count = offered.len();
        fake.serve("replacement-context", offered);
        let spec = crate::fetch_plan::production::compose_session(
            "broca",
            &crate::runtime_tests::others::fetch_plan::preflighter(&fake),
            &context_modules(&["replacement-context"]),
            Path::new("/project"),
            SessionKind::Head,
            head_persona_item(&opus()),
            RunnerCapabilities {
                declares_tool_upfront: true,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
        let built = build_plan(&spec).unwrap();
        let item = built.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "replacement-context")
            .unwrap();
        let composed: Vec<&str> = spec
            .tool_items
            .iter()
            .find(|item| item.item.provider == "replacement-context")
            .unwrap()
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        assert_eq!(composed.len(), offered_count);
        assert_eq!(item["upfront"], json!(composed));
        check_upfront_items(&spec, &built.value);
    }
    // An empty list is never sent.
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    fake.serve("replacement-context", vec!["ctx_note"]);
    let spec = crate::fetch_plan::production::compose_session(
        "broca",
        &crate::runtime_tests::others::fetch_plan::preflighter(&fake),
        &context_modules(&["replacement-context"]),
        Path::new("/project"),
        SessionKind::Head,
        head_persona_item(&opus()),
        RunnerCapabilities {
            declares_tool_upfront: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    let mut empty = spec.clone();
    empty
        .tool_upfront
        .insert("replacement-context".into(), vec![]);
    let mut none = spec;
    none.tool_upfront.clear();
    assert_eq!(
        build_plan(&empty).unwrap().value,
        build_plan(&none).unwrap().value
    );
}

#[tokio::test]
async fn tool_upfront_contract_rejects_undeclared_and_stale_hints() {
    let (preflighter, _) = magic_context_preflighter(true, false);
    let spec = compose_upfront(
        &preflighter,
        MAGIC_CONTEXT_PROVIDER,
        SessionKind::Head,
        false,
        true,
    )
    .await;
    let mut undeclared = spec.clone();
    undeclared.runner_capabilities.declares_tool_upfront = false;
    assert_eq!(
        build_plan(&undeclared).unwrap_err(),
        PlanError::Mode3Field("upfront")
    );
    let mut stale = spec;
    stale
        .tool_upfront
        .insert(MAGIC_CONTEXT_PROVIDER.into(), vec!["ctx_reduce".into()]);
    assert_eq!(
        build_plan(&stale).unwrap_err(),
        PlanError::Mode3Field("upfront")
    );
}
