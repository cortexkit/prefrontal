use crate::fetch_plan::plan::{RunnerCapabilities, SessionKind, CORE_PROVIDER};
use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
use crate::fetch_plan::production::tests::{CodemodePlanPort, ManagedReadOnlyPort};
use crate::fetch_plan::production::*;
use serde_json::json;
use std::path::Path;
use std::sync::Arc;

#[tokio::test]
async fn a_probe_plan_drops_the_codemode_guidance_with_the_codemode_tool() {
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        CodemodePlanPort { filtering: true },
        "machine",
    );
    let mut modules = ["repository", "replaceable-program-provider"]
        .map(|module| crate::fetch_plan::capability::module_fixture(module, &json!({"tools":[]})));
    modules[1]["capabilities"]["provides"] = json!([
        "tool-provider/v1",
        cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT
    ]);
    let mut spec = compose_session(
        "head-runner",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        crate::fetch_plan::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities {
            declares_optional_tools: true,
            declares_system_text_default: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    let provider = "replaceable-program-provider";
    assert!(spec
        .system_text_items
        .iter()
        .any(|item| item.provider == provider));
    crate::scenario::confine_plan(&mut spec);
    assert!(spec
        .tool_items
        .iter()
        .all(|item| item.item.provider != provider));
    assert!(
        spec.system_text_items
            .iter()
            .all(|item| item.provider != provider),
        "a probe keeps no guidance for a tool it lost"
    );
    assert!(spec
        .system_text_items
        .iter()
        .any(|item| item.provider == CORE_PROVIDER));
    let plan = crate::fetch_plan::plan::build_plan(&spec).unwrap();
    assert!(plan.value["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry["provider"] != provider));
}

#[tokio::test]
async fn scenario_probe_head_reader_plan_keeps_core_tools_and_compaction() {
    let modules = vec![crate::fetch_plan::capability::module_fixture(
        "repository",
        &json!({"tools":[
            {"name":"read","capabilities":["code.read/v1"]},{"name":"edit","capabilities":["code.edit/v1"]}
        ]}),
    )];
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ManagedReadOnlyPort,
        "machine",
    )
    .with_read_only_repository(true);
    let mut spec = compose_session(
        "thalamus-harness",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        crate::fetch_plan::plan::PlanItem::new(CORE_PROVIDER, "head", json!({})),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap();
    let repository = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "repository")
        .unwrap();
    assert_eq!(repository.item.preset.as_deref(), Some("reader"));
    assert_eq!(
        repository
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["read"]
    );
    assert_eq!(spec.system_text_items[0].preset.as_deref(), Some("head"));
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&[]);
    crate::runner_head_tools::use_runner_head_tools(&mut spec, &[], &served, true).unwrap();
    spec.runner_capabilities.declares_compaction = true;
    spec.compaction_item = Some(crate::fetch_plan::plan::PlanItem::new(
        "magic-context",
        "head",
        json!({}),
    ));
    let compaction = spec.compaction_item.clone();
    crate::scenario::confine_plan(&mut spec);
    assert_eq!(spec.compaction_item, compaction);
    let core = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == CORE_PROVIDER)
        .unwrap();
    for name in ["work", "ask", "notify", "peer_send", "room", "review"] {
        assert!(core.tools.iter().any(|tool| tool.name == name), "{name}");
    }
    assert!(core
        .tools
        .iter()
        .all(|tool| !matches!(tool.name.as_str(), "browser_use" | "computer_use")));
    assert_eq!(
        core.item.params["exclude"],
        json!(["browser_use", "computer_use"])
    );
    assert_eq!(core.item.preset.as_deref(), Some("runner_head"));
    crate::fetch_plan::plan::build_plan(&spec).unwrap();
}
