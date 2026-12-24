use super::{capability, plan::*, preflight::*, production};

/// The capability providers declared for the catalog filter the tool-provider
/// contract retired; some providers still declare it, and plans must ignore it.
const RETIRED_CATALOG_CAPABILITY_FILTER: &str = "tool-catalog-capability-filter/v1";

const MAGIC_CONTEXT_PROVIDER: &str = "magic-context";
use serde_json::{json, Map, Value};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

// Captured from AFT's passing preset test; provenance is beside the fixture.
const AFT_DEFAULT: &str =
    include_str!("../../../../test-vectors/fetch-plan-v1/providers/aft-default.0.10.4.json");

#[test]
fn captured_aft_default_catalog_lists_role_presets() {
    let manifest =
        manifest_from_answer("aft", &serde_json::from_str(AFT_DEFAULT).unwrap()).unwrap();
    assert_eq!(manifest.presets, ["head", "worker", "reader"]);
}

fn aft_default() -> Value {
    let mut answer: Value = serde_json::from_str(AFT_DEFAULT).unwrap();
    // Keep one captured repository tool so the routing tests do not depend on
    // a user's enabled tools. The captured preset declaration is unchanged.
    answer["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] == "read");
    answer
}

struct Provider {
    default: Value,
    catalogs: std::collections::HashMap<String, Value>,
    requests: Mutex<Vec<(String, Value)>>,
    digest_once: std::sync::atomic::AtomicBool,
}

impl PreflightPort for Arc<Provider> {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.requests
                .lock()
                .unwrap()
                .push((module.into(), request.clone()));
            if self
                .digest_once
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Ok(json!({"generation":1,"catalog_digest":"digest"}));
            }
            let mut answer = self.catalogs.get(module).unwrap_or(&self.default).clone();
            if request.get("preset").is_some() {
                answer.as_object_mut().unwrap().remove("presets");
            }
            Ok(answer)
        })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async {
            Ok(
                json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"synthetic","capabilities":[]}),
            )
        })
    }
}

fn provider(default: Value) -> (Arc<Provider>, Preflighter<Arc<Provider>>) {
    let port = Arc::new(Provider {
        default,
        catalogs: Default::default(),
        requests: Mutex::new(Vec::new()),
        digest_once: std::sync::atomic::AtomicBool::new(false),
    });
    let preflight = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine");
    (port, preflight)
}

async fn worker(preflight: &Preflighter<Arc<Provider>>) -> PlanSpec {
    production::compose_session(
        "broca",
        preflight,
        &[capability::module_fixture("aft", &json!({"tools":[]}))],
        Path::new("/repo"),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn provider_without_presets_gets_no_preset_even_with_repository_reads() {
    for declaration in [None, Some(json!([])), Some(json!(["head", "reader"]))] {
        let mut answer = aft_default();
        answer.as_object_mut().unwrap().remove("presets");
        if let Some(presets) = declaration {
            answer["presets"] = presets;
        }
        let (port, preflight) = provider(answer);
        let plan = build_plan(&worker(&preflight).await).unwrap();
        assert_eq!(
            *port.requests.lock().unwrap(),
            [("aft".into(), json!({"params":{}}))]
        );
        let tool = &plan.value["tool_items"][0];
        assert!(tool.get("preset").is_none(), "{tool}");
        assert_eq!(tool["params"], json!({}));
        assert_eq!(plan.value["system_text_items"][1]["preset"], "worker");
    }
}

#[tokio::test]
async fn digest_only_default_reply_fetches_full_declaration_before_preset_selection() {
    let (port, preflight) = provider(aft_default());
    port.digest_once
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let plan = build_plan(&worker(&preflight).await).unwrap();
    assert_eq!(plan.value["tool_items"][0]["preset"], "worker");
    assert_eq!(
        *port.requests.lock().unwrap(),
        [
            ("aft".into(), json!({"params":{}})),
            ("aft".into(), json!({"params":{}})),
            (
                "aft".into(),
                json!({"preset":"worker","params":{"behavior":"autonomous","scope":"all","tool_descs":"full"}})
            ),
        ]
    );
}

#[tokio::test]
async fn nested_system_text_preset_allows_default_catalog_preset_declaration() {
    let (port, preflight) = provider(aft_default());
    let manifest = preflight
        .text_manifest("aft", Path::new("/repo"), "worker", false)
        .await
        .unwrap();
    assert_eq!(manifest.presets, ["head", "worker", "reader"]);
    assert_eq!(
        *port.requests.lock().unwrap(),
        [(
            "aft".into(),
            json!({"params":{},"system_text":{"preset":"worker","params":{}}})
        )]
    );
}

async fn assert_presetless_provider_keeps_serving_tools(module: &str) {
    // Synthetic tools isolate routing from each provider's installed tool set.
    let answer = json!({"tools":[{"name":"served","capabilities":[]}]});
    for preset in ["head", "worker", "reader"] {
        let (port, preflight) = provider(answer.clone());
        let results = capability::discover(
            &preflight,
            &[capability::module_fixture(module, &answer)],
            Path::new("/repo"),
            preset,
            &Map::from_iter([("scope".into(), json!("all"))]),
            false,
        )
        .await;
        let served = results[0].as_ref().unwrap();
        assert_eq!(served.preset, None);
        assert_eq!(served.manifest.tools[0].name, "served");
        assert_eq!(
            *port.requests.lock().unwrap(),
            [(module.into(), json!({"params":{}}))]
        );
    }
}

#[tokio::test]
async fn cerebellum_without_presets_keeps_serving_tools_without_a_preset() {
    assert_presetless_provider_keeps_serving_tools("cerebellum").await;
}

#[tokio::test]
async fn basal_without_presets_keeps_serving_tools_without_a_preset() {
    assert_presetless_provider_keeps_serving_tools("basal").await;
}

#[tokio::test]
async fn occipital_without_presets_keeps_serving_tools_without_a_preset() {
    assert_presetless_provider_keeps_serving_tools("occipital").await;
}

#[tokio::test]
async fn listed_worker_preset_preserves_scoped_worker_tool_and_text_item_bytes() {
    let (port, preflight) = provider(aft_default());
    let spec = worker(&preflight).await;
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        *port.requests.lock().unwrap(),
        [
            ("aft".into(), json!({"params":{}})),
            (
                "aft".into(),
                json!({"preset":"worker","params":{"behavior":"autonomous","scope":"all","tool_descs":"full"}})
            ),
        ]
    );
    // Broca's unscoped-route guard identifies workers by the tool item's preset.
    // These literal bytes pin the pre-existing worker contract independently of
    // the discovery code and the plan builders used to produce the actual items.
    assert_eq!(prefrontal_core::rfc8785::canonical_json(&plan.value["tool_items"][0]).unwrap().as_bytes(), br#"{"params":{"behavior":"autonomous","scope":"all","tool_descs":"full"},"preset":"worker","provider":"aft"}"#);
    assert_eq!(
        prefrontal_core::rfc8785::canonical_json(&plan.value["system_text_items"][1])
            .unwrap()
            .as_bytes(),
        br#"{"params":{},"preset":"worker","provider":"aft"}"#
    );
    let legacy = session_spec(
        SessionKind::Worker,
        worker_role_item("mason"),
        &Manifests {
            core: production::core_manifest(&[], SessionKind::Worker).unwrap(),
            aft: Some(vec![ComposedTool::new("read", &["code.read/v1"])]),
            ..Default::default()
        },
        RunnerCapabilities::default(),
    );
    let legacy = build_plan(&legacy).unwrap();
    assert_eq!(
        prefrontal_core::rfc8785::canonical_json(&plan.value).unwrap(),
        prefrontal_core::rfc8785::canonical_json(&legacy.value).unwrap()
    );
    assert_eq!(plan.composition_digest, legacy.composition_digest);
}

#[tokio::test]
async fn listed_core_presets_preserve_worker_helpers_and_item_bytes() {
    let (_, preflight) = provider(aft_default());
    let plan = build_plan(&worker(&preflight).await).unwrap();
    let core_item = plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == CORE_PROVIDER)
        .unwrap();
    assert_eq!(
        prefrontal_core::rfc8785::canonical_json(core_item)
            .unwrap()
            .as_bytes(),
        r#"{"params":{"exclude":["web_search"]},"preset":"worker","provider":"prefrontal-core"}"#
            .replace(prefrontal_core::LEGACY_MODULE_ID, CORE_PROVIDER)
            .as_bytes()
    );
    let core_text = plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == CORE_PROVIDER)
        .unwrap();
    assert_eq!(
        prefrontal_core::rfc8785::canonical_json(core_text)
            .unwrap()
            .as_bytes(),
        r#"{"params":{"role":"mason"},"preset":"worker","provider":"prefrontal-core"}"#
            .replace(prefrontal_core::LEGACY_MODULE_ID, CORE_PROVIDER)
            .as_bytes()
    );
    let core = plan.value["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == CORE_PROVIDER)
        .unwrap();
    for name in ["ask", "notify", "knowhow", "sidekick"] {
        assert!(
            core["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == name),
            "worker core catalog lost {name}"
        );
    }
}

#[tokio::test]
async fn listed_preset_not_repository_capability_selects_catalog_variant() {
    let (port, preflight) =
        provider(json!({"tools":[{"name":"custom","capabilities":[]}],"presets":["worker"]}));
    let results = capability::discover(
        &preflight,
        &[capability::module_fixture(
            "custom-provider",
            &json!({"tools":[]}),
        )],
        Path::new("/repo"),
        "worker",
        &Map::new(),
        false,
    )
    .await;
    assert_eq!(
        results[0].as_ref().unwrap().preset.as_deref(),
        Some("worker")
    );
    assert_eq!(port.requests.lock().unwrap().len(), 2);
}

#[test]
fn unlisted_presets_omit_compaction_and_default_other_non_text_items() {
    let item = PlanItem::new("provider", "worker", json!({"variant_policy":true}));
    let mut spec = PlanSpec {
        tool_items: vec![ToolItem {
            item: item.clone(),
            tools: Vec::new(),
        }],
        system_text_items: vec![item.clone()],
        compaction_item: Some(item.clone()),
        step_transform_items: vec![StepItem {
            item,
            subscriptions: Vec::new(),
        }],
        runner_capabilities: RunnerCapabilities {
            declares_compaction: true,
            step_hooks: super::plan::StepHooks::ALL,
            ..Default::default()
        },
        ..Default::default()
    };
    spec.retain_provider_preset("provider", None);
    let plan = build_plan(&spec).unwrap();
    for item in [
        &plan.value["tool_items"][0],
        &plan.value["step_transform_items"][0],
    ] {
        assert!(item.get("preset").is_none(), "{item}");
        assert_eq!(item["params"], json!({}));
    }
    assert!(plan.value.get("compaction_item").is_none());
    assert!(plan.value["composition"].get("compaction").is_none());
    assert_eq!(plan.value["system_text_items"][0]["preset"], "worker");
    assert_eq!(
        plan.value["system_text_items"][0]["params"],
        json!({"variant_policy":true})
    );
}

struct SearchProvider(Arc<Provider>);
impl PreflightPort for SearchProvider {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.0.catalog(module, cwd, request)
    }
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async {
            Ok(
                json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"synthetic","capabilities":[RETIRED_CATALOG_CAPABILITY_FILTER],"tool_capabilities":[capability::PUBLIC_CODE_SEARCH]}),
            )
        })
    }
}

#[tokio::test]
async fn search_provider_without_presets_gets_one_parameter_free_request() {
    let (port, _) = provider(
        json!({"tools":[{"name":"public_search","capabilities":[capability::PUBLIC_CODE_SEARCH]}]}),
    );
    let preflight = Preflighter::new(
        Arc::new(ManifestCache::new()),
        SearchProvider(port.clone()),
        "machine",
    );
    let providers = capability::discover_search(
        &preflight,
        &[capability::module_fixture(
            "search-provider",
            &json!({"tools":[]}),
        )],
        Path::new("/repo"),
        "worker",
        &[capability::PUBLIC_CODE_SEARCH],
        false,
    )
    .await;
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].preset, None);
    assert_eq!(
        *port.requests.lock().unwrap(),
        [("search-provider".into(), json!({"params":{}}))]
    );
}

#[tokio::test]
async fn context_without_session_preset_uses_default_tools_but_keeps_named_text() {
    let port = Arc::new(Provider {
        default: aft_default(),
        catalogs: [(
            MAGIC_CONTEXT_PROVIDER.into(),
            json!({"tools":[{"name":"ctx_note","capabilities":[]}],"presets":["worker","reader"]}),
        )]
        .into(),
        requests: Mutex::new(Vec::new()),
        digest_once: std::sync::atomic::AtomicBool::new(false),
    });
    let preflight = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "machine");
    let modules = [AFT_PROVIDER, MAGIC_CONTEXT_PROVIDER].map(|name| {
        let mut entry = capability::module_fixture(name, &json!({"tools":[]}));
        if name == MAGIC_CONTEXT_PROVIDER {
            entry["capabilities"]["provides"]
                .as_array_mut()
                .unwrap()
                .push(json!("compaction-provider/v2"));
        }
        entry
    });
    let spec = production::compose_session(
        "broca",
        &preflight,
        &modules,
        Path::new("/repo"),
        SessionKind::Head,
        head_persona_item(&PlanModel {
            provider: "model-provider".into(),
            id: "model".into(),
            variant: None,
        }),
        RunnerCapabilities {
            declares_compaction: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    let plan = build_plan(&spec).unwrap();
    for list in ["tool_items", "system_text_items"] {
        let item = plan.value[list]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
            .unwrap();
        if list == "tool_items" {
            assert!(item.get("preset").is_none());
        } else {
            assert_eq!(item["preset"], "head");
        }
        assert_eq!(item["params"], json!({}));
    }
    assert!(spec.compaction_item.is_none());
    assert_eq!(
        port.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name == MAGIC_CONTEXT_PROVIDER)
            .map(|(_, request)| request.clone())
            .collect::<Vec<_>>(),
        [json!({"params":{}})]
    );
}

async fn assert_system_text_facts(
    runner_default: bool,
    provider_default: bool,
    expected: Option<&str>,
) {
    let (_, preflight) = provider(aft_default());
    let mut module = capability::module_fixture(AFT_PROVIDER, &json!({"tools":[]}));
    if provider_default {
        module["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .push(json!(cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT));
    }
    let mut description = json!({"majors":[{"version":"llm-runner/v1","ops":["session.baseline"]}],"capabilities":["plans"]});
    if runner_default {
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!(
                cortexkit_role_llm_runner::capabilities::SYSTEM_TEXT_DEFAULT
            ));
    }
    let capabilities = RunnerCapabilities {
        declares_system_text_default: super::admission::describe_advertises_system_text_default(
            &description,
        ),
        ..Default::default()
    };
    let spec = production::compose_session(
        "broca",
        &preflight,
        &[module],
        Path::new("/repo"),
        SessionKind::Worker,
        worker_role_item("mason"),
        capabilities,
        false,
    )
    .await
    .unwrap();
    let plan = build_plan(&spec).unwrap();
    let text = plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == AFT_PROVIDER)
        .unwrap();
    match expected {
        Some(preset) => assert_eq!(text.get("preset"), Some(&json!(preset))),
        None => assert!(text.get("preset").is_none(), "{text}"),
    }
    assert_eq!(text["params"], json!({}));
    let tool = plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == AFT_PROVIDER)
        .unwrap();
    assert_eq!(
        prefrontal_core::rfc8785::canonical_json(tool).unwrap(),
        r#"{"params":{"behavior":"autonomous","scope":"all","tool_descs":"full"},"preset":"worker","provider":"aft"}"#
    );
}

#[tokio::test]
async fn default_system_text_both_facts_omit_preset() {
    assert_system_text_facts(true, true, None).await;
}

#[tokio::test]
async fn default_system_text_runner_only_keeps_named_preset() {
    assert_system_text_facts(true, false, Some("worker")).await;
}

#[tokio::test]
async fn default_system_text_provider_only_keeps_named_preset() {
    assert_system_text_facts(false, true, Some("worker")).await;
}

#[tokio::test]
async fn default_system_text_neither_fact_keeps_named_preset() {
    assert_system_text_facts(false, false, Some("worker")).await;
}
