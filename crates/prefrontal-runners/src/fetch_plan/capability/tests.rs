use super::*;

/// The capability providers declared for the catalog filter the tool-provider
/// contract retired; some providers still declare it, and plans must ignore it.
const RETIRED_CATALOG_CAPABILITY_FILTER: &str = "tool-catalog-capability-filter/v1";

const MAGIC_CONTEXT_PROVIDER: &str = "magic-context";
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Providers {
    catalogs: std::collections::HashMap<String, Value>,
    texts: Mutex<std::collections::HashMap<String, Result<Value, PreflightError>>>,
    role_replies: Mutex<std::collections::HashMap<String, Result<Value, PreflightError>>>,
    /// The request each module's plan item carries. A module may also get
    /// the default request, which every provider is asked first.
    expected_requests: std::collections::HashMap<String, Value>,
    /// Modules defining no variants: like Cerebellum, they refuse any request
    /// naming a preset or carrying params.
    variantless: std::collections::HashSet<String>,
    honors_exclude: bool,
    stall_compacting: std::sync::atomic::AtomicBool,
    requests: Mutex<Vec<(String, Value)>>,
    descriptions: Mutex<Vec<String>>,
    role_capabilities: Mutex<std::collections::HashMap<String, Vec<String>>>,
    role_tool_capabilities: Mutex<std::collections::HashMap<String, Vec<String>>>,
}

impl PreflightPort for Arc<Providers> {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if request.get("system_text").is_some() {
                self.requests
                    .lock()
                    .unwrap()
                    .push((module.into(), request.clone()));
                // Mirror Occipital 2ed853e2, serve.rs:85-107 and
                // system_text.rs:47-61, including refusal of empty preset names.
                let decoded: cortexkit_role_tool_provider::catalog::CatalogRequest =
                    serde_json::from_value(request).unwrap();
                let item = decoded.system_text.unwrap();
                let message = if decoded.preset.is_some() {
                    Some("occipital serves no presets")
                } else if !decoded.params.is_empty() {
                    Some("occipital serves no catalog params")
                } else if item.preset.is_some() {
                    Some("occipital serves only its default system text")
                } else if !item.params.is_empty() {
                    Some("occipital's system text takes no params")
                } else {
                    None
                };
                if let Some(message) = message {
                    return Err(PreflightError::Refused {
                        module: module.into(),
                        code: "invalid_request".into(),
                        message: message.into(),
                        temporary: None,
                    });
                }
                return self
                    .texts
                    .lock()
                    .unwrap()
                    .get(module)
                    .cloned()
                    .unwrap_or_else(|| Ok(json!({"tools": []})));
            }
            if let Some(expected) = self
                .expected_requests
                .get(module)
                .filter(|_| request != default_request())
            {
                assert_eq!(
                    &request, expected,
                    "{module}: discovery must use the plan request"
                );
            }
            if self.variantless.contains(module) && request != default_request() {
                self.requests.lock().unwrap().push((module.into(), request));
                return Err(PreflightError::Refused {
                    module: module.into(),
                    code: "invalid_request".into(),
                    message: "no variants or system text are served".into(),
                    temporary: None,
                });
            }
            assert!(request["params"].get("capabilities").is_none(), "{request}");
            self.requests
                .lock()
                .unwrap()
                .push((module.into(), request.clone()));
            if request["params"]["compacting"] == true
                && self
                    .stall_compacting
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                return std::future::pending().await;
            }
            let mut answer = self.catalogs[module].clone();
            if self.honors_exclude {
                if let Some(excluded) = request["params"]["exclude"].as_array() {
                    answer["tools"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|tool| !excluded.contains(&tool["name"]));
                }
            }
            Ok(if self.variantless.contains(module) {
                answer
            } else {
                super::super::synthetic_role_catalog(answer, &request)
            })
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.descriptions.lock().unwrap().push(module.to_owned());
            if let Some(reply) = self.role_replies.lock().unwrap().get(module).cloned() {
                return reply;
            }
            let capabilities = self
                .role_capabilities
                .lock()
                .unwrap()
                .get(module)
                .cloned()
                .unwrap_or_default();
            let mut description = cortexkit_role_tool_provider::describe::RoleDescribe::new(
                vec![cortexkit_role_tool_provider::describe::Major {
                    version: cortexkit_role_tool_provider::PROVIDES.into(),
                    ops: vec![
                        cortexkit_role_tool_provider::ops::ROLE_DESCRIBE.into(),
                        cortexkit_role_tool_provider::ops::TOOL_CATALOG.into(),
                    ],
                    stability: "alpha".into(),
                }],
                "test",
            )
            .with_capabilities(capabilities);
            if let Some(tool_capabilities) = self
                .role_tool_capabilities
                .lock()
                .unwrap()
                .get(module)
                .cloned()
            {
                description = description.with_tool_capabilities(tool_capabilities);
            }
            Ok(serde_json::to_value(description).unwrap())
        })
    }
}

/// The request discovery sends every provider first: no preset, no params, so
/// the provider answers with its default catalog.
fn default_request() -> Value {
    json!({"params":{}})
}

#[path = "rich_ui_tests.rs"]
mod rich_ui;

fn plexus_vector(name: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/plexus-tool-catalog-v1")
        .join(name);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn search_modules(catalog: &Value) -> Vec<Value> {
    vec![
        module_fixture("plexus", catalog),
        module_fixture(
            "basal",
            &json!({"tools":[{"name":"delegate","capabilities":[]}]}),
        ),
        module_fixture(
            "cerebellum",
            &json!({"tools":[{"name":"browser_use","capabilities":["browser.use/v1"]}]}),
        ),
        json!({"module_id":"protocol-only","capabilities":{"provides":["tool-provider/v1","web.search/v1"]}}),
    ]
}

fn search_port(catalog: Value, supported: bool) -> Arc<Providers> {
    Arc::new(Providers {
        catalogs: [("plexus".into(), catalog)].into(),
        expected_requests: [("plexus".into(), json!({"preset":"worker","params":{}}))].into(),
        role_capabilities: Mutex::new(
            [(
                "plexus".into(),
                if supported {
                    vec![
                        RETIRED_CATALOG_CAPABILITY_FILTER.into(),
                        "future-role-capability/v1".into(),
                    ]
                } else {
                    vec!["future-role-capability/v1".into()]
                },
            )]
            .into(),
        ),
        role_tool_capabilities: Mutex::new(
            [
                (
                    "plexus".into(),
                    vec![PUBLIC_CODE_SEARCH.into(), WEB_SEARCH.into()],
                ),
                ("basal".into(), vec!["basal:flow.manage/v1".into()]),
                ("cerebellum".into(), vec!["browser.use/v1".into()]),
                ("protocol-only".into(), vec!["computer.use/v1".into()]),
            ]
            .into(),
        ),
        ..Default::default()
    })
}

#[tokio::test]
async fn relayed_search_keeps_only_search_tags_from_a_whole_catalog() {
    let catalog = json!({"tools":[
        {"name":"unrelated", "capabilities":["plexus:github.facade/v1"]},
        {"name":"web_search", "capabilities":[WEB_SEARCH]},
        {"name":"untagged"},
        {"name":"code_search", "capabilities":[PUBLIC_CODE_SEARCH]},
    ]});
    let modules = [module_fixture("search-provider", &catalog)];
    let port = Arc::new(Providers {
        catalogs: [("search-provider".into(), catalog)].into(),
        ..Default::default()
    });
    let preflighter = Preflighter::new(Default::default(), port.clone(), "machine");
    let found = discover_relayed_search(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &SEARCH_GRANT_CAPABILITIES,
        false,
    )
    .await;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].preset, None);
    assert_eq!(
        found[0]
            .manifest
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["web_search", "code_search"]
    );
    assert_eq!(
        found[0]
            .manifest
            .catalog_tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["web_search", "code_search"]
    );
    assert_eq!(
        *port.requests.lock().unwrap(),
        [("search-provider".into(), default_request())]
    );
}

#[tokio::test]
async fn relayed_search_logs_one_empty_catalog_per_provider() {
    let catalog = json!({"tools":[]});
    let modules = [module_fixture("search-provider", &catalog)];
    let port = Arc::new(Providers {
        catalogs: [("search-provider".into(), catalog)].into(),
        variantless: ["search-provider".into()].into(),
        ..Default::default()
    });
    let preflighter = Preflighter::new(Default::default(), port.clone(), "machine");
    let mut logs = Vec::new();
    for _ in 0..2 {
        assert!(discover_relayed_search_with_log(
            &preflighter,
            &modules,
            Path::new("/repo"),
            "worker",
            &SEARCH_GRANT_CAPABILITIES,
            true,
            |line| logs.push(line.to_owned())
        )
        .await
        .is_empty());
    }
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert!(logs[0].contains("the provider listed no search tools for this session"));
    assert_eq!(
        *port.requests.lock().unwrap(),
        [
            ("search-provider".into(), default_request()),
            ("search-provider".into(), default_request())
        ]
    );
}

#[tokio::test]
async fn search_discovery_preflights_only_plexus_from_vendored_catalog() {
    let catalog = plexus_vector("preflight-worker-search.reply.json");
    let modules = search_modules(&catalog);
    let fake = search_port(catalog.clone(), true);
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let mut logs = Vec::new();
    let providers = discover_search_with_log(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &[WEB_SEARCH, PUBLIC_CODE_SEARCH],
        false,
        |line| logs.push(line.to_owned()),
    )
    .await;
    assert_eq!(
        *fake.descriptions.lock().unwrap(),
        ["basal", "cerebellum", "plexus", "protocol-only"]
    );
    assert_eq!(
        *fake.requests.lock().unwrap(),
        [
            ("plexus".into(), default_request()),
            ("plexus".into(), json!({"preset":"worker","params":{}}))
        ]
    );
    assert_eq!(providers.len(), 1);
    assert_eq!(
        providers[0].manifest.catalog_tools,
        catalog["tools"].as_array().unwrap().clone()
    );
    assert_eq!(
        providers[0]
            .manifest
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["web_search", "code_search"]
    );
    assert_eq!(
        logs,
        ["[preflight] direct_search_preflight_accepted provider=plexus tools=2"]
    );
}

#[tokio::test]
async fn search_discovery_uses_role_capability_without_daemon_tool_tags() {
    let catalog = plexus_vector("preflight-worker-search.reply.json");
    let modules = vec![
        json!({"module_id":"plexus","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[]}]} ),
    ];
    let fake = search_port(catalog, true);
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let providers = discover_search(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &SEARCH_GRANT_CAPABILITIES,
        false,
    )
    .await;
    assert_eq!(providers.len(), 1);
    assert_eq!(
        providers[0]
            .manifest
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["web_search", "code_search"]
    );
    assert_eq!(fake.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn direct_search_does_not_require_a_filter_advertisement_or_role_tool_tags() {
    let catalog = super::super::capability_preset_catalog_fixture("plexus", "worker");
    let modules = search_modules(&catalog);
    let fake = search_port(catalog, false);
    fake.role_tool_capabilities.lock().unwrap().remove("plexus");
    let preflighter = Preflighter::new(Default::default(), fake.clone(), "machine");
    let providers = discover_search(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &SEARCH_GRANT_CAPABILITIES,
        false,
    )
    .await;
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].module, "plexus");
    assert_eq!(providers[0].manifest.tools.len(), 2);
    assert_eq!(fake.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn search_discovery_skips_basal_filter_provider_without_search_overlap() {
    let catalog = plexus_vector("preflight-worker-search.reply.json");
    let mut modules = search_modules(&catalog);
    let mut fake = search_port(catalog.clone(), true);
    Arc::get_mut(&mut fake).unwrap().catalogs.insert(
        "basal".into(),
        json!({"tools":[{"name":"flow","capabilities":["basal:flow.manage/v1"]}]}),
    );
    fake.role_capabilities.lock().unwrap().insert(
        "basal".into(),
        vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()],
    );
    fake.role_tool_capabilities
        .lock()
        .unwrap()
        .insert("basal".into(), vec!["basal:flow.manage/v1".into()]);
    modules[1] = module_fixture(
        "basal",
        &json!({"tools":[{"name":"flow","capabilities":["basal:flow.manage/v1"]}]}),
    );
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let providers = discover_search(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &SEARCH_GRANT_CAPABILITIES,
        false,
    )
    .await;
    assert_eq!(
        providers
            .iter()
            .map(|provider| provider.module.as_str())
            .collect::<Vec<_>>(),
        ["plexus"]
    );
    assert_eq!(
        *fake.requests.lock().unwrap(),
        [
            ("plexus".into(), default_request()),
            ("plexus".into(), json!({"preset":"worker","params":{}}))
        ]
    );
}

#[tokio::test]
async fn search_discovery_unfiltered_reply_logs_ignored_tags_and_skips_search() {
    let catalog = plexus_vector("preflight-worker-search.reply.json");
    let modules = search_modules(&catalog);
    let mut unfiltered = catalog;
    unfiltered["tools"].as_array_mut().unwrap().extend(
        plexus_vector("preflight-github.reply.json")["tools"]
            .as_array()
            .unwrap()
            .clone(),
    );
    let fake = search_port(unfiltered, true);
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let mut logs = Vec::new();
    let providers = discover_search_with_log(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &SEARCH_GRANT_CAPABILITIES,
        false,
        |line| logs.push(line.to_owned()),
    )
    .await;
    assert!(providers.is_empty());
    assert_eq!(fake.requests.lock().unwrap().len(), 2);
    assert_eq!(logs.len(), 1);
    assert!(logs[0]
        .contains("the provider's catalog for this session holds tools beyond the ones asked for"));
}

#[tokio::test]
async fn search_preset_declaration_is_cached_until_provider_incarnation_changes() {
    let catalog = super::super::capability_preset_catalog_fixture("plexus", "worker");
    let modules = [module_fixture("plexus", &catalog)];
    let fake = search_port(catalog, false);
    let describe = |preset: &str| json!({"majors":[{"version":"tool-provider/v1","ops":["tool.catalog"],"stability":"alpha"}],"implementation_version":"synthetic","presets":[preset]});
    fake.role_replies
        .lock()
        .unwrap()
        .insert("plexus".into(), Ok(describe("reader")));
    let cache = Arc::new(super::super::preflight::ManifestCache::new());
    cache.resume_from(Some(super::super::preflight::SpawnPosition {
        daemon_incarnation: "daemon".into(),
        seq: 0,
    }));
    let preflighter = Preflighter::new(cache.clone(), fake.clone(), "machine");
    let discover = || {
        discover_search(
            &preflighter,
            &modules,
            Path::new("/repo"),
            "worker",
            &SEARCH_GRANT_CAPABILITIES,
            false,
        )
    };
    assert!(discover().await.is_empty());
    fake.role_replies
        .lock()
        .unwrap()
        .insert("plexus".into(), Ok(describe("worker")));
    assert!(discover().await.is_empty());
    assert!(
        fake.requests.lock().unwrap().is_empty(),
        "do not fetch an unrelated preset or default"
    );
    cache.observe_spawn_event(
        super::super::preflight::SpawnPosition {
            daemon_incarnation: "daemon".into(),
            seq: 1,
        },
        "plexus",
        true,
    );
    assert_eq!(discover().await.len(), 1);
    assert_eq!(
        *fake.requests.lock().unwrap(),
        [("plexus".into(), json!({"preset":"worker","params":{}}))]
    );
}

#[tokio::test]
async fn discovery_and_selection_follow_capabilities_not_module_names() {
    let mut answer = json!({"tools":search_fixture().manifest.catalog_tools});
    answer["tools"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"github_write","capabilities":[],"input_schema":{"type":"object"}}));
    let legacy_or_local = json!({"tools":[{"name":"code_search","capabilities":["code.search/v1","plexus:code.search/v1"],"input_schema":{"type":"object"}},{"name":"web_search","capabilities":["plexus:web.search/v1"],"input_schema":{"type":"object"}}]});
    let fake = Arc::new(Providers {
        catalogs: [
            ("replacement-search".into(), answer),
            ("plexus".into(), legacy_or_local),
        ]
        .into(),
        variantless: ["replacement-search".into(), "plexus".into()].into(),
        ..Default::default()
    });
    let modules = vec![
        json!({"module_id":"replacement-search","capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"plexus","capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"not-a-provider","capabilities":{"provides":[]}}),
    ];
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let providers: Vec<_> = discover(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "reader",
        &Map::new(),
        false,
    )
    .await
    .into_iter()
    .map(Result::unwrap)
    .collect();
    assert_eq!(providers.len(), 2);
    assert_eq!(
        providers
            .iter()
            .filter(|provider| provider.has(PUBLIC_CODE_SEARCH))
            .map(|provider| provider.module.as_str())
            .collect::<Vec<_>>(),
        ["replacement-search"]
    );
    let selected = providers
        .iter()
        .find(|provider| provider.has(PUBLIC_CODE_SEARCH))
        .unwrap()
        .selected(&[PUBLIC_CODE_SEARCH, WEB_SEARCH]);
    assert_eq!(
        selected
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["web_search", "code_search"]
    );
    assert!(providers
        .iter()
        .find(|provider| provider.module == "plexus")
        .unwrap()
        .selected(&[PUBLIC_CODE_SEARCH])
        .is_empty());
    assert!(fake
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|(_, request)| request == &default_request()));
}

#[test]
fn live_plexus_search_definition_digest_is_pinned() {
    let provider = search_fixture();
    let web = provider.declarations(WEB_SEARCH, None).pop().unwrap();
    let definition =
        json!({"name":web["name"], "description":web["description"], "schema":web["input_schema"]});
    // The fixture retains a captured Plexus tool.catalog definition; its tags
    // also record the live provider's generic aliases. This independently
    // supplied RFC 8785 {name, description, schema} SHA-256 pins the definition,
    // excluding the capability tags and core's relay copy.
    assert_eq!(
        super::super::plan::jcs_digest(&definition).unwrap(),
        "d67303ec0087bf41c3abd834f02c9b22ea3d9143e936de4b6e156c7a57e25a58"
    );
    let typed: cortexkit_role_tool_provider::catalog::CatalogTool =
        serde_json::from_value(provider.manifest.catalog_tools[0].clone()).unwrap();
    assert_eq!(
        typed.capabilities,
        ["plexus:web.search/v1", "web.search/v1"]
    );
}

#[tokio::test]
async fn mason_plan_selects_aft_with_live_untagged_daemon_tools() {
    use super::super::{plan::*, production};
    let modules = vec![json!({
        "module_id":"aft",
        "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]},
        "roles":[{"role":"tool_provider","tools":[{
            "name":"read", "description":"Read a file.",
            "schema":{"type":"object","properties":{"path":{"type":"string"}}},
            "execution_mode":"sync"
        }]}]
    })];
    assert!(modules[0]["roles"][0]["tools"][0]
        .get("capabilities")
        .is_none());
    let request = json!({"preset":"worker", "params":SessionKind::Worker.aft_params()});
    let fake = Arc::new(Providers {
        catalogs: [(
            "aft".into(),
            json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]}),
        )]
        .into(),
        expected_requests: [("aft".into(), request.clone())].into(),
        ..Default::default()
    });
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let spec = production::compose_session(
        "broca",
        &preflighter,
        &modules,
        Path::new("/repo"),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap();
    let item = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == "aft")
        .unwrap();
    assert_eq!(
        item.item.params,
        request["params"].as_object().unwrap().clone()
    );
    assert_eq!(item.tools, [ComposedTool::new("read", &[REPOSITORY_READ])]);
    assert!(build_plan(&spec)
        .unwrap()
        .tool_names
        .contains(&"read".to_owned()));
    assert_eq!(*fake.descriptions.lock().unwrap(), ["aft"]);
    assert_eq!(
        *fake.requests.lock().unwrap(),
        [("aft".into(), default_request()), ("aft".into(), request)]
    );
}

#[tokio::test]
async fn catalog_mason_plan_admits_exact_grants_and_validates_joined_text_before_send() {
    use super::super::{catalog_mason, plan::*};
    use crate::catalog_generation::{CatalogPin, PackageKind};
    use crate::mason_text::preflight_catalog_mason_text;
    use crate::mason_text::MasonPlanUnavailable;
    use crate::persona::role::launch::{
        CatalogRoleLaunch, WorkerRoleChoice, WorkerRoleSelection, WorkerRoleSource,
    };
    use prefrontal_core::manager::task_record::ManagerTaskRecord;

    let read = json!({"tools":[
        {"name":"read", "capabilities":["code.read/v1"]},
        {"name":"scan", "capabilities":["code.read/v1"]},
        {"name":"submit_result", "capabilities":["code.read/v1"]},
        {"name":"preset_extra", "capabilities":["web.search/v1"]}
    ]});
    let write = json!({"tools":[
        {"name":"write", "capabilities":["code.edit/v1"]},
        {"name":"scan", "capabilities":["code.edit/v1"]},
        {"name":"submit", "capabilities":["code.edit/v1"]}
    ]});
    let extra = json!({"tools":[{"name":"status", "capabilities":["plugin:suite.status/v1"]}]});
    let modules = [
        module_fixture("reads", &read),
        module_fixture("writes", &write),
        module_fixture("extras", &extra),
    ];
    let fake = Arc::new(Providers {
        catalogs: [
            ("reads".into(), read),
            ("writes".into(), write),
            ("extras".into(), extra),
        ]
        .into(),
        role_tool_capabilities: Mutex::new(
            [
                ("reads".into(), vec!["code.read/v1".into()]),
                ("writes".into(), vec!["code.edit/v1".into()]),
                ("extras".into(), vec!["plugin:suite.status/v1".into()]),
            ]
            .into(),
        ),
        honors_exclude: true,
        ..Default::default()
    });
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let pin = CatalogPin {
        name: "@cortexkit/role-mason-test".into(),
        incarnation: None,
        version: "1.0.0".into(),
        kind: PackageKind::Role,
        manifest_sha256: "1".repeat(64),
        archive_sha256: "2".repeat(64),
        github: None,
        publisher_fingerprint: "3".repeat(64),
        publisher: None,
        root: false,
    };
    let selection = WorkerRoleSelection {
        choice: WorkerRoleChoice {
            id: "@cortexkit/role-mason-test@1.0.0".into(),
            digest: Some(pin.manifest_sha256.clone()),
            source: WorkerRoleSource::Computer,
            agent_id: None,
        },
        reselected: false,
        contract: crate::mason_text::mason_contract(),
        pin: Some(pin.clone()),
    };
    let role = |prompt: &str| {
        CatalogRoleLaunch::new(
            &selection,
            pin.clone(),
            ["code.read/v1", "code.edit/v1", "plugin:suite.status/v1"]
                .map(str::to_owned)
                .to_vec(),
            prompt.into(),
        )
    };
    let valid = role("marker {% if tools.status %}with status{% endif %}");
    let mut spec = catalog_mason::compose(
        &preflighter,
        &modules,
        Path::new("/repo"),
        &Map::new(),
        RunnerCapabilities::default(),
        &valid,
        false,
    )
    .await
    .unwrap();
    let task = ManagerTaskRecord {
        worker_role: Some(selection.choice.clone()),
        ..Default::default()
    };
    let material = preflight_catalog_mason_text(&task, &valid, None, true, &mut spec).unwrap();
    assert!(material
        .fixed_prefix()
        .starts_with("marker with status\n\n## Final result contract"));
    assert_eq!(
        material
            .fixed_prefix()
            .matches("## Final result contract")
            .count(),
        1
    );
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        plan.tool_names,
        ["ask", "knowhow", "notify", "read", "scan", "sidekick", "status", "write"]
    );
    assert_eq!(plan.value["system_text_items"].as_array().unwrap().len(), 1);
    assert_eq!(
        plan.value["system_text_items"][0]["params"]["role"],
        "mason"
    );
    assert!(
        !plan.value.to_string().contains("with status"),
        "only the scoped text item may serve the prompt"
    );
    assert_eq!(
        plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "reads")
            .unwrap()["params"]["exclude"],
        json!(["preset_extra", "submit_result"])
    );

    let invalid_at_launch = role("{% if tools.status %}{{ [][0] }}{% endif %}");
    let refused = preflight_catalog_mason_text(&task, &invalid_at_launch, None, false, &mut spec)
        .unwrap_err();
    assert_eq!(refused.code, "role_template_invalid");
    assert_eq!(refused.details["role"], selection.choice.id);
    let refused = catalog_mason::compose(
        &preflighter,
        &modules[..2],
        Path::new("/repo"),
        &Map::new(),
        RunnerCapabilities::default(),
        &valid,
        false,
    )
    .await
    .unwrap_err();
    let MasonPlanUnavailable::CatalogRole(refused) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(refused.code, "capability_unavailable");
    assert_eq!(refused.details["tag"], "plugin:suite.status/v1");
}

/// A catalog role never asks for the context provider, so the compacting parts have to
/// be added to its plan. A role whose tags pick a tool of that provider keeps exactly
/// what it picked. A runner without compaction or an unreachable compactor leaves
/// the role's original plan intact.
#[tokio::test(start_paused = true)]
async fn a_catalog_mason_adds_compaction_without_requiring_it() {
    use super::super::{catalog_compaction, catalog_mason, plan::*};
    use crate::catalog_generation::{CatalogPin, PackageKind};
    use crate::persona::role::launch::{
        CatalogRoleLaunch, WorkerRoleChoice, WorkerRoleSelection, WorkerRoleSource,
    };
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let read = json!({"tools":[{"name":"read", "capabilities":["code.read/v1"]}]});
    let context = json!({"tools":[
        {"name":"ctx_reduce"},
        {"name":"ctx_search", "capabilities":["plugin:notes.search/v1"]}
    ]});
    let mut provider = module_fixture("notes", &context);
    provider["capabilities"]["provides"] = json!([
        "tool-provider/v1",
        cortexkit_role_compaction::COMPACTION_PROVIDES
    ]);
    let runner =
        |provides: Value| json!({"module_id":"broca", "capabilities":{"provides":provides}});
    let compacts = runner(json!([
        cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES
    ]));
    let fake = Arc::new(Providers {
        catalogs: [("reads".into(), read.clone()), ("notes".into(), context)].into(),
        role_capabilities: Mutex::new(
            [(
                "notes".into(),
                vec![COMPACTING_PREFLIGHT_CAPABILITY.to_owned()],
            )]
            .into(),
        ),
        role_tool_capabilities: Mutex::new(
            [
                ("reads".into(), vec!["code.read/v1".into()]),
                ("notes".into(), vec!["plugin:notes.search/v1".into()]),
            ]
            .into(),
        ),
        honors_exclude: true,
        ..Default::default()
    });
    let pin = CatalogPin {
        name: "@cortexkit/role-mason-test".into(),
        incarnation: None,
        version: "1.0.0".into(),
        kind: PackageKind::Role,
        manifest_sha256: "1".repeat(64),
        archive_sha256: "2".repeat(64),
        github: None,
        publisher_fingerprint: "3".repeat(64),
        publisher: None,
        root: false,
    };
    let selection = WorkerRoleSelection {
        choice: WorkerRoleChoice {
            id: "@cortexkit/role-mason-test@1.0.0".into(),
            digest: Some(pin.manifest_sha256.clone()),
            source: WorkerRoleSource::Computer,
            agent_id: None,
        },
        reselected: false,
        contract: crate::mason_text::mason_contract(),
        pin: Some(pin.clone()),
    };
    let own_search: &[&str] = &["code.read/v1", "plugin:notes.search/v1"];
    for (tags, runner, compacted, remaining, stall_for) in [
        (&own_search[..1], compacts.clone(), true, 19, None),
        (own_search, compacts.clone(), false, 75, None),
        (&own_search[..1], runner(json!([])), false, 75, None),
        (&own_search[..1], compacts.clone(), false, 75, Some(30)),
        (&own_search[..1], compacts.clone(), false, 40, Some(20)),
        (&own_search[..1], compacts, false, 19, Some(5)),
    ] {
        fake.stall_compacting
            .store(stall_for.is_some(), Ordering::Relaxed);
        fake.requests.lock().unwrap().clear();
        let preflighter = Preflighter::new(
            Arc::new(super::super::preflight::ManifestCache::new()),
            fake.clone(),
            "machine",
        );
        let modules = [module_fixture("reads", &read), provider.clone(), runner];
        let role = CatalogRoleLaunch::new(
            &selection,
            pin.clone(),
            tags.iter().map(|tag| (*tag).to_owned()).collect(),
            "marker".into(),
        );
        let root = Path::new("/repo");
        let capabilities = RunnerCapabilities {
            declares_app_readers: true,
            declares_delivery_order: true,
            ..Default::default()
        };
        let chosen = catalog_mason::compose(
            &preflighter,
            &modules,
            root,
            &Map::new(),
            capabilities,
            &role,
            false,
        )
        .await
        .unwrap();
        let started = tokio::time::Instant::now();
        let spec = catalog_compaction::add(
            &preflighter,
            &modules,
            "broca",
            root,
            false,
            started + Duration::from_secs(remaining),
            &chosen,
            "catalog-worker",
        )
        .await
        .unwrap();
        if let Some(seconds) = stall_for {
            assert_eq!(started.elapsed(), Duration::from_secs(seconds));
            assert!(fake
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, request)| {
                    module == "notes" && request["params"]["compacting"] == true
                }));
            let plan = build_plan(&spec).unwrap();
            assert!(plan.tool_names.iter().any(|tool| tool == "read"));
            assert!(plan.value.get("compaction_item").is_none());
        }
        if !compacted {
            assert_eq!(spec, chosen, "{tags:?}");
            continue;
        }
        let plan = build_plan(&spec).unwrap();
        for tool in ["ctx_reduce", "ctx_search", "read"] {
            assert!(plan.tool_names.contains(&tool.to_owned()), "{tool}");
        }
        let plan = plan.value;
        assert_eq!(plan["compaction_item"]["provider"], "notes");
        assert_eq!(plan["compaction_item"]["preset"], "worker");
        for list in ["tool_items", "system_text_items"] {
            let item = plan[list]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["provider"] == "notes")
                .unwrap_or_else(|| panic!("{list}: {plan}"));
            assert_eq!(item["params"], json!({"compacting": true}), "{list}");
        }
        assert_eq!(plan["system_text_items"][0]["params"]["role"], "mason");
        assert_eq!(plan["senders"][0]["module"], "notes");
        assert_eq!(plan["readers"], json!(["notes"]));
    }
}

/// The apps read a catalog Mason's chat through the module declaring
/// `app-server/v1`. A runner declaring `app_readers` admits only the readers a
/// plan names, so the plan must name it, without making it a sender.
#[tokio::test]
async fn catalog_mason_plan_names_the_app_server_as_reader_when_the_runner_declares_app_readers() {
    use super::super::{catalog_mason, plan::*};
    use crate::catalog_generation::{CatalogPin, PackageKind};
    use crate::persona::role::launch::{
        CatalogRoleLaunch, WorkerRoleChoice, WorkerRoleSelection, WorkerRoleSource,
    };

    let read = json!({"tools":[{"name":"read", "capabilities":["code.read/v1"]}]});
    let modules = [
        module_fixture("reads", &read),
        json!({"module_id": "test-chat-views", "capabilities": {"provides": ["app-server/v1"]}}),
    ];
    let fake = Arc::new(Providers {
        catalogs: [("reads".into(), read)].into(),
        role_tool_capabilities: Mutex::new([("reads".into(), vec!["code.read/v1".into()])].into()),
        honors_exclude: true,
        ..Default::default()
    });
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake,
        "machine",
    );
    let pin = CatalogPin {
        name: "@cortexkit/role-mason-test".into(),
        incarnation: None,
        version: "1.0.0".into(),
        kind: PackageKind::Role,
        manifest_sha256: "1".repeat(64),
        archive_sha256: "2".repeat(64),
        github: None,
        publisher_fingerprint: "3".repeat(64),
        publisher: None,
        root: false,
    };
    let selection = WorkerRoleSelection {
        choice: WorkerRoleChoice {
            id: "@cortexkit/role-mason-test@1.0.0".into(),
            digest: Some(pin.manifest_sha256.clone()),
            source: WorkerRoleSource::Computer,
            agent_id: None,
        },
        reselected: false,
        contract: crate::mason_text::mason_contract(),
        pin: Some(pin.clone()),
    };
    let role = CatalogRoleLaunch::new(
        &selection,
        pin,
        vec!["code.read/v1".to_owned()],
        "marker".into(),
    );
    for (app_readers, expected) in [(true, Some(json!(["test-chat-views"]))), (false, None)] {
        let spec = catalog_mason::compose(
            &preflighter,
            &modules,
            Path::new("/repo"),
            &Map::new(),
            RunnerCapabilities {
                declares_app_readers: app_readers,
                declares_delivery_order: true,
                ..Default::default()
            },
            &role,
            false,
        )
        .await
        .unwrap();
        let plan = build_plan(&spec).unwrap().value;
        assert_eq!(
            plan.get("readers").cloned(),
            expected,
            "app_readers={app_readers}"
        );
        assert!(
            plan["senders"]
                .as_array()
                .into_iter()
                .flatten()
                .all(|sender| sender["module"] != "test-chat-views"),
            "the app server reads a catalog Mason's chat but gets no sender grant: {plan}"
        );
    }
    let captured: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1/role-describe.json"
    )).unwrap();
    let mut antigravity_modules = modules.clone();
    antigravity_modules[1]["module_id"] = json!("occipital");
    for declared in [true, false] {
        let mut description = captured.clone();
        if !declared {
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|v| v != "app_readers");
        }
        let caps = RunnerCapabilities {
            declares_app_readers: super::super::admission::describe_advertises_app_readers(
                &description,
            ),
            declares_delivery_order: true,
            ..Default::default()
        };
        assert_eq!(caps.declares_app_readers, declared);
        let spec = catalog_mason::compose(
            &preflighter,
            &antigravity_modules,
            Path::new("/repo"),
            &Map::new(),
            caps,
            &role,
            false,
        )
        .await
        .unwrap();
        let plan = build_plan(&spec).unwrap().value;
        assert_eq!(
            plan.get("readers").cloned(),
            declared.then(|| json!(["occipital"]))
        );
        assert!(plan["senders"]
            .as_array()
            .into_iter()
            .flatten()
            .all(|sender| sender["module"] != "occipital"));
    }
}

#[tokio::test]
async fn catalog_sidekick_plan_admits_exact_grants_and_lane_sections() {
    use crate::catalog_generation::{CatalogPin, PackageKind};
    use crate::fetch_plan::plan::RunnerCapabilities;
    use crate::persona::role::contract::workers::{worker_contract, ResultChannel};
    use crate::persona::role::launch::{select, CatalogRoleLaunch};
    use crate::sidekick::lanes::Lane;
    use crate::sidekick_lane_plan::{self, catalog};

    let read = json!({"tools":[
        {"name":"read", "capabilities":["code.read/v1"]},
        {"name":"scan", "capabilities":["code.read/v1", "plugin:suite.status/v1"]},
        {"name":"submit_result", "capabilities":["code.read/v1"]},
        {"name":"submit", "capabilities":["code.read/v1"]},
        {"name":"preset_extra", "capabilities":["code.edit/v1"]}
    ]});
    let extra = json!({"tools":[
        {"name":"status", "capabilities":["plugin:suite.status/v1"]},
        {"name":"scan", "capabilities":["plugin:suite.status/v1"]}
    ]});
    let modules = [
        module_fixture("reads", &read),
        module_fixture("status", &extra),
        json!({"module_id": "test-chat-views", "capabilities": {"provides": ["app-server/v1"]}}),
    ];
    let fake = Arc::new(Providers {
        catalogs: [("reads".into(), read), ("status".into(), extra)].into(),
        honors_exclude: true,
        ..Default::default()
    });
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let pin = CatalogPin {
        name: "@example/role-reader".into(),
        incarnation: None,
        version: "1.0.0".into(),
        kind: PackageKind::Role,
        manifest_sha256: "1".repeat(64),
        archive_sha256: "2".repeat(64),
        github: None,
        publisher_fingerprint: "3".repeat(64),
        publisher: None,
        root: false,
    };
    let selection = select(
        worker_contract("prefrontal/reader@1").unwrap(),
        None,
        Some(&pin),
        None,
        None,
    );
    let role = CatalogRoleLaunch::new(&selection, pin,
        vec!["code.read/v1".into(), "plugin:suite.status/v1".into()],
        "Role {{ lane }} {% if tools.status %}live{% endif %} {% if contract.submit_tool %}result{% else %}text{% endif %}".into());

    for (lane, channel, section) in [
        (Lane::Explore, ResultChannel::Tool("submit"), "## Answer"),
        (
            Lane::Explore,
            ResultChannel::Tool("submit_result"),
            "## Answer",
        ),
        (Lane::Map, ResultChannel::Tool("submit"), "## Mapping"),
        (
            Lane::Map,
            ResultChannel::Tool("submit_result"),
            "## Mapping",
        ),
        (Lane::Review, ResultChannel::Text, "## Reply"),
    ] {
        let (composed, material) = catalog::compose(
            &preflighter,
            &modules,
            Path::new("/repo"),
            lane,
            RunnerCapabilities {
                declares_app_readers: true,
                ..Default::default()
            },
            &role,
            channel,
            &json!({}),
        )
        .await
        .unwrap();
        let composed = composed.build().unwrap();
        assert_eq!(composed.plan.value["readers"], json!(["test-chat-views"]));
        assert!(composed.plan.value.get("senders").is_none());
        let expected = if channel == ResultChannel::Tool("submit") {
            vec![
                "ask", "knowhow", "notify", "read", "scan", "status", "submit",
            ]
        } else {
            vec!["ask", "knowhow", "notify", "read", "scan", "status"]
        };
        assert_eq!(composed.plan.tool_names, expected);
        let prompt = material.fixed_prefix();
        let mode = if lane == Lane::Review {
            "text"
        } else {
            "result"
        };
        assert!(
            prompt.starts_with(&format!("Role {} live {mode}\n\n{section}", lane.as_str())),
            "{prompt}"
        );
        assert_eq!(prompt.matches(section).count(), 1);
        if let ResultChannel::Tool(name) = channel {
            assert_eq!(prompt.matches("Finish by calling").count(), 1);
            assert!(prompt.contains(&format!("Finish by calling `{name}`")));
        }
        let answer = sidekick_lane_plan::answer_catalog(
            &json!({"preset":"reader","params":composed.fetch.core_params}),
            &composed.fetch,
        )
        .unwrap();
        let core_names: Vec<_> = answer["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            core_names,
            if channel == ResultChannel::Tool("submit") {
                vec!["ask", "knowhow", "notify", "submit"]
            } else {
                vec!["ask", "knowhow", "notify"]
            }
        );
        assert_eq!(composed.fetch.role_text, prompt);
    }
    let refused = catalog::compose(
        &preflighter,
        &modules[..1],
        Path::new("/repo"),
        Lane::Review,
        Default::default(),
        &role,
        ResultChannel::Text,
        &json!({}),
    )
    .await
    .unwrap();
    assert!(!refused
        .0
        .build()
        .unwrap()
        .plan
        .tool_names
        .iter()
        .any(|name| name == "status"));
    let refused = catalog::compose(
        &preflighter,
        &[],
        Path::new("/repo"),
        Lane::Review,
        Default::default(),
        &role,
        ResultChannel::Text,
        &json!({}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "capability_unavailable");
    assert_eq!(refused.details["tag"], "code.read/v1");
    assert_eq!(refused.details["role"], "@example/role-reader@1.0.0");
}

async fn compose_mode_plan(
    call_modes: bool,
    search: bool,
    kind: super::super::plan::SessionKind,
) -> super::super::plan::PlanSpec {
    use super::super::{plan::*, production};
    let tag = if search {
        PUBLIC_CODE_SEARCH
    } else {
        REPOSITORY_READ
    };
    let catalog = json!({"tools":[
        {"name":"read","capabilities":[tag]},
        {"name":"both","capabilities":[tag],"modes":["classic","codemode"]},
        {"name":"program_only","capabilities":[tag],"modes":["codemode"]},
        {"name":"flow_only","capabilities":[tag],"modes":["flow"]},
        {"name":"future_only","capabilities":[tag],"modes":["future"]},
        {"name":"future_classic","capabilities":[tag],"modes":["future","classic"]},
        {"name":"no_modes","capabilities":[tag],"modes":[]}
    ]});
    let module = if search { "plexus" } else { "aft" };
    let provides = if call_modes {
        json!(["tool-provider/v1", "call-modes/v1"])
    } else {
        json!(["tool-provider/v1"])
    };
    let mut modules = vec![json!({"module_id":module,"capabilities":{"provides":provides}})];
    let mut fake = Providers::default();
    fake.catalogs.insert(module.into(), catalog.clone());
    if search {
        fake.catalogs.insert(
            "aft".into(),
            json!({"tools":[{"name":"repo_read","capabilities":[REPOSITORY_READ]}]}),
        );
        modules.push(json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}}));
        fake.role_capabilities.lock().unwrap().insert(
            module.into(),
            vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()],
        );
        fake.role_tool_capabilities
            .lock()
            .unwrap()
            .insert(module.into(), vec![PUBLIC_CODE_SEARCH.into()]);
    }
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        Arc::new(fake),
        "machine",
    );
    let spec = production::compose_session(
        "broca",
        &preflighter,
        &modules,
        Path::new("/repo"),
        kind,
        worker_role_item("mason"),
        RunnerCapabilities {
            declares_optional_tools: true,
            ..Default::default()
        },
        false,
    )
    .await
    .unwrap();
    let params = if search { json!({}) } else { kind.aft_params() };
    let preset = if search {
        kind.role_preset()
    } else {
        kind.aft_preset()
    };
    let raw = preflighter
        .manifest(
            module,
            Path::new("/repo"),
            preset,
            params.as_object().unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        raw.catalog_tools,
        catalog["tools"].as_array().unwrap().clone(),
        "classic selection must not rewrite the cached provider catalog"
    );
    spec
}

#[tokio::test]
async fn worker_repository_plans_select_classic_modes_only_for_opted_in_providers() {
    assert_mode_plans(false).await;
}

#[tokio::test]
async fn worker_search_plans_select_classic_modes_only_for_opted_in_providers() {
    assert_mode_plans(true).await;
}

#[tokio::test]
async fn current_catalog_plan_digests_are_unchanged_by_call_modes_opt_in() {
    use super::super::{plan::*, production};
    let catalog = plexus_vector("preflight-worker-search.reply.json");
    let fake = search_port(catalog.clone(), true);
    let mut catalogs = fake.catalogs.clone();
    catalogs.insert(
        "aft".into(),
        json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]}),
    );
    let fake = Arc::new(Providers {
        catalogs,
        role_capabilities: Mutex::new(fake.role_capabilities.lock().unwrap().clone()),
        role_tool_capabilities: Mutex::new(fake.role_tool_capabilities.lock().unwrap().clone()),
        ..Default::default()
    });
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake,
        "machine",
    );
    let mut modules = vec![
        module_fixture("plexus", &catalog),
        json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}}),
    ];
    let mut plans = Vec::new();
    for call_modes in [false, true] {
        if call_modes {
            for module in &mut modules {
                module["capabilities"]["provides"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("call-modes/v1"));
            }
        }
        let spec = production::compose_session(
            "broca",
            &preflighter,
            &modules,
            Path::new("/repo"),
            SessionKind::Worker,
            worker_role_item("mason"),
            RunnerCapabilities {
                declares_optional_tools: true,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
        plans.push(build_plan(&spec).unwrap());
    }
    let [legacy, opted_in] = plans.as_slice() else {
        panic!("expected two plans")
    };
    assert_eq!(opted_in.composition_digest, legacy.composition_digest);
    assert_eq!(opted_in.identity, legacy.identity);
    assert_eq!(opted_in.value, legacy.value);
}

#[tokio::test]
async fn magic_context_plans_select_classic_modes_only_for_opted_in_providers() {
    use super::super::{plan::*, production};
    for call_modes in [false, true] {
        let provides = if call_modes {
            json!([
                "tool-provider/v1",
                "compaction-provider/v2",
                "call-modes/v1"
            ])
        } else {
            json!(["tool-provider/v1", "compaction-provider/v2"])
        };
        let modules = vec![
            json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}}),
            json!({"module_id":MAGIC_CONTEXT_PROVIDER,"capabilities":{"provides":provides}}),
        ];
        let fake = Arc::new(Providers {
            catalogs: [
                (
                    "aft".into(),
                    json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]}),
                ),
                (
                    MAGIC_CONTEXT_PROVIDER.into(),
                    json!({"tools":[
                        {"name":"context_default"},
                        {"name":"context_both","modes":["classic","codemode"]},
                        {"name":"context_program","modes":["codemode"]}
                    ]}),
                ),
            ]
            .into(),
            ..Default::default()
        });
        let preflighter = Preflighter::new(
            Arc::new(super::super::preflight::ManifestCache::new()),
            fake,
            "machine",
        );
        let spec = production::compose_session(
            "broca",
            &preflighter,
            &modules,
            Path::new("/repo"),
            SessionKind::Head,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            false,
        )
        .await
        .unwrap();
        let built = build_plan(&spec).unwrap();
        assert!(built.tool_names.contains(&"context_default".into()));
        assert!(built.tool_names.contains(&"context_both".into()));
        assert_eq!(
            built.tool_names.contains(&"context_program".into()),
            !call_modes
        );
    }
}

async fn assert_mode_plans(search: bool) {
    use super::super::plan::*;
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        for call_modes in [false, true] {
            let spec = compose_mode_plan(call_modes, search, kind).await;
            let item = spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == if search { "plexus" } else { "aft" })
                .unwrap();
            let expected = if call_modes {
                vec!["read", "both", "future_classic"]
            } else {
                vec![
                    "read",
                    "both",
                    "program_only",
                    "flow_only",
                    "future_only",
                    "future_classic",
                    "no_modes",
                ]
            };
            assert_eq!(
                item.tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                expected,
                "{kind:?}, call_modes={call_modes}"
            );
            let built = build_plan(&spec).unwrap();
            assert_eq!(
                built.tool_names.contains(&"program_only".to_owned()),
                !call_modes
            );
        }
    }
}

#[tokio::test]
async fn repository_discovery_preserves_protocol_providers_and_skips_capabilities_only_catalogs() {
    let repository = json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]});
    let fake = Arc::new(Providers {
        variantless: ["basal".into(), "cerebellum".into()].into(),
        catalogs: [
            ("aft".into(), repository.clone()),
            ("basal".into(), json!({"tools":[]})),
            ("cerebellum".into(), json!({"tools":[]})),
        ]
        .into(),
        role_capabilities: Mutex::new(
            [(
                "plexus".into(),
                vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()],
            )]
            .into(),
        ),
        role_tool_capabilities: Mutex::new(
            [(
                "plexus".into(),
                vec![
                    "code.search.public/v1".into(),
                    "plexus:code.search/v1".into(),
                    "plexus:web.search/v1".into(),
                    "web.search/v1".into(),
                ],
            )]
            .into(),
        ),
        ..Default::default()
    });
    let modules = vec![
        module_fixture("aft", &repository),
        module_fixture(
            "plexus",
            &plexus_vector("preflight-worker-search.reply.json"),
        ),
        module_fixture("basal", &json!({"tools":[]})),
        module_fixture("cerebellum", &json!({"tools":[]})),
    ];
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let params = super::super::plan::SessionKind::Worker
        .aft_params()
        .as_object()
        .unwrap()
        .clone();
    let providers = discover(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &params,
        false,
    )
    .await;
    assert_eq!(
        providers
            .iter()
            .map(|provider| provider.as_ref().unwrap().module.as_str())
            .collect::<Vec<_>>(),
        ["aft", "basal", "cerebellum"]
    );
    assert_eq!(
        *fake.descriptions.lock().unwrap(),
        ["aft", "basal", "cerebellum", "plexus"]
    );
    // Only the provider listing the role preset gets its variant's params;
    // protocol-only providers are asked for their default catalogs.
    assert_eq!(
        *fake.requests.lock().unwrap(),
        [
            ("aft".into(), default_request()),
            ("aft".into(), json!({"preset":"worker", "params":params})),
            ("basal".into(), default_request()),
            ("cerebellum".into(), default_request()),
        ]
    );
}

#[tokio::test]
async fn existing_role_plan_bytes_are_unchanged_and_providers_are_replaceable() {
    use super::super::{plan::*, production};
    let repository = json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]});
    let context = json!({"tools":[{"name":"ctx_note","capabilities":[CONTEXT_NOTES]}]});
    // This fake ignores params, like an older provider that returns connector
    // tools alongside search. Its catalog must not change existing role plans.
    let mut unfiltered_search = search_fixture().manifest.catalog_tools;
    unfiltered_search.push(json!({"name":"github_write","capabilities":[]}));
    for replacement in [false, true] {
        let repo_id = if replacement {
            "repository-replacement"
        } else {
            AFT_PROVIDER
        };
        let context_id = MAGIC_CONTEXT_PROVIDER;
        let fake = Arc::new(Providers {
            catalogs: [
                (repo_id.into(), repository.clone()),
                (context_id.into(), context.clone()),
                ("plexus".into(), json!({"tools":unfiltered_search})),
            ]
            .into(),
            ..Default::default()
        });
        let modules: Vec<_> = fake
            .catalogs
            .keys()
            .map(|module| {
                let provides = if module == MAGIC_CONTEXT_PROVIDER {
                    vec!["tool-provider/v1", "compaction-provider/v2"]
                } else {
                    vec!["tool-provider/v1"]
                };
                json!({"module_id":module,"capabilities":{"provides":provides}})
            })
            .collect();
        let preflighter = Preflighter::new(
            Arc::new(super::super::preflight::ManifestCache::new()),
            fake,
            "machine",
        );
        for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
            let text = if kind == SessionKind::Head {
                head_persona_item(&PlanModel {
                    provider: "openai".into(),
                    id: "model".into(),
                    variant: None,
                })
            } else {
                worker_role_item("mason")
            };
            let actual = production::compose_session(
                "broca",
                &preflighter,
                &modules,
                Path::new("/repo"),
                kind,
                text.clone(),
                RunnerCapabilities::default(),
                false,
            )
            .await
            .unwrap();
            let mut expected = session_spec(
                kind,
                text,
                &Manifests {
                    core: production::core_manifest(&modules, kind).unwrap(),
                    aft: Some(vec![ComposedTool::new("read", &[REPOSITORY_READ])]),
                    context_provider: Some(ContextProviderManifest {
                        module: MAGIC_CONTEXT_PROVIDER.into(),
                        tools: vec![ComposedTool::new("ctx_note", &[CONTEXT_NOTES])],
                    }),
                    context_provider_compacting: false,
                },
                RunnerCapabilities::default(),
            );
            for item in &mut expected.tool_items {
                if item.item.provider == AFT_PROVIDER {
                    item.item.provider = repo_id.into();
                }
                if item.item.provider == MAGIC_CONTEXT_PROVIDER {
                    item.item.provider = context_id.into();
                }
            }
            for item in &mut expected.system_text_items {
                if item.provider == AFT_PROVIDER {
                    item.provider = repo_id.into();
                }
                if item.provider == MAGIC_CONTEXT_PROVIDER {
                    item.provider = context_id.into();
                }
            }
            assert_eq!(
                build_plan(&actual).unwrap().value,
                build_plan(&expected).unwrap().value,
                "{kind:?}, replacement={replacement}"
            );
        }
    }
}

#[tokio::test]
async fn repository_discovery_reuses_the_plan_preflight_and_refreshes_once() {
    use super::super::{plan::*, production};
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let mut params = kind.aft_params();
        if kind == SessionKind::Worker {
            params["allow_paths"] = json!([{"path":"/approved", "mode":"read"}]);
            params["remote_exec"] = json!({"enabled":true});
        }
        let fake = Arc::new(Providers {
            catalogs: [
                (
                    "replacement-repository".into(),
                    json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]}),
                ),
                (
                    MAGIC_CONTEXT_PROVIDER.into(),
                    json!({"tools":[{"name":"ctx_note","capabilities":[CONTEXT_NOTES]}]}),
                ),
            ]
            .into(),
            expected_requests: [
                (
                    "replacement-repository".into(),
                    json!({"preset":kind.role_preset(), "params":params}),
                ),
                (
                    MAGIC_CONTEXT_PROVIDER.into(),
                    json!({"preset":kind.role_preset(), "params":{}}),
                ),
            ]
            .into(),
            ..Default::default()
        });
        let modules: Vec<_> = fake
            .catalogs
            .keys()
            .map(|module| {
                let provides = if module == MAGIC_CONTEXT_PROVIDER {
                    vec!["tool-provider/v1", "compaction-provider/v2"]
                } else {
                    vec!["tool-provider/v1"]
                };
                json!({"module_id":module,"capabilities":{"provides":provides}})
            })
            .collect();
        let preflighter = Preflighter::new(
            Arc::new(super::super::preflight::ManifestCache::new()),
            fake.clone(),
            "machine",
        );
        for (launch, refresh) in [false, false, true].into_iter().enumerate() {
            let spec = production::compose_session_with_worker_params(
                "broca",
                &preflighter,
                &modules,
                Path::new("/repo"),
                kind,
                worker_role_item("mason"),
                RunnerCapabilities::default(),
                refresh,
                Some(params.clone()),
                false,
                None,
            )
            .await
            .unwrap();
            let repository = spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == "replacement-repository")
                .unwrap();
            assert_eq!(repository.item.preset.as_deref(), Some(kind.role_preset()));
            assert_eq!(repository.item.params, params.as_object().unwrap().clone());
            assert_eq!(
                repository.tools,
                [ComposedTool::new("read", &[REPOSITORY_READ])]
            );
            let requests = fake.requests.lock().unwrap();
            // Both providers are asked for their default catalogs, then their
            // listed variants. A refresh repeats both requests.
            for (module, per_launch) in [("replacement-repository", 2), (MAGIC_CONTEXT_PROVIDER, 2)]
            {
                assert_eq!(
                    requests.iter().filter(|(id, _)| id == module).count(),
                    if launch < 2 {
                        per_launch
                    } else {
                        2 * per_launch
                    },
                    "{kind:?}: {module}"
                );
            }
        }
    }
}

#[tokio::test]
async fn launches_cache_provider_descriptions_and_catalogs_by_plan_request() {
    use super::super::{plan::*, production};
    let fake = Arc::new(Providers {
        catalogs: ["repository-a", "repository-b"]
            .map(|module| {
                (
                    module.into(),
                    json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]}),
                )
            })
            .into(),
        ..Default::default()
    });
    let modules: Vec<_> = fake
        .catalogs
        .keys()
        .map(|module| json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}}))
        .collect();
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    let worker = SessionKind::Worker.aft_params();
    let reader = SessionKind::Reader.aft_params();
    let mut changed_worker = worker.clone();
    changed_worker["remote_exec"] = json!({"enabled":true});
    let mut expected_catalogs = std::collections::HashMap::<String, usize>::new();
    for (kind, params, refresh) in [
        (SessionKind::Worker, worker.clone(), false),
        (SessionKind::Worker, worker.clone(), false),
        (SessionKind::Worker, worker.clone(), false),
        (SessionKind::Reader, reader.clone(), false),
        (SessionKind::Reader, reader.clone(), false),
        (SessionKind::Worker, changed_worker.clone(), false),
        (SessionKind::Worker, changed_worker.clone(), false),
        (SessionKind::Worker, worker.clone(), true),
        (SessionKind::Worker, worker.clone(), false),
        (SessionKind::Reader, reader.clone(), false),
    ] {
        let request = json!({"preset":kind.role_preset(), "params":params});
        // Each repository provider is first asked for its default catalog,
        // cached and refreshed like the plan request.
        for request in [default_request(), request] {
            let key = prefrontal_core::rfc8785::canonical_json(&request).unwrap();
            if refresh {
                // A stale-plan refresh replaces the catalog, not the provider's
                // protocol confirmation, which is valid until its next spawn.
                *expected_catalogs.get_mut(&key).unwrap() += 1;
            } else {
                expected_catalogs.entry(key).or_insert(1);
            }
        }
        let spec = production::compose_session_with_worker_params(
            "broca",
            &preflighter,
            &modules,
            Path::new("/repo"),
            kind,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            refresh,
            Some(params),
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(spec.tool_items[0].item.provider, "repository-a");
        let descriptions = fake.descriptions.lock().unwrap();
        let catalogs = fake.requests.lock().unwrap();
        assert_eq!(
            descriptions.len(),
            2,
            "one role.describe per provider across launches"
        );
        assert_eq!(
            catalogs.len(),
            2 * expected_catalogs.values().sum::<usize>()
        );
        for module in ["repository-a", "repository-b"] {
            assert_eq!(
                descriptions
                    .iter()
                    .filter(|id| id.as_str() == module)
                    .count(),
                1,
                "{module}"
            );
            for (key, expected) in &expected_catalogs {
                let request: Value = serde_json::from_str(key).unwrap();
                assert_eq!(
                    catalogs
                        .iter()
                        .filter(|(id, actual)| id == module && actual == &request)
                        .count(),
                    *expected,
                    "{module}: {key}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_provider_without_repository_reads_gets_only_the_default_catalog_request() {
    use super::super::{plan::*, production};
    let repository = json!({"tools":[{"name":"read","capabilities":[REPOSITORY_READ]}]});
    let cerebellum = json!({"tools":[
        {"name":"browser_use","capabilities":["browser.use/v1"]},
        {"name":"computer_use","capabilities":["computer.use/v1"]},
    ]});
    let fake = Arc::new(Providers {
        catalogs: [
            ("aft".into(), repository.clone()),
            ("cerebellum".into(), cerebellum.clone()),
        ]
        .into(),
        variantless: ["cerebellum".to_owned()].into(),
        ..Default::default()
    });
    let modules = vec![
        module_fixture("aft", &repository),
        module_fixture("cerebellum", &cerebellum),
    ];
    let preflighter = Preflighter::new(
        Arc::new(super::super::preflight::ManifestCache::new()),
        fake.clone(),
        "machine",
    );
    for kind in [SessionKind::Worker, SessionKind::Reader] {
        let spec = production::compose_session(
            "broca",
            &preflighter,
            &modules,
            Path::new("/repo"),
            kind,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            false,
        )
        .await
        .unwrap();
        // The repository provider keeps its session preset and params.
        let repository_item = spec
            .tool_items
            .iter()
            .find(|item| item.item.provider == "aft")
            .unwrap();
        assert_eq!(
            repository_item.item.preset.as_deref(),
            Some(kind.role_preset())
        );
        assert_eq!(
            Value::Object(repository_item.item.params.clone()),
            kind.aft_params()
        );
        // No plan item, tool or system text, belongs to Cerebellum.
        assert!(
            spec.tool_items
                .iter()
                .map(|item| &item.item)
                .chain(&spec.system_text_items)
                .all(|item| item.provider != "cerebellum"),
            "{kind:?}"
        );
        let plan = build_plan(&spec).unwrap();
        let forwarded = plan
            .tool_names
            .iter()
            .any(|name| name == "browser_use" || name == "computer_use");
        assert!(!forwarded, "{kind:?}: {:?}", plan.tool_names);
    }
    let requests = fake.requests.lock().unwrap();
    let sent = |module: &str| {
        requests
            .iter()
            .filter(|(id, _)| id == module)
            .map(|(_, request)| request.clone())
            .collect::<Vec<_>>()
    };
    // No preset, no params and no system_text; the cached default answer
    // serves the second session kind.
    assert_eq!(sent("cerebellum"), [default_request()]);
    assert_eq!(
        sent("aft"),
        [
            default_request(),
            json!({"preset":"worker", "params":SessionKind::Worker.aft_params()}),
            json!({"preset":"reader", "params":SessionKind::Reader.aft_params()}),
        ]
    );
}
