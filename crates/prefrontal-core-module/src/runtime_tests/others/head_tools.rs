use crate::head_directory::HeadDirectory;
use crate::head_tools::discovery_key;
use crate::head_tools::granted_tools;
use crate::head_tools::transport;
use crate::head_tools::CallFailure;
use crate::head_tools::DiscoveryKey;
use crate::head_tools::HeadTools;
use crate::head_tools::Port;
use crate::head_tools::Snapshot;
use crate::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_test_support::test_absolute_path;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use subc_protocol::ErrorBody;
/// The capability providers declared for the catalog filter the tool-provider
/// contract retired; some providers still declare it, and plans must ignore it.
const RETIRED_CATALOG_CAPABILITY_FILTER: &str = "tool-catalog-capability-filter/v1";

mod plugin_programs;
mod reply_deadline;
mod shared_connection;
use prefrontal_core_store::agent_registry::ResidenceHarness;

fn test_preflight_scope() -> crate::flow_relay::HeadScope {
    crate::flow_relay::HeadScope {
        agent_id: "catalog-agent".into(),
        session_id: "catalog-head".into(),
        harness: "runner".into(),
        scope_ref: "fedcba9876543210fedcba9876543210".into(),
        scope_epoch: 7,
        attributes: subc_protocol::scope::ScopeAttributes::default(),
    }
}

/// Core's answer to its own request under a head's session scope. Core's
/// tool-provider handler runs this carrier check before serving any call, so a
/// request core makes to itself gets the same answer here as over subc.
fn core_self_call_admission(
    module: &str,
    op: &str,
    arguments: &Value,
    scope: &crate::flow_relay::HeadScope,
) -> Result<(), String> {
    if module != crate::fetch_plan::plan::CORE_PROVIDER {
        return Ok(());
    }
    let core = subc_protocol::Principal::Reserved {
        module_id: crate::fetch_plan::plan::CORE_PROVIDER.into(),
    };
    let stamp = subc_protocol::scope::ScopeStamp::new(
        core.clone(),
        scope.scope_ref.as_str(),
        scope.scope_epoch,
        subc_protocol::scope::ScopeKind::Head,
    )
    .with_attributes(scope.attributes.clone())
    .with_owner_authorized(true);
    crate::carrier_ops::check(Some(&core), Some(&stamp), &[], op, arguments)
        .map_err(|refusal| format!("{}: {}", refusal.code, refusal.message))
}

#[derive(Default)]
pub(crate) struct Fake {
    modules_override: Mutex<Option<Vec<Value>>>,
    down: AtomicBool,
    ambiguous: AtomicBool,
    browser: AtomicBool,
    pub(crate) catalog_override: Mutex<Option<Value>>,
    head_catalog_override: Mutex<Option<Value>>,
    /// What a catalog read under a session scope answers instead, when set.
    scoped_catalog_override: Mutex<Option<Value>>,
    digest_once: AtomicBool,
    catalog_error: Mutex<Option<String>>,
    catalog_failures_left: std::sync::atomic::AtomicUsize,
    describe_capabilities: Mutex<Option<Vec<String>>>,
    describe_presets: Mutex<Option<Value>>,
    /// The union of catalog tags advertised in `role.describe`.
    tool_capabilities: Mutex<Option<Vec<String>>>,
    pub(crate) other_catalog: Mutex<Option<Value>>,
    pub(crate) other_module: Mutex<Option<&'static str>>,
    other_describe_capabilities: Mutex<Option<Vec<String>>>,
    other_tool_capabilities: Mutex<Option<Vec<String>>>,
    module: Mutex<Option<&'static str>>,
    catalog_requests: Mutex<Vec<(String, Value)>>,
    scoped_preflights: Mutex<Vec<(String, String, u64, String)>>,
    calls: Mutex<Vec<(String, RelayContext, Value)>>,
    pause_call: AtomicBool,
    reply_delay: Mutex<Option<Duration>>,
}
impl Fake {
    fn module(&self) -> &'static str {
        self.module.lock().unwrap().unwrap_or("replacement")
    }
}
impl Port for Fake {
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.scoped_preflights.lock().unwrap().push((
            "tool.catalog".into(),
            scope.scope_ref.clone(),
            scope.scope_epoch,
            scope.session_id.clone(),
        ));
        if let Err(refusal) = core_self_call_admission(module, "tool.catalog", &request, scope) {
            return Box::pin(async move { Err(refusal) });
        }
        if let Some(answer) = self.scoped_catalog_override.lock().unwrap().clone() {
            return Box::pin(async move { Ok(answer) });
        }
        self.catalog(module, root, request)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.scoped_preflights.lock().unwrap().push((
            "role.describe".into(),
            scope.scope_ref.clone(),
            scope.scope_epoch,
            scope.session_id.clone(),
        ));
        if let Err(refusal) = core_self_call_admission(module, "role.describe", &json!({}), scope) {
            return Box::pin(async move { Err(refusal) });
        }
        self.describe(module, root)
    }
    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<crate::head_tools::RouteLease, ErrorBody>> {
        Box::pin(async { Ok(Box::new(()) as crate::head_tools::RouteLease) })
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async {
            if let Some(modules) = self.modules_override.lock().unwrap().clone() {
                return Ok(modules);
            }
            let provider =
                json!({"module_id":self.module(),"capabilities":{"provides":["tool-provider/v1"]}});
            let mut modules = vec![provider, json!({"module_id":"not-a-provider"})];
            if self.other_catalog.lock().unwrap().is_some() {
                modules.push(json!({"module_id":self.other_module.lock().unwrap().unwrap_or("other-provider"),"capabilities":{"provides":["tool-provider/v1"]}}));
            }
            Ok(modules)
        })
    }
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.catalog_requests
                .lock()
                .unwrap()
                .push((module.to_owned(), request.clone()));
            if self.digest_once.swap(false, Ordering::SeqCst) {
                return Ok(json!({"generation":1,"catalog_digest":"digest"}));
            }
            let other_provider = module != self.module();
            let mut answer = if other_provider {
                let other_module = *self.other_module.lock().unwrap();
                assert_eq!(module, other_module.unwrap_or("other-provider"));
                self.other_catalog.lock().unwrap().clone().unwrap()
            } else {
                self.catalog_override
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(catalog)
            };
            if let Some(error) = self.catalog_error.lock().unwrap().clone() {
                return Err(error);
            }
            if self
                .catalog_failures_left
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                return Err("preflight_unavailable: timeout".into());
            }
            if self.down.load(Ordering::SeqCst) {
                return Err("down".into());
            }
            if self.browser.load(Ordering::SeqCst) {
                answer["tools"][1]["capabilities"] = json!(["browser.use/v1"]);
            }
            assert!(request["params"].get("capabilities").is_none(), "{request}");
            if request["preset"] == "head" {
                if let Some(head) = self.head_catalog_override.lock().unwrap().clone() {
                    answer = head;
                }
            }
            Ok(answer)
        })
    }
    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> BoxFuture<'a, Result<Value, String>> {
        let other_provider = module != self.module();
        let (capabilities, tool_capabilities) = if other_provider {
            (
                self.other_describe_capabilities.lock().unwrap().clone(),
                self.other_tool_capabilities.lock().unwrap().clone(),
            )
        } else {
            (
                self.describe_capabilities.lock().unwrap().clone(),
                self.tool_capabilities.lock().unwrap().clone(),
            )
        };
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
        .with_capabilities(capabilities.unwrap_or_default());
        if let Some(tool_capabilities) = tool_capabilities {
            description = description.with_tool_capabilities(tool_capabilities);
        }
        let mut answer = serde_json::to_value(description).unwrap();
        if let Some(presets) = self.describe_presets.lock().unwrap().clone() {
            answer["presets"] = presets;
        }
        Box::pin(async move { Ok(answer) })
    }
    fn call<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(async move {
            if self.down.load(Ordering::SeqCst) {
                return Err(CallFailure::NotSent("provider down".into()));
            }
            sent.store(true, Ordering::SeqCst);
            self.calls.lock().unwrap().push((
                module.into(),
                context.clone(),
                serde_json::from_slice(&frame).unwrap(),
            ));
            if self.pause_call.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            let delay = *self.reply_delay.lock().unwrap();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            if self.ambiguous.load(Ordering::SeqCst) {
                Err(CallFailure::Unknown("lost reply".into()))
            } else {
                Ok(json!({"outcome":"reply","replyJson":"{ \"opaque\" : true }"}))
            }
        })
    }
}

#[tokio::test]
async fn scoped_discovery_isolated_from_legacy_registration_and_other_epochs() {
    let (relay, fake, _) = fixture();
    let root = Path::new(test_absolute_path!("/project"));
    let legacy = relay.tools(root, &Value::Null).await.unwrap();
    assert!(!legacy["tools"].as_array().unwrap().is_empty());
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[]}));
    let mut scope = test_preflight_scope();
    let scoped = relay
        .scoped_tools(root, &Value::Null, &scope)
        .await
        .unwrap();
    assert!(scoped["tools"].as_array().unwrap().is_empty());
    *fake.catalog_override.lock().unwrap() = Some(catalog());
    scope.scope_epoch = 8;
    let next = relay
        .scoped_tools(root, &Value::Null, &scope)
        .await
        .unwrap();
    assert!(!next["tools"].as_array().unwrap().is_empty());
    assert_eq!(
        *fake.scoped_preflights.lock().unwrap(),
        vec![
            (
                "role.describe".into(),
                "fedcba9876543210fedcba9876543210".into(),
                7,
                "catalog-head".into()
            ),
            (
                "tool.catalog".into(),
                "fedcba9876543210fedcba9876543210".into(),
                7,
                "catalog-head".into()
            ),
            (
                "role.describe".into(),
                "fedcba9876543210fedcba9876543210".into(),
                8,
                "catalog-head".into()
            ),
            (
                "tool.catalog".into(),
                "fedcba9876543210fedcba9876543210".into(),
                8,
                "catalog-head".into()
            ),
        ]
    );
}

#[tokio::test]
async fn registration_with_a_calling_session_discovers_under_its_scope() {
    let (relay, fake, store) = fixture();
    let scope =
        crate::flow_relay::FlowScopeDirectory::resolve_head_scope(store.as_ref(), "head").unwrap();
    relay
        .session_catalog(
            None,
            &json!({"callerDirectory":test_absolute_path!("/project"), "callerSession":"head"}),
        )
        .await
        .unwrap();
    assert_eq!(
        *fake.scoped_preflights.lock().unwrap(),
        vec![
            (
                "role.describe".into(),
                scope.scope_ref.clone(),
                scope.scope_epoch,
                "head".into()
            ),
            (
                "tool.catalog".into(),
                scope.scope_ref,
                scope.scope_epoch,
                "head".into()
            ),
        ]
    );
    let error = relay
        .session_catalog(
            None,
            &json!({"callerDirectory":test_absolute_path!("/project"), "callerSession":"missing"}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "provider_preflight_scope_unavailable");
}

#[tokio::test]
async fn run_catalog_reads_modes_from_provider_catalog_not_manifest() {
    let fake = Arc::new(Fake::default());
    *fake.modules_override.lock().unwrap() = Some(vec![
        json!({"module_id":"replacement","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[{"name":"stale_manifest_tool","modes":["codemode"]}]}]}),
        json!({"module_id":"not-run-capable","capabilities":{"provides":["tool-provider/v1"]}}),
    ]);
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[
        {"name":"browser_use","modes":["classic","codemode"]}, {"name":"classic_only"}
    ]}));
    let tools = Arc::new(HeadTools::with_port(fixture_store(), fake.clone()));
    let scope = test_preflight_scope();
    let modules = tools
        .run_catalog(Path::new(test_absolute_path!("/project")), &scope)
        .await
        .unwrap();
    assert_eq!(
        *fake.scoped_preflights.lock().unwrap(),
        vec![(
            "tool.catalog".into(),
            "fedcba9876543210fedcba9876543210".into(),
            7,
            "catalog-head".into()
        )]
    );
    assert_eq!(
        crate::codemode_scope::catalog(&modules).unwrap(),
        vec![crate::codemode_scope::CatalogTool {
            tool: "browser_use".into(),
            module: "replacement".into(),
            op: "browser_use".into(),
            capabilities: Vec::new(),
        }]
    );
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        vec![("replacement".into(), json!({}))]
    );
}

#[tokio::test]
async fn call_modes_select_direct_head_tools_without_narrowing_the_run_catalog() {
    let (relay, fake, _) = fixture();
    *fake.modules_override.lock().unwrap() = Some(vec![json!({
        "module_id":"replacement",
        "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}
    })]);
    let mut answer = json!({"tools":[
        {"name":"default"},
        {"name":"both","modes":["classic","codemode"]},
        {"name":"program_only","modes":["codemode"]},
        {"name":"flow_only","modes":["flow"]}
    ]});
    for tool in answer["tools"].as_array_mut().unwrap() {
        tool["description"] = json!("provider description");
        tool["input_schema"] = json!({"type":"object"});
        tool["capabilities"] = json!(["code.search.public/v1"]);
    }
    answer["tools"][2]["capabilities"] = json!(["web.search/v1"]);
    answer["tools"][3]["capabilities"] = json!(["browser.use/v1"]);
    *fake.catalog_override.lock().unwrap() = Some(answer);
    let direct = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    assert_eq!(
        direct["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["both", "default"]
    );
    assert_eq!(
        direct["served_capabilities"],
        json!(["browser.use/v1", "code.search.public/v1", "web.search/v1"])
    );
    let modules = relay
        .run_catalog(
            Path::new(test_absolute_path!("/project")),
            &test_preflight_scope(),
        )
        .await
        .unwrap();
    assert_eq!(
        crate::codemode_scope::catalog(&modules)
            .unwrap()
            .iter()
            .map(|tool| tool.tool.as_str())
            .collect::<Vec<_>>(),
        ["both", "program_only"]
    );
}

#[tokio::test]
async fn direct_head_modes_ignore_unknown_strings_and_legacy_provider_modes() {
    for call_modes in [false, true] {
        let (relay, fake, _) = fixture();
        let provides = if call_modes {
            json!(["tool-provider/v1", "call-modes/v1"])
        } else {
            json!(["tool-provider/v1"])
        };
        *fake.modules_override.lock().unwrap() = Some(vec![json!({
            "module_id":"replacement", "capabilities":{"provides":provides}
        })]);
        let mut answer = catalog();
        answer["tools"][0]["modes"] = json!(["future"]);
        answer["tools"][1]["modes"] = json!(["future", "classic"]);
        answer["tools"][2]["modes"] = json!(["codemode"]);
        answer["tools"][2]["capabilities"] = json!(["code.search.public/v1"]);
        *fake.catalog_override.lock().unwrap() = Some(answer);
        let direct = relay
            .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
            .await
            .unwrap();
        assert_eq!(
            direct["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            if call_modes {
                vec!["a_tool"]
            } else {
                vec!["a_tool", "hidden", "z_tool"]
            }
        );
    }
}

#[tokio::test]
async fn current_head_catalog_snapshot_digest_is_unchanged() {
    // The digest includes the native root: only the root's `C:` differs on Windows.
    let expected = if cfg!(windows) {
        "23dc461d9c6b053841e492ab7afb102af8b52b74a425f0a74aa117dcf9859072"
    } else {
        "1ea5167b8cc0dc0cbad0dab77fc3d7f3e6c3a8e50ab3e8853b1c32432bd29841"
    };
    for call_modes in [false, true] {
        let (relay, fake, _) = fixture();
        if call_modes {
            *fake.modules_override.lock().unwrap() = Some(vec![json!({
                "module_id":"replacement",
                "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}
            })]);
        }
        let direct = relay
            .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
            .await
            .unwrap();
        assert_eq!(direct["snapshot"], expected);
    }
}

fn fixture() -> (Arc<HeadTools>, Arc<Fake>, Arc<AlfonsoCoreStore>) {
    fixture_with_scope(true)
}

fn fixture_with_scope(register_scope: bool) -> (Arc<HeadTools>, Arc<Fake>, Arc<AlfonsoCoreStore>) {
    fixture_with_harness(register_scope, ResidenceHarness::OpenCode)
}

fn fixture_with_harness(
    register_scope: bool,
    harness: ResidenceHarness,
) -> (Arc<HeadTools>, Arc<Fake>, Arc<AlfonsoCoreStore>) {
    let store = crate::test_support::head_tools::store_with_harness(register_scope, harness);
    let fake = Arc::new(Fake::default());
    (
        Arc::new(HeadTools::with_port(store.clone(), fake.clone())),
        fake,
        store,
    )
}
async fn params(relay: &Arc<HeadTools>) -> Value {
    let tools = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    json!({"name":"a_tool","snapshot":tools["snapshot"],"callerSession":"head","callerDirectory":test_absolute_path!("/project"),"arguments":{"unchanged":true},"callerOrigin":{"call_key":"native-key","message_position":{"message_id":"msg","index":0}}})
}

#[tokio::test]
async fn cleared_result_replay_refuses_without_another_provider_call() {
    let (relay, fake, store) = fixture();
    let request = params(&relay).await;
    let first = relay.serve(None, &request, store.as_ref()).await.unwrap();
    assert_eq!(
        relay.serve(None, &request, store.as_ref()).await.unwrap(),
        first
    );
    let after_window = crate::relay_custody::now_ms()
        + prefrontal_core_store::relay_record::RELAY_RESULT_REPLAY_WINDOW_MS
        + 1000;
    assert_eq!(store.sweep_relay_results(after_window).unwrap(), 1);
    let error = relay
        .serve(None, &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(error.code, "result_no_longer_held");
    assert_eq!(error.message, "result no longer held");
    assert_eq!(fake.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn discovery_uses_declarations_and_only_granted_tags() {
    let (relay, _, _) = fixture();
    let answer = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    assert_eq!(answer["tools"].as_array().unwrap().len(), 2);
    assert!(answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["module_id"] == "replacement"));
    let mut c = catalog();
    c["tools"][0]["capabilities"] = json!(["code.search/v1"]);
    assert_eq!(
        granted_tools(&BTreeMap::from([("other".into(), c)]), &Value::Null)
            .unwrap()
            .len(),
        1
    );
    // The removed `websearch` and `disabled_tools` settings narrow nothing.
    let stale = relay
        .tools(
            Path::new(test_absolute_path!("/project")),
            &json!({"websearch":"off","disabled_tools":["a_tool"]}),
        )
        .await
        .unwrap();
    assert_eq!(stale["tools"].as_array().unwrap().len(), 2);
}

#[test]
fn two_providers_of_one_granted_tag_project_neither() {
    let catalogs = BTreeMap::from([("one".into(), catalog()), ("two".into(), catalog())]);
    assert!(granted_tools(&catalogs, &Value::Null).unwrap().is_empty());
}

#[tokio::test]
async fn catalog_reads_refresh_discovery_once_a_minute_unless_a_module_spawns() {
    let (relay, fake, _) = fixture();
    let root = Path::new(test_absolute_path!("/project"));
    // A cold key is discovered in place before the first answer.
    relay.tools(root, &Value::Null).await.unwrap();
    let catalog_reads = || fake.catalog_requests.lock().unwrap().len();
    let after_cold = catalog_reads();
    assert!(after_cold > 0);
    for _ in 0..3 {
        relay.tools(root, &Value::Null).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        catalog_reads(),
        after_cold,
        "reads within a minute of a refresh must not start another"
    );
    // A spawned module may serve another catalog: the next read refreshes.
    crate::runner_head_refresh::provider_spawned();
    relay.tools(root, &Value::Null).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while catalog_reads() == after_cold {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a read after a spawn refreshes discovery");
    assert_eq!(catalog_reads(), after_cold * 2);
}

#[tokio::test]
async fn a_provider_that_withdraws_its_head_tools_or_leaves_the_catalog_serves_nothing() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    *fake.describe_capabilities.lock().unwrap() =
        Some(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
    *fake.tool_capabilities.lock().unwrap() = Some(vec!["web.search/v1".into()]);
    let web_catalog = json!({"tools":[{
        "name":"z_tool", "description":"Web", "input_schema":{"type":"object"}, "capabilities":["web.search/v1"]
    }]});
    *fake.catalog_override.lock().unwrap() = Some(web_catalog.clone());
    let root = Path::new(test_absolute_path!("/web"));
    let config = json!({"websearch":"plexus"});
    let served = |answer: Value| answer["tools"].as_array().unwrap().len();
    assert_eq!(served(relay.tools(root, &config).await.unwrap()), 1);
    // The provider's new build answers, but serves no head capability.
    *fake.tool_capabilities.lock().unwrap() = Some(vec!["basal:other/v1".into()]);
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[{
        "name":"other", "capabilities":["basal:other/v1"]
    }]}));
    relay.refresh(root).await;
    assert_eq!(served(relay.tools(root, &config).await.unwrap()), 0);
    *fake.tool_capabilities.lock().unwrap() = Some(vec!["web.search/v1".into()]);
    *fake.catalog_override.lock().unwrap() = Some(web_catalog);
    relay.refresh(root).await;
    assert_eq!(served(relay.tools(root, &config).await.unwrap()), 1);
    // The module is no longer listed as a tool provider at all.
    *fake.modules_override.lock().unwrap() = Some(vec![json!({"module_id":"not-a-provider"})]);
    relay.refresh(root).await;
    assert_eq!(served(relay.tools(root, &config).await.unwrap()), 0);
}

#[tokio::test]
async fn discovery_for_scopes_no_longer_live_is_forgotten() {
    let (relay, _, _) = fixture();
    let root = Path::new(test_absolute_path!("/project"));
    let scope = test_preflight_scope();
    relay
        .scoped_tools(root, &Value::Null, &scope)
        .await
        .unwrap();
    relay.tools(root, &Value::Null).await.unwrap();
    let scoped = discovery_key(root, Some(&scope));
    let known = |key: &DiscoveryKey| relay.catalogs.lock().unwrap().providers.contains_key(key);
    assert!(known(&scoped));
    // A new epoch waiting for the daemon still lets calls on the old one read.
    relay.retain_live_discovery(&std::collections::HashMap::from([(
        scope.scope_ref.as_str(),
        scope.scope_epoch + 1,
    )]));
    assert!(known(&scoped));
    relay.retain_live_discovery(&std::collections::HashMap::from([(
        scope.scope_ref.as_str(),
        scope.scope_epoch + 2,
    )]));
    assert!(!known(&scoped));
    relay.retain_live_discovery(&std::collections::HashMap::new());
    assert!(
        known(&discovery_key(root, None)),
        "unscoped discovery is per project root"
    );
}

/// Each agent has a session scope and mostly a project of its own, so without
/// sharing, one provider catalog would be held once per agent.
#[tokio::test]
async fn agents_with_equal_catalogs_share_one_copy() {
    let (relay, fake, _) = fixture();
    let roots = [
        Path::new(test_absolute_path!("/project-a")),
        Path::new(test_absolute_path!("/project-b")),
    ];
    let mut other = test_preflight_scope();
    other.scope_ref = "0123456789abcdef0123456789abcdef".into();
    let scopes = [test_preflight_scope(), other];
    let mut snapshots = Vec::new();
    for (root, scope) in roots.into_iter().zip(&scopes) {
        let listing = relay.scoped_tools(root, &Value::Null, scope).await.unwrap();
        assert!(!listing["tools"].as_array().unwrap().is_empty());
        snapshots.push(listing["snapshot"].as_str().unwrap().to_owned());
    }
    let keys = [
        discovery_key(roots[0], Some(&scopes[0])),
        discovery_key(roots[1], Some(&scopes[1])),
    ];
    let provider = fake.module();
    {
        let state = relay.catalogs.lock().unwrap();
        assert!(Arc::ptr_eq(
            &state.providers[&keys[0]][provider],
            &state.providers[&keys[1]][provider],
        ));
        assert_ne!(snapshots[0], snapshots[1]);
        assert!(Arc::ptr_eq(
            &state.snapshots[&snapshots[0]].tools,
            &state.snapshots[&snapshots[1]].tools,
        ));
    }
    // A provider may answer one agent differently, and that agent only.
    let mut changed = catalog();
    changed["tools"][1]["description"] = json!("changed");
    *fake.catalog_override.lock().unwrap() = Some(changed);
    relay.refresh_in(roots[1], Some(&scopes[1])).await;
    let state = relay.catalogs.lock().unwrap();
    assert_ne!(
        state.providers[&keys[0]][provider],
        state.providers[&keys[1]][provider]
    );
}

/// Every discovery key in production belongs to a session scope: run- and
/// flow-stamped catalog reads are refused, and a codemode run's catalog and
/// the task that keeps the run's provider routes open (`run_routes`) read
/// under the run's parent session scope. So that task's discovery survives
/// pruning for as long as the parent is live.
#[tokio::test]
async fn a_codemode_runs_route_keeper_discovers_under_its_parent_session_scope() {
    use crate::flow_relay::FlowScopeDirectory;
    let (relay, _, store) = fixture();
    let root = Path::new(test_absolute_path!("/project"));
    let head = store.resolve_head_scope("head").unwrap();
    let context = RelayContext {
        session: "head".into(),
        harness: "opencode".into(),
        project_root: test_absolute_path!("/project").into(),
        project_id: None,
        facts: Value::Null,
        origin: None,
        scope: Some(json!({"ref":head.scope_ref, "scope_epoch":head.scope_epoch, "kind":"head"})),
    };
    let keeper = relay.context_preflight_scope(&context).unwrap();
    assert_eq!(keeper.scope_ref, head.scope_ref);
    relay
        .catalog_serving(root, &["web.search/v1"], &keeper)
        .await
        .unwrap();
    relay.retain_live_discovery(&std::collections::HashMap::from([(
        head.scope_ref.as_str(),
        head.scope_epoch,
    )]));
    assert!(relay
        .catalogs
        .lock()
        .unwrap()
        .providers
        .contains_key(&discovery_key(root, Some(&keeper))));
}

#[tokio::test]
async fn ordering_and_handover_bytes_are_provider_owned() {
    let (relay, _, _) = fixture();
    let a = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    let b = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    assert_eq!(a, b);
    assert_eq!(a["tools"][0]["name"], "a_tool");
    assert_eq!(a["tools"][1]["name"], "z_tool");
    assert_eq!(a["tools"][1]["description"], "verbatim\nZ ");
    assert_eq!(
        a["tools"][1]["schema"],
        catalog()["tools"][0]["input_schema"]
    );
}

#[tokio::test]
async fn catalog_changes_without_restart_leave_registered_snapshots_unchanged() {
    let (relay, fake, store) = fixture();
    let request = params(&relay).await;
    let mut changed = catalog();
    changed["tools"][1]["description"] = json!("new description");
    changed["tools"][1]["input_schema"] = json!({"required":["new_argument"]});
    changed["tools"][1]["capabilities"] = json!(["browser.use/v1"]);
    *fake.catalog_override.lock().unwrap() = Some(changed);
    relay
        .refresh(Path::new(test_absolute_path!("/project")))
        .await;
    assert_eq!(
        relay.serve(None, &request, store.as_ref()).await.unwrap()["outcome"],
        "reply"
    );
    assert_eq!(fake.calls.lock().unwrap().len(), 1);
    let state = relay.catalogs.lock().unwrap();
    let registered = &state.snapshots[request["snapshot"].as_str().unwrap()];
    assert_eq!(registered.tools[0]["description"], "A");
    assert_eq!(
        registered.tools[0]["schema"],
        catalog()["tools"][1]["input_schema"]
    );
    assert_eq!(
        registered.tools[0]["capabilities"],
        catalog()["tools"][1]["capabilities"]
    );
}

#[tokio::test]
async fn uniform_origin_sends_message_position_to_plexus() {
    let (relay, fake, store) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    let request = params(&relay).await;
    relay.serve(None, &request, store.as_ref()).await.unwrap();
    let calls = fake.calls.lock().unwrap();
    let (module, context, frame) = &calls[0];
    assert_eq!(module, "plexus");
    assert_eq!(
        frame["origin"],
        json!({"carrier":{"kind":"unverified"}, "call_key":"native-key", "message_position":{"message_id":"msg", "index":0}})
    );
    assert_eq!(
        context.origin.as_ref().unwrap()["message_position"],
        request["callerOrigin"]["message_position"]
    );
}

#[tokio::test]
async fn cerebellum_bound_provider_origin_keeps_message_position() {
    let (relay, fake, store) = fixture();
    *fake.module.lock().unwrap() = Some("cerebellum");
    let request = params(&relay).await;
    relay.serve(None, &request, store.as_ref()).await.unwrap();
    let calls = fake.calls.lock().unwrap();
    let (module, context, frame) = &calls[0];
    assert_eq!(module, "cerebellum");
    assert_eq!(
        frame["origin"],
        json!({"carrier":{"kind":"unverified"}, "call_key":"native-key", "message_position":{"message_id":"msg", "index":0}})
    );
    assert_eq!(context.origin.as_ref().unwrap(), &frame["origin"]);
}

#[tokio::test]
async fn provider_down_keeps_tool_and_errors_by_name() {
    let (relay, fake, store) = fixture();
    let request = params(&relay).await;
    let before = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    fake.down.store(true, Ordering::SeqCst);
    relay
        .refresh(Path::new(test_absolute_path!("/project")))
        .await;
    assert_eq!(
        before,
        relay
            .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
            .await
            .unwrap()
    );
    let error = relay
        .serve(None, &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(error.code, "provider_not_sent");
    assert!(error.message.contains("a_tool"));
}

#[tokio::test(start_paused = true)]
async fn runner_head_start_catalog_retries_cold_failures_and_retains_complete_snapshot() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("magic-context");
    let root = Path::new(test_absolute_path!("/project"));
    let scope = test_preflight_scope();
    fake.catalog_failures_left.store(1, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    let tools = relay
        .scoped_start_tools(root, &Value::Null, &scope)
        .await
        .unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert!(!tools["tools"].as_array().unwrap().is_empty());
    *fake.catalog_error.lock().unwrap() = Some("preflight_unavailable: timeout".into());
    let retained = relay
        .scoped_start_tools(root, &Value::Null, &scope)
        .await
        .unwrap();
    assert_eq!(retained, tools);
}

#[tokio::test(start_paused = true)]
async fn runner_head_start_catalog_refuses_without_an_answer_at_the_shared_deadline() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("magic-context");
    *fake.catalog_error.lock().unwrap() = Some("preflight_unavailable: timeout".into());
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(2);
    let error = relay
        .scoped_start_tools_until(
            Path::new(test_absolute_path!("/project")),
            &Value::Null,
            &test_preflight_scope(),
            deadline,
        )
        .await
        .unwrap_err();
    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert_eq!(error.code, "runner_head_provider_late");
    assert_eq!(
        error.detail.unwrap(),
        json!({"provider":"magic-context","stage":"tool.catalog","retryable":true})
    );
}

#[tokio::test(start_paused = true)]
async fn runner_head_start_lists_core_without_core_describing_itself_under_the_scope() {
    // Core is one of the providers a head's start must hear from. Asked over
    // subc under the head's scope, core refuses its own `role.describe` (the
    // fake answers core's requests through core's real carrier check), so a
    // start that asked would retry until its deadline and then fail.
    let (relay, fake, _) = core_sidekick_fixture();
    let scope = test_preflight_scope();
    let started = tokio::time::Instant::now();
    let tools = relay
        .scoped_start_tools(
            Path::new(test_absolute_path!("/project")),
            &json!({"provider_sidekick": true}),
            &scope,
        )
        .await
        .unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
    let names: Vec<&str> = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"sidekick"), "{names:?}");
    assert!(names.contains(&"a_tool"), "{names:?}");
    let preflights: Vec<String> = fake
        .scoped_preflights
        .lock()
        .unwrap()
        .iter()
        .map(|(op, ..)| op.clone())
        .collect();
    assert_eq!(preflights, ["tool.catalog"]);
}

#[tokio::test]
async fn catalog_refresh_logs_provider_failures_and_preserves_last_good_catalog() {
    const CHILD: &str = "PREFRONTAL_TEST_HEAD_CATALOG_REFRESH_LOG";
    let project = test_absolute_path!("/project");
    let cold_project = test_absolute_path!("/cold-project");
    if std::env::var_os(CHILD).is_none() {
        // A child test process exposes stderr without replacing the global logger.
        let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .env(CHILD, "1")
            .args([
                "--exact",
                "runtime_tests::others::head_tools::catalog_refresh_logs_provider_failures_and_preserves_last_good_catalog",
                "--nocapture",
            ])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "child test failed: {}\n{stderr}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(
            stderr
                .matches(&format!("[head-tools] catalog refresh: provider=replacement root={project} failed: catalog_unavailable: provider offline"))
                .count(),
            1,
            "{stderr}"
        );
        assert_eq!(
            stderr
                .matches(&format!("[head-tools] catalog refresh: provider=replacement root={project} answered without a tools array (keys: unexpected)"))
                .count(),
            1,
            "{stderr}"
        );
        assert_eq!(
            stderr
                .matches(&format!("[head-tools] catalog refresh: provider=replacement root={cold_project} failed: catalog_unavailable: provider offline"))
                .count(),
            1,
            "{stderr}"
        );
        assert_eq!(
            stderr
                .matches(&format!("[head-tools] catalog refresh: provider=replacement root={cold_project} cold registration finished with no catalog"))
                .count(),
            1,
            "{stderr}"
        );
        return;
    }

    let (relay, fake, _) = fixture();
    let root = Path::new(project);
    relay.tools(root, &Value::Null).await.unwrap();
    let last_good =
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"].clone();

    *fake.catalog_error.lock().unwrap() = Some("catalog_unavailable: provider offline".into());
    relay.refresh(root).await;
    assert_eq!(
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"],
        last_good
    );

    *fake.catalog_error.lock().unwrap() = None;
    *fake.catalog_override.lock().unwrap() = Some(json!({"unexpected":[]}));
    relay.refresh(root).await;
    assert_eq!(
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"],
        last_good
    );

    let (cold, cold_fake, _) = fixture();
    *cold_fake.catalog_error.lock().unwrap() = Some("catalog_unavailable: provider offline".into());
    cold.tools(Path::new(cold_project), &Value::Null)
        .await
        .unwrap();
}

#[tokio::test]
async fn catalog_refresh_keeps_head_tags_from_the_listed_preset() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    *fake.describe_capabilities.lock().unwrap() =
        Some(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
    *fake.describe_presets.lock().unwrap() = Some(json!(["head", "worker", "reader"]));
    let z = json!({"name":"z_tool", "description":"Web", "input_schema":{"type":"object"}, "capabilities":["web.search/v1"]});
    let a = json!({"name":"a_tool", "description":"Code", "input_schema":{"type":"object"}, "capabilities":["code.search.public/v1"]});
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[]}));
    *fake.head_catalog_override.lock().unwrap() = Some(json!({"tools":[
        z, a,
        {"name":"github_read", "description":"Read", "input_schema":{"type":"object"}, "capabilities":["github.read/v1"]},
        {"name":"untagged", "description":"No grant", "input_schema":{"type":"object"}}
    ]}));
    let root = Path::new(test_absolute_path!("/project"));
    let config = json!({"websearch":"plexus"});
    let catalog = relay.tools(root, &config).await.unwrap();
    assert_eq!(catalog["tools"][0]["name"], "a_tool");
    assert_eq!(catalog["tools"][1]["name"], "z_tool");
    assert_eq!(
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["plexus"]["tools"],
        json!([z, a])
    );
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        [
            ("plexus".into(), json!({"params":{}})),
            ("plexus".into(), json!({"preset":"head","params":{}})),
        ]
    );

    *fake.head_catalog_override.lock().unwrap() = Some(json!({"tools":[a, z]}));
    relay.refresh(root).await;
    let same = relay.tools(root, &config).await.unwrap();
    assert_eq!(
        same, catalog,
        "order of the answer and unrelated tools must not change the head snapshot"
    );
}

#[tokio::test]
async fn catalog_refresh_logs_an_empty_preset_once_per_provider() {
    const CHILD: &str = "PREFRONTAL_TEST_EMPTY_HEAD_CATALOG_LOG";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .env(CHILD, "1")
            .args(["--exact", "runtime_tests::others::head_tools::catalog_refresh_logs_an_empty_preset_once_per_provider", "--nocapture"])
            .output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "{}\n{stderr}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(
            stderr
                .matches("provider=plexus listed no tools for heads")
                .count(),
            1,
            "{stderr}"
        );
        return;
    }
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    *fake.describe_presets.lock().unwrap() = Some(json!(["head"]));
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[]}));
    for root in [
        test_absolute_path!("/first"),
        test_absolute_path!("/second"),
    ] {
        let catalog = relay.tools(Path::new(root), &Value::Null).await.unwrap();
        assert_eq!(catalog["tools"], json!([]));
    }
}

#[tokio::test]
async fn head_tools_program_catalog_does_not_offer_web_search_without_an_admitted_owner() {
    let (relay, fake, _) = fixture();
    let core = prefrontal_core::MODULE_ID;
    *fake.module.lock().unwrap() = Some(core);
    *fake.other_module.lock().unwrap() = Some("plexus");
    *fake.modules_override.lock().unwrap() = Some(vec![
        json!({"module_id":core,"capabilities":{"provides":["tool-provider/v1","call-modes/v1",crate::codemode_head::CAPABILITY]}}),
        json!({"module_id":"plexus","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}}),
    ]);
    *fake.catalog_override.lock().unwrap() = Some(
        crate::forwarding_provider::answer_catalog(
            &json!({}),
            &crate::forwarding_provider::ServedTools::from_catalog_modules(&[]),
        )
        .unwrap(),
    );
    *fake.other_catalog.lock().unwrap() = Some(
        crate::fetch_plan::capability_preset_catalog_fixture("plexus", "head"),
    );

    let modules = relay
        .run_catalog(
            Path::new(test_absolute_path!("/project")),
            &test_preflight_scope(),
        )
        .await
        .unwrap();
    let catalog = crate::codemode_scope::catalog_for_parent(&modules, true).unwrap();
    assert!(catalog.iter().all(|tool| tool.tool != "web_search"));
    assert!(catalog
        .iter()
        .any(|tool| tool.tool == "code_search" && tool.module == "plexus"));
}

/// tool-provider 0.10.5 and 0.10.6 define four more unprefixed capability
/// tags: `tool.view/v1` (the tool's calls have an interface view the apps can
/// render) and `llm.classify/v1`, `llm.extract/v1`, `llm.complete/v1`
/// (single-call model tools). A reader on a tool-provider release that does
/// not define a tag refuses the whole `role.describe` answer, which would drop
/// every tool of that provider. Core must accept a describe and catalog
/// carrying each tag and still serve the provider's granted tools.
#[tokio::test]
async fn describe_and_catalog_carrying_newly_defined_tags_are_accepted() {
    for tag in [
        "tool.view/v1",
        "llm.classify/v1",
        "llm.extract/v1",
        "llm.complete/v1",
    ] {
        let (relay, fake, _) = fixture();
        *fake.module.lock().unwrap() = Some("aft");
        *fake.describe_capabilities.lock().unwrap() =
            Some(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
        *fake.tool_capabilities.lock().unwrap() =
            Some(vec!["code.search.public/v1".into(), tag.into()]);
        *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[{
            "name":"search", "description":"Search", "input_schema":{"type":"object"},
            "capabilities":["code.search.public/v1", tag]
        }]}));
        let answer = relay
            .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
            .await
            .unwrap();
        assert_eq!(
            *fake.catalog_requests.lock().unwrap(),
            vec![("aft".into(), json!({"params":{}}))],
            "{tag}"
        );
        let tools = answer["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1, "{tag}: {answer}");
        assert_eq!(tools[0]["module_id"], "aft", "{tag}");
        assert_eq!(tools[0]["name"], "search", "{tag}");
    }
}

#[tokio::test]
async fn catalog_refresh_uses_basal_presetless_catalog_for_flow_and_codemode() {
    assert_eq!(
        cortexkit_role_tool_provider::check_capability_tag("basal:flow.manage/v1"),
        Ok(())
    );
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("basal");
    *fake.describe_capabilities.lock().unwrap() =
        Some(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
    let presets = json!(["head", "worker", "reader"]);
    *fake.describe_presets.lock().unwrap() = Some(presets.clone());
    *fake.tool_capabilities.lock().unwrap() = Some(vec![
        "basal:codemode/v1".into(),
        "basal:flow.manage/v1".into(),
        "basal:other/v1".into(),
    ]);
    let codemode = json!({"name":"codemode", "description":"Run a program", "input_schema":{"type":"object"}, "capabilities":["basal:codemode/v1"]});
    *fake.head_catalog_override.lock().unwrap() = Some(json!({"tools":[codemode]}));
    *fake.catalog_override.lock().unwrap() = Some(json!({"presets":presets,"tools":[codemode, {
        "name":"flow", "description":"Provider-owned flow", "input_schema":{"type":"object"},
        "capabilities":["basal:flow.manage/v1"], "result_format":"tool-result/v1"
    }, {
        "name":"other", "description":"Another provider tool", "input_schema":{"type":"object"},
        "capabilities":["basal:other/v1"]
    }]}));
    let answer = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        vec![("basal".into(), json!({"params":{}}))]
    );
    assert_eq!(answer["tools"].as_array().unwrap().len(), 2);
    assert_eq!(answer["tools"][0]["name"], "codemode");
    assert_eq!(answer["tools"][1]["module_id"], "basal");
    assert_eq!(answer["tools"][1]["name"], "flow");
    assert_eq!(answer["tools"][1]["description"], "Provider-owned flow");
    assert_eq!(answer["tools"][1]["result_format"], "tool-result/v1");

    *fake.tool_capabilities.lock().unwrap() = Some(vec!["basal:other/v1".into()]);
    *fake.catalog_override.lock().unwrap() = Some(json!({"presets":presets,"tools":[]}));
    let absent = relay
        .tools(Path::new(test_absolute_path!("/no-flow")), &Value::Null)
        .await
        .unwrap();
    assert!(absent["tools"].as_array().unwrap().is_empty());
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        [
            ("basal".into(), json!({"params":{}})),
            ("basal".into(), json!({"params":{}}))
        ]
    );
}

#[tokio::test]
async fn catalog_refresh_keeps_basal_and_plexus_tool_tags_independently() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    *fake.describe_capabilities.lock().unwrap() =
        Some(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[
        {"name":"code_search", "description":"Public code", "input_schema":{"type":"object"}, "capabilities":["code.search.public/v1"]},
        {"name":"web_search", "description":"Public web", "input_schema":{"type":"object"}, "capabilities":["web.search/v1"]}
    ]}));
    *fake.tool_capabilities.lock().unwrap() =
        Some(vec!["web.search/v1".into(), "code.search.public/v1".into()]);
    *fake.other_module.lock().unwrap() = Some("basal");
    *fake.other_catalog.lock().unwrap() = Some(json!({"tools":[{
        "name":"flow", "description":"Provider-owned flow", "input_schema":{"type":"object"},
        "capabilities":["basal:flow.manage/v1"], "result_format":"tool-result/v1"
    }]}));
    *fake.other_describe_capabilities.lock().unwrap() =
        Some(vec![RETIRED_CATALOG_CAPABILITY_FILTER.into()]);
    *fake.other_tool_capabilities.lock().unwrap() = Some(vec!["basal:flow.manage/v1".into()]);

    let answer = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    let requests = fake.catalog_requests.lock().unwrap();
    let requests: std::collections::BTreeMap<_, _> = requests
        .iter()
        .map(|(module, request)| (module.as_str(), request.clone()))
        .collect();
    assert_eq!(requests["plexus"], json!({"params":{}}));
    assert_eq!(requests["basal"], json!({"params":{}}));
    assert!(answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["module_id"] == "basal" && tool["name"] == "flow"));
}

#[tokio::test]
async fn plexus_call_key_catalogs_feed_head_relay_and_run_scope() {
    let sample = |path| -> Value {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/plexus-tool-catalog-call-key-v1")
            .join(path);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    };
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    *fake.modules_override.lock().unwrap() = Some(vec![json!({"module_id":"plexus",
        "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}
    })]);
    *fake.tool_capabilities.lock().unwrap() =
        Some(vec!["code.search.public/v1".into(), "web.search/v1".into()]);
    *fake.catalog_override.lock().unwrap() =
        Some(sample("tool-catalog-presets/no-preset.reply.json"));
    *fake.head_catalog_override.lock().unwrap() =
        Some(sample("tool-catalog-presets/head.reply.json"));
    let root = Path::new(test_absolute_path!("/project"));
    let answer = relay.tools(root, &Value::Null).await.unwrap();
    assert!(answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| { tool["name"] == "code_search" && tool["module_id"] == "plexus" }));
    assert!(answer["served_capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("web.search/v1")));
    assert_eq!(
        fake.catalog_requests.lock().unwrap().as_slice(),
        [
            ("plexus".into(), json!({"params":{}})),
            ("plexus".into(), json!({"preset":"head","params":{}})),
        ]
    );

    let mut scope = test_preflight_scope();
    scope.agent_id.clear();
    let unconfigured = relay.run_catalog(root, &scope).await.unwrap();
    assert!(crate::codemode_scope::catalog(&unconfigured)
        .unwrap()
        .is_empty());

    let request = sample("tool-catalog-selection/head-tools.request.json");
    let selection = serde_json::from_value(json!({"version":1,"capabilities":{},"providers":{
        "plexus":request
    }}))
    .unwrap();
    let selected = sample("tool-catalog-selection/head-tools.reply.json");
    *fake.head_catalog_override.lock().unwrap() = Some(selected.clone());
    let modules = relay
        .configured_run_catalog(root, &scope, &selection)
        .await
        .unwrap();
    assert_eq!(modules[0]["roles"][0]["tools"], selected["tools"]);
    let catalog = crate::codemode_scope::catalog(&modules).unwrap();
    assert_eq!(
        catalog
            .iter()
            .map(|tool| tool.tool.as_str())
            .collect::<Vec<_>>(),
        ["code_search", "web_search"]
    );
    assert_eq!(
        fake.catalog_requests.lock().unwrap().last().unwrap(),
        &("plexus".into(), request)
    );
}

#[tokio::test]
async fn catalog_refresh_reads_plexus_head_preset_without_filter_announcement() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("plexus");
    *fake.describe_presets.lock().unwrap() = Some(json!(["head", "worker", "reader"]));
    *fake.tool_capabilities.lock().unwrap() = Some(vec!["code.search.public/v1".into()]);
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[]}));
    *fake.head_catalog_override.lock().unwrap() = Some(json!({"tools":[
        {"name":"code_search", "description":"Public code search", "input_schema":{"type":"object"}, "capabilities":["code.search.public/v1"]},
        {"name":"untagged", "description":"Unrelated", "input_schema":{"type":"object"}}
    ]}));

    let answer = relay
        .tools(Path::new(test_absolute_path!("/project")), &Value::Null)
        .await
        .unwrap();
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        [
            ("plexus".into(), json!({"params":{}})),
            ("plexus".into(), json!({"preset":"head","params":{}}))
        ]
    );
    let tools = answer["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1, "{answer}");
    assert_eq!(tools[0]["module_id"], "plexus");
    assert_eq!(tools[0]["name"], "code_search");
}

#[tokio::test]
async fn catalog_refresh_keeps_tags_from_a_callosum_style_presetless_provider() {
    let (relay, fake, _) = fixture();
    *fake.module.lock().unwrap() = Some("callosum");
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[
        {"name":"browse", "description":"Browse", "input_schema":{"type":"object"}, "capabilities":["browser.use/v1"]},
        {"name":"untagged", "description":"Unrelated", "input_schema":{"type":"object"}}
    ]}));
    let root = Path::new(test_absolute_path!("/project"));
    let answer = relay.tools(root, &Value::Null).await.unwrap();
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        [("callosum".into(), json!({"params":{}}))]
    );
    let state = relay.catalogs.lock().unwrap();
    let kept = state.providers[&discovery_key(root, None)]["callosum"]["tools"]
        .as_array()
        .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0]["name"], "browse");
    assert_eq!(answer["tools"][0]["name"], "browse");
}

#[tokio::test]
async fn digest_only_refresh_and_run_catalog_fetch_full_preset_declarations() {
    let (relay, fake, _) = fixture();
    let root = Path::new(test_absolute_path!("/project"));
    let mut full = catalog();
    full["presets"] = json!(["head", "worker", "reader"]);
    *fake.catalog_override.lock().unwrap() = Some(full);
    relay.tools(root, &Value::Null).await.unwrap();
    let last_good =
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"].clone();

    fake.catalog_requests.lock().unwrap().clear();
    fake.digest_once.store(true, Ordering::SeqCst);
    assert!(relay.refresh(root).await.is_empty());
    assert_eq!(
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"],
        last_good
    );
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        [
            ("replacement".into(), json!({"params":{}})),
            ("replacement".into(), json!({"params":{}})),
        ]
    );

    *fake.modules_override.lock().unwrap() = Some(vec![
        json!({"module_id":"replacement","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}}),
    ]);
    fake.catalog_requests.lock().unwrap().clear();
    fake.digest_once.store(true, Ordering::SeqCst);
    let modules = relay
        .run_catalog(root, &test_preflight_scope())
        .await
        .unwrap();
    assert_eq!(modules[0]["roles"][0]["tools"], catalog()["tools"]);
    assert_eq!(
        *fake.catalog_requests.lock().unwrap(),
        [
            ("replacement".into(), json!({})),
            ("replacement".into(), json!({}))
        ]
    );
}

#[tokio::test]
async fn forwarding_carries_head_scope_and_never_resends_ambiguous_loss() {
    let (relay, fake, store) = fixture();
    let request = params(&relay).await;
    fake.ambiguous.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        assert_eq!(
            relay
                .serve(None, &request, store.as_ref())
                .await
                .unwrap_err()
                .code,
            "provider_outcome_unknown"
        );
    }
    let calls = fake.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let (module, ctx, frame) = &calls[0];
    assert_eq!(module, "replacement");
    assert_eq!(ctx.session, "head");
    assert_eq!(ctx.harness, "opencode");
    assert_eq!(ctx.scope.as_ref().unwrap()["kind"], "head");
    assert_eq!(frame["arguments"], json!({"unchanged":true}));
    assert!(frame["call_key"].as_str().unwrap().starts_with("pf:"));
    assert_eq!(ctx.facts["generic_provider"], true);
    assert_eq!(frame["origin"]["call_key"], "native-key");
}

#[tokio::test]
async fn ungranted_tool_is_refused_before_provider_send() {
    let (relay, fake, store) = fixture();
    let mut request = params(&relay).await;
    request["name"] = json!("hidden");
    assert_eq!(
        relay
            .serve(None, &request, store.as_ref())
            .await
            .unwrap_err()
            .code,
        "provider_tool_not_granted"
    );
    assert!(fake.calls.lock().unwrap().is_empty());
    assert!(store
        .late_result_route_record("replacement")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn missing_head_scope_is_refused_then_the_same_scoped_call_sends_once() {
    let (relay, fake, store) = fixture_with_scope(false);
    let head = store.resolve_head("head").unwrap();
    let request = params(&relay).await;
    // A registered head residence alone is not an admitted head scope. This
    // models the interval before scope registration, without failing caller lookup.
    assert!(store.list_live_session_scopes().unwrap().is_empty());
    let error = relay
        .serve(None, &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(error.code, "provider_head_scope_unavailable");
    assert!(fake.calls.lock().unwrap().is_empty());
    assert!(store
        .late_result_route_record("replacement")
        .unwrap()
        .is_none());

    store
        .register_head_session_scope(&head.agent_id, 1)
        .unwrap();
    let scope = store
        .session_scope_for_agent(&head.agent_id)
        .unwrap()
        .unwrap();
    let reply = relay.serve(None, &request, store.as_ref()).await.unwrap();
    assert_eq!(
        reply,
        json!({"outcome":"reply","replyJson":"{ \"opaque\" : true }"})
    );
    let calls = fake.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "replacement");
    assert_eq!(calls[0].1.session, "head");
    assert_eq!(calls[0].1.scope.as_ref().unwrap()["kind"], "head");
    assert_eq!(calls[0].1.scope.as_ref().unwrap()["ref"], scope.scope_ref);
    assert_eq!(
        calls[0].1.scope.as_ref().unwrap()["scope_epoch"],
        scope.scope_epoch
    );
    assert_eq!(calls[0].2["arguments"], request["arguments"]);
}

#[tokio::test]
async fn incoming_flow_stamp_is_refused_before_provider_send() {
    let (relay, fake, store) = fixture();
    let request = params(&relay).await;
    let incoming = crate::outbound_scope::test_stamp(Some("flow-owned-scope"));
    let error = relay
        .serve(Some(&incoming), &request, store.as_ref())
        .await
        .unwrap_err();
    assert_eq!(
        error.code,
        crate::outbound_scope::FLOW_SCOPE_NOT_CARRIED_BY_CORE
    );
    assert!(fake.calls.lock().unwrap().is_empty());
    assert!(store
        .late_result_route_record("replacement")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn unregistered_caller_is_refused_before_provider_send() {
    let (relay, fake, store) = fixture();
    let mut request = params(&relay).await;
    request["callerSession"] = json!("unknown");
    assert!(relay.serve(None, &request, store.as_ref()).await.is_err());
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn production_transport_stamps_head_scope_and_sends_once_on_socket_loss() {
    production_transport_scope(
        "replacement",
        "a_tool",
        ResidenceHarness::OpenCode,
        "opencode",
    )
    .await;
}

#[tokio::test]
async fn broca_runner_head_provider_call_uses_runner_without_rekeying_its_scope() {
    production_transport_scope("aft", "a_tool", ResidenceHarness::Broca, "runner").await;
}

async fn production_transport_scope(
    module: &str,
    name: &str,
    harness: ResidenceHarness,
    provider_harness: &str,
) {
    use crate::flow_relay::test_support::read_frame;
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{authenticate_server, write_frame};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let path = prefrontal_test_support::scratch_root().join(format!(
        "head-tools-connection-{}.json",
        crate::relay_custody::now_ms()
    ));
    let key = [7_u8; 32];
    let daemon = [0_u8; 16];
    std::fs::write(&path, serde_json::to_vec(&json!({"schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],"key":key.to_vec(),"daemon_id":daemon.to_vec(),"pid":std::process::id(),"daemon_ver":"0.46.0"})).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        authenticate_server(&mut stream, &key, &daemon, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let open = read_frame(&mut stream).await.unwrap().unwrap();
        let open_json: Value = serde_json::from_slice(&open.body).unwrap();
        let response = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            open.header.corr,
            serde_json::to_vec(&json!({"op":"route.open","route_channel":6,"route_epoch":3}))
                .unwrap(),
        )
        .unwrap();
        write_frame(&mut stream, &response).await.unwrap();
        let request = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!((request.header.channel, request.header.epoch), (6, 3));
        drop(stream);
        (open_json, request.body, listener)
    });
    let residence_harness = harness.as_str().to_owned();
    let (_, _, store) = fixture_with_harness(true, harness);
    let head = store.resolve_head("head").unwrap();
    assert_eq!(head.harness, residence_harness);
    let scope = store
        .session_scope_for_agent(&head.agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        scope.bound_session.as_deref(),
        Some(format!("{residence_harness}:head").as_str())
    );
    let port = transport::SubcPort::new(path).with_launch_nonce("test-nonce");
    let relay = HeadTools::with_port(store.clone(), Arc::new(port));
    let mut catalog = catalog();
    catalog["tools"][1]["name"] = json!(name);
    let tools = granted_tools(&BTreeMap::from([(module.into(), catalog)]), &Value::Null).unwrap();
    relay.catalogs.lock().unwrap().snapshots.insert(
        "wire-pin".into(),
        Snapshot {
            root: PathBuf::from(test_absolute_path!("/project")),
            tools: tools.into(),
            carrier_tools: Default::default(),
        },
    );
    let request = json!({"name":name,"snapshot":"wire-pin","callerSession":"head","callerDirectory":test_absolute_path!("/project"),"arguments":{"unchanged":true},"callerOrigin":{"call_key":"native-key","message_position":{"message_id":"msg","index":0}}});
    assert_eq!(
        relay
            .serve(None, &request, store.as_ref())
            .await
            .unwrap_err()
            .code,
        "provider_outcome_unknown"
    );
    let (open, bytes, listener) = server.await.unwrap();
    assert_eq!(
        open["target"],
        json!({"kind":"tool_provider","module_id":module})
    );
    assert_eq!(
        open["identity"],
        json!({"harness":provider_harness,"session":"head"})
    );
    assert!(open.get("consumer_identity").is_none());
    assert_eq!(
        open["consumer_capabilities"],
        json!(["held-reply/v1", "tool-result/v1"])
    );
    assert_eq!(
        open["scope"],
        json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":scope.scope_ref,"scope_epoch":scope.scope_epoch})
    );
    let frame: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(frame["name"], name);
    assert_eq!(frame["arguments"], request["arguments"]);
    assert!(frame["call_key"].as_str().unwrap().starts_with("pf:"));
    assert_eq!(
        frame["origin"]["message_position"],
        request["callerOrigin"]["message_position"]
    );
    assert_eq!(
        relay
            .serve(None, &request, store.as_ref())
            .await
            .unwrap_err()
            .code,
        "provider_outcome_unknown"
    );
    // A client may reconnect without retrying an action. Inspect data-plane
    // requests rather than mistaking a second TCP handshake for a resend.
    if let Ok(Ok((mut stream, _))) =
        tokio::time::timeout(Duration::from_millis(30), listener.accept()).await
    {
        if authenticate_server(&mut stream, &key, &daemon, "test", Duration::from_secs(5))
            .await
            .is_err()
        {
            // Dropping the dead consumer can abort its reconnect handshake;
            // a connection that never authenticates carries no tool request.
            return;
        }
        for _ in 0..2 {
            let Ok(Ok(Some(frame))) =
                tokio::time::timeout(Duration::from_millis(100), read_frame(&mut stream)).await
            else {
                break;
            };
            assert_eq!(
                frame.header.channel, 0,
                "ambiguous action was re-sent after reconnect"
            );
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if body["op"] == "route.open" {
                let response = Frame::build(
                    FrameType::Response,
                    Flags::new(false, Priority::Passive, false),
                    0,
                    0,
                    frame.header.corr,
                    serde_json::to_vec(
                        &json!({"op":"route.open","route_channel":6,"route_epoch":3}),
                    )
                    .unwrap(),
                )
                .unwrap();
                write_frame(&mut stream, &response).await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn real_client_declares_tool_result_and_held_reply_for_projected_tools_not_control_routes() {
    use crate::flow_relay::test_support::read_frame;
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{authenticate_server, write_frame};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let path = prefrontal_test_support::scratch_root().join(format!(
        "head-tools-capabilities-{}-{}.json",
        std::process::id(),
        crate::relay_custody::now_ms()
    ));
    let key = [7_u8; 32];
    let daemon = [0_u8; 16];
    std::fs::write(&path, serde_json::to_vec(&json!({"schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],"key":key.to_vec(),"daemon_id":daemon.to_vec(),"pid":std::process::id(),"daemon_ver":"0.46.0"})).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let content: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/provider-projection/tool-result-v1-crate.json"
    ))
    .unwrap();
    let expected_content = content.to_string();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        authenticate_server(&mut stream, &key, &daemon, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let mut opens = Vec::new();
        for index in 0..2 {
            let open = read_frame(&mut stream).await.unwrap().unwrap();
            let body: Value = serde_json::from_slice(&open.body).unwrap();
            assert_eq!(body["op"], "route.open");
            if index == 0 {
                assert_eq!(
                    body["consumer_capabilities"],
                    json!(["held-reply/v1", "tool-result/v1"])
                );
            } else {
                assert!(body.get("consumer_capabilities").is_none());
            }
            opens.push(body);
            let channel = 6 + index;
            let response = Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Passive, false),
                0,
                0,
                open.header.corr,
                serde_json::to_vec(
                    &json!({"op":"route.open","route_channel":channel,"route_epoch":3}),
                )
                .unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &response).await.unwrap();
            let call = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!((call.header.channel, call.header.epoch), (channel, 3));
            let body: Value = serde_json::from_slice(&call.body).unwrap();
            assert_eq!(
                body["name"],
                if index == 0 {
                    "a_tool"
                } else {
                    "tool.withdraw"
                }
            );
            let reply = if index == 0 {
                content.clone()
            } else {
                json!({})
            };
            let response = Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Passive, false),
                channel,
                3,
                call.header.corr,
                serde_json::to_vec(&reply).unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &response).await.unwrap();
        }
        opens
    });
    let store = fixture_store();
    let port = transport::SubcPort::new(path).with_launch_nonce("test-nonce");
    let relay = HeadTools::with_port(store.clone(), Arc::new(port));
    let mut catalog = catalog();
    catalog["tools"][1]["result_format"] = json!("tool-result/v1");
    let tools = granted_tools(
        &BTreeMap::from([("replacement".into(), catalog)]),
        &Value::Null,
    )
    .unwrap();
    relay.catalogs.lock().unwrap().snapshots.insert(
        "wire-pin".into(),
        Snapshot {
            root: PathBuf::from(test_absolute_path!("/project")),
            tools: tools.into(),
            carrier_tools: Default::default(),
        },
    );
    let request = json!({"name":"a_tool","snapshot":"wire-pin","callerSession":"head","callerDirectory":test_absolute_path!("/project"),"arguments":{},"callerOrigin":{"call_key":"declared-key","message_position":{"message_id":"msg","index":0}}});
    let answer = relay.serve(None, &request, store.as_ref()).await.unwrap();
    assert_eq!(answer["replyJson"], expected_content);
    let decoded: Value = serde_json::from_str(answer["replyJson"].as_str().unwrap()).unwrap();
    assert_eq!(decoded["content"][0]["type"], "text");
    assert_eq!(decoded["content"][1]["type"], "image");
    let record = store
        .late_result_route_record("replacement")
        .unwrap()
        .unwrap();
    assert_eq!(relay.withdraw(&record).await.unwrap(), json!({}));
    let opens = server.await.unwrap();
    assert_eq!(
        opens.len(),
        2,
        "different capability sets must not share a cached route"
    );
    assert_eq!(opens[0]["identity"], opens[1]["identity"]);
    assert_eq!(opens[0]["scope"], opens[1]["scope"]);
}

#[tokio::test]
async fn relayed_tools_use_the_head_scope() {
    for (provider, name) in [("plexus", "flow"), ("basal", "codemode")] {
        let (relay, fake, store) = fixture();
        *fake.module.lock().unwrap() = Some(provider);
        *fake.catalog_override.lock().unwrap() = Some(json!({"tools":[{
            "name":name,"description":"Tool","input_schema":{},"capabilities":["code.search.public/v1"]
        }]}));
        let mut request = params(&relay).await;
        request["name"] = json!(name);
        relay.serve(None, &request, store.as_ref()).await.unwrap();
        let scope = fake.calls.lock().unwrap()[0].1.scope.clone().unwrap();
        assert_eq!(scope["kind"], "head");
        assert!(!scope["ref"].as_str().unwrap().starts_with("flow-read/"));
    }
}

/// Core's catalog as generic discovery reads it: the stand-in tools plus
/// core's `sidekick`, tagged with its research capability.
fn core_sidekick_catalog() -> Value {
    let mut answer = catalog();
    answer["tools"].as_array_mut().unwrap().push(json!({
        "name": "sidekick",
        "description": "core sidekick",
        "input_schema": {"type":"object","properties":{"request":{"type":"string"}}},
        "capabilities": [crate::worker_tools::SIDEKICK_CAPABILITY],
    }));
    answer
}

fn core_sidekick_fixture() -> (Arc<HeadTools>, Arc<Fake>, Arc<AlfonsoCoreStore>) {
    let (relay, fake, store) = fixture();
    *fake.module.lock().unwrap() = Some(prefrontal_core::MODULE_ID);
    *fake.catalog_override.lock().unwrap() = Some(core_sidekick_catalog());
    (relay, fake, store)
}

/// A sidekick call; each gets its own host call key, so the relay treats it
/// as a new call rather than a retry of an earlier one.
fn sidekick_request(snapshot: &Value) -> Value {
    static NEXT_CALL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let call = NEXT_CALL.fetch_add(1, Ordering::Relaxed);
    json!({"name":"sidekick","snapshot":snapshot,"callerSession":"head","callerDirectory":test_absolute_path!("/project"),"arguments":{"request":"Where is retry?"},"callerOrigin":{"call_key":format!("sidekick-call-{call}")}})
}

#[tokio::test]
async fn codemode_catalog_upgrade_preserves_live_head_tools() {
    use crate::forwarding_provider::{
        answer_catalog, review_catalog_tool, sidekick_catalog_tool, ServedTools,
    };

    let (relay, fake, store) = fixture();
    *fake.module.lock().unwrap() = Some(prefrontal_core::MODULE_ID);
    // These are the classic descriptors heads registered before program tools
    // were added: neither descriptor carries run-only modes or capability tags.
    *fake.catalog_override.lock().unwrap() = Some(json!({
        "tools": [sidekick_catalog_tool(), review_catalog_tool()]
    }));
    let config = json!({"provider_sidekick":true});
    let registered = relay
        .tools(Path::new(test_absolute_path!("/project")), &config)
        .await
        .unwrap();
    assert_eq!(
        registered["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["review", "sidekick"]
    );
    *fake.modules_override.lock().unwrap() = Some(vec![json!({
        "module_id":prefrontal_core::MODULE_ID,
        "capabilities":{"provides":["tool-provider/v1", "call-modes/v1", crate::codemode_head::CAPABILITY]}
    })]);
    *fake.catalog_override.lock().unwrap() =
        Some(answer_catalog(&json!({}), &ServedTools::from_catalog_modules(&[])).unwrap());
    // The upgraded catalog lists program-only tools and shared tools that
    // now include codemode, without changing the already registered head.
    let upgraded_catalog = fake.catalog_override.lock().unwrap().clone().unwrap();
    for name in crate::codemode_head::program_tools() {
        assert!(
            upgraded_catalog["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == name && tool["modes"].is_array()),
            "{name}"
        );
    }
    let upgraded = relay;
    upgraded
        .refresh(Path::new(test_absolute_path!("/project")))
        .await;
    let mut outcomes = Vec::new();
    for name in ["sidekick", "review"] {
        let mut request = sidekick_request(&registered["snapshot"]);
        request["name"] = json!(name);
        request["arguments"] = if name == "sidekick" {
            json!({"request":"Read the existing head's project"})
        } else {
            json!({"action":"read"})
        };
        outcomes.push((name, upgraded.serve(None, &request, store.as_ref()).await));
    }
    for (name, outcome) in &outcomes {
        assert!(
            outcome
                .as_ref()
                .is_ok_and(|reply| reply["outcome"] == "reply"),
            "{name}: {outcome:?}; all calls: {outcomes:?}"
        );
    }
    assert_eq!(
        json!(upgraded.head_session_tools("opencode:head")),
        registered["tools"]
    );
    let fresh = upgraded
        .tools(Path::new(test_absolute_path!("/project")), &config)
        .await
        .unwrap();
    // A new registration receives the inbox and notify grants. The existing head
    // above retains its saved tool surface and can still call its original tools.
    let original_tools = fresh["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| {
            let name = tool["name"].as_str().unwrap();
            !crate::inbox::tools::is_inbox_tool(name) && name != "notify"
        })
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(json!(original_tools), registered["tools"]);
    assert!(fresh["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "notify"));
    for name in crate::inbox::tools::TOOL_NAMES {
        assert!(fresh["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == name));
    }
    assert_ne!(fresh["snapshot"], registered["snapshot"]);
    let modules = upgraded
        .run_catalog(
            Path::new(test_absolute_path!("/project")),
            &test_preflight_scope(),
        )
        .await
        .unwrap();
    let run_tools = crate::codemode_scope::catalog_for_parent(&modules, true).unwrap();
    assert_eq!(
        run_tools
            .iter()
            .map(|tool| tool.tool.as_str())
            .collect::<Vec<_>>(),
        [
            "ask",
            "athena",
            "board",
            "hire",
            "inbox",
            "knowhow",
            "notify",
            "peer_inbox",
            "peer_list",
            "peer_send",
            "review",
            "room",
            "room_wait",
            "sidekick",
            "work"
        ]
    );
    assert!(crate::codemode_scope::catalog_for_parent(&modules, false)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn core_sidekick_is_granted_only_with_the_provider_sidekick_flag() {
    for (config, granted) in [
        (json!({"provider_sidekick": true}), true),
        (Value::Null, false),
        (json!({"provider_sidekick": false}), false),
        (json!({"provider_sidekick": "yes"}), false),
    ] {
        let (relay, fake, store) = core_sidekick_fixture();
        let registered = relay
            .tools(Path::new(test_absolute_path!("/project")), &config)
            .await
            .unwrap();
        let names: Vec<&str> = registered["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names.contains(&"sidekick"), granted, "{config}: {names:?}");
        assert!(names.contains(&"a_tool"), "other grants are unchanged");
        let served = registered["served_capabilities"].as_array().unwrap();
        assert_eq!(
            served
                .iter()
                .any(|tag| tag == crate::worker_tools::SIDEKICK_CAPABILITY),
            granted,
            "{config}: {served:?}"
        );
        let request = sidekick_request(&registered["snapshot"]);
        let result = relay.serve(None, &request, store.as_ref()).await;
        if granted {
            assert_eq!(result.unwrap()["outcome"], "reply");
            let calls = fake.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, prefrontal_core::MODULE_ID);
            assert_eq!(calls[0].2["name"], "sidekick");
            assert!(calls[0].2["call_key"].is_string());
            assert!(calls[0].2.get("caller_session_directory").is_none());
        } else {
            assert_eq!(result.unwrap_err().code, "provider_tool_not_granted");
            assert!(fake.calls.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn caller_session_directory_reaches_only_core_sidekick_after_its_checks() {
    let scratch = prefrontal_test_support::ScratchDir::new("head-tools-session-directory");
    let session_directory = scratch.path().join("session");
    std::fs::create_dir_all(&session_directory).unwrap();
    let (relay, fake, store) = core_sidekick_fixture();
    let registered = relay
        .tools(
            Path::new(test_absolute_path!("/project")),
            &json!({"provider_sidekick": true}),
        )
        .await
        .unwrap();
    let mut request = sidekick_request(&registered["snapshot"]);
    request["callerSessionDirectory"] = json!(session_directory);
    relay.serve(None, &request, store.as_ref()).await.unwrap();
    assert_eq!(
        fake.calls.lock().unwrap()[0].2["caller_session_directory"],
        json!(session_directory)
    );
    // Snapshot and route binding stay on the registration root.
    assert_eq!(
        fake.calls.lock().unwrap()[0].1.project_root,
        test_absolute_path!("/project")
    );

    for invalid in [
        json!("relative/session"),
        json!(scratch.path().join("missing")),
        json!("/"),
        json!(7),
    ] {
        request["callerSessionDirectory"] = invalid.clone();
        let error = relay
            .serve(None, &request, store.as_ref())
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_caller_session_directory", "{invalid}");
        assert!(
            error.message.contains("callerSessionDirectory"),
            "{error:?}"
        );
    }
    assert_eq!(fake.calls.lock().unwrap().len(), 1, "nothing was sent");

    // Another provider's tool never carries the field.
    let mut request = sidekick_request(&registered["snapshot"]);
    request["name"] = json!("a_tool");
    request["callerSessionDirectory"] = json!(session_directory);
    relay.serve(None, &request, store.as_ref()).await.unwrap();
    assert!(fake.calls.lock().unwrap()[1]
        .2
        .get("caller_session_directory")
        .is_none());
}

#[tokio::test]
async fn malformed_preset_metadata_refuses_refresh_and_codemode_catalogs() {
    let (relay, fake, _) = fixture();
    let root = Path::new(test_absolute_path!("/project"));
    relay.tools(root, &Value::Null).await.unwrap();
    let last_good =
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"].clone();
    let mut malformed = catalog();
    malformed["presets"] = json!(["worker", "worker"]);
    *fake.catalog_override.lock().unwrap() = Some(malformed);
    assert!(relay.refresh(root).await.contains("replacement"));
    assert_eq!(
        relay.catalogs.lock().unwrap().providers[&discovery_key(root, None)]["replacement"],
        last_good
    );
    *fake.modules_override.lock().unwrap() = Some(vec![
        json!({"module_id":"replacement","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}}),
    ]);
    assert!(relay
        .run_catalog(root, &test_preflight_scope())
        .await
        .unwrap_err()
        .contains("invalid presets"));
}

use crate::test_support::head_tools::{catalog, fixture_store};
