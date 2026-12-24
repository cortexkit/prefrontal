use super::*;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use std::collections::BTreeSet;

const AGENT: &str = "agent_plugin_fixture";
const TAG: &str = "plugin:cortexkit.notion/v1";
const SEARCH: &str = "code_search";
// Service Connections declares its search tools with the generic tag that
// head plans select by, beside its own namespaced tag.
const SEARCH_TAGS: [&str; 2] = [PUBLIC_CODE_SEARCH, "plexus:code.search/v1"];
use crate::fetch_plan::capability::{PUBLIC_CODE_SEARCH, WEB_SEARCH};
const PLUGIN: &str = "notion_find_page";

struct Plexus {
    tags: Mutex<Result<BTreeSet<String>, String>>,
    requests: Mutex<Vec<Value>>,
    extra: Mutex<Option<Value>>,
    reads: std::sync::atomic::AtomicUsize,
}

impl Port for Plexus {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async {
            Ok(vec![
                json!({"module_id":"plexus","capabilities":{"provides":[
                    "tool-provider/v1","call-modes/v1","worker-runs/v1"
                ]}}),
            ])
        })
    }

    fn granted_plugin_tags<'a>(
        &'a self,
        agent: &'a str,
    ) -> BoxFuture<'a, Result<BTreeSet<String>, String>> {
        assert_eq!(agent, AGENT);
        self.reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { self.tags.lock().unwrap().clone() })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        assert_eq!(module, "plexus");
        self.requests.lock().unwrap().push(request.clone());
        let mut tools = Vec::new();
        let selects = |name| {
            request["params"]["tools"]
                .as_array()
                .is_some_and(|selectors| selectors.contains(&json!(name)))
        };
        // Like Service Connections: a read that names tools answers those; a
        // discovery read that names none answers the tools carrying the
        // capabilities it asks for.
        let discovers = request["params"].get("tools").is_none()
            && request["params"]["capabilities"]
                .as_array()
                .is_some_and(|tags| tags.contains(&json!(PUBLIC_CODE_SEARCH)));
        if selects(SEARCH) || discovers {
            tools.push(
                json!({"name":SEARCH,"capabilities":SEARCH_TAGS,"modes":["classic","codemode"]}),
            );
        }
        if selects(TAG) {
            assert_eq!(scope.attributes.agent_id.as_deref(), Some(AGENT));
            tools.push(json!({"name":PLUGIN,"capabilities":[TAG],"modes":["codemode"]}));
        }
        tools.extend(self.extra.lock().unwrap().clone());
        Box::pin(async move { Ok(json!({"tools":tools})) })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        panic!("a program catalog must use the invoking scope")
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<crate::head_tools::RouteLease, ErrorBody>> {
        panic!("the fixture only exposes the provider catalog")
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("the fixture only exposes the provider catalog")
    }
}

fn runner_catalog_fixture(
    plan: Value,
) -> (Arc<HeadTools>, Arc<Plexus>, crate::flow_relay::HeadScope) {
    let (_, _, store) = fixture();
    let mut scope = test_preflight_scope();
    scope.agent_id = AGENT.into();
    scope.attributes = scope.attributes.with_agent_id(Some(AGENT.into()));
    store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: scope.agent_id.clone(),
                runner_module: "runner".into(),
                harness: scope.harness.clone(),
                native_session: scope.session_id.clone(),
                project_root: test_absolute_path!("/project").into(),
                model: json!({}),
                plan,
                plan_identity: "initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            1,
        )
        .unwrap();
    let plexus = Arc::new(Plexus {
        tags: Mutex::new(Ok(BTreeSet::new())),
        requests: Mutex::default(),
        extra: Mutex::default(),
        reads: Default::default(),
    });
    (
        Arc::new(HeadTools::with_port(store, plexus.clone())),
        plexus,
        scope,
    )
}

fn runner_plan() -> Value {
    json!({
        "tool_items":[
            {"provider":prefrontal_core::MODULE_ID,"preset":"runner_head"},
            {"provider":"plexus","preset":"head","params":{"tools":[SEARCH]}}
        ],
        "composition":{"providers":[{"provider":"plexus","tools":[{"name":SEARCH,"capabilities":SEARCH_TAGS}]}]}
    })
}

fn names(modules: &[Value]) -> Vec<&str> {
    modules[0]["roles"][0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn runner_head_program_catalog_adds_live_plugin_tools_to_the_applied_plan_tools() {
    let (relay, plexus, scope) = runner_catalog_fixture(runner_plan());
    let root = Path::new(test_absolute_path!("/project"));
    assert_eq!(
        names(&relay.run_catalog(root, &scope).await.unwrap()),
        [SEARCH]
    );

    *plexus.tags.lock().unwrap() = Ok(BTreeSet::from([TAG.into()]));
    let with_plugin = relay.run_catalog(root, &scope).await.unwrap();
    assert_eq!(names(&with_plugin), [SEARCH, PLUGIN]);
    assert_eq!(
        with_plugin[0]["roles"][0]["tools"][1]["modes"],
        json!(["codemode"])
    );
    // Each read discovers the search names by capability first, then names
    // them with the granted plugin tags.
    assert_eq!(
        plexus.requests.lock().unwrap().last().unwrap()["params"]["tools"],
        json!([SEARCH, TAG])
    );

    *plexus.tags.lock().unwrap() = Err("access read failed".into());
    assert_eq!(
        names(&relay.run_catalog(root, &scope).await.unwrap()),
        [SEARCH]
    );
    assert_eq!(plexus.reads.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn runner_head_program_catalog_rejects_extras_without_exactly_one_granted_plugin_tag() {
    let (relay, plexus, scope) = runner_catalog_fixture(runner_plan());
    let root = Path::new(test_absolute_path!("/project"));
    *plexus.tags.lock().unwrap() = Ok(BTreeSet::from([TAG.into()]));
    for (name, tags) in [
        ("unexpected", json!([])),
        ("unexpected", json!(["plugin:cortexkit.notion-extra/v1"])),
        ("unexpected", json!([TAG, "plugin:cortexkit.drive/v1"])),
        // A granted plugin tool cannot carry a search capability the applied
        // plan left out, whatever it is called.
        ("unexpected", json!([TAG, WEB_SEARCH])),
    ] {
        *plexus.extra.lock().unwrap() = Some(json!({
            "name": name, "capabilities": tags, "modes":["codemode"]
        }));
        // Otherwise the answer kept from the last round is used again.
        relay.forget_run_catalogs(AGENT);
        assert!(
            names(&relay.run_catalog(root, &scope).await.unwrap()).is_empty(),
            "{name}: {tags}"
        );
    }
}

#[tokio::test]
async fn runner_head_program_catalog_selects_plugins_without_a_plexus_plan_item() {
    let mut plan = runner_plan();
    plan["tool_items"].as_array_mut().unwrap().pop();
    plan["composition"]["providers"] = json!([]);
    let (relay, plexus, scope) = runner_catalog_fixture(plan);
    let root = Path::new(test_absolute_path!("/project"));
    assert!(names(&relay.run_catalog(root, &scope).await.unwrap()).is_empty());
    assert!(plexus.requests.lock().unwrap().is_empty());

    *plexus.tags.lock().unwrap() = Ok(BTreeSet::from([TAG.into()]));
    assert_eq!(
        names(&relay.run_catalog(root, &scope).await.unwrap()),
        [PLUGIN]
    );
    assert_eq!(
        *plexus.requests.lock().unwrap(),
        [json!({"preset":"head","params":{"capabilities":[],"tools":[TAG]}})]
    );
}

#[tokio::test]
async fn stale_head_plan_plugin_names_and_tags_do_not_substitute_for_live_grants() {
    let mut plan = runner_plan();
    plan["tool_items"][1]["params"] = json!({"tools":[SEARCH, TAG, PLUGIN]});
    plan["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":PLUGIN,"capabilities":[TAG]}));
    let (relay, plexus, scope) = runner_catalog_fixture(plan);
    let root = Path::new(test_absolute_path!("/project"));
    assert_eq!(
        names(&relay.run_catalog(root, &scope).await.unwrap()),
        [SEARCH]
    );
    assert_eq!(
        plexus.requests.lock().unwrap().last().unwrap()["params"]["tools"],
        json!([SEARCH])
    );
}

#[tokio::test]
async fn worker_and_quick_session_program_catalogs_neither_read_grants_nor_keep_plugin_tools() {
    let (relay, plexus, mut scope) = runner_catalog_fixture(runner_plan());
    *plexus.tags.lock().unwrap() = Ok(BTreeSet::from([TAG.into()]));
    *plexus.extra.lock().unwrap() = Some(json!({
        "name":PLUGIN,"capabilities":[TAG],"modes":["codemode"]
    }));
    let root = Path::new(test_absolute_path!("/project"));
    assert!(names(
        &relay
            .worker_run_catalog(root, &scope, &runner_plan())
            .await
            .unwrap()
    )
    .is_empty());
    scope.agent_id.clear();
    scope.attributes = Default::default();
    assert!(names(&relay.run_catalog(root, &scope).await.unwrap()).is_empty());
    assert_eq!(plexus.reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_plugin_access_or_skills_event_makes_only_that_agents_next_program_read_again() {
    use crate::bus::event_readers::{EventReader, PluginAccessChange, PluginAccessState};

    const OTHER: &str = "agent_plugin_other";
    let mut runtime = crate::manager_runtime::tests::runtime();
    let fake = Arc::new(Fake::default());
    *fake.modules_override.lock().unwrap() = Some(vec![json!({
        "module_id":"replacement","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}
    })]);
    crate::agent_configuration::test_support::use_head_tools_port(
        Arc::get_mut(&mut runtime).unwrap(),
        fake.clone(),
    );
    let relay = runtime.core_ctx.head_tools.clone();
    let root = Path::new(test_absolute_path!("/project"));
    let read = |agent: &'static str| {
        let (relay, fake) = (relay.clone(), fake.clone());
        async move {
            let mut scope = test_preflight_scope();
            scope.agent_id = agent.into();
            scope.scope_ref = format!("{agent}-scope");
            let before = fake.catalog_requests.lock().unwrap().len();
            relay.run_catalog(root, &scope).await.unwrap();
            let after = fake.catalog_requests.lock().unwrap().len();
            after - before
        }
    };
    assert_eq!((read(AGENT).await, read(OTHER).await), (1, 1));
    assert_eq!((read(AGENT).await, read(OTHER).await), (0, 0));

    runtime
        .plugin_access_changed(PluginAccessChange {
            agent_id: AGENT.into(),
            package: "@local/plugin-kestrel".into(),
            state: PluginAccessState::None,
            cause: None,
            grant_instance: None,
            title: None,
            summary: None,
            request: None,
            message_id: "kestrel-off".into(),
        })
        .await
        .unwrap();
    assert_eq!((read(AGENT).await, read(OTHER).await), (1, 0));

    runtime
        .plugin_skills_changed(
            json!({"agent_id":AGENT,"revision":"2"})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap();
    assert_eq!((read(AGENT).await, read(OTHER).await), (1, 0));
}
