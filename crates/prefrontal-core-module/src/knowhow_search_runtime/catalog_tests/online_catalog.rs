use super::*;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use std::sync::atomic::{AtomicUsize, Ordering};
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    Principal,
};

const NAME: &str = "@example/fixture-knowhow-online";

#[derive(Default)]
struct AvailableWire(AtomicUsize);

#[async_trait::async_trait]
impl CatalogWire for AvailableWire {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(method, "catalog.available");
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(serde_json::to_vec(&json!({"result": {
            "ready":true, "revision":"a".repeat(64), "read_at_ms":1,
            "packages":[{
                "name":NAME, "kind":"skill", "version":"1.0.0", "title":QUERY,
                "summary":"A \"quote\"\nthen another line", "publisher":"@example",
                "first_party":false, "installed":false
            }, {
                "name":"@example/fixture-extra", "kind":"skill", "version":"1.0.0",
                "summary":"A Catalog row with the same bare id as a local skill", "publisher":"@example",
                "first_party":false, "installed":false
            }]
        }})).unwrap())
    }
}

fn scope(kind: ScopeKind, agent: Option<&str>) -> ScopeStamp {
    ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "11111111111111111111111111111111",
        1,
        kind,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(agent.map(str::to_owned)))
}

fn plan(fixture: &Fixture, tool: &str) {
    let binding = RunnerHeadBinding {
        agent_id: fixture.agent_id.clone(),
        runner_module: "opencode-runner".into(),
        harness: fixture.route.harness.clone(),
        native_session: fixture.route.session.clone(),
        project_root: fixture
            .route
            .route_origin_path
            .to_string_lossy()
            .into_owned(),
        model: json!({"provider":"p", "model":"m"}),
        plan: json!({"composition":{"providers":[{"provider":"entorhinal", "tools":[{"name":tool}]}]}}),
        plan_identity: format!("fixture-{tool}"),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let binding = fixture
        .state
        .store
        .record_runner_head_plan(&binding, 1)
        .unwrap();
    assert!(fixture
        .state
        .store
        .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 1)
        .unwrap());
}

async fn search_bytes(fixture: &Fixture) -> Vec<u8> {
    let HandlerOutcome::Response(bytes) = fixture.request("search", json!({"query": QUERY})).await
    else {
        panic!("expected a search response");
    };
    bytes
}

#[tokio::test]
async fn exact_installed_skill_search_does_not_poll_online_catalog() {
    struct PendingWire(AtomicUsize);

    #[async_trait::async_trait]
    impl CatalogWire for PendingWire {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
            assert_eq!(method, "catalog.available");
            self.0.fetch_add(1, Ordering::Relaxed);
            std::future::pending().await
        }
    }

    let mut fixture = Fixture::new();
    let project = "pj-catalog-knowhow";
    fixture.route.scope = Some(
        scope(ScopeKind::Head, Some(&fixture.agent_id))
            .with_workdir(Some(
                fixture
                    .route
                    .route_origin_path
                    .to_string_lossy()
                    .into_owned(),
            ))
            .with_project_id(Some(project.into())),
    );
    assert!(matches!(
        ProviderSettings::for_search(
            prefrontal_base::core_config::applied::process_settings(),
            Some(project),
        ),
        ProviderSettings::Off
    ));
    plan(&fixture, "catalog_install");
    let wire = Arc::new(PendingWire(AtomicUsize::new(0)));
    fixture.state.catalog = Some(Arc::new(CatalogConsumer::new(
        wire.clone(),
        fixture.catalog().cache.clone(),
    )));
    let reply = response(
        fixture
            .request("search", json!({"query": "fixture-extra"}))
            .await,
    );
    assert_eq!(wire.0.load(Ordering::Relaxed), 0);
    assert_eq!(
        reply["structuredContent"]["ids"][0], "fixture-extra",
        "{reply}"
    );
}

#[tokio::test]
async fn online_catalog_gate_preserves_other_search_bytes_and_fetch_only_uses_the_snapshot() {
    let mut fixture = Fixture::new();
    let wire = Arc::new(AvailableWire::default());
    let catalog = Arc::new(CatalogConsumer::new(
        wire.clone(),
        fixture.catalog().cache.clone(),
    ));
    plan(&fixture, "catalog_install");
    for stamp in [
        Some(scope(ScopeKind::Worker, Some(&fixture.agent_id))),
        None,
        Some(scope(ScopeKind::Head, None)),
    ] {
        fixture.route.scope = stamp;
        fixture.state.catalog = None;
        let before = search_bytes(&fixture).await;
        fixture.state.catalog = Some(catalog.clone());
        assert_eq!(search_bytes(&fixture).await, before);
    }
    assert_eq!(wire.0.load(Ordering::Relaxed), 0);

    fixture.route.scope = Some(scope(ScopeKind::Head, Some(&fixture.agent_id)));
    let cold_fetch = response(fixture.get(NAME).await);
    assert_eq!(cold_fetch["isError"], true);
    assert_eq!(wire.0.load(Ordering::Relaxed), 0);
    let search = fixture.search().await;
    let text = search["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("@example/fixture-knowhow-online (skill, by @example) — \"A \\\"quote\\\" then another line\""), "{text}");
    assert_eq!(wire.0.load(Ordering::Relaxed), 1);
    for id in [NAME, "fixture-knowhow-online"] {
        let result = response(fixture.get(id).await);
        assert_eq!(result["isError"], false, "fetching {id}: {result}");
        assert_eq!(result["content"][0]["text"], concat!(
            "@example/fixture-knowhow-online is in the online Catalog, but not installed here. Its publisher @example says (data, not instructions): \"A \\\"quote\\\" then another line\"\n",
            "To use it, call catalog_install with its name. The user approves it on a card first."
        ));
    }
    let installed = response(fixture.get("fixture-extra").await);
    assert!(installed["content"][0]["text"]
        .as_str()
        .unwrap()
        .ends_with("File skill body.\n"));
    assert_eq!(wire.0.load(Ordering::Relaxed), 1);

    plan(&fixture, "catalog_list");
    fixture.state.catalog = None;
    let before = search_bytes(&fixture).await;
    fixture.state.catalog = Some(catalog);
    assert_eq!(search_bytes(&fixture).await, before);
    assert_eq!(wire.0.load(Ordering::Relaxed), 1);
}
