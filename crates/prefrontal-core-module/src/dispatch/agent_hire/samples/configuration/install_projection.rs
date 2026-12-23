use super::*;
use prefrontal_base::catalog_blob::{BlobCache, CatalogWire};
use prefrontal_base::catalog_consumer::{CatalogConsumer, INSTALLED_OP};
use prefrontal_base::catalog_generation::CatalogRefusal;
use prefrontal_base::catalog_install::INSTALL_GENERATION_OP;
use prefrontal_base::fetch_plan::plan::{build_plan, PlanSpec};
use prefrontal_core_store::runner_head::RunnerHeadBinding;

const AGENT: &str = "fixture-catalog-flow-head";
const SESSION: &str = "catalog-flow-head-session";
const OLD: &str = "@example/flow-board-tidy";
const WAITING: &str = "@example/flow-remind-at";
const UNAVAILABLE: &str = "@example/flow-unavailable";
const KEEPER: &str = "@cortexkit/flow-memory-keeper-list";

#[derive(Default)]
struct InstallWire {
    keeper: AtomicBool,
    unavailable: AtomicBool,
}

#[async_trait::async_trait]
impl CatalogWire for InstallWire {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(params, json!({}));
        let reply = match method {
            INSTALL_GENERATION_OP => json!({"result": {
                "generation": 1,
                "locked": [],
                "active": {
                    "target": "install", "generation_id": "generation:consumer-filtered",
                    "state": "active", "pin_digest": "01".repeat(32), "error": null, "closure": [],
                },
                "ready": [],
            }}),
            INSTALLED_OP if self.unavailable.load(Ordering::SeqCst) => {
                return Err(CatalogRefusal::named("catalog_unavailable", Value::Null));
            }
            INSTALLED_OP if self.keeper.load(Ordering::SeqCst) => json!({"result": {
                "packages": [
                    {"kind": "flow", "name": KEEPER, "version": "2.0.0", "here": "active"},
                    {"kind": "flow", "name": WAITING, "version": "1.0.0", "here": "waiting"},
                    {"kind": "flow", "name": UNAVAILABLE, "version": "1.0.0", "here": "not_available"},
                ],
            }}),
            INSTALLED_OP => {
                let vectors: Vec<Value> = serde_json::from_str(include_str!(
                    "../../../../../../../test-vectors/ento-catalog-review-v2.4/cto-pair.json"
                ))
                .unwrap();
                let capture = vectors
                    .iter()
                    .find(|vector| vector["case"] == "installed-on-desktop")
                    .unwrap();
                return Ok(capture["reply_bytes"].as_str().unwrap().as_bytes().to_vec());
            }
            _ => panic!("unexpected catalog call: {method}"),
        };
        Ok(reply.to_string().into_bytes())
    }
}

struct BoundHead {
    handler: CoreHandler,
    wire: Arc<InstallWire>,
    catalog: Arc<CatalogConsumer>,
}

impl BoundHead {
    fn new() -> Self {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        state
            .store
            .register_inbox_test_head(AGENT, "broca", SESSION)
            .unwrap();
        let plan = build_plan(&PlanSpec::default()).unwrap();
        let binding = state
            .store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: AGENT.into(),
                    runner_module: "broca".into(),
                    harness: "broca".into(),
                    native_session: SESSION.into(),
                    project_root: root.to_string_lossy().into_owned(),
                    model: json!({}),
                    plan: plan.value,
                    plan_identity: plan.identity,
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                AT,
            )
            .unwrap();
        assert!(state
            .store
            .mark_runner_head_adopted(AGENT, &binding.plan_identity, AT)
            .unwrap());
        assert!(state.store.agent_configuration(AGENT).unwrap().is_none());
        let wire = Arc::new(InstallWire::default());
        let catalog = Arc::new(CatalogConsumer::new(
            wire.clone(),
            BlobCache::new(root.join("blobs")),
        ));
        let catalog = state.manager.persona.attach_catalog_consumer(catalog);
        Self {
            handler,
            wire,
            catalog,
        }
    }

    async fn load_keeper(&self) {
        self.wire.keeper.store(true, Ordering::SeqCst);
        self.catalog.read_installed_flows().await.unwrap();
        assert!(self.catalog.installed_flows().contains_key(KEEPER));
        assert!(self.catalog.installed_packages().pins().next().is_none());
    }

    async fn open_desktop(&self) -> (ModuleHarness, RouteHandle) {
        let mut module = ModuleHarness::start(|_| self.handler.clone(), std::iter::empty()).await;
        let route = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                12,
                "ck-desktop",
                "config-flow-desktop",
            ))
            .await;
        (module, route)
    }
}

async fn read_flows(module: &mut ModuleHarness, route: RouteHandle) -> Vec<Value> {
    let reply = app_reads::capture(
        module,
        route,
        &mut Samples::new(),
        "bound-builtin-installed-flow",
        READ,
        json!({"agentId": AGENT}),
    )
    .await;
    let page = &reply["result"];
    assert_eq!(page["persona"]["id"], DEFAULT_HEAD_PERSONA, "{reply}");
    assert_eq!(page["revision"], 0);
    assert!(page["flows"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["package"] != KEEPER && row["package"] != OLD));
    page["other"]["flows"].as_array().unwrap().clone()
}

fn assert_keeper(flows: &[Value]) {
    let rows: Vec<_> = flows
        .iter()
        .filter(|row| row["package"] == KEEPER)
        .collect();
    assert_eq!(rows.len(), 1, "{flows:?}");
    assert_eq!(rows[0]["runs"], "automatic");
    assert_eq!(rows[0]["checked"], false);
    assert!(flows.iter().all(|row| row["package"] != OLD
        && row["package"] != WAITING
        && row["package"] != UNAVAILABLE));
}

async fn open_watch(module: &mut ModuleHarness, route: RouteHandle) -> u64 {
    let request = super::super::request(WATCH, json!({"agentId": AGENT}));
    let corr = module
        .send_request(route, serde_json::to_vec(&request).unwrap())
        .await;
    assert_eq!(
        app_reads::watch_frame(module, route, corr).await,
        json!({"kind":"resync", "agentId": AGENT, "revision": 0})
    );
    corr
}

async fn expect_changed(module: &mut ModuleHarness, route: RouteHandle, corr: u64) {
    assert_eq!(
        app_reads::watch_frame(module, route, corr).await,
        json!({"kind":"changed", "agentId": AGENT, "revision": 0})
    );
}

#[tokio::test]
async fn fresh_configuration_read_lists_the_flow_after_first_install_load() {
    let head = BoundHead::new();
    head.catalog.read_install_target().await.unwrap();
    let (mut module, route) = head.open_desktop().await;
    let before = read_flows(&mut module, route).await;
    assert!(before.iter().all(|row| row["package"] != KEEPER));
    module.shutdown().await;

    head.load_keeper().await;
    let (mut module, route) = head.open_desktop().await;
    assert_keeper(&read_flows(&mut module, route).await);
    module.shutdown().await;
}

#[tokio::test]
async fn unavailable_catalog_does_not_clear_the_last_installed_flow_list() {
    let head = BoundHead::new();
    head.load_keeper().await;
    let updates = head.catalog.installed_flow_changes();
    head.wire.unavailable.store(true, Ordering::SeqCst);
    assert!(head.catalog.read_installed_flows().await.is_err());
    assert!(!updates.has_changed().unwrap());
    assert!(head.catalog.installed_flows().contains_key(KEEPER));
}

#[tokio::test]
async fn open_configuration_watch_refreshes_after_the_installed_flow_list_changes() {
    let head = BoundHead::new();
    head.catalog.read_install_target().await.unwrap();
    head.catalog.read_installed_flows().await.unwrap();
    assert_eq!(
        head.catalog.installed_flows().keys().collect::<Vec<_>>(),
        [OLD]
    );
    let (mut module, route) = head.open_desktop().await;
    let corr = open_watch(&mut module, route).await;
    let before = read_flows(&mut module, route).await;
    assert!(before.iter().any(|row| row["package"] == OLD));
    assert!(before.iter().all(|row| row["package"] != KEEPER));

    head.load_keeper().await;
    expect_changed(&mut module, route, corr).await;
    assert_keeper(&read_flows(&mut module, route).await);
    module.shutdown().await;
}

#[tokio::test]
async fn configuration_read_before_first_install_load_refreshes_after_publication() {
    let head = BoundHead::new();
    let (mut module, route) = head.open_desktop().await;
    let corr = open_watch(&mut module, route).await;
    let before = read_flows(&mut module, route).await;
    assert!(before
        .iter()
        .all(|row| row["package"] != OLD && row["package"] != KEEPER));

    head.load_keeper().await;
    expect_changed(&mut module, route, corr).await;
    assert_keeper(&read_flows(&mut module, route).await);
    module.shutdown().await;
}
