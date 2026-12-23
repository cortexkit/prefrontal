//! A codemode run's parent head routes: opened before the run scope open
//! replies, kept open while the run lives, released when it closes.

use super::*;
use crate::head_tools::{CallFailure, HeadTools, RouteLease, RunParentRoutes};
use crate::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize};

/// Counts the leases a run still holds; a lease decrements on drop.
struct Lease(Arc<AtomicUsize>);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A head relay port that only records route ensures.
#[derive(Default)]
struct Routes {
    ensures: Mutex<Vec<(String, RelayContext)>>,
    refused: Mutex<BTreeSet<&'static str>>,
    hangs: Mutex<BTreeSet<&'static str>>,
    leases: Arc<AtomicUsize>,
}
impl Routes {
    fn ensured(&self) -> Vec<String> {
        self.ensures
            .lock()
            .unwrap()
            .iter()
            .map(|(module, _)| module.clone())
            .collect()
    }
}
impl crate::head_tools::Port for Routes {
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a std::path::Path,
        request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.catalog(module, root, request)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a std::path::Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.describe(module, root)
    }

    fn ensure_head_route<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        self.ensures
            .lock()
            .unwrap()
            .push((module.to_owned(), context.clone()));
        let refused = self.refused.lock().unwrap().contains(module);
        let hangs = self.hangs.lock().unwrap().contains(module);
        let leases = Arc::clone(&self.leases);
        Box::pin(async move {
            if hangs {
                std::future::pending::<()>().await;
            }
            if refused {
                return Err(ErrorBody::new(
                    "run_parent_unavailable",
                    "provider refused the route",
                ));
            }
            leases.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(Lease(leases)) as RouteLease)
        })
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async {
            Ok(["aft", "basal", "cerebellum", "entorhinal"]
                .map(|id| json!({"module_id":id,"capabilities":{"provides":[cortexkit_role_tool_provider::PROVIDES]}}))
                .to_vec())
        })
    }
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a std::path::Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            let (name, capability) = match module {
                "aft" => ("read", "aft:read/v1"),
                "basal" => ("codemode", "basal:codemode/v1"),
                "cerebellum" => ("browser_use", "browser.use/v1"),
                "entorhinal" => ("search", "entorhinal:search/v1"),
                _ => return Err(format!("unexpected provider: {module}")),
            };
            Ok(
                json!({"tools":[{"name":name,"description":name,"input_schema":{"type":"object"},"capabilities":[capability]}]}),
            )
        })
    }
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a std::path::Path,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Err("no role.describe".into()) })
    }
    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(async { Err(CallFailure::NotSent("not used".into())) })
    }
}

/// The run catalog includes both host-direct and core-relayed providers, plus
/// one core tool that accepts run identities. A real `HeadTools` selects which
/// parent routes to hold over the recording port.
struct WithHeadRoutes {
    tools: Arc<HeadTools>,
    routes: Arc<Routes>,
}
impl WithHeadRoutes {
    fn new(f: &Fixture) -> Self {
        let routes = Arc::new(Routes::default());
        Self {
            tools: Arc::new(HeadTools::with_port(f.store.clone(), routes.clone())),
            routes,
        }
    }
}
#[async_trait]
impl FlowCatalogPort for WithHeadRoutes {
    async fn run_catalog(
        &self,
        _root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        assert_ne!(scope.session_id, "preflight");
        self.flow_catalog().await
    }
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        let mut modules = Catalog.flow_catalog().await?;
        modules.push(json!({"module_id":"cerebellum","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[
            {"name":"browser_use","modes":["classic","codemode"]},{"name":"computer_use","modes":["codemode"]}]}]}));
        modules.push(json!({"module_id":"entorhinal","capabilities":{"provides":[CAPABILITY]},"roles":[{"role":"tool_provider","tools":[{"name":"search"}]}]}));
        // A catalog with the old program tag must still skip holding a core route.
        modules.push(json!({"module_id":prefrontal_core::MODULE_ID,"capabilities":{"provides":[CAPABILITY]},"roles":[{"role":"tool_provider","tools":[{"name":"status","capabilities":[crate::codemode_head::CAPABILITY]}]}]}));
        Ok(modules)
    }
    async fn hold_run_parent_routes(&self, hold: RunParentRoutes) {
        self.tools.hold_run_parent_routes(hold).await
    }
    fn release_run_parent_routes(&self, run_id: &str) {
        self.tools.release_run_parent_routes(run_id)
    }
}

/// Let aborted keeper tasks drop their leases.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn run_open_ensures_core_relayed_head_routes_before_replying() {
    let f = Fixture::new();
    let port = WithHeadRoutes::new(&f);
    let reply = f.open_on(&port, f.request()).await.unwrap();
    assert!(reply["catalog"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["module"] == "cerebellum"));
    // Core's own tools need no route: core checks run scopes in its store.
    assert_eq!(port.routes.ensured(), ["basal", "cerebellum"]);
    for (module, context) in port.routes.ensures.lock().unwrap().iter() {
        assert_eq!(context.session, "ses_head", "{module}");
        assert_eq!(context.harness, "opencode", "{module}");
        assert_eq!(context.project_root, PROJECT_ROOT, "{module}");
        assert_eq!(
            context.scope,
            Some(json!({
                "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
                "ref":f.scope.scope_ref,"scope_epoch":f.scope.scope_epoch,"kind":"head",
            })),
            "{module}: the route carries the run's parent ref and epoch"
        );
    }
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn an_opencode_run_leaves_host_direct_routes_alone_but_ensures_cerebellum() {
    let f = Fixture::new();
    let port = WithHeadRoutes::new(&f);
    let reply = f.open_on(&port, f.request()).await.unwrap();
    for module in ["aft", "entorhinal", "cerebellum"] {
        assert!(reply["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["module"] == module));
    }
    let ensured = port.routes.ensured();
    assert!(ensured.iter().any(|module| module == "cerebellum"));
    assert!(
        ensured
            .iter()
            .all(|module| module != "aft" && module != "entorhinal"),
        "host-direct providers must not get a second head route from core: {ensured:?}"
    );
}

#[tokio::test]
async fn a_refused_head_route_still_opens_the_run() {
    let f = Fixture::new();
    let port = WithHeadRoutes::new(&f);
    port.routes.refused.lock().unwrap().insert("cerebellum");
    let reply = f.open_on(&port, f.request()).await.unwrap();
    assert!(reply["scope"]["ref"].is_string(), "{reply}");
    assert_eq!(
        f.store
            .owned_run_scope("test-run")
            .unwrap()
            .unwrap()
            .lifecycle,
        RunScopeLifecycle::Running
    );
    assert_eq!(port.routes.ensured(), ["basal", "cerebellum"]);
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_hanging_head_route_is_bounded_and_still_opens_the_run() {
    let f = Fixture::new();
    let port = WithHeadRoutes::new(&f);
    port.routes.hangs.lock().unwrap().insert("cerebellum");
    let started = tokio::time::Instant::now();
    f.open_on(&port, f.request()).await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= crate::head_tools::run_routes::ENSURE_WAIT,
        "{elapsed:?}"
    );
    assert!(elapsed < Duration::from_secs(6), "{elapsed:?}");
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn an_open_run_keeps_its_head_routes_until_it_closes() {
    let f = Fixture::new();
    let port = WithHeadRoutes::new(&f);
    f.open_on(&port, f.request()).await.unwrap();
    assert_eq!(port.routes.ensured().len(), 2);
    // Well past the refresh interval the run still holds its routes, and has
    // re-ensured them under the same parent epoch, reopening any that closed.
    tokio::time::sleep(crate::head_tools::run_routes::REFRESH_EVERY * 2 + Duration::from_secs(1))
        .await;
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 2);
    let ensures = port.routes.ensures.lock().unwrap().clone();
    assert_eq!(ensures.len(), 6, "two refreshes after the open");
    assert!(ensures
        .iter()
        .all(|(_, context)| context.scope.as_ref().unwrap()["scope_epoch"] == f.scope.scope_epoch));
    f.close_on(&port).await.unwrap();
    settle().await;
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 0);
    tokio::time::sleep(crate::head_tools::run_routes::REFRESH_EVERY * 2).await;
    assert_eq!(
        port.routes.ensured().len(),
        6,
        "a closed run reopens nothing"
    );
}

/// A worker's runner reaches AFT itself, and AFT takes a worker run's settings
/// from that runner route. A second route opened by core on the worker's scope
/// made AFT refuse the run as ambiguous, so core opens none for workers.
#[tokio::test(start_paused = true)]
async fn a_worker_run_opens_no_parent_route_beside_its_runner() {
    let f = Fixture::new();
    let worker = f.worker_scope("route-mason", "mason");
    f.grant_worker_codemode("route-mason");
    let port = WithHeadRoutes::new(&f);
    f.open_on(&port, f.worker_request(&worker)).await.unwrap();
    tokio::time::sleep(crate::head_tools::run_routes::REFRESH_EVERY + Duration::from_secs(1)).await;
    assert!(port.routes.ensured().is_empty());
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 0);
    f.close_on(&port).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_superseded_parent_epoch_stops_the_refresh() {
    let f = Fixture::new();
    let port = WithHeadRoutes::new(&f);
    f.open_on(&port, f.request()).await.unwrap();
    f.sql(&format!(
        "UPDATE session_scope SET scope_epoch=scope_epoch+1 WHERE scope_ref='{}'",
        f.scope.scope_ref
    ));
    tokio::time::sleep(crate::head_tools::run_routes::REFRESH_EVERY * 2).await;
    settle().await;
    assert_eq!(
        port.routes.ensured().len(),
        2,
        "never reopen a route under a superseded head epoch"
    );
    assert_eq!(port.routes.leases.load(Ordering::SeqCst), 0);
}
