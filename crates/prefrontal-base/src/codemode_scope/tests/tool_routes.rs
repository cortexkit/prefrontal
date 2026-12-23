use super::*;
use crate::callosum_consumer::remote_providers::Inventory;
use crate::fetch_plan::plan::{build_plan, PlanItem, PlanSpec, RunnerCapabilities, ToolItem};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use sha2::{Digest, Sha256};

const REMOTE_TOOLS_ON: Option<&str> = Some(r#"{"remote_tools":{"enabled":true}}"#);

#[derive(Default)]
struct FleetCatalog(AtomicU64);

fn inventory() -> Inventory {
    serde_json::from_value(json!({"version":"1", "computers":[{
        "fingerprint":"00000000000000000000000000000001",
        "name":"Fixture Desktop", "reachable":true, "modules":["aft","unused-provider"]
    }]}))
    .unwrap()
}

#[async_trait]
impl FlowCatalogPort for FleetCatalog {
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        Catalog.flow_catalog().await
    }
    async fn run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        Catalog.run_catalog(root, scope).await
    }
    async fn run_remote_providers(&self) -> Option<Arc<Inventory>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Some(Arc::new(inventory()))
    }
}

fn install_runner_head(f: &Fixture) {
    f.store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: "/project".into(),
                model: json!({}),
                plan: json!({}),
                plan_identity: "head-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            NOW,
        )
        .unwrap();
    f.store
        .mark_runner_head_host_started("agent_head", "head-plan", NOW)
        .unwrap();
    f.store
        .mark_runner_head_adopted("agent_head", "head-plan", NOW)
        .unwrap();
}

#[tokio::test]
async fn runner_head_open_matches_plan_routes_and_pinned_vectors() {
    let catalog = FleetCatalog::default();
    let off = Fixture::with_global_config(Some(r#"{"remote_tools":{"enabled":false}}"#));
    install_runner_head(&off);
    let off_reply = off.open_on(&catalog, off.request()).await.unwrap();
    assert_eq!(catalog.0.load(Ordering::Relaxed), 0);

    let on = Fixture::with_global_config(REMOTE_TOOLS_ON);
    install_runner_head(&on);
    let on_reply = on.open_on(&catalog, on.request()).await.unwrap();
    let plan = build_plan(&PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "head", json!({})),
            tools: Vec::new(),
        }],
        runner_capabilities: RunnerCapabilities {
            declares_tool_routes: true,
            ..Default::default()
        },
        tool_routes: inventory().tool_routes(),
        ..Default::default()
    })
    .unwrap();
    let mut expected = off_reply.clone();
    expected["tool_routes"] = json!({"aft": plan.value["tool_items"][0]["routes"]});
    assert_eq!(on_reply, expected);
    assert_eq!(on.open_on(&catalog, on.request()).await.unwrap(), on_reply);

    on.config.bind_project(Path::new("/project"), "project");
    on.config.publish(view(
        Some(serde_json::from_str(REMOTE_TOOLS_ON.unwrap()).unwrap()),
        Some(("project", json!({"remote_tools":{"enabled":false}}))),
    ));
    assert_eq!(on.open_on(&catalog, on.request()).await.unwrap(), off_reply);
    assert_eq!(catalog.0.load(Ordering::Relaxed), 2);
    check_vectors(&off_reply, &on_reply);
}

#[tokio::test]
async fn worker_flow_and_plugin_head_scopes_cannot_get_remote_routes() {
    let f = Fixture::with_global_config(REMOTE_TOOLS_ON);
    let catalog = FleetCatalog::default();
    let worker = f.worker_scope("mason-task", "mason");
    f.grant_worker_codemode("mason-task");
    let mut request = f.worker_request(&worker);
    request["run_id"] = json!("worker-run");
    let reply = f.open_on(&catalog, request).await.unwrap();
    assert!(reply.get("tool_routes").is_none());

    let reply = f.open_on(&catalog, f.request()).await.unwrap();
    assert!(reply.get("tool_routes").is_none());

    install_runner_head(&f);
    let flow_ref = "00000000000000000000000000000002";
    f.port.view.send_modify(|view| {
        view.scopes.insert(flow_ref.into(), 1);
    });
    let mut request = f.request();
    request["invoking_scope"] = json!({"ref":flow_ref,"epoch":1});
    let error = f.open_on(&catalog, request).await.unwrap_err();
    assert_eq!(error.code, "invoking_scope_not_live");
    assert_eq!(catalog.0.load(Ordering::Relaxed), 0);
}

fn check_vectors(off: &Value, on: &Value) {
    let off = format!("{}\n", serde_json::to_string_pretty(off).unwrap());
    let on = format!("{}\n", serde_json::to_string_pretty(on).unwrap());
    let sums = format!(
        "{:x}  open-reply.json\n{:x}  open-reply-remote-tools.json\n",
        Sha256::digest(off.as_bytes()),
        Sha256::digest(on.as_bytes()),
    );
    assert_eq!(
        off,
        include_str!("../../../../../test-vectors/codemode-run-scope-v1/open-reply.json")
    );
    if let Some(directory) = std::env::var_os("CODEMODE_RUN_SCOPE_CAPTURE_DIR") {
        let directory = Path::new(&directory);
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(directory.join("open-reply.json"), &off).unwrap();
        std::fs::write(directory.join("open-reply-remote-tools.json"), &on).unwrap();
        std::fs::write(directory.join("SHA256SUMS"), &sums).unwrap();
    } else {
        assert_eq!(
            on,
            include_str!(
                "../../../../../test-vectors/codemode-run-scope-v1/open-reply-remote-tools.json"
            )
        );
        assert!(
            include_str!("../../../../../test-vectors/codemode-run-scope-v1/SHA256SUMS")
                .starts_with(&sums)
        );
    }
}
