//! A head's rich-UI carrier comes from that head session's own registered
//! tool set: the snapshot it calls relayed tools with. These tests read it
//! through ManagerRuntime's production session-tools port.

use crate::head_tools::HeadTools;
use crate::manager_runtime::ManagerRuntime;
use crate::rich_ui_carrier::{hosting_runner, listing, Listing, SessionToolsPort, VIEW_TAG};
use crate::runtime_tests::others::head_tools::Fake;
use prefrontal_core_store::agent_registry::AgentResidence;
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::agent_registry::CreateAgentRow;
use prefrontal_core_store::agent_registry::ResidenceHarness;
use prefrontal_core_store::agent_registry::ResidenceState;
use prefrontal_core_store::session_scope::SessionScopeRow;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

const ROOT: &str = prefrontal_test_support::test_absolute_path!("/project");
/// The carrier the daemon catalog is assumed to name.
const VIEWER: &str = "viewer";

struct Heads {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    fake: Arc<Fake>,
    rt: ManagerRuntime,
}

fn tool(name: &str, capabilities: &[&str]) -> Value {
    json!({"name": name, "description": name, "input_schema": {"type": "object", "properties": {}},
           "capabilities": capabilities})
}

/// `plot` has an interface view; `search` does not. Both are granted to
/// heads by their tags.
fn plot() -> Value {
    tool("plot", &["browser.use/v1", VIEW_TAG])
}

fn search() -> Value {
    tool("search", &["code.search.public/v1"])
}

/// Two OpenCode heads, sessions `head-a` and `head-b`, in the same project
/// root, with a provider `replacement` serving `plot` and `search`.
fn heads(label: &str) -> Heads {
    let dir = ScratchDir::new(&format!("head-rich-ui-{label}"));
    let path = dir.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("head-rich-ui", path.to_string_lossy())).unwrap(),
    );
    let machine = store.ensure_local_machine_binding().unwrap();
    for session in ["head-a", "head-b"] {
        let head = store
            .create_agent_row(&CreateAgentRow {
                name: session.into(),
                tag: session.into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id.clone(),
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"server":"local","session":session,"version":1})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        store
            .register_head_session_scope(&head.agent_id, 1)
            .unwrap();
    }
    let fake = Arc::new(Fake::default());
    *fake.catalog_override.lock().unwrap() = Some(json!({"tools": [plot(), search()]}));
    let mut rt = ManagerRuntime::new_for_tests(
        store.clone(),
        dir.join("subc.json"),
        path,
        dir.join("project"),
    );
    rt.update_core_context(|ctx| {
        ctx.head_tools = Arc::new(HeadTools::with_port(store.clone(), fake.clone()));
    });
    Heads {
        _dir: dir,
        store,
        fake,
        rt,
    }
}

impl Heads {
    /// Register a host's tools at the root, as `provider.tools` does.
    async fn register(&self, config: Value) -> String {
        let answer = self
            .rt
            .core_ctx
            .head_tools
            .tools(Path::new(ROOT), &config)
            .await
            .unwrap();
        answer["snapshot"].as_str().unwrap().to_owned()
    }

    /// Register the root's tools after the provider stopped serving `plot`,
    /// so the new snapshot grants no view tool.
    async fn register_without_views(&self) -> String {
        *self.fake.catalog_override.lock().unwrap() = Some(json!({"tools": [search()]}));
        self.rt.core_ctx.head_tools.refresh(Path::new(ROOT)).await;
        self.register(Value::Null).await
    }

    /// One relayed `search` call from `session` with `snapshot`.
    async fn call(&self, session: &str, snapshot: &str) {
        let request = json!({"name": "search", "snapshot": snapshot, "callerSession": session,
            "callerDirectory": ROOT, "arguments": {}});
        let reply = self
            .rt
            .core_ctx
            .head_tools
            .serve(None, &request, self.store.as_ref())
            .await
            .unwrap();
        assert_eq!(reply["outcome"], "reply", "{reply}");
    }

    fn row(&self, session: &str) -> SessionScopeRow {
        self.store
            .list_live_session_scopes()
            .unwrap()
            .into_iter()
            .find(|row| {
                row.bound_session
                    .as_deref()
                    .is_some_and(|bound| bound.ends_with(&format!(":{session}")))
            })
            .unwrap()
    }

    /// The carrier's targets on `session`'s head scope, through the
    /// production port: `None` when the scope lists no carrier.
    fn targets(&self, session: &str) -> Option<Vec<String>> {
        let row = self.row(session);
        let tools = SessionToolsPort::session_tools(&self.rt, &row);
        match listing(Some(VIEWER), &tools, hosting_runner(row.harness)) {
            Listing::Listed { carrier, .. } => carrier.targets,
            _ => None,
        }
    }
}

#[tokio::test]
async fn carrier_tools_share_snapshots_and_follow_rebinding_and_repairs() {
    let heads = heads("shared-carrier-tools");
    let snapshot = heads.register(Value::Null).await;
    heads.call("head-a", &snapshot).await;
    let row = heads.row("head-a");
    let first = heads.rt.shared_session_tools(&row);
    assert!(first.iter().any(|tool| tool.name == "plot"));
    for _ in 0..100 {
        assert!(
            Arc::ptr_eq(&first, &heads.rt.shared_session_tools(&row)),
            "scope passes must reuse the immutable tool vector"
        );
    }
    // A cached tool set can be replaced under the same snapshot key, rather
    // than requiring the head to register again.
    {
        let mut state = heads.rt.core_ctx.head_tools.catalogs.lock().unwrap();
        let cached = state.snapshots.get_mut(&snapshot).unwrap();
        Arc::make_mut(&mut cached.tools).retain(|tool| tool["name"] != "plot");
        cached.carrier_tools.take();
    }
    let repaired = heads.rt.shared_session_tools(&row);
    assert!(!Arc::ptr_eq(&first, &repaired));
    assert!(!repaired.iter().any(|tool| tool.name == "plot"));
    let next = heads.register_without_views().await;
    heads.call("head-a", &next).await;
    assert!(!Arc::ptr_eq(
        &repaired,
        &heads.rt.shared_session_tools(&row)
    ));
    assert_eq!(heads.targets("head-a"), None);
}

#[tokio::test]
async fn two_heads_at_one_root_list_only_their_own_grants() {
    let heads = heads("two-heads");
    let with_views = heads.register(Value::Null).await;
    let without_views = heads.register_without_views().await;
    assert_ne!(with_views, without_views);
    assert_eq!(heads.targets("head-a"), None, "no call yet: no binding");
    heads.call("head-a", &with_views).await;
    heads.call("head-b", &without_views).await;
    assert_eq!(heads.targets("head-a"), Some(vec!["replacement".into()]));
    assert_eq!(
        heads.targets("head-b"),
        None,
        "head B was never granted plot, though head A registered it at the same root"
    );
}

#[tokio::test]
async fn a_head_that_re_registers_without_views_loses_the_carrier() {
    let heads = heads("re-register");
    let with_views = heads.register(Value::Null).await;
    heads.call("head-a", &with_views).await;
    assert_eq!(heads.targets("head-a"), Some(vec!["replacement".into()]));
    let without_views = heads.register_without_views().await;
    heads.call("head-a", &without_views).await;
    assert_eq!(heads.targets("head-a"), None);
}

#[tokio::test]
async fn a_replaced_view_provider_replaces_the_target() {
    let heads = heads("replaced-provider");
    let first = heads.register(Value::Null).await;
    heads.call("head-a", &first).await;
    assert_eq!(heads.targets("head-a"), Some(vec!["replacement".into()]));
    // `plot` moves to another module; the old provider keeps only `search`.
    *heads.fake.catalog_override.lock().unwrap() = Some(json!({"tools": [search()]}));
    *heads.fake.other_module.lock().unwrap() = Some("graphs");
    *heads.fake.other_catalog.lock().unwrap() = Some(json!({"tools": [plot()]}));
    heads.rt.core_ctx.head_tools.refresh(Path::new(ROOT)).await;
    let second = heads.register(Value::Null).await;
    assert_ne!(first, second);
    heads.call("head-a", &second).await;
    assert_eq!(heads.targets("head-a"), Some(vec!["graphs".into()]));
}
