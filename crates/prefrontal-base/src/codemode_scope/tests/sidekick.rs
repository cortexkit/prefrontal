//! A codemode run opened under a sidekick map or explore session's scope:
//! core recognises it from the binding it stored when it opened the session
//! and stores only the sidekick allowlist, under the reader preset.

use super::*;
use prefrontal_core_store::session_scope::NewSidekickScope;

/// Every tool a module declares here could reach a program if the sidekick
/// catalog were the general one: writes and shell from AFT, web and code
/// search from Plexus, Basal's own tools, and core's forwarding tools.
pub(super) struct ModuleCatalog;
#[async_trait]
impl FlowCatalogPort for ModuleCatalog {
    async fn sidekick_run_catalog(&self, _: &str) -> Option<Vec<sidekick_run::FrozenTool>> {
        use crate::fetch_plan::plan::{ComposedTool, PlanItem, RunnerCapabilities, ToolItem};
        use crate::sidekick::{lanes::Lane, lanes::READ_TOOLS};
        use crate::sidekick_lane_plan as lane_plan;
        let modules = self.flow_catalog().await.unwrap();
        let (provider, tools) = lane_plan::aft_tools_from_modules(&modules).unwrap();
        let mut lane = lane_plan::compose(
            Lane::Explore,
            &provider,
            tools,
            &[],
            &modules,
            vec![],
            Some(ToolItem {
                item: PlanItem::new("basal", "reader", json!({})),
                tools: vec![ComposedTool::new("codemode", &[])],
            }),
            RunnerCapabilities::default(),
            true,
            true,
        )
        .unwrap()
        .build()
        .unwrap();
        let catalog: Vec<Value> = READ_TOOLS
            .into_iter()
            .map(|name| {
                serde_json::to_value(
                    lane_plan::catalog_tool(&json!({"name":name,"schema":{"type":"object"}}), &[])
                        .unwrap(),
                )
                .unwrap()
            })
            .collect();
        lane_plan::freeze_program_tools(&mut lane, &provider, &catalog).unwrap();
        lane.fetch.program_tools
    }

    async fn run_catalog(
        &self,
        _root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        assert_ne!(scope.session_id, "preflight");
        self.flow_catalog().await
    }
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        let schema = json!({"type":"object","properties":{}});
        let tools = |names: &[&str]| -> Vec<Value> {
            names
                .iter()
                .map(|name| json!({"name":name,"description":name,"schema":schema,"modes":["classic","codemode"]}))
                .collect()
        };
        Ok(vec![
            json!({"module_id":"aft","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":
                tools(&["read","grep","glob","search","outline","zoom","write","edit","bash","apply_patch","patch"])}]}),
            json!({"module_id":"plexus","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":
                tools(&["web_search","code_search"])}]}),
            json!({"module_id":"basal","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":
                tools(&["codemode","model"])}]}),
            json!({"module_id":prefrontal_core::MODULE_ID,"capabilities":{"provides":["call-modes/v1",crate::scope_owner::WORKER_RUNS_CAPABILITY]},"roles":[{"role":"tool_provider","tools":
                tools(&["git_history","read_json","changed_text","sidekick","work"])}]}),
        ])
    }
}

/// The allowlist: the reader tools `select_reader_tools` returns, without
/// web and code search, plus `git_history` and `read_json`, each served
/// through core's relay.
pub(super) fn allowlist() -> Value {
    json!([
        {"tool":"git_history","module":prefrontal_core::MODULE_ID,"op":"git_history"},
        {"tool":"glob","module":prefrontal_core::MODULE_ID,"op":"sidekick.reader.glob"},
        {"tool":"grep","module":prefrontal_core::MODULE_ID,"op":"sidekick.reader.grep"},
        {"tool":"outline","module":prefrontal_core::MODULE_ID,"op":"sidekick.reader.outline"},
        {"tool":"read","module":prefrontal_core::MODULE_ID,"op":"sidekick.reader.read"},
        {"tool":"read_json","module":prefrontal_core::MODULE_ID,"op":"read_json"},
        {"tool":"search","module":prefrontal_core::MODULE_ID,"op":"sidekick.reader.search"},
        {"tool":"zoom","module":prefrontal_core::MODULE_ID,"op":"sidekick.reader.zoom"},
    ])
}

impl Fixture {
    /// Register a sidekick session scope under the head and have the daemon
    /// hold it, as core does when it opens a map or explore session.
    pub(super) fn sidekick_scope(
        &self,
        session: &str,
        expires_at_ms: Option<i64>,
    ) -> SessionScopeRow {
        let row = self
            .store
            .register_sidekick_session_scope(
                &NewSidekickScope {
                    session: session.into(),
                    request_id: "sk_codemode".into(),
                    task_position: 1,
                    binding_root: self._scratch.path().to_string_lossy().into_owned(),
                    tools_json: r#"{"read":"aft"}"#.into(),
                    parent_ref: Some(self.scope.scope_ref.clone()),
                    expires_at_ms,
                },
                NOW,
            )
            .unwrap()
            .unwrap();
        self.port.view.send_modify(|view| {
            view.scopes.insert(row.scope_ref.clone(), row.scope_epoch);
        });
        row
    }

    pub(super) fn sidekick_request(&self, scope: &SessionScopeRow) -> Value {
        json!({"invoking_scope":{"ref":scope.scope_ref,"epoch":scope.scope_epoch},"run_id":"sidekick-run","expires_at_ms":NOW + 100_000})
    }
}

#[tokio::test(start_paused = true)]
async fn a_head_parented_sidekick_program_still_gets_the_reader_allowlist_after_thirty_minutes() {
    let f = Fixture::new();
    let scope = f.sidekick_scope("sidekick-catalog", None);
    let start = tokio::time::Instant::now();
    tokio::time::advance(std::time::Duration::from_secs(31 * 60)).await;
    let now = NOW + start.elapsed().as_millis() as i64;
    f.store.reconcile_session_scopes(now, 99_999).unwrap();
    let mut request = f.sidekick_request(&scope);
    request["expires_at_ms"] = json!(now + 100_000);
    let reply = dispatch(
        &f.store,
        &f.config,
        Some(f.port.clone()),
        &ModuleCatalog,
        Some(&Principal::Reserved {
            module_id: "basal".into(),
        }),
        OPEN,
        request,
        now,
    )
    .await
    .unwrap();
    assert_eq!(reply["expires_at_ms"], now + 100_000);
    assert_eq!(reply["preset"], SessionKind::Reader.role_preset());
    assert_eq!(reply["catalog"], allowlist());
    let row = f.store.owned_run_scope("sidekick-run").unwrap().unwrap();
    assert_eq!(
        answer(&row, "reader", BTreeMap::new()).unwrap()["catalog"],
        allowlist()
    );
    // The run belongs to the head the sidekick works for, under the
    // sidekick session's own scope.
    assert_eq!(row.agent_id.as_deref(), Some("agent_head"));
    assert_eq!(row.invoking_ref, scope.scope_ref);
    let calls = f.port.calls.lock().unwrap();
    let RunScopeChange::Open(record) = &calls[0] else {
        panic!("expected open");
    };
    assert_eq!(
        record
            .parent
            .as_ref()
            .map(|parent| parent.scope_ref.as_str()),
        Some(scope.scope_ref.as_str())
    );
    // Basal carries the run to Broca, routing (for the account choice of the
    // run's Broca steps) and core only: no provider is a target.
    assert_eq!(
        record.carriers[0].targets,
        Some(vec![
            "broca".into(),
            "striatum".into(),
            prefrontal_core::MODULE_ID.into()
        ])
    );
}

#[tokio::test]
async fn the_same_catalog_under_a_head_scope_keeps_the_general_head_catalog() {
    let f = Fixture::new();
    let reply = f.open_on(&ModuleCatalog, f.request()).await.unwrap();
    assert_eq!(reply["preset"], "head");
    let tools: Vec<&str> = reply["catalog"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["tool"].as_str())
        .collect();
    assert!(
        tools.contains(&"write") && tools.contains(&"edit"),
        "{tools:?}"
    );
}

#[tokio::test]
async fn a_sidekick_run_names_no_agent_and_ends_with_its_task() {
    let f = Fixture::new();
    let scope = f.sidekick_scope("sidekick-owner", Some(NOW + 50_000));
    let mut request = f.sidekick_request(&scope);
    request["agent_id"] = json!("agent_head");
    assert_eq!(
        f.open_on(&ModuleCatalog, request).await.unwrap_err().code,
        "scope_owner_mismatch"
    );
    // The run may not outlive the sidekick task it was opened for.
    let reply = f
        .open_on(&ModuleCatalog, f.sidekick_request(&scope))
        .await
        .unwrap();
    assert_eq!(reply["expires_at_ms"], NOW + 50_000);
    // Once the task has ended, its scope opens no further run.
    f.store
        .release_sidekick_session_scope("sidekick-owner", NOW + 1)
        .unwrap();
    let mut request = f.sidekick_request(&scope);
    request["run_id"] = json!("sidekick-run-2");
    assert_eq!(
        f.open_on(&ModuleCatalog, request).await.unwrap_err().code,
        "invoking_scope_not_live"
    );
}

#[tokio::test]
async fn an_expired_sidekick_binding_opens_no_run() {
    let f = Fixture::new();
    let scope = f.sidekick_scope("sidekick-expired", Some(NOW));
    assert_eq!(
        f.open_on(&ModuleCatalog, f.sidekick_request(&scope))
            .await
            .unwrap_err()
            .code,
        "invoking_scope_not_live"
    );
    assert!(f.port.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_sidekick_catalog_never_lists_capture_writing_or_search_tools() {
    let tools = ModuleCatalog
        .sidekick_run_catalog("sidekick-explore")
        .await
        .unwrap();
    for name in [
        "write",
        "edit",
        "bash",
        "apply_patch",
        "patch",
        "web_search",
        "code_search",
        "changed_text",
        "codemode",
        "sidekick",
    ] {
        assert!(!tools.iter().any(|tool| tool.entry.tool == name), "{name}");
    }
    assert!(tools
        .iter()
        .all(|tool| tool.entry.module == prefrontal_core::MODULE_ID));
}

#[tokio::test]
async fn sidekick_run_opens_reads_basal_metadata_and_relays_a_frozen_grep() {
    use crate::head_tools::{run_routes::sidekick_run_tests::Provider, HeadTools};
    use subc_protocol::scope::{ScopeKind, ScopeStamp};

    let f = Fixture::new();
    let lane = f.sidekick_scope("sidekick-program", None);
    let opened = f
        .open_on(&ModuleCatalog, f.sidekick_request(&lane))
        .await
        .unwrap();
    let principal = Principal::Reserved {
        module_id: "basal".into(),
    };
    let core = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let stamp = ScopeStamp::new(
        core.clone(),
        opened["scope"]["ref"].as_str().unwrap(),
        opened["scope"]["epoch"].as_u64().unwrap(),
        ScopeKind::Ephemeral,
    );
    let provider = Arc::new(Provider::default());
    let relay = HeadTools::with_port(f.store.clone(), provider.clone());
    let metadata_route = |session| sidekick_run::Route {
        carrier: Some(&principal),
        stamp: Some(&stamp),
        harness: "runner",
        session,
    };
    let describe = relay
        .sidekick_program_tool_call(
            metadata_route("basal:codemode:sidekick-run"),
            "role.describe",
            &json!({}),
            &Value::Null,
            NOW,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tag| tag == "call-modes/v1"));
    let catalog = relay
        .sidekick_program_tool_call(
            metadata_route("basal:codemode:sidekick-run"),
            "tool.catalog",
            &json!({"params":{}}),
            &Value::Null,
            NOW,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let declarations: cortexkit_role_tool_provider::catalog::CatalogAnswer =
        serde_json::from_value(catalog.clone()).unwrap();
    assert_eq!(declarations.tools.len(), 8);
    for item in opened["catalog"].as_array().unwrap() {
        let op = item["op"].as_str().unwrap();
        assert!(
            super::sidekick_run::manifest_tools().any(|tool| tool.name == op),
            "{op}"
        );
        assert!(
            catalog["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == op && tool["modes"] == json!(["codemode"])),
            "{op}"
        );
    }
    assert_eq!(
        relay
            .sidekick_program_tool_call(
                metadata_route("basal:codemode:other-run"),
                "tool.catalog",
                &json!({"params":{}}),
                &Value::Null,
                NOW,
                None
            )
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "sidekick_program_scope_required"
    );
    assert_eq!(
        relay
            .sidekick_program_tool_call(
                metadata_route("basal:codemode:sidekick-run"),
                "tool.catalog",
                &json!({"params":{"include":["write"]}}),
                &Value::Null,
                NOW,
                None
            )
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "invalid_request"
    );

    let execution_route = || sidekick_run::Route {
        carrier: Some(&principal),
        stamp: Some(&stamp),
        harness: "broca",
        session: "sidekick-program",
    };
    assert_eq!(
        relay
            .sidekick_program_tool_call(
                execution_route(),
                "write",
                &json!({}),
                &Value::Null,
                NOW,
                None
            )
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "tool_not_in_run_catalog"
    );
    for kind in [ScopeKind::Head, ScopeKind::Worker] {
        let no_run = ScopeStamp::new(core.clone(), "non-run", 1, kind);
        let route = sidekick_run::Route {
            stamp: Some(&no_run),
            ..execution_route()
        };
        assert_eq!(
            relay
                .sidekick_program_tool_call(
                    route,
                    "sidekick.reader.grep",
                    &json!({}),
                    &Value::Null,
                    NOW,
                    None
                )
                .await
                .unwrap()
                .unwrap_err()
                .code,
            "sidekick_program_scope_required"
        );
    }
    assert!(provider.calls.lock().unwrap().is_empty());
    std::fs::write(f._scratch.path().join("evidence.txt"), "alpha\nbeta\n").unwrap();
    let arguments = json!({"path":"evidence.txt","pattern":"alpha"});
    let reply = relay
        .sidekick_program_tool_call(
            execution_route(),
            "sidekick.reader.grep",
            &arguments,
            &Value::Null,
            NOW,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["isError"], false);
    assert_eq!(reply["content"][0]["text"], "1: alpha\n2: beta\n");
    let calls = provider.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "aft");
    assert_eq!(calls[0].1.scope.as_ref().unwrap()["ref"], lane.scope_ref);
    assert_eq!(
        calls[0].2,
        json!({"name":"grep","arguments":arguments,"preset":"reader"})
    );
    assert_eq!(
        f.store
            .sidekick_relay_reads("sk_codemode", 1)
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn sidekick_run_returns_an_aft_refusal_as_an_error_frame() {
    use crate::head_tools::{run_routes::sidekick_run_tests::Provider, HeadTools};
    use subc_protocol::scope::{ScopeKind, ScopeStamp};

    let f = Fixture::new();
    let lane = f.sidekick_scope("sidekick-refused-program", None);
    let opened = f
        .open_on(&ModuleCatalog, f.sidekick_request(&lane))
        .await
        .unwrap();
    let principal = Principal::Reserved {
        module_id: "basal".into(),
    };
    let stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        opened["scope"]["ref"].as_str().unwrap(),
        opened["scope"]["epoch"].as_u64().unwrap(),
        ScopeKind::Ephemeral,
    );
    let provider = Arc::new(Provider::default());
    *provider.answer.lock().unwrap() = Some(json!({
        "outcome":"provider_error",
        "error":{
            "code":"invalid_request",
            "message":"a tool call on a route bound under a scope must name its catalog preset (head, worker or reader)",
            "detail":{}
        }
    }));
    let relay = HeadTools::with_port(f.store.clone(), provider);
    let refusal = relay
        .sidekick_program_tool_call(
            sidekick_run::Route {
                carrier: Some(&principal),
                stamp: Some(&stamp),
                harness: "broca",
                session: "sidekick-refused-program",
            },
            "sidekick.reader.read",
            &json!({"path":"evidence.txt"}),
            &Value::Null,
            NOW,
            None,
        )
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_request");
    assert_eq!(
        refusal.message,
        "a tool call on a route bound under a scope must name its catalog preset (head, worker or reader)"
    );
    assert_eq!(refusal.detail, Some(json!({})));
}
