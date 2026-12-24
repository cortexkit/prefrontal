use super::*;

#[test]
fn configured_runner_head_program_catalog_uses_all_checked_deliveries() {
    use crate::fetch_plan::head_selection::HeadSelection;

    let selection = HeadSelection::parse(Some(&json!({"version":1,"capabilities":{
        "test:one/v1":{"delivery":"direct","provider":"preferred","tools":["direct"]},
        "test:two/v1":{"delivery":"pinned","provider":"preferred","tools":["pinned"]},
        "test:three/v1":{"delivery":"search","provider":"preferred","tools":["search"]}
    }})))
    .unwrap()
    .unwrap();
    let provider = |module, names: &[&str]| {
        json!({
            "module_id":module, "capabilities":{"provides":["call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":names.iter().map(|name| json!({"name":name,"modes":["classic","codemode"]})).collect::<Vec<_>>()}]
        })
    };
    let preferred = provider("preferred", &["direct", "pinned", "search", "unticked"]);
    let legacy = catalog_for_parent(std::slice::from_ref(&preferred), true).unwrap();
    assert_eq!(
        serde_json::to_vec(&legacy).unwrap(),
        serde_json::to_vec(
            &catalog_with_selection(std::slice::from_ref(&preferred), None).unwrap()
        )
        .unwrap()
    );
    let modules = [preferred, provider("unchosen", &["direct", "pinned"])];
    let configured = catalog_with_selection(&modules, Some(&selection)).unwrap();
    assert_eq!(
        configured
            .iter()
            .map(|tool| (tool.tool.as_str(), tool.module.as_str()))
            .collect::<Vec<_>>(),
        [
            ("direct", "preferred"),
            ("pinned", "preferred"),
            ("search", "preferred")
        ]
    );
}
use crate::core_config::applied::fixtures::view;
use crate::scope_owner::{AcceptedApply, LastSyncOutcome, PublicationCoordinator, SyncedView};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_test_support::test_absolute_path;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Mutex,
};
use subc_client_rs::{async_trait, ScopeCallError};
use subc_protocol::scope::{ScopeEndResult, ScopeRecordResult};
use tokio::sync::watch;

const NOW: i64 = 1_000;
const PROJECT_ROOT: &str = test_absolute_path!("/project");
struct Port {
    store: Arc<AlfonsoCoreStore>,
    view: watch::Sender<SyncedView>,
    coordinator: Arc<PublicationCoordinator>,
    generation: AtomicU64,
    calls: Mutex<Vec<RunScopeChange>>,
    supported: bool,
    worker_runs_supported: bool,
    failure: Mutex<Option<&'static str>>,
}
impl crate::upgrade_readiness::ReadinessOwner for Port {}
#[async_trait]
impl RunScopeOwner for Port {
    fn synced_view(&self) -> watch::Receiver<SyncedView> {
        self.view.subscribe()
    }
    fn scope_apply_supported(&self) -> bool {
        self.supported
    }
    fn worker_runs_supported(&self) -> bool {
        self.worker_runs_supported
    }
    fn run_record(&self, row: &OwnedRunScope) -> Result<subc_protocol::scope::ScopeRecord, String> {
        let invoking = self
            .store
            .session_scope_for_ref(&row.invoking_ref)
            .map_err(|error| error.to_string())?;
        let mut record = crate::scope_owner::run_scope_record_with_session(
            row,
            invoking.as_ref(),
            PREFRONTAL_MODULE_ID,
        )?;
        if row.task_id.is_some()
            || invoking.is_some_and(|session| session.kind == SessionScopeKind::Worker)
        {
            if !self.worker_runs_supported {
                return Err("worker_runs_unsupported".into());
            }
            record.attributes.agent_id = None;
            record.attributes.on_behalf_of_agent = Some("agent_head".into());
        }
        Ok(record)
    }
    fn coordinator(&self) -> Arc<PublicationCoordinator> {
        self.coordinator.clone()
    }
    fn next_generation(&self, _: i64) -> u64 {
        self.generation.fetch_add(1, Ordering::Relaxed) + 1
    }
    async fn apply_run_scope(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        self.calls.lock().unwrap().push(change.clone());
        let failure = self.failure.lock().unwrap().take();
        if let Some(failure) = failure.filter(|failure| *failure != "record_refused") {
            if failure == "timeout" {
                std::future::pending::<()>().await;
            }
            return Err(ScopeCallError::Refused {
                code: failure.into(),
                message: failure.into(),
                detail: None,
            });
        }
        let mut reply = AcceptedApply {
            generation,
            results: vec![],
            end_results: vec![],
            ended: vec![],
        };
        match change {
            RunScopeChange::Open(record) => reply.results.push(ScopeRecordResult {
                scope_ref: record.scope_ref,
                scope_epoch: record.scope_epoch,
                outcome: if failure == Some("record_refused") {
                    ScopeRecordOutcome::Refused
                } else {
                    ScopeRecordOutcome::Created
                },
                code: (failure == Some("record_refused")).then(|| "scope_parent_invalid".into()),
                message: (failure == Some("record_refused"))
                    .then(|| "parent is not admissible for this child".into()),
                version: Some(1),
                parent_state: None,
            }),
            RunScopeChange::End(end) => reply.end_results.push(ScopeEndResult::new(
                end.scope_ref,
                end.scope_epoch,
                ScopeEndOutcome::Ended,
            )),
        }
        Ok(reply)
    }
}
struct Catalog;
#[async_trait]
impl FlowCatalogPort for Catalog {
    async fn run_catalog(
        &self,
        _root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        assert_ne!(scope.session_id, "preflight");
        self.flow_catalog().await
    }
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        Ok(vec![
            json!({"module_id":"aft","capabilities":{"provides":[CAPABILITY,crate::scope_owner::WORKER_RUNS_CAPABILITY]},"roles":[{"role":"tool_provider","tools":[
            {"name":"read"},{"name":"write"},{"name":"edit"},{"name":"bash"}]}]}),
            json!({"module_id":"basal","capabilities":{"provides":[CAPABILITY,crate::scope_owner::WORKER_RUNS_CAPABILITY]},"roles":[{"role":"tool_provider","tools":[{"name":"codemode"},{"name":"model"}]}]}),
            json!({"module_id":"no-run-support","roles":[{"role":"tool_provider","tools":[{"name":"hidden"}]}]}),
        ])
    }
}
struct Fixture {
    _scratch: ScratchDir,
    path: std::path::PathBuf,
    store: Arc<AlfonsoCoreStore>,
    scope: SessionScopeRow,
    port: Arc<Port>,
    config: AppliedSettings,
}

#[test]
fn codemode_head_without_working_root_uses_only_an_unambiguous_replica_root() {
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    let f = Fixture::new();
    f.sql(
        r#"UPDATE agent SET residence_harness='opencode2', residence_address_json='{"session":"ses_head"}'
               WHERE agent_id='agent_head';"#,
    );
    let agent = f.store.get_agent_row("agent_head").unwrap().unwrap();
    let mut scope = f.scope.clone();
    scope.bound_session = Some("opencode2:ses_head".into());
    let root = f._scratch.path().to_string_lossy().into_owned();
    let place = |roots| {
        f.store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: NOW,
                lag_ms: 0,
                projects: vec![Placement {
                    project_id: "project".into(),
                    workspace_id: None,
                    roots,
                    rootless: false,
                }],
            })
            .unwrap();
    };
    place(vec![root.clone()]);
    assert_eq!(
        project_location(&f.store, &agent, &scope),
        Some((root.clone(), None))
    );
    place(vec![
        root,
        f._scratch
            .path()
            .join("other")
            .to_string_lossy()
            .into_owned(),
    ]);
    assert_eq!(project_location(&f.store, &agent, &scope), None);
}

#[test]
fn codemode_rootless_head_uses_private_workspace_instead_of_checkout_evidence() {
    let f = Fixture::new();
    f.sql("UPDATE agent_placement SET roots_json='[]',rootless=1 WHERE project_id='project'");
    let agent = f.store.get_agent_row("agent_head").unwrap().unwrap();
    let workspace = f._scratch.path().join("agents/agent_head/workspace");
    let (path, project_id) = project_location(&f.store, &agent, &f.scope).unwrap();
    assert_eq!(Path::new(&path), workspace);
    assert_eq!(project_id.as_deref(), Some("project"));
    assert!(workspace.is_dir());
}
/// The global `prefrontal.jsonc` most tests run under: an empty file.
const EMPTY_GLOBAL: Option<&str> = Some("{}");
impl Fixture {
    fn new() -> Self {
        Self::with_global_config(EMPTY_GLOBAL)
    }
    /// `None` leaves the global file absent, which loads as an empty config.
    fn with_global_config(global: Option<&str>) -> Self {
        Self::with_head_harness("opencode", global)
    }
    fn with_head_harness(harness: &str, global: Option<&str>) -> Self {
        let scratch = ScratchDir::new("codemode-scope-ops");
        let config = AppliedSettings::new();
        config.publish(view(
            global.map(|text| serde_json::from_str(text).unwrap()),
            None,
        ));
        Self::build(scratch, config, harness)
    }
    fn build(scratch: ScratchDir, config: AppliedSettings, harness: &str) -> Self {
        let path = scratch.path().join("core.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                prefrontal_core::MODULE_ID,
                path.to_str().unwrap(),
            ))
            .unwrap(),
        );
        let conn = rusqlite::Connection::open(&path).unwrap();
        let address = match harness {
            "opencode" => r#"{"server":"srv","session":"ses_head","version":1}"#,
            "opencode2" | "broca" => r#"{"session":"ses_head"}"#,
            _ => panic!("unsupported test harness: {harness}"),
        };
        conn.execute_batch(&format!("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('m','local','local');
            INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES ('agent_head','Head','t','head','project','m','{harness}','{address}',1,'live',1,1);
             INSERT INTO agent_placement(project_id,roots_json) VALUES ('project',json_array('{PROJECT_ROOT}'));")).unwrap();
        store.reconcile_session_scopes(NOW, 99999).unwrap();
        let scope = store
            .session_scope_for_agent("agent_head")
            .unwrap()
            .unwrap();
        let port = Arc::new(Port {
            store: store.clone(),
            view: watch::channel(SyncedView {
                scopes: [(scope.scope_ref.clone(), scope.scope_epoch)]
                    .into_iter()
                    .collect(),
                last_sync_outcome: LastSyncOutcome::Accepted,
                ..Default::default()
            })
            .0,
            coordinator: Arc::new(PublicationCoordinator::default()),
            generation: AtomicU64::new(0),
            calls: Mutex::new(vec![]),
            supported: true,
            worker_runs_supported: true,
            failure: Mutex::new(None),
        });
        Self {
            _scratch: scratch,
            path,
            store,
            scope,
            port,
            config,
        }
    }
    fn sql(&self, sql: &str) {
        rusqlite::Connection::open(&self.path)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }
    fn request(&self) -> Value {
        json!({"agent_id":"agent_head","invoking_scope":{"ref":self.scope.scope_ref,"epoch":self.scope.scope_epoch},"run_id":"test-run","expires_at_ms":NOW + 100_000})
    }
    async fn open(&self, params: Value) -> Result<Value, ErrorBody> {
        self.open_on(&Catalog, params).await
    }
    async fn open_on(
        &self,
        catalog: &dyn FlowCatalogPort,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        dispatch(
            &self.store,
            &self.config,
            Some(self.port.clone()),
            catalog,
            Some(&Principal::Reserved {
                module_id: "basal".into(),
            }),
            OPEN,
            params,
            NOW,
        )
        .await
    }
    async fn close(&self) -> Result<Value, ErrorBody> {
        self.close_on(&Catalog).await
    }
    async fn close_on(&self, catalog: &dyn FlowCatalogPort) -> Result<Value, ErrorBody> {
        dispatch(
            &self.store,
            &self.config,
            Some(self.port.clone()),
            catalog,
            Some(&Principal::Reserved {
                module_id: "basal".into(),
            }),
            CLOSE,
            json!({"run_id":"test-run","epoch":1}),
            NOW,
        )
        .await
    }
}

mod announced_plan;
mod applied_plan;
mod parent_browser_route;
mod parent_routes;
mod sidekick;
mod step_hooks;
mod tool_catalogs;
mod tool_routes;
mod worker;

#[test]
fn catalog_selects_codemode_tools_and_accepts_legacy_providers() {
    let modules = vec![
        json!({"module_id":"cerebellum","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[
            {"name":"browser_use","modes":["classic","codemode"]},
            {"name":"computer_use","modes":["codemode"]},
            {"name":"classic_only","modes":["classic"]},
            {"name":"default_classic"}, {"name":"flow_only","modes":["flow"]}]}]}),
        json!({"module_id":"plexus","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[
            {"name":"web_search","modes":["codemode"]}, {"name":"code_search","modes":["codemode"]}]}]}),
        json!({"module_id":"legacy","capabilities":{"provides":[CAPABILITY]},"roles":[{"role":"tool_provider","tools":[{"name":"write"}]}]}),
        json!({"module_id":"both","capabilities":{"provides":[CAPABILITY,"call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[{"name":"legacy_fallback"}]}]}),
        json!({"module_id":"no_opt_in","roles":[{"role":"tool_provider","tools":[{"name":"hidden","modes":["codemode"]}]}]}),
        json!({"module_id":"basal","capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[{"name":"codemode","modes":["codemode"]}]}]}),
        json!({"module_id":prefrontal_core::MODULE_ID,"capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[
            {"name":"work","modes":["codemode"]},{"name":"board"},{"name":"ask"},{"name":"room"},{"name":"room_wait"},{"name":"sidekick"},{"name":"athena"},{"name":"peer"},
            {"name":"browser_use"},{"name":"computer_use"},{"name":"web_search"},{"name":"code_search"}]}]}),
    ];
    let tools = catalog(&modules).unwrap();
    assert_eq!(
        tools
            .iter()
            .map(|tool| (tool.tool.as_str(), tool.module.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("browser_use", "cerebellum"),
            ("code_search", "plexus"),
            ("computer_use", "cerebellum"),
            ("legacy_fallback", "both"),
            ("web_search", "plexus"),
            ("work", prefrontal_core::MODULE_ID),
            ("write", "legacy")
        ]
    );
}

#[test]
fn catalog_refuses_malformed_modes_by_tool_name() {
    for capabilities in [
        json!(["call-modes/v1"]),
        json!([CAPABILITY]),
        json!([CAPABILITY, "call-modes/v1"]),
    ] {
        for modes in [
            json!(null),
            json!("codemode"),
            json!([]),
            json!(["codemode", 1]),
            json!(["future"]),
        ] {
            let error = catalog(&[json!({"module_id":"bad","capabilities":{"provides":capabilities},"roles":[{"role":"tool_provider","tools":[{"name":"broken_tool","modes":modes}]}]})]).unwrap_err();
            assert_eq!(error.code, "codemode_unavailable");
            assert_eq!(error.message, "broken_tool: invalid modes");
        }
    }
}

#[tokio::test]
async fn invoking_scope_ownership_is_required() {
    let f = Fixture::new();
    let mut input = f.request();
    input["agent_id"] = json!("different-agent");
    assert_eq!(
        f.open(input).await.unwrap_err().code,
        "scope_owner_mismatch"
    );
    assert!(f.port.calls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn invoking_scope_must_be_live_at_the_requested_epoch() {
    let f = Fixture::new();
    for input in [
        json!({"ref":"missing","epoch":1}),
        json!({"ref":f.scope.scope_ref,"epoch":999}),
    ] {
        let mut request = f.request();
        request["invoking_scope"] = input;
        assert_eq!(
            f.open(request).await.unwrap_err().code,
            "invoking_scope_not_live"
        );
    }
    f.port.view.send_modify(|view| view.scopes.clear());
    assert_eq!(
        f.open(f.request()).await.unwrap_err().code,
        "invoking_scope_not_live"
    );
}
#[tokio::test]
async fn workers_do_not_hold_the_codemode_grant() {
    let f = Fixture::new();
    f.sql("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,created_at,updated_at) VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','worker',1,'opencode','worker',1,1)");
    let mut request = f.request();
    request["invoking_scope"] = json!({"ref":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","epoch":1});
    assert_eq!(f.open(request).await.unwrap_err().code, "not_granted");
    assert!(!crate::persona::tool_gate::module_tool_granted(
        "codemode", true
    ));
    assert!(crate::persona::tool_gate::module_tool_granted(
        "codemode", false
    ));
}
#[tokio::test]
async fn expiry_is_required_absolute_future_and_bounded() {
    let f = Fixture::new();
    for expiry in [
        None,
        Some(Value::Null),
        Some(json!(0)),
        Some(json!(NOW)),
        Some(json!(NOW + MAX_EXPIRY_MS + 1)),
        Some(json!(u64::MAX)),
        Some(json!("relative")),
        Some(json!(1.5)),
    ] {
        let mut input = f.request();
        input.as_object_mut().unwrap().remove("expires_at_ms");
        if let Some(expiry) = expiry {
            input["expires_at_ms"] = expiry;
        }
        let error = f.open(input).await.unwrap_err();
        assert_eq!(error.code, "expiry_too_far");
        assert_eq!(error.detail.unwrap()["ceiling_ms"], NOW + MAX_EXPIRY_MS);
    }
    assert!(f.port.calls.lock().unwrap().is_empty());
}
/// An install that never onboarded has no phase rows at all; program
/// admission doesn't read them, so such a head is admitted.
#[tokio::test]
async fn heads_without_onboarding_phase_rows_are_admitted() {
    for global in [None, EMPTY_GLOBAL] {
        let f = Fixture::with_global_config(global);
        let reply = f
            .open(f.request())
            .await
            .unwrap_or_else(|error| panic!("global {global:?} refused: {error:?}"));
        assert!(reply["scope"]["ref"].is_string(), "{reply}");
    }
}
#[tokio::test]
async fn head_run_open_reply_includes_parent_catalog_preset_and_published_vector() {
    use sha2::{Digest, Sha256};

    let f = Fixture::new();
    let reply = f.open(f.request()).await.unwrap();
    assert_eq!(reply["preset"], "head");

    let bytes = format!("{}\n", serde_json::to_string_pretty(&reply).unwrap());
    assert_eq!(
        bytes,
        include_str!("../../../../test-vectors/codemode-run-scope-v1/open-reply.json")
    );
    let digest = format!("{:x}", Sha256::digest(bytes.as_bytes()));
    assert_eq!(
        digest,
        "76a79a8755e8d03212bfa592ccff8aafb166511656fc1f94a7542d022bdc04e5"
    );
    assert_eq!(
        digest,
        include_str!("../../../../test-vectors/codemode-run-scope-v1/open-reply.sha256")
    );
}

#[tokio::test]
async fn run_open_stores_outer_call_key_without_publishing_it() {
    let f = Fixture::new();
    let mut request = f.request();
    let run_id = request["run_id"].as_str().unwrap().to_owned();
    request["outer_call_key"] = json!("head-message/codemode-call");
    let first = f.open(request.clone()).await.unwrap();
    assert_eq!(f.open(request.clone()).await.unwrap(), first);
    assert!(first.get("outer_call_key").is_none());

    request["outer_call_key"] = json!("head-message/different-call");
    assert_eq!(f.open(request).await.unwrap_err().code, "run_id_conflict");
    let row = f.store.owned_run_scope(&run_id).unwrap().unwrap();
    assert_eq!(
        row.outer_call_key.as_deref(),
        Some("head-message/codemode-call")
    );
}

#[tokio::test]
async fn open_is_idempotent_and_catalog_includes_writes_without_recursion() {
    let f = Fixture::new();
    let first = f.open(f.request()).await.unwrap();
    assert_eq!(f.open(f.request()).await.unwrap(), first);
    assert_eq!(
        first["catalog"],
        json!([
            {"tool":"bash","module":"aft","op":"bash"},{"tool":"edit","module":"aft","op":"edit"},
            {"tool":"model","module":"basal","op":"model"},{"tool":"read","module":"aft","op":"read"},
            {"tool":"write","module":"aft","op":"write"}
        ])
    );
    let calls = f.port.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let RunScopeChange::Open(record) = &calls[0] else {
        panic!("expected open");
    };
    assert_eq!(record.expires_at_ms, Some((NOW + 100_000) as u64));
    assert_eq!(
        record.parent,
        Some(subc_protocol::scope::ScopeParent::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into()
            },
            f.scope.scope_ref.clone(),
            f.scope.scope_epoch,
        ))
    );
    assert_eq!(record.attributes.agent_id.as_deref(), Some("agent_head"));
    assert_eq!(record.attributes.run_id.as_deref(), Some("test-run"));
    assert!(!record.attributes.delegates);
    // Basal executes the run; Broca carries it to Cingulate, for consent cards a
    // program's model call files under the run's identity, and to routing, so
    // the call's account choice is stamped with the run's agent.
    assert_eq!(record.carriers.len(), 3);
    assert_eq!(
        record.carriers[1],
        subc_protocol::scope::ScopeCarrier::new(Principal::Reserved {
            module_id: "broca".into()
        })
        .with_targets(Some(vec!["cingulate".into(), "striatum".into()]))
    );
    assert_eq!(
        record.carriers[0].principal,
        Principal::Reserved {
            module_id: "basal".into()
        }
    );
    // Basal keeps its tool targets and gains the same Prefrontal return route
    // as Aft because both are in the run catalog.
    assert_eq!(
        record.carriers[0].targets,
        Some(vec![
            "broca".into(),
            "striatum".into(),
            "aft".into(),
            "basal".into(),
            PREFRONTAL_MODULE_ID.into(),
        ])
    );
    assert_eq!(
        record.carriers[2],
        subc_protocol::scope::ScopeCarrier::new(Principal::Reserved {
            module_id: "aft".into()
        })
        .with_targets(Some(vec![
            "plexus".into(),
            PREFRONTAL_MODULE_ID.into(),
            "cingulate".into(),
            "claustrum".into(),
        ]))
    );
}

#[tokio::test]
async fn head_program_catalog_matches_live_project_tool_admission() {
    use crate::core_config::applied::fixtures::publish_project;
    use crate::forwarding_provider::{answer_catalog, ServedTools};
    use subc_protocol::scope::ScopeStamp;

    struct HeadCatalog;
    #[async_trait]
    impl FlowCatalogPort for HeadCatalog {
        async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
            let mut modules = Catalog.flow_catalog().await?;
            let served = ServedTools::from_catalog_modules(&[]);
            let mut tools = answer_catalog(&json!({"params":{}}), &served).unwrap()["tools"].take();
            crate::codemode_head::declare_run_modes(&mut tools);
            modules.push(json!({"module_id":PREFRONTAL_MODULE_ID,
                "capabilities":{"provides":["call-modes/v1"]},
                "roles":[{"role":"tool_provider","tools":tools}]
            }));
            Ok(modules)
        }

        async fn run_catalog(
            &self,
            root: Option<&Path>,
            _scope: &crate::flow_relay::HeadScope,
        ) -> Result<Vec<Value>, String> {
            assert_eq!(root, Some(Path::new(PROJECT_ROOT)));
            self.flow_catalog().await
        }
    }

    let f = Fixture::with_global_config(EMPTY_GLOBAL);
    publish_project(&f.config, Path::new(PROJECT_ROOT), json!({}));
    let reply = f.open_on(&HeadCatalog, f.request()).await.unwrap();
    let listed = reply["catalog"].as_array().unwrap();
    let core_names: std::collections::BTreeSet<_> = listed
        .iter()
        .filter(|tool| tool["module"] == PREFRONTAL_MODULE_ID)
        .map(|tool| tool["tool"].as_str().unwrap())
        .collect();
    // Meetings are a persona group this head's routes don't select.
    let excluded = ["meeting", "meeting_wait"];
    assert_eq!(
        core_names,
        crate::codemode_head::program_tools()
            .filter(|name| !excluded.contains(name))
            .collect()
    );
    assert!(listed
        .iter()
        .any(|tool| tool["module"] == "aft" && tool["tool"] == "read"));

    let RunScopeChange::Open(record) = f.port.calls.lock().unwrap()[0].clone() else {
        panic!("expected program scope publication");
    };
    let stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: PREFRONTAL_MODULE_ID.into(),
        },
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_parent(record.parent)
    .with_attributes(record.attributes);
    let carrier = Principal::Reserved {
        module_id: "basal".into(),
    };
    let admit = |name| {
        crate::codemode_head::resolve_head(
            &f.store,
            &stamp,
            Some(&carrier),
            PREFRONTAL_MODULE_ID,
            name,
            NOW,
        )
    };
    for name in core_names {
        assert_eq!(
            admit(name).unwrap().0.scope_ref,
            f.scope.scope_ref,
            "{name}"
        );
    }
    for name in excluded {
        assert_eq!(
            admit(name).unwrap_err().code,
            "codemode_tool_not_granted",
            "{name}"
        );
    }
}

#[tokio::test]
async fn runner_and_plugin_heads_open_the_same_program_catalog_under_their_own_scope() {
    struct HeadCatalog(Mutex<Vec<crate::flow_relay::HeadScope>>);
    #[async_trait]
    impl FlowCatalogPort for HeadCatalog {
        async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
            panic!("run scope catalogs must use the invoking head scope")
        }
        async fn run_catalog(
            &self,
            root: Option<&std::path::Path>,
            scope: &crate::flow_relay::HeadScope,
        ) -> Result<Vec<Value>, String> {
            assert_eq!(root, Some(std::path::Path::new(PROJECT_ROOT)));
            self.0.lock().unwrap().push(scope.clone());
            let mut modules = Catalog.flow_catalog().await?;
            modules.push(json!({"module_id":prefrontal_core::MODULE_ID,"capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[
                {"name":"work","modes":["codemode"],"capabilities":[crate::codemode_head::TOOL_CAPABILITY]}
            ]}]}));
            Ok(modules)
        }
    }

    let mut catalogs = Vec::new();
    for runner in [None, Some("replaceable-head-runner")] {
        let f = Fixture::new();
        if let Some(runner) = runner {
            f.store
                .record_rechecked_runner_head_plan_mode(
                    &prefrontal_core_store::runner_head::RunnerHeadBinding {
                        agent_id: "agent_head".into(),
                        runner_module: runner.into(),
                        harness: "opencode".into(),
                        native_session: "ses_head".into(),
                        project_root: PROJECT_ROOT.into(),
                        model: json!({}),
                        plan: json!({}),
                        plan_identity: "head-plan".into(),
                        host_started_at_ms: None,
                        adopted_at_ms: None,
                    },
                    false,
                    NOW,
                    None,
                    Some(prefrontal_core_store::runner_head_typed::RouteProjection {
                        selected_groups: [crate::fetch_plan::head_tool_groups::WORK.into()].into(),
                        head_program_tools: true,
                        ..Default::default()
                    }),
                )
                .unwrap();
            f.store
                .mark_runner_head_host_started("agent_head", "head-plan", NOW)
                .unwrap();
            f.store
                .mark_runner_head_adopted("agent_head", "head-plan", NOW)
                .unwrap();
        }
        let record = crate::scope_owner::scope_record(&f.scope, prefrontal_core::MODULE_ID);
        assert_eq!(record.attributes.agent_id.as_deref(), Some("agent_head"));
        let catalog = HeadCatalog(Mutex::new(Vec::new()));
        let reply = f.open_on(&catalog, f.request()).await.unwrap();
        assert_eq!(reply["preset"], "head");
        assert!(reply["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["module"] == prefrontal_core::MODULE_ID && tool["tool"] == "work"));
        assert!(reply["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["module"] == "aft" && tool["tool"] == "read"));
        catalogs.push(reply["catalog"].clone());
        let requested = catalog.0.lock().unwrap();
        assert_eq!(requested.len(), 1);
        assert_eq!(requested[0].scope_ref, f.scope.scope_ref);
        assert_eq!(requested[0].scope_epoch, f.scope.scope_epoch);
        assert_eq!(requested[0].agent_id, "agent_head");
        assert_eq!(
            requested[0].attributes.agent_id.as_deref(),
            Some("agent_head")
        );
        assert_eq!(requested[0].harness, "opencode");
        assert_eq!(requested[0].session_id, "ses_head");
        let calls = f.port.calls.lock().unwrap();
        let RunScopeChange::Open(run) = &calls[0] else {
            panic!("expected open")
        };
        let parent = run.parent.as_ref().unwrap();
        assert_eq!(parent.scope_ref, f.scope.scope_ref);
        assert_eq!(parent.scope_epoch, f.scope.scope_epoch);
        assert_eq!(run.attributes.agent_id.as_deref(), Some("agent_head"));
    }
    assert_eq!(catalogs[0], catalogs[1]);
}

#[tokio::test]
async fn run_id_conflicts_on_different_open_parameters() {
    let f = Fixture::new();
    f.open(f.request()).await.unwrap();
    let mut input = f.request();
    input["expires_at_ms"] = json!(NOW + 101_000);
    assert_eq!(f.open(input).await.unwrap_err().code, "run_id_conflict");
    assert_eq!(f.port.calls.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn close_is_idempotent_and_never_reopens_the_run() {
    let f = Fixture::new();
    f.open(f.request()).await.unwrap();
    assert_eq!(
        f.close().await.unwrap(),
        json!({"closed":true,"already_closed":false})
    );
    assert_eq!(
        f.close().await.unwrap(),
        json!({"closed":false,"already_closed":true})
    );
    assert_eq!(f.port.calls.lock().unwrap().len(), 2);
    assert_eq!(
        f.open(f.request()).await.unwrap_err().detail.unwrap()["reason"],
        "run_closed"
    );
}

#[tokio::test]
async fn unscoped_and_unaccepted_sync_refuse_open() {
    let f = Fixture::new();
    let principal = Principal::Reserved {
        module_id: "basal".into(),
    };
    let error = dispatch(
        &f.store,
        &f.config,
        None,
        &Catalog,
        Some(&principal),
        OPEN,
        f.request(),
        NOW,
    )
    .await
    .unwrap_err();
    assert_eq!(error.detail.unwrap()["reason"], "unscoped");
    for outcome in [LastSyncOutcome::Never, LastSyncOutcome::Deferred] {
        f.port
            .view
            .send_modify(|view| view.last_sync_outcome = outcome);
        assert_eq!(
            f.open(f.request()).await.unwrap_err().detail.unwrap()["reason"],
            "scope_sync_not_accepted"
        );
    }
}
#[tokio::test]
async fn daemon_must_advertise_scope_apply() {
    let mut f = Fixture::new();
    Arc::get_mut(&mut f.port).unwrap().supported = false;
    assert_eq!(
        f.open(f.request()).await.unwrap_err().detail.unwrap()["reason"],
        "scope.apply_not_advertised"
    );
    assert!(f.port.calls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn refused_apply_retires_the_opening_scope_for_cleanup() {
    let f = Fixture::new();
    *f.port.failure.lock().unwrap() = Some("not_supported");
    assert_eq!(
        f.open(f.request()).await.unwrap_err().code,
        "codemode_unavailable"
    );
    assert_eq!(
        f.store
            .owned_run_scope("test-run")
            .unwrap()
            .unwrap()
            .lifecycle,
        RunScopeLifecycle::Terminal
    );
    assert_eq!(f.store.unsettled_owned_run_scopes().unwrap().len(), 1);
}

#[tokio::test]
async fn daemon_record_refusal_preserves_its_code_message_and_scope_in_detail() {
    let f = Fixture::new();
    *f.port.failure.lock().unwrap() = Some("record_refused");
    let error = f.open(f.request()).await.unwrap_err();
    assert_eq!(error.code, "codemode_unavailable");
    assert_eq!(error.message, "scope_apply_refused");
    let detail = error.detail.unwrap();
    assert_eq!(detail["reason"], "scope_apply_refused");
    assert_eq!(detail["daemon_code"], "scope_parent_invalid");
    assert_eq!(
        detail["daemon_message"],
        "parent is not admissible for this child"
    );
    assert_eq!(detail["scope_ref"], "run:test-run");
    assert_eq!(detail["scope_epoch"], 1);
    assert_eq!(detail["daemon_results"][0]["code"], "scope_parent_invalid");
    assert_eq!(
        f.store
            .owned_run_scope("test-run")
            .unwrap()
            .unwrap()
            .lifecycle,
        RunScopeLifecycle::Terminal
    );
}

#[tokio::test]
async fn daemon_rpc_refusal_preserves_its_code_message_and_scope_in_detail() {
    let f = Fixture::new();
    *f.port.failure.lock().unwrap() = Some("scope_owner_not_authorized");
    let error = f.open(f.request()).await.unwrap_err();
    assert_eq!(error.code, "codemode_unavailable");
    let detail = error.detail.unwrap();
    assert_eq!(detail["daemon_code"], "scope_owner_not_authorized");
    assert_eq!(detail["daemon_message"], "scope_owner_not_authorized");
    assert_eq!(detail["scope_ref"], "run:test-run");
    assert_eq!(detail["scope_epoch"], 1);
}
// Paused tokio time makes the five-second bound exact: elapsed is virtual, so a loaded
// machine cannot stretch it, and the test still fails if the wait is unbounded or longer.
#[tokio::test(start_paused = true)]
async fn daemon_acceptance_wait_is_bounded_to_five_seconds() {
    let f = Fixture::new();
    *f.port.failure.lock().unwrap() = Some("timeout");
    let started = tokio::time::Instant::now();
    assert_eq!(
        f.open(f.request()).await.unwrap_err().detail.unwrap()["reason"],
        "scope_apply_timeout"
    );
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_secs(5), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(6), "{elapsed:?}");
    assert_eq!(
        f.store
            .owned_run_scope("test-run")
            .unwrap()
            .unwrap()
            .lifecycle,
        RunScopeLifecycle::Terminal
    );
}
#[tokio::test]
async fn only_the_attested_basal_carrier_can_open_or_close() {
    let f = Fixture::new();
    for principal in [
        None,
        Some(Principal::Direct),
        Some(Principal::Reserved {
            module_id: "broca".into(),
        }),
    ] {
        for op in [OPEN, CLOSE] {
            let error = dispatch(
                &f.store,
                &f.config,
                Some(f.port.clone()),
                &Catalog,
                principal.as_ref(),
                op,
                f.request(),
                NOW,
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, crate::carrier_ops::NOT_PERMITTED);
            assert!(
                crate::carrier_ops::check(principal.as_ref(), None, &[], op, &json!({})).is_err()
            );
        }
    }
}

struct MissingCatalog;
#[async_trait]
impl FlowCatalogPort for MissingCatalog {
    async fn run_catalog(
        &self,
        _root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        assert_ne!(scope.session_id, "preflight");
        self.flow_catalog().await
    }
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        Err("provider offline".into())
    }
}
#[tokio::test]
async fn a_repeated_open_reuses_its_catalog_when_providers_are_offline() {
    let f = Fixture::new();
    let first = f.open(f.request()).await.unwrap();
    let reply = dispatch(
        &f.store,
        &f.config,
        Some(f.port.clone()),
        &MissingCatalog,
        Some(&Principal::Reserved {
            module_id: "basal".into(),
        }),
        OPEN,
        f.request(),
        NOW,
    )
    .await
    .unwrap();
    assert_eq!(reply, first);
    assert_eq!(f.port.calls.lock().unwrap().len(), 1);
}

#[test]
fn basal_open_request_with_outer_call_key_decodes() {
    let bytes = include_bytes!("basal_samples/open-request.json");
    let request: OpenRequest = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        request.outer_call_key.as_deref(),
        Some("provider-codemode-call")
    );
    assert_eq!(request.run_id, "a1");
}
