use super::{
    super::{classify_refresh_refusal, provider_confirms_preset_required, refresh::RefreshMode},
    *,
};
use crate::{
    fetch_plan::{
        plan::{plan_identity, FetchPlan},
        provider::refresh_composition_digest,
    },
    flow_relay::FlowScopeDirectory,
    runner_head::{AdoptRequest, RunnerHeadPort},
    runner_head_runtime::RunnerHeadPlanTarget,
};
use async_trait::async_trait;
use prefrontal_core_store::{
    agent_registry::{AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState},
    runner_head_typed::{Outcome, Policy},
    AlfonsoCoreStore,
};
use prefrontal_test_support::ScratchDir;
use serde_json::json;
use std::{pin::pin, sync::Mutex};

#[path = "module_hook_tests.rs"]
mod module_hooks;

const PROVIDER: &str = "test-provider";
const MOVED_PROVIDER: &str = "returning-move-provider";

struct Runner;

#[async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, _: Value) -> Result<Value, ErrorBody> {
        panic!("unchanged plan unexpectedly called the runner: {method}");
    }
}

const TEACHING_PROVIDER: &str = "teaching-provider";

#[derive(Clone, Default)]
struct RestartingRunner {
    agent: Option<String>,
    sent: Arc<Mutex<Vec<Value>>>,
    modules: Arc<Mutex<Vec<Value>>>,
    classify_refusal: bool,
}

impl RestartingRunner {
    fn for_agent(&self, agent: &str) -> bool {
        self.agent.as_deref().is_none_or(|id| id == agent)
    }
}

#[async_trait]
impl RunnerHeadPort for RestartingRunner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        match method {
            "session.baseline" => Ok(json!({"state":"ready","baseline":{
                "accepted_generation":0,"applied_generation":0
            }})),
            "session.refresh" => {
                self.sent.lock().unwrap().push(params.clone());
                let text = &params["plan"]["system_text_items"][0];
                assert_eq!(text["provider"], TEACHING_PROVIDER);
                let modules = self.modules.lock().unwrap().clone();
                let serves_default = crate::fetch_plan::plan::provides_system_text_default(
                    &modules,
                    TEACHING_PROVIDER,
                );
                if text.get("preset").is_none() && !serves_default {
                    let error = ErrorBody::new("system_text_preset_required", "preset required")
                        .with_detail(json!({"provider":TEACHING_PROVIDER}));
                    let error = if self.classify_refusal {
                        classify_refresh_refusal(error, async { Some(modules) }).await
                    } else {
                        error
                    };
                    return Err(error);
                }
                Ok(
                    json!({"accepted_generation":params["generation"],"pending":{
                        "generation":params["generation"],"policy":params["policy"]
                    },"run_in_progress":false,"applies_from_next_run":true}),
                )
            }
            _ => panic!("unexpected runner call: {method}"),
        }
    }
}

#[derive(Clone)]
struct FetchRefusingRunner {
    agent: String,
    provider: &'static str,
    refusal: ErrorBody,
    ready_at: Instant,
    restarted: bool,
    sent: Arc<Mutex<Vec<Value>>>,
}

#[async_trait]
impl RunnerHeadPort for FetchRefusingRunner {
    fn declares_plan_notes(&self) -> bool {
        true
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        match method {
            "session.baseline" => Ok(json!({"state":"ready","baseline":{
                "accepted_generation":0,"applied_generation":0
            }})),
            "session.refresh" => {
                self.sent.lock().unwrap().push(params.clone());
                if Instant::now() < self.ready_at {
                    return Err(self.refusal.clone());
                }
                Ok(
                    json!({"accepted_generation":params["generation"],"pending":{
                    "generation":params["generation"],"policy":params["policy"]
                },"run_in_progress":false,"applies_from_next_run":true}),
                )
            }
            _ => panic!("unexpected runner call: {method}"),
        }
    }
}

struct Backend {
    store: Arc<AlfonsoCoreStore>,
    composed: Mutex<Vec<String>>,
    selection_only: bool,
    restarting_runner: Option<RestartingRunner>,
    fetch_refusing_runner: Option<FetchRefusingRunner>,
    /// Heads whose next runner lookup fails the way it does while the runner restarts.
    unreachable_once: Mutex<BTreeSet<String>>,
}

#[async_trait]
impl RunnerHeadStartBackend for Backend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        if self
            .unreachable_once
            .lock()
            .unwrap()
            .remove(&request.agent_id)
        {
            return Err(ErrorBody::new(
                "transient",
                "the llm-runner surface is not available",
            ));
        }
        let binding = self
            .store
            .runner_head_binding(&request.agent_id)
            .unwrap()
            .unwrap();
        let head_scope = self
            .store
            .resolve_head_scope(&binding.native_session)
            .unwrap();
        Ok(RunnerHeadPlanTarget {
            harness: ResidenceHarness::parse(&binding.harness).unwrap().as_str(),
            native_session: binding.native_session,
            root: request.project_root.clone().into(),
            port: match (&self.restarting_runner, &self.fetch_refusing_runner) {
                (_, Some(runner)) if runner.agent == request.agent_id => Box::new(runner.clone()),
                (Some(runner), _) if runner.for_agent(&request.agent_id) => {
                    Box::new(runner.clone())
                }
                _ => Box::new(Runner),
            },
            head_scope,
            describe: json!({"capabilities": ["session_change"]}),
            runner_capabilities: Default::default(),
        })
    }

    async fn compose(
        &self,
        request: &AdoptRequest,
        _: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<FetchPlan, ErrorBody> {
        self.composed.lock().unwrap().push(request.agent_id.clone());
        if self.selection_only {
            return Err(ErrorBody::new(
                "test_selection_only",
                "stop after recording the selected head",
            ));
        }
        let mut binding = self
            .store
            .runner_head_binding(&request.agent_id)
            .unwrap()
            .unwrap();
        let mut preset_required = None;
        if let Some(runner) = self
            .restarting_runner
            .as_ref()
            .filter(|runner| runner.for_agent(&request.agent_id))
        {
            let mut item = json!({"provider":TEACHING_PROVIDER,"params":{}});
            preset_required = crate::runner_head_refresh::system_text_preset_refusal(
                &self.store,
                &binding.agent_id,
            )?
            .filter(|provider| {
                provider_confirms_preset_required(&runner.modules.lock().unwrap(), provider)
            });
            if preset_required.as_deref() == Some(TEACHING_PROVIDER) {
                item["preset"] = json!("head");
            }
            binding.plan["system_text_items"] = json!([item]);
            binding.plan_identity = plan_identity(&binding.plan).unwrap();
        }
        if let Some(runner) = self.fetch_refusing_runner.as_ref().filter(|runner| {
            runner.agent == request.agent_id
                && (!runner.restarted || Instant::now() >= runner.ready_at)
        }) {
            binding.plan["tool_items"] =
                json!([{"provider":runner.provider,"preset":"head","params":{}}]);
            if runner.provider == MOVED_PROVIDER {
                binding.plan["composition"]["providers"] = json!([
                    {"provider":MOVED_PROVIDER,"tools":[{"name":"browser_use","capabilities":["browser.use/v1"]}]}
                ]);
                refresh_composition_digest(&mut binding.plan).unwrap();
            }
            binding.plan_identity = plan_identity(&binding.plan).unwrap();
        }
        Ok(FetchPlan {
            app_server_state: crate::fetch_plan::app_server::State::from_plan(&binding.plan),
            identity: binding.plan_identity,
            composition_digest: binding.plan["composition_digest"].as_str().unwrap().into(),
            value: binding.plan,
            tool_names: vec![],
            provider_observations: Default::default(),
            left_out_providers: None,
            retained_providers: Default::default(),
            unavailable_system_text: Default::default(),
            system_text_preset_required: preset_required,
            provider_fingerprints: Default::default(),
            tool_definitions: Default::default(),
            tool_routes: Default::default(),
            catalog_guard: None,
            module_hooks: Default::default(),
            head_route_projection: None,
        })
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        unreachable!("refresh does not sync a binding")
    }

    async fn register(&self, _: &RunnerHeadBinding) {
        unreachable!("refresh does not register a head")
    }
}

fn fixture() -> (ManagerRuntime, Backend, Vec<String>, ScratchDir) {
    fixture_with_plans(ResidenceHarness::OpenCode2, |_, _| {})
}

fn fixture_with_plans(
    harness: ResidenceHarness,
    edit_plan: impl Fn(usize, &mut Value),
) -> (ManagerRuntime, Backend, Vec<String>, ScratchDir) {
    fixture_with_heads(3, harness, edit_plan)
}

fn fixture_with_heads(
    count: usize,
    harness: ResidenceHarness,
    edit_plan: impl Fn(usize, &mut Value),
) -> (ManagerRuntime, Backend, Vec<String>, ScratchDir) {
    let dir = ScratchDir::new("head-refresh-restart");
    let path = dir.path().join("core.sqlite");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "head-refresh-restart",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let machine = store.ensure_local_machine_binding().unwrap();
    let now = crate::clock::now_ms();
    let mut heads = Vec::new();
    for n in 0..count {
        let session = format!("ses_catalog_restart_{n}");
        let name = format!("catalog-restart-{n}");
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: name.clone(),
                tag: name,
                role: AgentRole::Head,
                project_id: Some(format!("project-{n}")),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id.clone(),
                    harness,
                    address_json: json!({"session": session}).to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: now,
            })
            .unwrap();
        let mut plan = json!({
            "tool_items": [], "system_text_items": [], "readers": [PROVIDER], "senders": [],
            "composition": {"providers": []},
        });
        edit_plan(n, &mut plan);
        refresh_composition_digest(&mut plan).unwrap();
        let binding = RunnerHeadBinding {
            agent_id: agent.agent_id,
            runner_module: if harness == ResidenceHarness::Broca {
                crate::session_ref::BROCA_RUNNER
            } else {
                "thalamus-harness"
            }
            .into(),
            harness: harness.as_str().into(),
            native_session: session,
            project_root: dir.path().to_str().unwrap().into(),
            model: json!({"provider": "test", "model": "model"}),
            plan_identity: plan_identity(&plan).unwrap(),
            plan,
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store.record_runner_head_plan(&binding, now).unwrap();
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, now)
            .unwrap());
        heads.push(binding.agent_id);
    }
    store.reconcile_session_scopes(now, 60_000).unwrap();
    heads.sort();
    let manager = ManagerRuntime::new_for_tests(
        store.clone(),
        dir.path().join("subc.json"),
        path,
        dir.path().into(),
    );
    let backend = Backend {
        store,
        composed: Mutex::default(),
        selection_only: false,
        restarting_runner: None,
        fetch_refusing_runner: None,
        unreachable_once: Mutex::default(),
    };
    (manager, backend, heads, dir)
}

fn provider_catalog(generation: u64, spawn: Option<u64>) -> CatalogList {
    let modules = spawn
        .into_iter()
        .map(|spawn| {
            serde_json::from_value(json!({
                "module_id": PROVIDER, "ready": true, "spawn": spawn, "incarnation": "daemon",
                "roles": [], "control_ops": [], "capabilities": {"provides": ["tool-provider/v1"]},
            }))
            .unwrap()
        })
        .collect();
    CatalogList {
        generation,
        modules,
        subc_ops: vec![],
    }
}

const CHAT_GATEWAY: &str = "fixture-gateway";

#[derive(Clone, Default)]
struct ChatPlanRunner(Arc<Mutex<Vec<Value>>>, Arc<Mutex<Vec<Value>>>);

#[async_trait]
impl RunnerHeadPort for ChatPlanRunner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let mut sent = self.0.lock().unwrap();
        match method {
            crate::runner_head::OP_ROLE_DESCRIBE => {
                Ok(json!({"capabilities":[crate::runner_head::ADOPT_IMPORT_GROUP]}))
            }
            crate::runner_head::OP_SESSION_ADOPT => {
                let digest = plan_identity(&params["plan"]).unwrap();
                self.1.lock().unwrap().push(params);
                Ok(json!({"applied_plan_digest":digest}))
            }
            "session.baseline" => {
                // Between calls the runner reaches a free point and applies the plan.
                let generation = sent
                    .last()
                    .and_then(|call| call["generation"].as_u64())
                    .unwrap_or(0);
                Ok(json!({"state":"ready","baseline":{
                    "accepted_generation":generation,"applied_generation":generation
                }}))
            }
            "session.refresh" => {
                sent.push(params.clone());
                Ok(
                    json!({"accepted_generation":params["generation"],"pending":{
                    "generation":params["generation"],"policy":params["policy"]
                },"run_in_progress":true,"applies_from_next_run":true}),
                )
            }
            _ => panic!("unexpected runner call: {method}"),
        }
    }
}

struct ChatCatalogBackend {
    fixture: Backend,
    scope_ref: String,
    scoped_catalog: Mutex<Vec<Value>>,
    runner: ChatPlanRunner,
    app_sender: Option<&'static str>,
}

#[async_trait]
impl RunnerHeadStartBackend for ChatCatalogBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.fixture.target(request).await?;
        target.port = Box::new(self.runner.clone());
        Ok(target)
    }

    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<FetchPlan, ErrorBody> {
        let mut plan = self.fixture.compose(request, target, compaction).await?;
        assert_eq!(target.head_scope.scope_ref, self.scope_ref);
        let tools = self.scoped_catalog.lock().unwrap();
        plan.value["tool_items"] = if tools.is_empty() {
            json!([])
        } else {
            json!([{"provider":CHAT_GATEWAY,"preset":"head","params":{}}])
        };
        plan.value["composition"]["providers"] = if tools.is_empty() {
            json!([])
        } else {
            json!([{"provider":CHAT_GATEWAY,"tools":*tools}])
        };
        if let Some(module) = self.app_sender {
            plan.value["senders"] = json!([
                cortexkit_role_llm_runner::delivery_order::PlanSender::new(module)
                    .with_idle_start()
                    .with_interrupt()
            ]);
        }
        refresh_composition_digest(&mut plan.value).unwrap();
        plan.identity = plan_identity(&plan.value).unwrap();
        plan.composition_digest = plan.value["composition_digest"].as_str().unwrap().into();
        plan.provider_observations.insert(
            CHAT_GATEWAY.into(),
            crate::fetch_plan::provider::ProviderObservation::Available,
        );
        Ok(plan)
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        unreachable!()
    }
    async fn register(&self, _: &RunnerHeadBinding) {
        unreachable!()
    }
}

#[tokio::test]
async fn runner_head_refresh_chat_recomposes_when_the_scoped_catalog_adds_and_removes_chat_reply() {
    use crate::fetch_plan::plan::composed_tool_names;

    let (manager, backend, heads, _dir) = fixture();
    let agent = &heads[0];
    let binding = manager.store.runner_head_binding(agent).unwrap().unwrap();
    assert_eq!(composed_tool_names(&binding.plan, CHAT_GATEWAY).count(), 0);
    let scope = manager
        .store
        .resolve_head_scope(&binding.native_session)
        .unwrap();
    let backend = ChatCatalogBackend {
        fixture: backend,
        scope_ref: scope.scope_ref,
        scoped_catalog: Mutex::new(vec![
            json!({"name":"chat_reply","capabilities":["chat.reply/v1"]}),
        ]),
        runner: ChatPlanRunner::default(),
        app_sender: None,
    };
    manager
        .runner_head_refresh_chat_using(agent, &backend)
        .await
        .unwrap();
    backend.scoped_catalog.lock().unwrap().clear();
    manager
        .runner_head_refresh_chat_using(agent, &backend)
        .await
        .unwrap();

    assert_eq!(
        *backend.fixture.composed.lock().unwrap(),
        [agent.clone(), agent.clone()]
    );
    let sent = backend.runner.0.lock().unwrap();
    assert_eq!(sent.len(), 2);
    for call in &*sent {
        assert_eq!(call["policy"], "on_prefix_rebuild");
        assert!(call.get("refetch").is_none());
    }
    assert_eq!(
        composed_tool_names(&sent[0]["plan"], CHAT_GATEWAY).collect::<Vec<_>>(),
        ["chat_reply"]
    );
    assert_eq!(
        composed_tool_names(&sent[1]["plan"], CHAT_GATEWAY).count(),
        0
    );
}

#[tokio::test]
async fn broca_adopt_import_then_ordinary_refresh_adds_the_app_sender() {
    let (manager, fixture, heads, _dir) =
        fixture_with_heads(1, ResidenceHarness::Broca, |_, plan| {
            plan["system_text_items"] =
                json!([{"provider":prefrontal_core::MODULE_ID, "params":{"options":{}}}]);
            plan["model"] = json!({"provider":"test","model":"model"});
            plan["compaction_item"] =
                json!({"provider":"magic-context","preset":"head","params":{}});
        });
    let agent = &heads[0];
    manager
        .store
        .with_board_write_for_test(|conn| {
            Ok(conn.execute(
                "UPDATE runner_head_binding SET adopted_at_ms=NULL WHERE agent_id=?1",
                [agent],
            )?)
        })
        .unwrap();
    let binding = manager.store.runner_head_binding(agent).unwrap().unwrap();
    assert!(manager
        .store
        .await_typed_runner_head_first_send(&binding, crate::clock::now_ms())
        .unwrap());
    let scope = manager
        .store
        .resolve_head_scope(&binding.native_session)
        .unwrap();
    let backend = ChatCatalogBackend {
        fixture,
        scope_ref: scope.scope_ref,
        scoped_catalog: Mutex::new(vec![]),
        runner: ChatPlanRunner::default(),
        app_sender: Some("fixture-app-server"),
    };
    let (snapshots, updates) = watch::channel(None);
    let dirty = reactive::Dirty::default();
    let mut collect = pin!(reactive::collect(&dirty, updates.clone()));
    assert!(manager
        .heads_to_recompose_at_start(&mut HeadPlans::default())
        .is_empty());
    assert!(futures_util::poll!(&mut collect).is_pending());

    super::super::imported_chat::adopt_import_with(
        &manager.store,
        &binding,
        &backend.runner,
        crate::runner_head::binding_model(&binding).unwrap(),
        |_, _| async { panic!("the imported plan was current at adoption") },
    )
    .await
    .unwrap();
    assert_eq!(
        backend.runner.1.lock().unwrap()[0]["plan"]["senders"],
        json!([])
    );
    assert!(futures_util::poll!(&mut collect).is_pending());
    let batch = dirty.take();
    assert_eq!(batch.heads, BTreeSet::from([agent.clone()]));
    manager
        .refresh_runner_heads(
            batch,
            &mut HeadPlans::default(),
            &mut Compositions::new(updates),
            &backend,
        )
        .await;
    drop(snapshots);
    let sent = backend.runner.0.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0]["plan"]["senders"][0]["module"],
        "fixture-app-server"
    );
}

/// Record that the session of `agent` was started without [`PROVIDER`].
fn start_without_provider(manager: &ManagerRuntime, agent: &str) {
    use prefrontal_core_store::runner_head_typed::ProviderAbsence;
    let binding = manager.store.runner_head_binding(agent).unwrap().unwrap();
    let row = ProviderAbsence::left_out(1, "role.describe", "no answer");
    assert!(manager
        .store
        .record_typed_runner_head_provider_absence(
            &binding,
            &Default::default(),
            &[(PROVIDER.to_owned(), row)].into(),
        )
        .unwrap());
}

/// The restart of a module that no plan uses concerns only the heads that were
/// started without it.
#[tokio::test]
async fn a_restarted_module_recomposes_the_head_that_was_started_without_it() {
    let (manager, mut backend, heads, _dir) =
        fixture_with_plans(ResidenceHarness::OpenCode2, |_, plan| {
            plan["readers"] = json!([]);
        });
    backend.selection_only = true;
    let agent = &heads[1];
    start_without_provider(&manager, agent);

    let (snapshots, updates) = watch::channel(None);
    let dirty = reactive::Dirty::default();
    let mut collector = pin!(reactive::collect(&dirty, updates.clone()));
    let mut compositions = Compositions::new(updates);
    for (generation, spawn) in [(1, 1), (2, 2)] {
        catalog::publish(&snapshots, provider_catalog(generation, Some(spawn)));
        assert!(futures_util::poll!(&mut collector).is_pending());
    }
    let pass = manager
        .refresh_runner_heads(
            dirty.take(),
            &mut HeadPlans::default(),
            &mut compositions,
            &backend,
        )
        .await;
    assert_eq!(pass.refreshed, BTreeSet::from([agent.clone()]));
    assert_eq!(*backend.composed.lock().unwrap(), [agent.clone()]);
}

/// A module that was only stuck answers again without a change in the module list.
#[tokio::test]
async fn the_watcher_asks_a_left_out_module_once_for_all_its_heads() {
    use crate::fetch_plan::preflight::{PreflightError, PreflightPort};
    type Reply<'a> = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    >;
    #[derive(Default)]
    struct Port {
        answers: bool,
        asked: Mutex<Vec<String>>,
    }
    impl PreflightPort for Port {
        fn catalog<'a>(&'a self, _: &'a str, _: &'a std::path::Path, _: Value) -> Reply<'a> {
            unreachable!("only role.describe is read")
        }
        fn describe<'a>(&'a self, module: &'a str, _: &'a std::path::Path) -> Reply<'a> {
            self.asked.lock().unwrap().push(module.to_owned());
            let answers = self.answers;
            Box::pin(async move {
                if answers {
                    return Ok(json!({"implementation_version":"test","majors":[{
                        "version":"tool-provider/v1","stability":"alpha",
                        "ops":["role.describe","tool.catalog"]}]}));
                }
                Err(PreflightError::Timeout {
                    module: module.into(),
                    stage: "role.describe",
                    elapsed_ms: 6_000,
                })
            })
        }
    }

    let (manager, _, heads, _dir) = fixture();
    let live = HeadPlans::default().live(&manager.store).unwrap();
    let ask = |port: Port| {
        let (manager, live) = (&manager, &live);
        async move {
            let heads = catalog::heads_with_returned_providers(&manager.store, &port, live).await;
            (heads, port.asked.into_inner().unwrap())
        }
    };
    let answers = || Port {
        answers: true,
        ..Port::default()
    };
    assert_eq!(ask(answers()).await, (BTreeSet::new(), vec![]));

    let waiting = BTreeSet::from([heads[0].clone(), heads[2].clone()]);
    for agent in &waiting {
        start_without_provider(&manager, agent);
    }
    let asked = vec![PROVIDER.to_owned()];
    assert_eq!(ask(Port::default()).await, (BTreeSet::new(), asked.clone()));
    assert_eq!(ask(answers()).await, (waiting, asked));
}

#[tokio::test]
async fn catalog_return_recomposes_the_moved_head_and_queues_its_tools_without_a_backstop() {
    let (manager, mut backend, heads, dir) =
        fixture_with_plans(ResidenceHarness::OpenCode2, |_, plan| {
            plan["readers"] = json!([]);
        });
    let agent = &heads[2];
    let conn = rusqlite::Connection::open(dir.path().join("core.sqlite")).unwrap();
    conn.execute("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('incoming',?1,'[]','none',1)", [agent]).unwrap();
    conn.execute("INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name) VALUES('incoming',?1,'done','null','','/checkout','staged')", [agent]).unwrap();
    conn.execute("INSERT INTO agent_move_missing_tool(agent_id,module_id,cut_id,recorded_at_ms) VALUES(?1,?2,'incoming',1)", rusqlite::params![agent, MOVED_PROVIDER]).unwrap();
    drop(conn);

    let sent = Arc::new(Mutex::new(Vec::new()));
    backend.fetch_refusing_runner = Some(FetchRefusingRunner {
        agent: agent.clone(),
        provider: MOVED_PROVIDER,
        refusal: ErrorBody::new("transient", "test runner not ready"),
        ready_at: Instant::now(),
        restarted: false,
        sent: sent.clone(),
    });
    let (snapshots, updates) = watch::channel(None);
    let dirty = reactive::Dirty::default();
    let mut collector = pin!(reactive::collect(&dirty, updates.clone()));
    let mut compositions = Compositions::new(updates);
    catalog::publish(&snapshots, provider_catalog(1, None));
    assert!(futures_util::poll!(&mut collector).is_pending());
    assert!(dirty.take().is_empty());

    let mut ready = provider_catalog(2, Some(1));
    ready.modules[0].module_id = MOVED_PROVIDER.into();
    catalog::publish(&snapshots, ready);
    assert!(futures_util::poll!(&mut collector).is_pending());
    let pass = manager
        .refresh_runner_heads(
            dirty.take(),
            &mut HeadPlans::default(),
            &mut compositions,
            &backend,
        )
        .await;
    assert_eq!(pass.refreshed, BTreeSet::from([agent.clone()]));
    assert_eq!(*backend.composed.lock().unwrap(), [agent.clone()]);
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0]["plan"]["composition"]["providers"][0]["tools"][0]["name"],
        "browser_use"
    );
    let journal = manager
        .store
        .typed_runner_head_journal(agent, sent[0]["generation"].as_i64().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(journal.outcome, Some(Outcome::Accepted));
    assert_eq!(journal.policy, Some(Policy::NotesUntilRebuild));
    assert_eq!(journal.request.unwrap().flush, Some(false));
    assert!(manager
        .store
        .heads_waiting_for_move_tools([MOVED_PROVIDER].into_iter())
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn ability_access_hint_recomposes_only_the_named_head() {
    use crate::{bus::ability_access_events::HintReader, plan_refresh_requests::Requests};

    let (manager, backend, heads, _dir) = fixture();
    let agent = &heads[1];
    let requests = Requests::default();
    let mut reader = HintReader::default();
    let (headers, body) = ability_access_hint(agent);
    reader.handle(&manager.store, &requests, Some(&headers), &body);
    assert!(
        futures_util::FutureExt::now_or_never(requests.ability_access.notified()).is_some(),
        "the list of ability automations is read again"
    );

    let (_snapshots, updates) = watch::channel(None);
    manager
        .refresh_runner_heads(
            reactive::Batch {
                heads: requests.take(),
                ..Default::default()
            },
            &mut HeadPlans::default(),
            &mut Compositions::new(updates),
            &backend,
        )
        .await;
    assert_eq!(*backend.composed.lock().unwrap(), [agent.clone()]);
}

#[tokio::test]
async fn ability_access_hint_ignores_and_logs_unknown_agent_and_malformed_body_once() {
    use crate::{bus::ability_access_events::HintReader, plan_refresh_requests::Requests};

    let (manager, _backend, heads, _dir) = fixture();
    let requests = Requests::default();
    let mut reader = HintReader::default();
    let logs = crate::log_capture::LogCapture::default();
    let (unknown, unknown_body) = ability_access_hint("unknown-agent");
    let (known, _) = ability_access_hint(&heads[0]);
    tracing::subscriber::with_default(logs.clone(), || {
        for _ in 0..2 {
            reader.handle(&manager.store, &requests, Some(&unknown), &unknown_body);
            reader.handle(&manager.store, &requests, Some(&known), b"not JSON");
        }
    });
    assert!(requests.take().is_empty());
    let entries = logs.entries();
    for reason in ["unknown agent", "malformed hint"] {
        assert_eq!(
            entries
                .iter()
                .filter(|(_, fields)| fields.contains(reason))
                .count(),
            1,
            "{entries:?}"
        );
    }
}

fn ability_access_hint(agent: &str) -> (async_nats::HeaderMap, Vec<u8>) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("agent", agent);
    headers.insert("ability", "calendar");
    let body = json!({"agent_id": agent, "ability": "calendar", "state": "granted"});
    (headers, serde_json::to_vec(&body).unwrap())
}

#[test]
fn catalog_and_remote_batches_do_not_clone_unchanged_plans() {
    // A plan whose identity is known must not be read again, not even as text.
    const VALUES: usize = 64 * 1024;
    const BATCH_PROVIDER: &str = "batch-provider";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (manager, mut backend, _, _dir) = runtime.block_on(async {
        fixture_with_plans(ResidenceHarness::OpenCode2, |n, plan| match n {
            0 => plan["padding"] = Value::Array(vec![Value::Null; VALUES]),
            1 => {
                plan["readers"] = json!([BATCH_PROVIDER]);
                plan["tool_items"] = json!([{
                    "provider": BATCH_PROVIDER,
                    "routes": {
                        "argument": "machine",
                        "description": "Use machines.",
                        "values": [{"value": "Office", "provider": "fed:11111111111111111111111111111111:batch-provider"}],
                    },
                }]);
            }
            _ => {}
        })
    });
    backend.selection_only = true;
    let mut cache = HeadPlans::default();
    let known = cache.live(&manager.store).unwrap();
    let affected = known
        .iter()
        .find(|head| head.plan.uses_module(BATCH_PROVIDER))
        .unwrap()
        .summary
        .agent_id
        .clone();
    let mut unrelated = provider_catalog(10, Some(1));
    unrelated.modules[0].module_id = "unrelated-provider".into();
    let mut related = provider_catalog(12, Some(1));
    related.modules[0].module_id = BATCH_PROVIDER.into();
    let (snapshots, updates) = watch::channel(None);
    let mut compositions = Compositions::new(updates.clone());
    let catalog_batch = |before, after| {
        catalog::publish(&snapshots, before);
        let before = updates.borrow().clone().unwrap();
        catalog::publish(&snapshots, after);
        let after = updates.borrow().clone().unwrap();
        let change = catalog::Changes::between(&before, &after).unwrap();
        reactive::Batch {
            catalog: Some(change),
            ..Default::default()
        }
    };

    for (batch, expected) in [
        (
            catalog_batch(unrelated, provider_catalog(11, None)),
            BTreeSet::new(),
        ),
        (
            catalog_batch(related, provider_catalog(13, None)),
            BTreeSet::from([affected.clone()]),
        ),
        (
            reactive::Batch {
                remote: true,
                ..Default::default()
            },
            BTreeSet::from([affected.clone()]),
        ),
    ] {
        let (selected, peak) = crate::test_heap::peak_heap_bytes(|| {
            runtime.block_on(manager.refresh_runner_heads(
                batch,
                &mut cache,
                &mut compositions,
                &backend,
            ))
        });
        assert_eq!(selected.refreshed, expected);
        // Refreshing the affected head needs memory of its own.
        let limit = if expected.is_empty() {
            VALUES * "null".len()
        } else {
            VALUES * std::mem::size_of::<Value>() * 3 / 4
        };
        assert!(
            peak < limit,
            "classifying a batch allocated {peak} bytes, enough to read the unchanged plan"
        );
    }
    assert_eq!(
        *backend.composed.lock().unwrap(),
        [affected.clone(), affected]
    );
}

#[tokio::test]
async fn slow_heads_leave_room_for_the_others_and_at_most_four_refresh_at_once() {
    let (manager, backend, heads, _dir) =
        fixture_with_heads(6, ResidenceHarness::OpenCode2, |_, _| {});
    let mut slow = Vec::new();
    for agent in &heads[..4] {
        slow.push(head_lock(agent).await);
    }
    let (_snapshots, updates) = watch::channel(None);
    let mut cache = HeadPlans::default();
    let mut compositions = Compositions::new(updates);
    let batch = reactive::Batch {
        heads: heads.iter().cloned().collect(),
        ..Default::default()
    };
    let mut pass =
        pin!(manager.refresh_runner_heads(batch, &mut cache, &mut compositions, &backend));
    assert!(futures_util::poll!(&mut pass).is_pending());
    assert!(backend.composed.lock().unwrap().is_empty());

    // Three heads stay slow. The rest take turns in the one free place.
    drop(slow.remove(0));
    assert!(futures_util::poll!(&mut pass).is_pending());
    assert_eq!(
        *backend.composed.lock().unwrap(),
        [heads[0].clone(), heads[4].clone(), heads[5].clone()]
    );
    drop(slow);
    assert_eq!(pass.await.refreshed, heads.into_iter().collect());
}

/// The first `free` heads refresh at once and see only the module's down edge.
/// The others wait for their lock until the module is up again.
async fn restart_while_heads_wait(free: usize, direct: bool) {
    let (manager, backend, heads, _dir) = fixture();
    let (snapshots, updates) = watch::channel(None);
    let dirty = reactive::Dirty::default();
    let mut compositions = Compositions::new(updates.clone());
    let mut cache = HeadPlans::default();
    let mut collector = pin!(reactive::collect(&dirty, updates));

    catalog::publish(&snapshots, provider_catalog(10, Some(1)));
    assert!(futures_util::poll!(&mut collector).is_pending());
    assert!(dirty.take().is_empty());

    catalog::publish(&snapshots, provider_catalog(11, None));
    assert!(futures_util::poll!(&mut collector).is_pending());
    let down = dirty.take();
    assert!(down.catalog.is_some());

    {
        let mut guards = Vec::new();
        for agent in &heads[free..] {
            guards.push(head_lock(agent).await);
        }
        let mut pass =
            pin!(manager.refresh_runner_heads(down, &mut cache, &mut compositions, &backend));
        assert!(futures_util::poll!(&mut pass).is_pending());
        assert_eq!(*backend.composed.lock().unwrap(), heads[..free]);

        catalog::publish(&snapshots, provider_catalog(12, Some(2)));
        assert!(futures_util::poll!(&mut collector).is_pending());
        drop(guards);
        assert_eq!(pass.await.refreshed, heads.iter().cloned().collect());
    }
    assert_eq!(*backend.composed.lock().unwrap(), heads);

    if direct {
        // Plugin access, scope return and the hourly backstop all enqueue a direct head wake.
        dirty.record(reactive::Batch {
            heads: BTreeSet::from([heads[free].clone()]),
            ..Default::default()
        });
    }
    let up = dirty.take();
    assert!(up.catalog.is_some());
    manager
        .refresh_runner_heads(up, &mut cache, &mut compositions, &backend)
        .await;

    let mut expected = heads.clone();
    expected.extend_from_slice(&heads[..free]);
    if direct {
        expected.push(heads[free].clone());
    }
    assert_eq!(*backend.composed.lock().unwrap(), expected);
}

#[tokio::test]
async fn provider_restart_recomposes_each_head_once_when_all_see_the_up_edge() {
    restart_while_heads_wait(0, false).await;
}

#[tokio::test]
async fn provider_up_edge_recomposes_only_the_head_that_already_saw_the_down_edge() {
    restart_while_heads_wait(1, false).await;
}

#[tokio::test]
async fn direct_head_trigger_still_recomposes_after_covering_the_catalog_change() {
    restart_while_heads_wait(0, true).await;
}

#[tokio::test]
async fn refused_system_text_plan_recomposes_when_its_provider_returns() {
    system_text_plan_recomposes_on_readiness(false).await;
}

#[tokio::test]
async fn ready_default_provider_clears_the_effect_of_a_stored_preset_refusal() {
    system_text_plan_recomposes_on_readiness(true).await;
}

fn teaching_module(state: &str, ready: bool, serves_default: bool) -> Value {
    let mut entry = json!({"module_id": TEACHING_PROVIDER, "state": state, "ready": ready});
    if serves_default {
        entry["capabilities"]["provides"] =
            json!([cortexkit_role_tool_provider::SYSTEM_TEXT_DEFAULT]);
    }
    entry
}

async fn system_text_plan_recomposes_on_readiness(serves_default: bool) {
    let (manager, mut backend, heads, _dir) = fixture();
    let agent = &heads[0];
    let runner = RestartingRunner::default();
    backend.restarting_runner = Some(runner.clone());
    let (snapshots, updates) = watch::channel(None);
    let mut compositions = Compositions::new(updates.clone());
    let mut cache = HeadPlans::default();
    let entry = |module: &str, spawn, ready| {
        let mut list = provider_catalog(spawn, Some(spawn));
        list.modules[0].module_id = module.into();
        list.modules[0].ready = ready;
        list.modules[0].capabilities = None;
        list
    };
    catalog::publish(&snapshots, entry(TEACHING_PROVIDER, 1, true));
    manager
        .refresh_runner_heads(
            reactive::Batch {
                heads: BTreeSet::from([agent.clone()]),
                ..Default::default()
            },
            &mut cache,
            &mut compositions,
            &backend,
        )
        .await;
    assert_eq!(
        runner.sent.lock().unwrap().len(),
        1,
        "no immediate replay of a refusal"
    );
    assert_eq!(
        manager
            .store
            .runner_head_binding(agent)
            .unwrap()
            .unwrap()
            .plan["system_text_items"],
        json!([])
    );
    assert_eq!(
        crate::runner_head_refresh::system_text_preset_refusal(&manager.store, agent)
            .unwrap()
            .as_deref(),
        Some(TEACHING_PROVIDER)
    );

    for (next_catalog, selected) in [
        (entry("unrelated", 2, true), BTreeSet::new()),
        (entry(TEACHING_PROVIDER, 3, false), BTreeSet::new()),
        (
            entry(TEACHING_PROVIDER, 3, true),
            BTreeSet::from([agent.clone()]),
        ),
    ] {
        if selected.contains(agent) {
            *runner.modules.lock().unwrap() =
                vec![teaching_module("running", true, serves_default)];
        }
        let before = updates.borrow().clone().unwrap();
        catalog::publish(&snapshots, next_catalog);
        let after = updates.borrow().clone().unwrap();
        let batch = reactive::Batch {
            catalog: catalog::Changes::between(&before, &after),
            ..Default::default()
        };
        assert_eq!(
            manager
                .refresh_runner_heads(batch, &mut cache, &mut compositions, &backend)
                .await
                .refreshed,
            selected
        );
    }
    let sent = runner.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(sent[1]["generation"].as_i64().unwrap() > sent[0]["generation"].as_i64().unwrap());
    let binding = manager.store.runner_head_binding(agent).unwrap().unwrap();
    let item = &binding.plan["system_text_items"][0];
    assert_eq!(item["provider"], TEACHING_PROVIDER);
    assert_eq!(item["preset"].as_str(), (!serves_default).then_some("head"));
}

#[tokio::test(start_paused = true)]
async fn watcher_retries_a_preset_refusal_while_the_provider_is_restarting() {
    let (manager, mut backend, heads, _dir) = fixture();
    let agent = &heads[2];
    let runner = RestartingRunner {
        agent: Some(agent.clone()),
        classify_refusal: true,
        ..Default::default()
    };
    *runner.modules.lock().unwrap() = vec![teaching_module("restarting", true, false)];
    backend.restarting_runner = Some(runner.clone());
    let dirty = reactive::Dirty::default();
    let become_ready = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(runner.sent.lock().unwrap().len(), 1, "no immediate replay");
        let row = manager
            .store
            .typed_runner_head_journal(agent, 1)
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome, Some(Outcome::Refused));
        let error = row.effects.reply.unwrap();
        assert_eq!(error["code"], "module_warming");
        assert_eq!(
            error["detail"]["runner_code"],
            "system_text_preset_required"
        );
        assert_eq!(error["detail"]["provider"], TEACHING_PROVIDER);
        assert!(
            crate::runner_head_refresh::system_text_preset_refusal(&manager.store, agent)
                .unwrap()
                .is_none()
        );
        *runner.modules.lock().unwrap() = vec![teaching_module("running", true, true)];
    };
    tokio::join!(
        watch_for(&manager, &backend, &dirty, Duration::from_secs(60)),
        become_ready,
    );
    let sent = runner.sent.lock().unwrap();
    assert_eq!(
        sent.len(),
        2,
        "retry before the hourly backstop without a catalog event"
    );
    assert_eq!(sent[1]["plan"], sent[0]["plan"]);
    assert_eq!(sent[1]["policy"], sent[0]["policy"]);
    assert_eq!(
        manager
            .store
            .typed_runner_head_latest_accepted(agent)
            .unwrap(),
        Some(2)
    );
}

#[tokio::test]
async fn refresh_preset_refusal_requires_a_running_provider_without_the_default() {
    for (catalog, expected) in [
        (None, "module_warming"),
        (Some(vec![]), "module_warming"),
        (
            Some(vec![teaching_module("stopped", false, false)]),
            "module_warming",
        ),
        (
            Some(vec![teaching_module("starting", true, false)]),
            "module_warming",
        ),
        (
            Some(vec![teaching_module("running", false, false)]),
            "module_warming",
        ),
        (
            Some(vec![teaching_module("running", true, true)]),
            "module_warming",
        ),
        (
            Some(vec![teaching_module("running", true, false)]),
            "system_text_preset_required",
        ),
    ] {
        let error = ErrorBody::new("system_text_preset_required", "preset required")
            .with_detail(json!({"provider":TEACHING_PROVIDER}));
        assert_eq!(
            classify_refresh_refusal(error, async { catalog })
                .await
                .code,
            expected
        );
    }
}

/// Runs the watcher loop for `period` of paused time and returns the heads it
/// composed, in order.
async fn watch_for(
    manager: &ManagerRuntime,
    backend: &Backend,
    dirty: &reactive::Dirty,
    period: Duration,
) -> Vec<String> {
    let (_snapshots, updates) = watch::channel(None);
    let watcher = watch_refresh(manager, backend, dirty, updates);
    assert!(tokio::time::timeout(period, watcher).await.is_err());
    backend.composed.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn a_head_whose_runner_was_unreachable_is_retried_before_its_hourly_slot() {
    let (manager, mut backend, heads, _dir) = fixture();
    backend.selection_only = true;
    // The roster gives the last of three heads its hourly slot 40 minutes
    // after the watcher starts.
    let agent = heads[2].clone();
    backend
        .unreachable_once
        .lock()
        .unwrap()
        .insert(agent.clone());
    let dirty = reactive::Dirty::default();
    dirty.record(reactive::Batch {
        heads: BTreeSet::from([agent.clone()]),
        ..Default::default()
    });
    let composed = watch_for(&manager, &backend, &dirty, Duration::from_secs(120)).await;
    assert!(
        backend.unreachable_once.lock().unwrap().is_empty(),
        "the first pass must reach the runner lookup"
    );
    assert!(
        composed.contains(&agent),
        "a pass refused while the runner restarted must be retried: {composed:?}"
    );
}

fn fetch_refusal(provider: &str, provider_code: &str) -> Value {
    json!({
        "code":"fetch_unavailable",
        "detail":{"provider":provider,"provider_code":provider_code,"reason":"refused"},
        "message":format!("provider {provider} refused the fetch: {provider_code}"),
    })
}

async fn watch_startup_fetch_refusal(
    provider: &'static str,
    reply: Value,
    expected_sends: usize,
    publish_warming_snapshot: bool,
) {
    let (old_manager, mut backend, heads, dir) = fixture();
    // The last head gets startup recompose now but its first backstop slot is 40 minutes away.
    let agent = &heads[2];
    let ready_at = Instant::now() + Duration::from_secs(5);
    let sent = Arc::new(Mutex::new(Vec::new()));
    backend.fetch_refusing_runner = Some(FetchRefusingRunner {
        agent: agent.clone(),
        provider,
        refusal: serde_json::from_value(reply.clone()).unwrap(),
        ready_at,
        restarted: false,
        sent: sent.clone(),
    });
    let error = old_manager
        .refresh_runner_head_using(agent, None, false, false, RefreshMode::Standard, &backend)
        .await
        .unwrap_err();
    assert_eq!(Some(error.code.as_str()), reply["code"].as_str());
    drop(old_manager);

    let manager = ManagerRuntime::new_for_tests(
        backend.store.clone(),
        dir.path().join("subc.json"),
        dir.path().join("core.sqlite"),
        dir.path().into(),
    );
    backend.fetch_refusing_runner.as_mut().unwrap().restarted = true;
    backend.composed.lock().unwrap().clear();
    let dirty = reactive::Dirty::default();
    let (snapshots, updates) = watch::channel(None);
    let self_catalog = |generation, ready| {
        let mut list = provider_catalog(generation, Some(1));
        list.modules[0].module_id = prefrontal_core::MODULE_ID.into();
        list.modules[0].ready = ready;
        list.modules[0].capabilities = None;
        list
    };
    if publish_warming_snapshot {
        catalog::publish(&snapshots, self_catalog(1, false));
    }
    let become_ready = async {
        tokio::time::sleep_until(ready_at).await;
        // The startup composition retained the old plan and did not hit the runner.
        assert!(backend.composed.lock().unwrap().contains(agent));
        assert_eq!(sent.lock().unwrap().len(), 1);
        catalog::publish(&snapshots, self_catalog(2, true));
    };
    let watcher = async {
        tokio::join!(
            watch_refresh(&manager, &backend, &dirty, updates.clone()),
            reactive::collect(&dirty, updates),
            become_ready,
        );
    };
    assert!(tokio::time::timeout(Duration::from_secs(120), watcher)
        .await
        .is_err());

    let sent = sent.lock().unwrap();
    let journal = |request: &Value| {
        manager
            .store
            .typed_runner_head_journal(agent, request["generation"].as_i64().unwrap())
            .unwrap()
            .unwrap()
    };
    let first = journal(&sent[0]);
    assert_eq!(first.outcome, Some(Outcome::Refused));
    assert_eq!(first.effects.reply, Some(reply));
    assert_eq!(first.request.unwrap().flush, Some(false));
    assert_eq!(sent[0]["policy"], "notes_until_rebuild");
    assert_eq!(sent.len(), expected_sends, "refreshes before the backstop");
    if expected_sends == 2 {
        let next = journal(&sent[1]);
        assert_eq!(next.generation, first.generation + 1);
        assert_eq!(next.outcome, Some(Outcome::Accepted));
        assert_eq!(next.policy, Some(Policy::NotesUntilRebuild));
        assert_eq!(next.request.unwrap().flush, Some(false));
        assert_eq!(sent[1]["policy"], sent[0]["policy"]);
        assert_eq!(sent[1]["plan"], sent[0]["plan"]);
    }
}

#[tokio::test(start_paused = true)]
async fn startup_retries_prefrontal_warming_without_changing_policy() {
    let provider = prefrontal_core::MODULE_ID;
    watch_startup_fetch_refusal(
        provider,
        fetch_refusal(provider, "module_warming"),
        2,
        false,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn startup_retries_prefrontal_warming_on_readiness_change() {
    let provider = prefrontal_core::MODULE_ID;
    watch_startup_fetch_refusal(provider, fetch_refusal(provider, "module_warming"), 2, true).await;
}

#[tokio::test(start_paused = true)]
async fn startup_does_not_retry_permanent_fetch_refusal() {
    let refusal = json!({"code":"plan_param_refused","message":"approval refused"});
    watch_startup_fetch_refusal(prefrontal_core::MODULE_ID, refusal, 1, false).await;
}

#[tokio::test(start_paused = true)]
async fn startup_does_not_retry_another_providers_warming_refusal() {
    watch_startup_fetch_refusal(
        PROVIDER,
        fetch_refusal(PROVIDER, "module_warming"),
        1,
        false,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn watcher_start_recomposes_broca_heads_missing_plexus_web_search() {
    // Head 0 still routes computer_use through core, head 1 has no Browser and
    // Computer Use or Service Connections item, and head 2 already has both
    // owner items but only code_search from Service Connections.
    let (manager, mut backend, heads, _dir) =
        fixture_with_plans(ResidenceHarness::Broca, |n, plan| {
            let mut providers =
                vec![json!({"provider": prefrontal_core::MODULE_ID, "tools": [{"name": "work"}]})];
            if n == 0 {
                providers[0]["tools"] = json!([{"name": "work"}, {"name": "computer_use"}]);
            }
            if n != 1 {
                providers
                    .push(json!({"provider": "cerebellum", "tools": [{"name": "browser_use"}]}));
                providers.push(json!({"provider": "plexus", "tools": [{"name": "code_search"}]}));
                plan["tool_items"] = json!([
                    {"provider": "cerebellum", "preset": "head", "params": {}},
                    {"provider": "plexus", "preset": "head", "params": {"tools": ["code_search"]}}
                ]);
            }
            plan["composition"]["providers"] = json!(providers);
        });
    backend.selection_only = true;
    // A provider item by itself does not show that all its tools are present.
    let expected: BTreeSet<_> = heads.into_iter().collect();
    assert_eq!(
        manager.heads_to_recompose_at_start(&mut HeadPlans::default()),
        expected
    );
    // The first head in the roster also gets its hourly pass at start.
    let composed: BTreeSet<_> = watch_for(
        &manager,
        &backend,
        &reactive::Dirty::default(),
        Duration::from_secs(60),
    )
    .await
    .into_iter()
    .collect();
    assert!(expected.is_subset(&composed), "{composed:?}");
}
