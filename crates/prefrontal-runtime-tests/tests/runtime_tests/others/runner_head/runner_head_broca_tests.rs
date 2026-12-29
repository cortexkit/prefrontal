pub(super) fn captured_describe() -> Value {
    let wire: Value = serde_json::from_slice(include_bytes!(
        "../../../../../../test-vectors/broca-head-selection-v2/after/role.describe.json"
    ))
    .unwrap();
    wire["result"].clone()
}

mod first_send_sample {
use crate::flow_relay::FlowScopeDirectory;
    use crate::runner_head::AdoptRequest;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use crate::runtime_tests::others::runner_head::fresh_start::Backend;
    use subc_protocol::ErrorBody;
    use std::sync::Mutex;
    use crate::runner_head::OP_SESSION_SEND;
    use std::sync::atomic::Ordering;
    use crate::runner_head_runtime::RunnerHeadPlanTarget;
    use crate::runner_head::RunnerHeadPort;
    use crate::runner_head_runtime::RunnerHeadStartBackend;
    use serde_json::Value;
    use async_trait::async_trait;
    use crate::runtime_tests::others::runner_head::fresh_start::broca::broca_fixture;
    use serde_json::json;
    use crate::runner_head::select_plan_model;
    include!("runner_head_broca_first_send_sample_tests.rs");
}

mod head_import_sample {
    use crate::flow_relay::FlowScopeDirectory;
    use prefrontal_core_store::agent_registry::AgentResidence;
    use crate::runtime_tests::others::runner_head::fresh_start::Backend;
    use subc_protocol::ErrorBody;
    use crate::runtime_tests::others::runner_head::fresh_start::broca::HistoryRunner;
    use crate::runner_head::OP_SESSION_SEND;
    use std::sync::atomic::Ordering;
    use prefrontal_core_store::agent_registry::ResidenceHarness;
    use prefrontal_core_store::agent_registry::ResidenceState;
    use serde_json::Value;
    use crate::runtime_tests::others::runner_head::fresh_start::broca::broca_fixture;

    use serde_json::json;
    include!("runner_head_broca_head_import_sample_tests.rs");
}

mod scenario_routing {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use crate::runtime_tests::others::runner_head::fresh_start::Backend;
    use subc_protocol::ErrorBody;
    use std::sync::Mutex;
    use crate::runner_head::OP_SESSION_SEND;
    use std::sync::atomic::Ordering;
    use crate::runner_head::RunnerHeadPort;
    use crate::runtime_tests::others::runner_head::fresh_start::StandInRunner;
    use serde_json::Value;
    use async_trait::async_trait;
    use crate::runtime_tests::others::runner_head::fresh_start::broca::broca_fixture;
    use crate::runtime_tests::others::runner_head::fresh_start::broca::captured_describe;

    use serde_json::json;

    include!("scenario_routing_tests.rs");
}

fn broca_fixture() -> (
    crate::manager_runtime::ManagerRuntime,
    Backend,
    Value,
    prefrontal_test_support::ScratchDir,
) {
    let (runtime, mut backend, mut params, dir) = fixture(ResidenceHarness::OpenCode);
    backend.broca_describe = Some(captured_describe());
    params["harness"] = json!("broca");
    params["runner_module"] = json!("broca");
    (runtime, backend, params, dir)
}

fn saved_first_send(store: &prefrontal_core_store::AlfonsoCoreStore, agent: &str) -> Option<prefrontal_core_store::runner_head_typed::FirstSend> {
    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    store.typed_runner_head_first_send(&binding).unwrap()
}

#[tokio::test]
async fn hire_start_roles_unfinished_broca_hire_only_records_its_own_note() {
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

    let (rt, backend, params, dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    let root = dir.path().to_str().unwrap();
    backend.store.replace_agent_placement(&PlacementSnapshot {
        watermark: "broca-hire".into(), last_success_ms: 1, lag_ms: 0,
        projects: vec![Placement { rootless: false, project_id: "project-start".into(), workspace_id: None, roots: vec![root.into()] }],
    }).unwrap();
    backend.store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO hire_requests(request_key,params_json,placement,project_id,agent_id,state,bound_folder,created_at_ms,updated_at_ms)
         VALUES ('broca-hire','{}','head','project-start',?1,'failed',?2,1,1)", [agent,root],
    )).unwrap();
    assert_eq!(rt.runner_head_start_inner(params.clone(), &backend, Some("wrong-key")).await.unwrap_err().code, "hire_unfinished");
    let start = rt.runner_head_start_inner(params.clone(), &backend, Some("broca-hire")).await.unwrap();
    assert_eq!(start["awaiting_first_send"], true);
    let port = StandInRunner { store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(),
        fail_adopt_once: Default::default(), refusal_once: Default::default() };

    for send_id in ["regular-message", "hire-note:other-hire", "hire-note:broca-hire"] {
        let error = rt.runner_head_send_using(agent, json!({"send_id":send_id,"prompt":"hello"}), &port, &captured_describe()).await.unwrap_err();
        assert_eq!(error.code, "hire_unfinished");
        assert_eq!(saved_first_send(&backend.store, agent).unwrap().send_id, None);
    }
    assert!(backend.calls.lock().unwrap().is_empty());
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    rt.runner_head_hire_note_using(&binding, json!({"send_id":"hire-note:broca-hire","prompt":"hired"}), &port, &captured_describe()).await.unwrap();
    assert_eq!(saved_first_send(&backend.store, agent).unwrap().send_id.as_deref(), Some("hire-note:broca-hire"));
    assert!(backend.store.runner_head_binding(agent).unwrap().unwrap().adopted_at_ms.is_some());
}

fn move_broca_residence(backend: &Backend, agent: &str, session: &str) {
    let row = backend.store.get_agent_row(agent).unwrap().unwrap();
    let previous = row.residence.as_ref().unwrap();
    let destination = AgentResidence {
        machine_id: previous.machine_id.clone(),
        harness: ResidenceHarness::Broca,
        address_json: json!({"session": session}).to_string(),
        epoch: previous.epoch + 1,
        state: ResidenceState::Live,
    };
    backend.store.set_runner_head_residence(agent, Some(previous), &destination, 2).unwrap();
}

#[tokio::test]
async fn broca_admission_replaces_old_binding_and_sends_to_new_session() {
    let (runtime, backend, params, dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    move_broca_residence(&backend, agent, "session-A");
    let previous = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: agent.into(), runner_module: "broca".into(), harness: "broca".into(),
        native_session: "session-A".into(), project_root: dir.path().display().to_string(),
        model: json!(model()), plan: json!({}), plan_identity: "old-plan".into(),
        host_started_at_ms: None, adopted_at_ms: None,
    };
    backend.store.record_runner_head_plan(&previous, 1).unwrap();

    move_broca_residence(&backend, agent, "session-B");
    let admitted = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    assert_eq!(admitted["session"], "session-B");
    assert!(backend.store.typed_runner_head_for(&previous).unwrap().is_none());
    let port = StandInRunner {
        store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(),
        fail_adopt_once: Default::default(), refusal_once: Default::default(),
    };
    runtime.runner_head_send_using(agent, json!({"send_id":"first-B","prompt":"hello"}), &port, &captured_describe()).await.unwrap();
    assert!(backend.store.runner_head_binding(agent).unwrap().unwrap().adopted_at_ms.is_some());
    assert_eq!(runtime.runner_head_status(json!({"agent_id":agent})).unwrap()["agent"]["applied_generation"], 0);
}

#[tokio::test]
async fn broca_late_first_send_verdict_does_not_clear_or_adopt_rebound_session() {
    use prefrontal_core_store::runner_head_typed::PreparedFirstSend;

    struct RebindingRunner<'a> {
        backend: &'a Backend,
        agent: &'a str,
        landed: bool,
    }

    #[async_trait]
    impl RunnerHeadPort for RebindingRunner<'_> {
        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, OP_SESSION_SEND);
            let store = &self.backend.store;
            let mut binding = store.runner_head_binding(self.agent).unwrap().unwrap();
            assert_eq!(saved_first_send(store, self.agent).unwrap().send_id.as_deref(), Some("same-id"));
            move_broca_residence(self.backend, self.agent, "session-B");
            binding.native_session = "session-B".into();
            let binding = store.record_typed_runner_head_plan_mode(&binding, false, 3).unwrap();
            assert!(store.await_typed_runner_head_first_send(&binding, 3).unwrap());
            let replacement = json!({"send_id":request["send_id"], "prompt":"from B", "plan":binding.plan});
            let saved = PreparedFirstSend::new(&binding.plan_identity, &replacement).unwrap();
            assert!(store.record_typed_runner_head_first_send(&binding, &saved).unwrap());
            if self.landed {
                Ok(json!({"state":"active", "run_id":"run-A"}))
            } else {
                Err(ErrorBody::new("invalid_params", "refused A"))
            }
        }
    }

    for landed in [false, true] {
        let (runtime, backend, params, _dir) = broca_fixture();
        let agent = params["agent_id"].as_str().unwrap();
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        let a = backend.store.runner_head_binding(agent).unwrap().unwrap();
        let port = RebindingRunner { backend: &backend, agent, landed };
        let reply = runtime.runner_head_send_using(agent, json!({"send_id":"same-id", "prompt":"from A"}), &port, &captured_describe()).await;
        assert_eq!(reply.is_ok(), landed);
        let b = backend.store.runner_head_binding(agent).unwrap().unwrap();
        assert_eq!(b.native_session, "session-B");
        assert_eq!(a.plan_identity, b.plan_identity);
        assert_eq!(b.adopted_at_ms, None);
        assert_eq!(b.host_started_at_ms, None);
        assert!(saved_first_send(&backend.store, agent).unwrap().is_awaiting(&b));
        assert_eq!(backend.store.replay_typed_runner_head_first_send(&b, "same-id").unwrap().unwrap()["prompt"], "from B");
        assert!(backend.store.replay_typed_runner_head_first_send(&a, "same-id").unwrap().is_none());
    }
}

fn broca_probe_fixture() -> (
    crate::manager_runtime::ManagerRuntime,
    Backend,
    Value,
    prefrontal_test_support::ScratchDir,
) {
    let (runtime, backend, mut params, dir) = broca_fixture();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id=?1",
        [params["agent_id"].as_str().unwrap()],
    ).unwrap();
    params["probe"] = json!(true);
    (runtime, backend, params, dir)
}

mod probe_retention {
    include!("runner_head_probe_retention_tests.rs");
}

#[tokio::test]
async fn scenario_probe_adopts_owned_broca_history_with_reset_plan_on_first_delivery() {
    use super::probe::{restart_probe, seed_probe_persona_template, THREADS_TEST_TEMPLATE};
    let (runtime, backend, params, dir) = broca_probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona_template(&backend.store, agent, dir.path(), Some(THREADS_TEST_TEMPLATE));
    let prepared = restart_probe(&runtime, json!({"agent_id":agent}), &backend).await.unwrap();
    let session = prepared["session"].as_str().unwrap();
    let mut import = history_request(&params);
    import["session"] = json!(session);
    let history = HistoryRunner { calls: Default::default(), reply: Ok(json!({"moves":{}})) };
    runtime.runner_head_history_using(import, "session.import", Some(&history)).await.unwrap();
    restart_probe(&runtime, json!({"agent_id":agent}), &backend).await.unwrap();
    let selected = json!({"provider":"openai","model":"gpt-5.5","variant":"medium","service_tier":"standard"});
    let auth = json!({"method":"oauth"});
    backend.calls.lock().unwrap().clear();
    let reset = restart_probe(&runtime, json!({"agent_id":agent,"session":session,
        "model":selected,"threads":true,"auth":auth}), &backend).await.unwrap();
    assert_eq!(reset["session"], session);
    assert_eq!(reset["model"], selected);
    assert_eq!(reset["threads"], true);
    assert!(backend.calls.lock().unwrap().is_empty(), "binding must not import, start or adopt a plan");
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    assert_eq!(binding.native_session, session);
    assert_eq!(binding.model, selected);
    assert!(binding.adopted_at_ms.is_none());
    assert!(saved_first_send(&backend.store, agent).unwrap().is_awaiting(&binding));
    assert_eq!(backend.registered.lock().unwrap().last().unwrap(), session);
    let port = StandInRunner { store: backend.store.clone(), agent_id: agent.into(),
        calls: backend.calls.clone(), fail_adopt_once: Default::default(), refusal_once: Default::default() };
    runtime.runner_head_send_using(agent, json!({"send_id":"first-owned-session","prompt":"Trial input"}),
        &port, &captured_describe()).await.unwrap();
    let calls = backend.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, OP_SESSION_SEND);
    let first = &calls[0].1;
    assert_eq!(first["plan"], binding.plan);
    assert_eq!(first["plan"]["model"], selected);
    assert_eq!(first["auth"], auth);
    let core = first["plan"]["system_text_items"].as_array().unwrap().iter()
        .find(|item| item["provider"] == prefrontal_core::MODULE_ID).unwrap();
    let text = crate::runtime_tests::others::runner_head::fresh_start::probe::probe_system_text(&runtime, &backend.store, agent, &core["params"]["model"]);
    assert!(text.contains("## Threads") && text.contains("<Thread id=\"N\">"), "first delivery must fetch the threaded persona");
    assert!(backend.store.runner_head_binding(agent).unwrap().unwrap().adopted_at_ms.is_some());
}

#[tokio::test]
async fn non_probe_broca_adopt_still_requires_the_import_move_sequence() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let binding = backend.store.runner_head_binding(agent).unwrap();
    let error = runtime.runner_head_adopt_using(json!({"agent_id":agent,"runner_module":"broca",
        "project_root":params["project_root"],"model":model()}), &backend).await.unwrap_err();
    assert_eq!(error.code, "runner_head_broca_import_unavailable");
    assert_eq!(backend.store.runner_head_binding(agent).unwrap(), binding);
    assert!(backend.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn scenario_probe_broca_adopt_keeps_refused_start_retry_recovery() {
    use crate::runtime_tests::others::runner_head::fresh_start::probe::restart_probe;
    let (runtime, backend, params, _dir) = broca_probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let owned = restart_probe(&runtime, json!({"agent_id":agent}), &backend).await.unwrap();
    restart_probe(&runtime, json!({"agent_id":agent,"threads":true}), &backend).await.unwrap();
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    assert!(backend.store.discard_refused_runner_head_start(&binding, None, None, 10).unwrap());
    assert!(backend.store.runner_head_binding(agent).unwrap().is_none());
    assert_eq!(backend.store.runner_head_probe_retry_binding(agent).unwrap(), Some(binding));
    assert!(backend.store.runner_head_is_probe(agent).unwrap());
    assert!(backend.store.runner_head_threads(agent).unwrap());
    restart_probe(&runtime, json!({"agent_id":agent,"session":owned["session"],"threads":true}), &backend).await.unwrap();
    assert!(backend.store.runner_head_probe_retry_binding(agent).unwrap().is_none());
    assert!(backend.store.runner_head_is_probe(agent).unwrap());
    assert_eq!(backend.store.runner_head_binding(agent).unwrap().unwrap().native_session, owned["session"].as_str().unwrap());
}

struct HistoryRunner {
    calls: Mutex<Vec<(String, Value)>>,
    reply: Result<Value, ErrorBody>,
}

#[async_trait]
impl RunnerHeadPort for HistoryRunner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.calls.lock().unwrap().push((method.into(), params));
        self.reply.clone()
    }
}

fn history_request(params: &Value) -> Value {
    json!({"agent_id": params["agent_id"], "runner_module":"broca",
        "project_root":params["project_root"], "session":"ses_old",
        "import": {"import_id":"import-head", "source": {"harness":"opencode1",
            "path":"/export/head.json", "session":"ses_old", "sha256":"a".repeat(64)},
            "origin":{"kind":"import", "source_ref":"opencode1:ses_old"}, "tag_floor":42}})
}

#[derive(Default)]
struct HistoryRouteFactory {
    opens: AtomicUsize,
    calls: Arc<Mutex<Vec<(usize, String, Value)>>>,
    replies: Arc<Mutex<std::collections::VecDeque<Result<Value, subc_client_rs::CallError>>>>,
}

struct HistoryRoutePort {
    opened: usize,
    calls: Arc<Mutex<Vec<(usize, String, Value)>>>,
    replies: Arc<Mutex<std::collections::VecDeque<Result<Value, subc_client_rs::CallError>>>>,
}

#[async_trait]
impl crate::runner_head_runtime::HistoryPortFactory for HistoryRouteFactory {
    async fn open(
        &self,
        _runtime: &crate::manager_runtime::ManagerRuntime,
        _key: &crate::runner_head_runtime::HistoryRouteKey,
        _method: &str,
    ) -> Result<Box<dyn crate::runner_head_runtime::HistoryPort>, ErrorBody> {
        Ok(Box::new(HistoryRoutePort {
            opened: self.opens.fetch_add(1, Ordering::SeqCst) + 1,
            calls: Arc::clone(&self.calls),
            replies: Arc::clone(&self.replies),
        }))
    }
}

#[async_trait]
impl crate::runner_head_runtime::HistoryPort for HistoryRoutePort {
    async fn call(&self, method: &str, body: Value) -> Result<Value, subc_client_rs::CallError> {
        self.calls.lock().unwrap().push((self.opened, method.into(), body));
        self.replies.lock().unwrap().pop_front().unwrap_or_else(|| Ok(json!({"moves":[]})))
    }
}

#[tokio::test(start_paused = true)]
async fn broca_history_routes_reuse_pages_and_view_until_idle_expiry() {
    let (mut runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let factory = Arc::new(HistoryRouteFactory::default());
    runtime.runner_head_history_factory = Some(factory.clone());
    let mut request = history_request(&params);
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    request["import"]["moves_from"] = json!(100);
    runtime.clone().runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1, "consecutive pages share an open route across runtime clones");
    let view = json!({"agent_id":request["agent_id"], "runner_module":"broca",
        "project_root":request["project_root"], "session":"ses_old", "view":{"messages":[]}});
    runtime.runner_head_history_using(view.clone(), "session.install_view", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1, "view installation shares the import route");
    let calls = factory.calls.lock().unwrap().clone();
    assert_eq!(calls[1], (1, "session.import".into(), request["import"].clone()));
    assert_eq!(calls[2], (1, "session.install_view".into(), json!({"view":view["view"]})));
    tokio::time::advance(std::time::Duration::from_secs(119)).await;
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(119)).await;
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1, "successful calls renew the idle deadline");
    tokio::time::advance(std::time::Duration::from_secs(121)).await;
    runtime.runner_head_history_using(request, "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2, "an idle route is opened anew");
}

#[tokio::test]
async fn broca_history_routes_drop_refusals_without_retry_and_reopen_next_call() {
    let (mut runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let factory = Arc::new(HistoryRouteFactory::default());
    runtime.runner_head_history_factory = Some(factory.clone());
    let request = history_request(&params);
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    factory.replies.lock().unwrap().push_back(Err(subc_client_rs::CallError::Module(
        ErrorBody::new("digest_mismatch", "The import digest differs."),
    )));
    assert_eq!(runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap_err().code, "digest_mismatch");
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert_eq!(factory.calls.lock().unwrap().len(), 2, "a Broca refusal is not retried");
    runtime.runner_head_history_using(request, "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn broca_history_routes_key_by_project_root_and_recheck_it_on_hits() {
    let (mut runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let factory = Arc::new(HistoryRouteFactory::default());
    runtime.runner_head_history_factory = Some(factory.clone());
    let original = history_request(&params);
    runtime.runner_head_history_using(original.clone(), "session.import", None).await.unwrap();
    let root = std::path::PathBuf::from(params["project_root"].as_str().unwrap()).join("history-destination");
    std::fs::create_dir(&root).unwrap();
    let mut other = original.clone();
    other["project_root"] = json!(root);
    runtime.runner_head_history_using(other.clone(), "session.import", None).await.unwrap();
    runtime.runner_head_history_using(original, "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2, "different roots need different routes");
    std::fs::remove_dir(root).unwrap();
    assert_eq!(runtime.runner_head_history_using(other, "session.import", None).await.unwrap_err().code, "invalid_params");
    assert_eq!(factory.calls.lock().unwrap().len(), 3, "a cached route cannot bypass the root check");
}

#[tokio::test]
async fn broca_history_routes_reopen_a_failed_reused_transport_once_on_the_same_call() {
    let (mut runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let factory = Arc::new(HistoryRouteFactory::default());
    runtime.runner_head_history_factory = Some(factory.clone());
    let request = history_request(&params);
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    factory.replies.lock().unwrap().push_back(Err(subc_client_rs::CallError::RouteDead(Box::new(
        ErrorBody::new("stale_route_epoch", "route no longer exists"),
    ))));
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    let calls = factory.calls.lock().unwrap().clone();
    assert_eq!(calls.iter().map(|call| call.0).collect::<Vec<_>>(), vec![1, 1, 2]);
    assert_eq!(calls[1].2, calls[2].2, "reopening repeats the exact request");
    for _ in 0..2 {
        factory.replies.lock().unwrap().push_back(Err(subc_client_rs::CallError::NotSent("connection lost".into())));
    }
    assert_eq!(runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap_err().code, "runner_head_not_sent");
    assert_eq!(factory.opens.load(Ordering::SeqCst), 3, "only one reopen per call");
    assert_eq!(factory.calls.lock().unwrap().len(), 5);
    runtime.runner_head_history_using(request, "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 4, "failed replacement routes are evicted too");
}

#[tokio::test]
async fn broca_history_routes_never_reuse_an_earlier_scope_epoch() {
    let (mut runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let factory = Arc::new(HistoryRouteFactory::default());
    runtime.runner_head_history_factory = Some(factory.clone());
    let request = history_request(&params);
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    let row = backend.store.session_scope_for_agent(params["agent_id"].as_str().unwrap()).unwrap().unwrap();
    let epoch = row.scope_epoch + 1;
    assert!(backend.store.stage_head_scope_registration(&row, epoch, None).unwrap());
    assert!(backend.store.finish_head_scope_registration(&row.scope_ref, epoch, true, 3).unwrap());
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    runtime.runner_head_history_using(request, "session.import", None).await.unwrap();
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2, "the replacement epoch is reusable");
    assert_eq!(factory.calls.lock().unwrap().iter().map(|call| call.0).collect::<Vec<_>>(), vec![1, 2, 2]);
}

/// A session that came from another computer keeps the scope it was opened under
/// there. The runner names it when it refuses the first send from here.
#[tokio::test]
async fn a_refused_send_takes_over_the_scope_the_runner_kept_for_a_moved_session() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let store = &backend.store;
    store.reconcile_session_scopes(2, 60_000).unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    let scope = || store.session_scope_for_agent(agent).unwrap().unwrap();
    let refusal = |code: &str, owner: &str, scope_ref: &str| {
        ErrorBody::new(code, "this session is scoped to another owner or ref").with_detail(json!({
            "kind": "scoped", "owner": owner, "ref": scope_ref, "scope_epoch": 40,
        }))
    };
    let core = prefrontal_core::module_name!("reserved:", "");
    let moved = "f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0";
    let before = scope();
    for other in [
        refusal("scope_owner_mismatch", "reserved:basal", moved),
        refusal("plan_stale", core, moved),
    ] {
        assert!(!runtime.take_scope_frozen_by_runner(&binding, &other).unwrap());
    }
    assert_eq!((scope().scope_ref, scope().scope_epoch), (before.scope_ref, before.scope_epoch));

    let named = refusal("scope_owner_mismatch", core, moved);
    assert!(runtime.take_scope_frozen_by_runner(&binding, &named).unwrap());
    assert_eq!(scope().scope_ref, moved);
    assert!(scope().scope_epoch > 40, "the runner refuses the epoch it already saw");
    assert_eq!(store.resolve_head_scope(&binding.native_session).unwrap().scope_ref, moved);
    // A second refusal under the newer epoch has another cause, so nothing repeats.
    assert!(!runtime.take_scope_frozen_by_runner(&binding, &named).unwrap());

    // Back from another computer, the same scope can name a later epoch.
    let mut returned = named.clone();
    returned.detail.as_mut().unwrap()["scope_epoch"] = json!(90);
    assert!(runtime.take_scope_frozen_by_runner(&binding, &returned).unwrap());
    assert_eq!(scope().scope_ref, moved);
    assert!(scope().scope_epoch > 90);
}

#[tokio::test]
async fn broca_history_routes_recheck_head_role_on_hits() {
    let (mut runtime, backend, params, dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let factory = Arc::new(HistoryRouteFactory::default());
    runtime.runner_head_history_factory = Some(factory.clone());
    let request = history_request(&params);
    runtime.runner_head_history_using(request.clone(), "session.import", None).await.unwrap();
    rusqlite::Connection::open(dir.path().join("store.sqlite")).unwrap().execute(
        "UPDATE agent SET role='assistant',project_id=NULL WHERE agent_id=?1",
        [params["agent_id"].as_str().unwrap()],
    ).unwrap();
    assert_eq!(runtime.runner_head_history_using(request, "session.import", None).await.unwrap_err().code, "runner_head_not_head");
    assert_eq!(factory.calls.lock().unwrap().len(), 1, "a cached route cannot bypass the head role check");
}

/// A hire that moved to this computer has no record of its hire here, only the
/// folder its move placed it in.
#[tokio::test]
async fn hired_and_c_level_fonsos_import_history_and_restart_on_a_fresh_session() {
    use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
    use prefrontal_core_store::inbox::DndLayerKey;

    for columns in [
        "role='hiree',supervisor_agent_id='supervisor'",
        "role='workspace_head',project_id=NULL,workspace_id='workspace-start'",
    ] {
        let (runtime, backend, params, dir) = broca_fixture();
        let store = &backend.store;
        let agent = params["agent_id"].as_str().unwrap();
        store.reconcile_session_scopes(2, 60_000).unwrap();
        let become_role = || {
            store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        &format!("UPDATE agent_identity_replica_agent SET {columns} WHERE agent_id=?1"),
                        [agent],
                    )
                })
                .unwrap()
        };
        let imported = json!({"moves": []});
        let port = HistoryRunner { calls: Default::default(), reply: Ok(imported.clone()) };
        become_role();
        assert_eq!(
            runtime.runner_head_history_using(history_request(&params), "session.import", Some(&port)).await.unwrap(),
            imported, "{columns}"
        );

        // Start it while it is still the fixture's head, which needs no hire.
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent_identity_replica_agent SET role='head',project_id='project-start',workspace_id=NULL WHERE agent_id=?1",
                    [agent],
                )
            })
            .unwrap();
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        become_role();
        let now = crate::clock::now_ms();
        store
            .inbox_dnd_set(&DndLayerKey::MoveHold(agent.into()), now + 60_000, now)
            .unwrap()
            .unwrap();
        let epoch = store.get_agent_row(agent).unwrap().unwrap().residence.unwrap().epoch;
        let fresh = runtime
            .runner_head_fresh_session_using(
                json!({"agent_id":agent, "expected_residence_epoch":epoch}),
                &backend,
            )
            .await
            .unwrap();
        assert_eq!(fresh["residence_epoch"], epoch + 1, "{columns}");
        if columns.contains("hiree") {
            store
                .replace_agent_placement(&PlacementSnapshot {
                    watermark: "moved-hire".into(), last_success_ms: 1, lag_ms: 0,
                    projects: vec![Placement { rootless: false, project_id: "project-start".into(),
                        workspace_id: None, roots: vec![dir.path().to_str().unwrap().into()] }],
                })
                .unwrap();
            let started = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
            assert_eq!(started["session"], fresh["session"]);
        }
    }
}

#[tokio::test]
async fn open_transient_1113_import_refusal_is_forwarded_without_retry() {
    use crate::broca_open_transient_samples::{refusal, IMPORT};
    for bytes in [IMPORT.before, IMPORT.after] {
        let (runtime, backend, params, _dir) = broca_fixture();
        backend.store.reconcile_session_scopes(2, 60_000).unwrap();
        let before = backend.store.get_agent_row(params["agent_id"].as_str().unwrap()).unwrap().unwrap().residence;
        let body = refusal(bytes);
        let port = HistoryRunner { calls: Default::default(), reply: Err(body.clone()) };
        let forwarded = runtime.runner_head_history_using(history_request(&params), "session.import", Some(&port)).await.unwrap_err();
        assert_eq!(serde_json::to_value(&forwarded).unwrap(), serde_json::to_value(&body).unwrap());
        assert_eq!(port.calls.lock().unwrap().len(), 1, "core forwards, it does not retry the import");
        assert_eq!(backend.store.get_agent_row(params["agent_id"].as_str().unwrap()).unwrap().unwrap().residence, before);
        assert_eq!(cortexkit_role_llm_runner::errors::is_retryable(&forwarded.code), bytes == IMPORT.after);
    }
}

#[tokio::test]
async fn broca_history_ops_pass_through_payloads_and_replies_without_binding() {
    let (runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let before = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let imported = json!({"moves":{"shape":"plugin", "rows":[
        {"mid":"m1", "entry":"e1", "finished_summary":false, "added":true,
            "source_entry":"source-e1", "extra":{"nested":[1, "unchanged"]}}],
        "extra":{"moves":"future member"}},
        "history_version":1, "incarnation":"inc-import", "imported_messages":1,
        "dropped_system_messages":2, "newest":{"ordinal":17, "mid":"m1", "extra":true},
        "extra":{"top":"future member"}});
    let port = HistoryRunner { calls: Default::default(), reply: Ok(imported.clone()) };
    let request = history_request(&params);
    for _ in 0..2 {
        assert_eq!(runtime.runner_head_history_using(request.clone(), "session.import", Some(&port)).await.unwrap(), imported);
    }
    assert_eq!(*port.calls.lock().unwrap(), vec![
        ("session.import".into(), request["import"].clone()),
        ("session.import".into(), request["import"].clone())]);
    let view = json!({"messages":[{"mid":"m1", "entry":"e1"}], "tag_floor":42});
    let installed = json!({"version":1, "checksum":"v1-checksum", "extra":{"nested":[true, "kept"]}});
    let port = HistoryRunner { calls: Default::default(), reply: Ok(installed.clone()) };
    let mut request = request;
    request.as_object_mut().unwrap().remove("import");
    request["view"] = view.clone();
    assert_eq!(runtime.runner_head_history_using(request.clone(), "session.install_view", Some(&port)).await.unwrap(), installed);
    assert_eq!(*port.calls.lock().unwrap(), vec![("session.install_view".into(), json!({"view":view}))]);
    let error = ErrorBody::new("session_already_run", "Sample view installation refusal.");
    let port = HistoryRunner { calls: Default::default(), reply: Err(error.clone()) };
    let refused = runtime.runner_head_history_using(request, "session.install_view", Some(&port)).await.unwrap_err();
    assert_eq!(serde_json::to_value(refused).unwrap(), serde_json::to_value(error).unwrap());
    assert_eq!(backend.store.get_agent_row(agent_id).unwrap().unwrap().residence, before.residence);
    assert!(backend.store.runner_head_binding(agent_id).unwrap().is_none());
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
    assert_eq!(backend.syncs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn broca_history_import_forwards_moves_from_and_paged_replies_unchanged() {
    macro_rules! sample {
        ($case:literal, $kind:literal) => {
            serde_json::from_slice::<Value>(include_bytes!(concat!(
                "../../../../../../test-vectors/broca-import-moves-paged-v1/session.import.",
                $case, ".", $kind, ".json"
            ))).unwrap()
        };
    }
    let (runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let residence = backend.store.get_agent_row(agent_id).unwrap().unwrap().residence;
    let mut request = history_request(&params);
    for (wire, expected) in [
        (sample!("paged_first", "request"), Ok(sample!("paged_first", "reply")["result"].clone())),
        (sample!("paged_repeat", "request"), Ok(sample!("paged_repeat", "reply")["result"].clone())),
        (sample!("paged_last", "request"), Ok(sample!("paged_last", "reply")["result"].clone())),
        (sample!("unpaged_too_large", "request"), Err(serde_json::from_value::<ErrorBody>(sample!("unpaged_too_large", "error")).unwrap())),
    ] {
        request["import"] = wire["params"].clone();
        let port = HistoryRunner { calls: Default::default(), reply: expected.clone() };
        let actual = runtime.runner_head_history_using(request.clone(), "session.import", Some(&port)).await;
        match expected {
            Ok(imported) => assert_eq!(serde_json::to_vec(&actual.unwrap()).unwrap(), serde_json::to_vec(&imported).unwrap()),
            Err(error) => assert_eq!(serde_json::to_value(actual.unwrap_err()).unwrap(), serde_json::to_value(error).unwrap()),
        }
        assert_eq!(*port.calls.lock().unwrap(), vec![("session.import".into(), wire["params"].clone())]);
    }
    assert_eq!(backend.store.get_agent_row(agent_id).unwrap().unwrap().residence, residence);
    assert!(backend.store.runner_head_binding(agent_id).unwrap().is_none());
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
    assert_eq!(backend.syncs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn broca_history_ops_validate_only_the_result_object_and_import_moves_member() {
    let (runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    for (method, body) in [("session.import", json!({})), ("session.import", json!([])), ("session.install_view", Value::Null)] {
        let port = HistoryRunner { calls: Default::default(), reply: Ok(body) };
        let mut request = history_request(&params);
        if method == "session.install_view" {
            request.as_object_mut().unwrap().remove("import");
            request["view"] = json!({});
        }
        assert_eq!(runtime.runner_head_history_using(request, method, Some(&port)).await.unwrap_err().code, "runner_head_reply_invalid");
    }
    let result = json!({"moves":{"unrecognized":"future move shape"}, "extra":["kept"]});
    let port = HistoryRunner { calls: Default::default(), reply: Ok(result.clone()) };
    assert_eq!(runtime.runner_head_history_using(history_request(&params), "session.import", Some(&port)).await.unwrap(), result);
}

#[tokio::test]
async fn broca_refused_import_preserves_residence_binding_and_plan() {
    for existing_binding in [false, true] {
        let (runtime, backend, params, _dir) = broca_fixture();
        let agent_id = params["agent_id"].as_str().unwrap();
        if existing_binding {
            backend.store.record_runner_head_plan_mode(&prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id:agent_id.into(), runner_module:"old-runner".into(), harness:"opencode".into(),
                native_session:"ses_old".into(), project_root:params["project_root"].as_str().unwrap().into(),
                model:json!(model()), plan:json!({"saved":"old plan"}), plan_identity:"old-plan".into(),
                host_started_at_ms:None, adopted_at_ms:None,
            }, false, 2).unwrap();
        }
        backend.store.reconcile_session_scopes(2, 60_000).unwrap();
        let residence = backend.store.get_agent_row(agent_id).unwrap().unwrap().residence;
        let binding = backend.store.runner_head_binding(agent_id).unwrap();
        let state = backend.store.typed_runner_head(agent_id).unwrap();
        for code in ["digest_mismatch", "send_id_reuse", "path_refused"] {
            let error = ErrorBody::new(code, "Sample import refusal." );
            let port = HistoryRunner { calls: Default::default(), reply: Err(error.clone()) };
            let refused = runtime.runner_head_history_using(history_request(&params), "session.import", Some(&port)).await.unwrap_err();
            assert_eq!(serde_json::to_value(refused).unwrap(), serde_json::to_value(error).unwrap());
            assert_eq!(port.calls.lock().unwrap().len(), 1);
            assert_eq!(backend.store.get_agent_row(agent_id).unwrap().unwrap().residence, residence);
            assert_eq!(backend.store.runner_head_binding(agent_id).unwrap(), binding);
            assert_eq!(backend.store.typed_runner_head(agent_id).unwrap(), state);
        }
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn broca_history_ops_refuse_wrong_runner_unknown_members_and_other_heads_session() {
    let (runtime, backend, params, _dir) = broca_fixture();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let port = HistoryRunner { calls: Default::default(), reply: Ok(json!({})) };
    for (field, value) in [("runner_module", json!("thalamus-harness")), ("unexpected", json!(true)), ("session", json!(""))] {
        let mut request = history_request(&params);
        request[field] = value;
        assert_eq!(runtime.runner_head_history_using(request, "session.import", Some(&port)).await.unwrap_err().code, "invalid_params");
    }
    let mut request = history_request(&params);
    request["session"] = json!("ses_unknown");
    assert!(runtime.runner_head_history_using(request, "session.import", Some(&port)).await.is_err());
    let agent = backend.store.get_agent_row(params["agent_id"].as_str().unwrap()).unwrap().unwrap();
    let mut residence = agent.residence.unwrap();
    let mut address: Value = serde_json::from_str(&residence.address_json).unwrap();
    address["session"] = json!("ses_other");
    residence.address_json = address.to_string();
    backend.store.create_agent_row(&CreateAgentRow {
        name:"Other Head".into(), tag:"other-head".into(), role:AgentRole::Head,
        project_id:Some("project-other".into()), workspace_id:None, persona_ref:None,
        residence, created_at_ms:1,
    }).unwrap();
    backend.store.reconcile_session_scopes(3, 60_000).unwrap();
    let mut request = history_request(&params);
    request["session"] = json!("ses_other");
    assert_eq!(runtime.runner_head_history_using(request, "session.import", Some(&port)).await.unwrap_err().code, "runner_head_scope_mismatch");
    assert!(port.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn broca_imported_session_start_waits_for_a_plan_bearing_first_delivery() {
    struct ImportedSession {
        imported: AtomicBool,
        view_installed: AtomicBool,
        calls: Mutex<Vec<(String, Value)>>,
    }
    #[async_trait]
    impl RunnerHeadPort for ImportedSession {
        fn session_identity(&self) -> Option<(&str, &str)> {
            Some(("broca", "ses_old"))
        }
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            self.calls.lock().unwrap().push((method.into(), params.clone()));
            match method {
                "session.import" => {
                    assert_eq!(params["source"]["session"], "ses_old");
                    assert!(!self.imported.swap(true, Ordering::SeqCst));
                    Ok(json!({"moves":{"shape":"plugin", "rows":[]}, "history_version":1,
                        "incarnation":"inc-import", "imported_messages":0, "dropped_system_messages":0}))
                }
                "session.install_view" => {
                    assert!(self.imported.load(Ordering::SeqCst));
                    assert!(params.get("view").is_some());
                    self.view_installed.store(true, Ordering::SeqCst);
                    Ok(json!({"version":1, "checksum":"imported-view"}))
                }
                OP_SESSION_SEND => {
                    assert!(self.imported.load(Ordering::SeqCst));
                    assert!(self.view_installed.load(Ordering::SeqCst));
                    assert_eq!(params["session_class"], "head");
                    assert_eq!(params["keep_warm"], "auto");
                    assert_eq!(params["plan"]["compaction_item"]["provider"], "magic-context");
                    assert!(params["plan"]["system_text_items"].as_array().unwrap().iter()
                        .any(|item| item["provider"] == "magic-context"
                            && item["preset"] == "head"
                            && item["params"] == json!({"compacting":true})));
                    for member in ["delivery", "dedupe_key", "expires_at_ms", "yield"] {
                        assert!(params.get(member).is_none(), "first imported send kept {member}");
                    }
                    Ok(json!({"state":"active", "run_id":"imported-first-run"}))
                }
                _ => panic!("imported session must not be created, adopted or reset: {method}"),
            }
        }
    }
    let (runtime, backend, params, _dir) = broca_fixture();
    let agent_id = params["agent_id"].as_str().unwrap();
    backend.store.reconcile_session_scopes(2, 60_000).unwrap();
    let port = ImportedSession { imported: AtomicBool::new(false), view_installed: AtomicBool::new(false), calls: Default::default() };
    let import = history_request(&params);
    runtime.runner_head_history_using(import.clone(), "session.import", Some(&port)).await.unwrap();
    let mut view = import;
    view.as_object_mut().unwrap().remove("import");
    view["view"] = json!({"messages":[]});
    runtime.runner_head_history_using(view, "session.install_view", Some(&port)).await.unwrap();
    let agent = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let old = agent.residence.as_ref().unwrap();
    assert_eq!(old.harness, ResidenceHarness::OpenCode);
    assert!(backend.store.runner_head_binding(agent_id).unwrap().is_none());
    let destination = AgentResidence {
        machine_id: old.machine_id.clone(), harness: ResidenceHarness::Broca,
        address_json: json!({"project_root":params["project_root"], "session":"ses_old"}).to_string(),
        epoch: old.epoch + 1, state: ResidenceState::Live,
    };
    backend.store.set_runner_head_residence(agent_id, Some(old), &destination, 5).unwrap();
    let started = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    assert_eq!(started["session"], "ses_old");
    assert_eq!(started["awaiting_first_send"], true);
    assert!(backend.calls.lock().unwrap().is_empty());
    assert_eq!(port.calls.lock().unwrap().len(), 2);
    runtime.runner_head_send_using(agent_id,
        json!({"send_id":"first-after-import", "prompt":"Handover", "delivery":["steer", "idle_start"],
            "dedupe_key":"first-after-import", "expires_at_ms":9_999_999_999_999_i64}),
        &port, &captured_describe()).await.unwrap();
    let calls = port.calls.lock().unwrap();
    assert_eq!(calls.iter().map(|(method, _)| method.as_str()).collect::<Vec<_>>(),
        vec!["session.import", "session.install_view", OP_SESSION_SEND]);
    let binding = backend.store.runner_head_binding(agent_id).unwrap().unwrap();
    assert_eq!(calls[2].1["plan"], binding.plan);
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(backend.store.get_agent_row(agent_id).unwrap().unwrap().residence, Some(destination));
}

#[tokio::test]
async fn scenario_probe_system_append_is_last_in_next_sessions_first_send_text() {
    use crate::runtime_tests::others::runner_head::fresh_start::probe::restart_probe;
    let (runtime, backend, mut params, dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id=?1",
        [&agent],
    ).unwrap();
    params["probe"] = json!(true);
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    crate::runtime_tests::others::runner_head::fresh_start::probe::seed_probe_persona(&backend.store, &agent, dir.path());
    let port = StandInRunner {
        store: backend.store.clone(), agent_id: agent.clone(), calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(), refusal_once: Default::default(),
    };
    assert!(backend.store.runner_head_binding(&agent).unwrap().unwrap().adopted_at_ms.is_none());
    assert!(backend.calls.lock().unwrap().is_empty());
    let mut selected = model();
    selected.variant = Some("medium".into());
    let reset = restart_probe(&runtime, json!({"agent_id":agent,"system_append":"Only for this run.","model":selected}), &backend).await.unwrap();
    assert_eq!(reset["model"], json!(selected));
    runtime.runner_head_send_using(&agent, json!({"send_id":"first-after-reset","prompt":"Trial input"}), &port, &captured_describe()).await.unwrap();
    let calls = backend.calls.lock().unwrap();
    let first = &calls.last().unwrap().1;
    assert_eq!(backend.store.runner_head_binding(&agent).unwrap().unwrap().native_session, reset["session"].as_str().unwrap());
    assert_eq!(first["session_class"], "head");
    assert_eq!(first["plan"]["model"], selected.selection());
    let items = first["plan"]["system_text_items"].as_array().unwrap();
    let core = items.iter().find(|item| item["provider"] == prefrontal_core::MODULE_ID).unwrap();
    assert_eq!(core["preset"], "head");
    let text = crate::runtime_tests::others::runner_head::fresh_start::probe::probe_system_text(&runtime, &backend.store, &agent, &core["params"]["model"]);
    assert_eq!(text, "Fixture head for the probe.\n\nOnly for this run.");
    // Apps read a session only once Entorhinal knows it, so the reset's fresh
    // session is registered by the reset itself, after the start's session.
    let registered = backend.registered.lock().unwrap().clone();
    assert_eq!(registered.len(), 2, "{registered:?}");
    assert_eq!(registered[1], reset["session"].as_str().unwrap());
}

#[tokio::test]
async fn scenario_probe_oauth_reaches_first_and_later_broca_deliveries_and_reset_clears_it() {
    use crate::runtime_tests::others::runner_head::fresh_start::probe::restart_probe;
    let (runtime, backend, mut params, dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id=?1",
        [&agent],
    ).unwrap();
    params["probe"] = json!(true);
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    let port = StandInRunner {
        store: backend.store.clone(), agent_id: agent.clone(), calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(), refusal_once: Default::default(),
    };
    for clear in [json!({"agent_id":agent}), json!({"agent_id":agent,"auth":null})] {
        let reset = restart_probe(&runtime, json!({"agent_id":agent,"auth":{"method":"oauth"}}), &backend).await.unwrap();
        assert_eq!(reset["auth"], json!({"method":"oauth"}));
        let binding = backend.store.runner_head_binding(&agent).unwrap().unwrap();
        for send_id in ["first-auth", "later-auth"] {
            let item = crate::scenario::person_item(&agent, "Trial input", send_id);
            let mut send = crate::scenario::send(&item, send_id, &binding.harness, &binding.model).unwrap();
            send["_core_scenario_session"] = json!(binding.native_session);
            runtime.runner_head_send_using(&agent, send, &port, &captured_describe()).await.unwrap();
            let calls = backend.calls.lock().unwrap();
            let sent = &calls.last().unwrap().1;
            assert_eq!(sent["auth"], json!({"method":"oauth"}));
            assert_eq!(sent.get("plan").is_some(), send_id == "first-auth");
        }
        let reset = restart_probe(&runtime, clear, &backend).await.unwrap();
        assert!(reset["auth"].is_null());
        assert_eq!(backend.store.runner_head_auth(&agent).unwrap(), None);
        runtime.runner_head_send_using(&agent, json!({"send_id":"after-clear","prompt":"New trial"}), &port, &captured_describe()).await.unwrap();
        assert!(backend.calls.lock().unwrap().last().unwrap().1.get("auth").is_none());
    }
}

#[tokio::test]
async fn scenario_auth_is_refused_for_normal_heads_and_never_sent() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    assert!(backend.store.set_runner_head_auth(agent, Some(&json!({"method":"apikey"}))).is_err());
    let port = StandInRunner {
        store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(), refusal_once: Default::default(),
    };
    for send_id in ["first", "later"] {
        runtime.runner_head_send_using(agent, json!({"send_id":send_id,"prompt":"Hello","auth":{"method":"apikey"}}), &port, &captured_describe()).await.unwrap();
        assert!(backend.calls.lock().unwrap().last().unwrap().1.get("auth").is_none());
    }
}

#[tokio::test]
async fn a_broca_send_waits_only_for_its_own_heads_refresh_lock() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let port = StandInRunner {
        store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(), refusal_once: Default::default(),
    };
    // Another head's plan refresh holds its lock for its whole composition,
    // which can take the launch preflight budget when a provider is slow.
    let other_head = crate::runner_head_refresh::head_lock("another-head").await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        runtime.runner_head_send_using(agent, json!({"send_id":"while-other-refreshes","prompt":"Hello"}), &port, &captured_describe()),
    )
    .await
    .expect("a send must not wait for another head's refresh")
    .unwrap();
    drop(other_head);
    // The head's own refresh still holds its sends back.
    let own_head = crate::runner_head_refresh::head_lock(agent).await;
    let describe = captured_describe();
    let send = runtime.runner_head_send_using(agent, json!({"send_id":"while-own-refreshes","prompt":"Hello"}), &port, &describe);
    tokio::pin!(send);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut send).await.is_err(),
        "a send must wait for its own head's refresh"
    );
    drop(own_head);
    tokio::time::timeout(std::time::Duration::from_secs(5), send).await.unwrap().unwrap();
}

#[tokio::test]
async fn broca_head_creating_send_is_ordinary_and_later_sends_keep_the_ordered_list() {
    // Broca's new storage refuses an ordered delivery list on the send that
    // creates a head (`not_served_on_new_storage`), so the first send drops it.
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let port = StandInRunner {
        store: backend.store.clone(),
        agent_id: agent_id.into(),
        calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(),
        refusal_once: Default::default(),
    };
    let ordered = |send_id: &str| {
        json!({"send_id": send_id, "prompt": "Hello", "delivery": ["steer", "idle_start"],
            "dedupe_key": "k", "expires_at_ms": 9_999_999_999_999_i64, "yield": true})
    };
    for send_id in ["first", "later"] {
        runtime
            .runner_head_send_using(agent_id, ordered(send_id), &port, &captured_describe())
            .await
            .unwrap();
    }
    let calls = backend.calls.lock().unwrap();
    let (first, later) = (&calls[0].1, &calls[1].1);
    assert!(first["plan"].is_object());
    assert_eq!(first["prompt"], "Hello");
    for member in ["delivery", "dedupe_key", "expires_at_ms", "template", "yield"] {
        assert!(first.get(member).is_none(), "creating send kept {member}");
    }
    assert_eq!(later["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(later["dedupe_key"], "k");
    assert_eq!(first["on_restart"], "resume");
    assert_eq!(later["on_restart"], "resume");
}

#[tokio::test]
async fn broca_head_cache_is_per_send_and_keeps_plan_identity() {
    for (provider, model, configured, keep_warm) in [
        ("anthropic", "claude-opus-5-5", None, Some("auto")),
        (
            "anthropic-platform-team",
            "claude-opus-5-5",
            None,
            Some("auto"),
        ),
        ("google", "antigravity-claude-opus-5-5", None, Some("auto")),
        ("anthropic", "claude-opus-5-5", Some("off"), Some("off")),
        ("openai", "gpt-6.1-sol", Some("off"), None),
    ] {
        let (runtime, backend, mut params, dir) = broca_fixture();
        if let Some(mode) = configured {
            crate::core_config::applied::fixtures::publish_process_project(dir.path(), json!({"cache":{"keep_warm":mode}}));
        }
        params["model"] = json!({"provider":provider, "model":model});
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        let agent_id = params["agent_id"].as_str().unwrap();
        let before = backend.store.runner_head_binding(agent_id).unwrap().unwrap();
        let port = StandInRunner {
            store: backend.store.clone(),
            agent_id: agent_id.into(),
            calls: backend.calls.clone(),
            fail_adopt_once: backend.fail_adopt_once.clone(),
            refusal_once: Default::default(),
        };
        for send_id in ["first", "later"] {
            runtime
                .runner_head_send_using(
                    agent_id,
                    json!({"send_id":send_id, "prompt":"Hello"}),
                    &port,
                    &captured_describe(),
                )
                .await
                .unwrap();
        }
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for (_, request) in calls.iter() {
            assert_eq!(
                request.get("cache"),
                keep_warm
                    .is_some()
                    .then_some(&json!({"role":"primary","ttl":"1h"})),
                "{provider}/{model} send {}",
                request["send_id"]
            );
            assert_eq!(
                request.get("keep_warm"),
                keep_warm.map(|mode| json!(mode)).as_ref(),
                "{provider}/{model} configured {configured:?} send {}",
                request["send_id"]
            );
        }
        assert_eq!(calls[0].1["plan"], before.plan);
        assert!(calls[1].1.get("plan").is_none());
        let after = backend.store.runner_head_binding(agent_id).unwrap().unwrap();
        assert_eq!(after.plan, before.plan);
        assert_eq!(after.plan_identity, before.plan_identity);
        assert_eq!(
            crate::fetch_plan::plan::plan_identity(&calls[0].1["plan"]).unwrap(),
            before.plan_identity
        );
    }
}

#[tokio::test]
async fn broca_head_creating_send_refuses_a_template_without_prompt_text() {
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let port = StandInRunner {
        store: backend.store.clone(),
        agent_id: agent_id.into(),
        calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(),
        refusal_once: Default::default(),
    };
    let error = runtime
        .runner_head_send_using(
            agent_id,
            json!({"send_id": "first", "delivery": ["idle_start"], "template": {"id": "t"}}),
            &port,
            &captured_describe(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_first_send_template");
    assert!(backend.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn broca_head_session_class_is_sent_only_when_advertised() {
    for advertised in [true, false] {
        let (runtime, mut backend, params, _dir) = broca_fixture();
        let mut describe = captured_describe();
        if !advertised {
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != "session_class");
        }
        backend.broca_describe = Some(describe.clone());
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        let agent_id = params["agent_id"].as_str().unwrap();
        let port = StandInRunner {
            store: backend.store.clone(),
            agent_id: agent_id.into(),
            calls: backend.calls.clone(),
            fail_adopt_once: backend.fail_adopt_once.clone(),
            refusal_once: Default::default(),
        };
        runtime
            .runner_head_send_using(
                agent_id,
                json!({"send_id":"first", "prompt":"Hello"}),
                &port,
                &describe,
            )
            .await
            .unwrap();
        let first = backend.calls.lock().unwrap()[0].1.clone();
        assert!(first["plan"].is_object());
        assert_eq!(
            first.get("session_class"),
            advertised.then_some(&json!("head"))
        );
        runtime
            .runner_head_send_using(
                agent_id,
                json!({"send_id":"later", "prompt":"Next"}),
                &port,
                &captured_describe(),
            )
            .await
            .unwrap();
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        // The later send was described with the class advertised, so it names
        // the class too: a session created without one adopts it there.
        assert_eq!(calls[1].1["session_class"], "head");
    }
}

#[tokio::test]
async fn thalamus_heads_never_send_broca_session_class_or_cache_fields() {
    for harness in [ResidenceHarness::OpenCode2, ResidenceHarness::ClaudeCode] {
        let (runtime, backend, mut params, _dir) = fixture(harness);
        params["harness"] = json!(harness.as_str());
        params["model"] = json!({"provider":"anthropic", "model":"claude-opus-5-5"});
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        let agent_id = params["agent_id"].as_str().unwrap();
        let port = StandInRunner {
            store: backend.store.clone(),
            agent_id: agent_id.into(),
            calls: backend.calls.clone(),
            fail_adopt_once: backend.fail_adopt_once.clone(),
            refusal_once: Default::default(),
        };
        for send_id in ["first", "later"] {
            runtime
                .runner_head_send_using(
                    agent_id,
                    json!({"send_id":send_id, "prompt":"Hello"}),
                    &port,
                    &captured_describe(),
                )
                .await
                .unwrap();
        }
        let calls = backend.calls.lock().unwrap();
        assert_eq!(
            calls.iter().filter(|(op, _)| op == OP_SESSION_SEND).count(),
            2
        );
        assert!(calls
            .iter()
            .all(|(_, request)| request.get("session_class").is_none()));
        for (_, request) in calls.iter() {
            assert!(request.get("cache").is_none(), "{request}");
            assert!(request.get("keep_warm").is_none(), "{request}");
        }
    }
}

#[tokio::test]
async fn message_marks_head_first_send_replay_and_inbox_notice_have_no_retry_metadata() {
    struct Wire {
        bodies: Mutex<Vec<Value>>,
        lose_first_reply: AtomicBool,
    }
    #[async_trait]
    impl RunnerHeadPort for Wire {
        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert!(request.get(crate::message_marks::ALTERNATE).is_none());
            let bytes = crate::message_marks::wire_body(method, request).unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert!(body["params"].get(crate::message_marks::ALTERNATE).is_none());
            self.bodies.lock().unwrap().push(body);
            if self.lose_first_reply.swap(false, Ordering::SeqCst) {
                Err(ErrorBody::new("runner_head_outcome_unknown", "reply lost"))
            } else {
                Ok(json!({"state":"active", "run_id":"marks-run"}))
            }
        }
    }
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    let wire = Wire {
        bodies: Default::default(),
        lose_first_reply: AtomicBool::new(true),
    };
    let mut describe = captured_describe();
    describe["capabilities"].as_array_mut().unwrap().extend([
        json!("message_marks"),
        json!("notice_keep"),
    ]);
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let mut item = crate::scenario::person_item(agent, "", "first-wake");
    item.family = "user_answer".into();
    item.delegated_source = "user_answer".into();
    item.notice.content = cortexkit_role_agent_inbox::post::Content::template(
        "user_answer.answer.v1",
        json!({"text":"The user answered: a"}).as_object().unwrap().clone(),
    );
    assert_eq!(item.notice.attention, cortexkit_role_agent_inbox::post::Attention::Wake);
    let request = crate::scenario::send(&item, "marks-first", &binding.harness, &binding.model).unwrap();
    assert_eq!(
        runtime
            .runner_head_send_using(agent, request.clone(), &wire, &describe)
            .await
            .unwrap_err()
            .code,
        "runner_head_outcome_unknown"
    );
    let recorded = backend.store.replay_typed_runner_head_first_send(&binding, "marks-first").unwrap().unwrap();
    assert_eq!(recorded["plan"], binding.plan);
    assert_eq!(recorded["on_restart"], "resume");
    for field in ["notice", "keep", "speaks_for", crate::message_marks::ALTERNATE] {
        assert!(recorded.get(field).is_none(), "found {field} on the creating send: {recorded}");
    }
    let mut replay = request.clone();
    replay["prompt"] = json!("Changed text must not replace the recorded wake");
    runtime
        .runner_head_send_using(agent, replay, &wire, &describe)
        .await
        .unwrap();
    let mut inbox_request = request;
    inbox_request["send_id"] = json!("marks-inbox");
    runtime
        .runner_head_send_using(agent, inbox_request, &wire, &describe)
        .await
        .unwrap();
    let bodies = wire.bodies.lock().unwrap();
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[0]["params"], recorded);
    assert_eq!(bodies[1]["params"], recorded);
    assert_eq!(bodies[2]["method"], OP_SESSION_SEND);
    assert_eq!(bodies[2]["params"]["send_id"], "marks-inbox");
    assert!(bodies[2]["params"].get("plan").is_none());
    assert_eq!(bodies[2]["params"]["notice"], true);
    assert_eq!(bodies[2]["params"]["keep"], true);
    assert_eq!(bodies[2]["params"]["on_restart"], "resume");
}

pub(super) async fn preflighted_broca_plan(
    request: &AdoptRequest,
    target: &RunnerHeadPlanTarget,
    calls: Arc<Mutex<Vec<(subc_protocol::BindIdentity, String)>>>,
) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
    use crate::fetch_plan::{plan, preflight, production};
    let mut port =
        production::SubcPreflightPort::new("unused").with_head_scope(target.head_scope.clone());
    let scope = target.head_scope.clone();
    port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
        calls.lock().unwrap().push((identity.clone(), name.into()));
        let selector = selector.unwrap();
        assert_eq!(selector.scope_ref, scope.scope_ref);
        assert_eq!(selector.scope_epoch, Some(scope.scope_epoch));
        assert_eq!(identity.session, scope.session_id);
        if !production::aft_admits_harness(&identity.harness) {
            return json!({"refused": "config_divergence"});
        }
        match name {
            "role.describe" => json!({"majors": [{"version": "tool-provider/v1",
                "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}],
                "implementation_version": "test", "capabilities": []}),
            "tool.catalog" => {
                let mut catalog = json!({"generation": "g", "catalog_digest": "aft-read",
                    "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]});
                if arguments.get("preset").is_none() {
                    catalog["presets"] = json!(["head", "worker", "reader"]);
                }
                catalog
            }
            _ => panic!("unexpected preflight operation: {name}"),
        }
    }));
    let preflighter = preflight::Preflighter::new(
        Arc::new(preflight::ManifestCache::new()),
        port,
        "machine-test",
    )
    .with_catalog_model(request.model.plan_model());
    let modules = [json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})];
    let mut spec = production::compose_session(
        "broca",
        &preflighter,
        &modules,
        &target.root,
        plan::SessionKind::Head,
        plan::head_persona_item(&request.model.plan_model()),
        crate::runner_head_runtime::runner_capabilities(&target.describe),
        false,
    )
    .await
    .map_err(|error| ErrorBody::new("runner_head_plan_unavailable", error.to_string()))?;
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&modules);
    let core = spec.system_text_items.iter_mut().find(|item| prefrontal_core::is_self(&item.provider)).unwrap();
    core.params.insert(crate::forwarding_provider::system_text::OPTIONS_PARAM.into(), json!({}));
    crate::runner_head_tools::use_runner_head_tools(&mut spec, &modules, &served, false)
        .map_err(|error| ErrorBody::new("runner_head_plan_unavailable", error.to_string()))?;
    let mut plan = plan::check_broca_forwarding(&spec)
        .and_then(|()| plan::build_plan(&spec))
        .map_err(|error| ErrorBody::new(error.code(), error.to_string()))?;
    select_plan_model(&mut plan, &target.describe, &request.model)?;
    Ok(plan)
}

#[tokio::test]
async fn broca_runner_head_start_preflights_aft_with_its_closed_harness_vocabulary() {
    let (runtime, mut backend, mut params, _dir) = broca_fixture();
    let calls = Arc::new(Mutex::new(Vec::new()));
    backend.aft_calls = Some(calls.clone());
    params["model"] = json!({"provider":"anthropic","model":"claude-opus-5-5","variant":"high"});
    let started = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let binding = backend
        .store
        .runner_head_binding(params["agent_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(binding.harness, "broca");
    assert_eq!(binding.native_session, started["session"].as_str().unwrap());
    let scope = backend
        .store
        .resolve_head_scope(&binding.native_session)
        .unwrap();
    assert_eq!(scope.harness, "broca");
    let calls = calls.lock().unwrap();
    assert!(calls.iter().any(|(_, name)| name == "tool.catalog"));
    assert!(calls.iter().any(|(_, name)| name == "role.describe"));
    for (identity, _) in calls.iter() {
        assert_eq!(identity.harness, "runner");
        assert_eq!(identity.session, binding.native_session);
        assert!(serde_json::to_value(identity).unwrap().get("project_root").is_none());
    }
    assert!(binding.plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|provider| provider["provider"] == "aft" && provider["tools"][0]["name"] == "read"));
    println!("{}", serde_json::to_string_pretty(&binding.plan).unwrap());
}

#[tokio::test]
async fn broca_start_binds_without_opening_or_observing_a_session_and_repeats_replay() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let started = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    assert_eq!(started["session"], format!("alfonso:head:{agent_id}"));
    assert_eq!(started["awaiting_first_send"], true);
    let agent = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let residence = agent.residence.unwrap();
    assert_eq!(residence.harness, ResidenceHarness::Broca);
    assert_eq!(
        serde_json::from_str::<Value>(&residence.address_json).unwrap(),
        json!({"session": started["session"], "project_root": params["project_root"]})
    );
    let binding = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(binding.runner_module, "broca");
    assert!(binding.host_started_at_ms.is_none());
    assert!(binding.adopted_at_ms.is_none());
    assert!(backend
        .store
        .live_runner_head_bindings()
        .unwrap()
        .is_empty());
    assert!(backend
        .store
        .live_runner_head_subscription_bindings()
        .unwrap()
        .is_empty());
    assert!(backend.calls.lock().unwrap().is_empty());
    assert_eq!(backend.syncs.load(Ordering::SeqCst), 1);
    let replay = runtime.runner_head_start_using(params, &backend).await.unwrap();
    assert_eq!(replay, started);
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 1);
    assert!(backend.calls.lock().unwrap().is_empty());
}

/// Broca keeps refusing the name of a session that moved to another computer.
#[tokio::test]
async fn a_broca_head_that_left_once_starts_under_another_session_name() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let agent_id = params["agent_id"].as_str().unwrap();
    backend.store.with_board_write_for_test(|conn| {
        conn.execute(
            "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('left',?1,'[]','exported',1)",
            [agent_id],
        )?;
        conn.execute("INSERT INTO agent_move_release VALUES('left',0,0)", [])
    }).unwrap();
    let started = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    assert_eq!(started["session"], format!("alfonso:head:{agent_id}:after:left"));
    assert_eq!(runtime.runner_head_start_using(params.clone(), &backend).await.unwrap(), started);
    assert!(backend.store.runner_head_binding(agent_id).unwrap().unwrap().is_pending_broca_start());
}

#[test]
fn broca_heads_use_the_measured_broca_compaction_pair() {
    use crate::fetch_plan::plan::head_compaction_benchmarks;
    assert!(head_compaction_benchmarks("broca").contains(&("broca", "magic-context")));
    // A harness hosted without its own benchmark gets no compaction pair.
    assert!(head_compaction_benchmarks("codex").is_empty());
}

#[tokio::test]
async fn broca_partial_start_reuses_the_session_and_saved_plan() {
    let (runtime, backend, params, _dir) = broca_fixture();
    backend.fail_sync_once.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap_err()
            .code,
        "runner_head_not_sent"
    );
    let agent_id = params["agent_id"].as_str().unwrap();
    let first = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    let residence = backend
        .store
        .get_agent_row(agent_id)
        .unwrap()
        .unwrap()
        .residence;
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 1);
    let retried = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(first.native_session, retried.native_session);
    assert_eq!(first.plan, retried.plan);
    assert_eq!(
        residence,
        backend
            .store
            .get_agent_row(agent_id)
            .unwrap()
            .unwrap()
            .residence
    );
}

#[tokio::test]
async fn broca_runner_head_fresh_session_moves_scope_and_never_sends_to_the_old_session() {
    struct SessionPort {
        session: String,
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    }
    #[async_trait]
    impl RunnerHeadPort for SessionPort {
        fn session_identity(&self) -> Option<(&str, &str)> {
            Some(("broca", &self.session))
        }
        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, OP_SESSION_SEND);
            self.calls
                .lock()
                .unwrap()
                .push((self.session.clone(), request));
            Ok(json!({"state":"active", "run_id":"run-fresh"}))
        }
    }
    let (runtime, backend, params, _dir) = broca_fixture();
    let first = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let before = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let old_scope = backend
        .store
        .resolve_head_scope(first["session"].as_str().unwrap())
        .unwrap();
    let calls = Arc::new(Mutex::new(vec![]));
    let old_port = SessionPort {
        session: first["session"].as_str().unwrap().into(),
        calls: calls.clone(),
    };
    runtime
        .runner_head_send_using(
            agent_id,
            json!({"send_id":"old-send", "prompt":"before"}),
            &old_port,
            &captured_describe(),
        )
        .await
        .unwrap();
    let now = crate::clock::now_ms();
    backend
        .store
        .inbox_dnd_set(
            &prefrontal_core_store::inbox::DndLayerKey::MoveHold(agent_id.into()),
            now + 60_000,
            now,
        )
        .unwrap()
        .unwrap();
    let epoch = before.residence.as_ref().unwrap().epoch;
    let fresh = runtime
        .runner_head_fresh_session_using(
            json!({"agent_id":agent_id, "expected_residence_epoch":epoch}),
            &backend,
        )
        .await
        .unwrap();
    assert_eq!(
        fresh["session"],
        format!("alfonso:head:{agent_id}:{}", epoch + 1)
    );
    assert_ne!(fresh["session"], first["session"]);
    assert_eq!(fresh["residence_epoch"], epoch + 1);
    let after = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    assert_eq!(after.agent_id, before.agent_id);
    assert_eq!(after.project_id, before.project_id);
    assert_eq!(after.residence.as_ref().unwrap().epoch, epoch + 1);
    assert!(backend.store.resolve_head_scope(&old_port.session).is_err());
    let new_scope = backend
        .store
        .resolve_head_scope(fresh["session"].as_str().unwrap())
        .unwrap();
    assert_eq!(new_scope.scope_ref, old_scope.scope_ref);
    assert!(new_scope.scope_epoch > old_scope.scope_epoch);
    assert!(backend
        .store
        .live_runner_head_subscription_bindings()
        .unwrap()
        .is_empty());
    assert_eq!(
        runtime
            .runner_head_send_using(
                agent_id,
                json!({"send_id":"stale-send", "prompt":"stale"}),
                &old_port,
                &captured_describe()
            )
            .await
            .unwrap_err()
            .code,
        "runner_head_residence_changed"
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
    let started = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    assert_eq!(started["session"], fresh["session"]);
    assert_eq!(started["awaiting_first_send"], true);
    assert_eq!(
        runtime
            .runner_head_send_using(
                agent_id,
                json!({"send_id":"stale-route", "prompt":"stale"}),
                &old_port,
                &captured_describe()
            )
            .await
            .unwrap_err()
            .code,
        "runner_head_residence_changed"
    );
    let new_port = SessionPort {
        session: started["session"].as_str().unwrap().into(),
        calls: calls.clone(),
    };
    runtime
        .runner_head_send_using(
            agent_id,
            json!({"send_id":"new-send", "prompt":"handover"}),
            &new_port,
            &captured_describe(),
        )
        .await
        .unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1["session_class"], "head");
    assert_eq!(calls[1].0, new_port.session);
    assert!(calls[1].1["plan"].is_object());
    assert_eq!(calls[1].1["session_class"], "head");
    assert_eq!(
        backend
            .store
            .live_runner_head_subscription_bindings()
            .unwrap()[0]
            .native_session,
        new_port.session
    );
    drop(calls);
    assert_eq!(
        runtime
            .runner_head_fresh_session_using(
                json!({"agent_id":agent_id, "expected_residence_epoch":epoch}),
                &backend
            )
            .await
            .unwrap_err()
            .code,
        "runner_head_residence_changed"
    );
    let second = runtime
        .runner_head_fresh_session_using(
            json!({"agent_id":agent_id, "expected_residence_epoch":epoch + 1}),
            &backend,
        )
        .await
        .unwrap();
    assert_eq!(
        second["session"],
        format!("alfonso:head:{agent_id}:{}", epoch + 2)
    );
    assert_ne!(second["session"], fresh["session"]);
}

#[tokio::test]
async fn broca_runner_head_fresh_session_requires_move_hold_and_replaces_an_unsent_binding() {
    use prefrontal_core_store::inbox::DndLayerKey;
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let before = backend
        .store
        .get_agent_row(agent_id)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let request = json!({"agent_id":agent_id, "expected_residence_epoch":before.epoch});
    let now = crate::clock::now_ms();
    for user_hold in [false, true] {
        if user_hold {
            backend
                .store
                .inbox_dnd_set(&DndLayerKey::UserAgent(agent_id.into()), now + 60_000, now)
                .unwrap()
                .unwrap();
        }
        assert_eq!(
            runtime
                .runner_head_fresh_session_using(request.clone(), &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_move_hold_required"
        );
        assert_eq!(
            backend
                .store
                .get_agent_row(agent_id)
                .unwrap()
                .unwrap()
                .residence
                .as_ref(),
            Some(&before)
        );
    }
    backend
        .store
        .inbox_dnd_set(&DndLayerKey::MoveHold(agent_id.into()), now + 60_000, now)
        .unwrap()
        .unwrap();
    let mut destination = before.clone();
    destination.epoch += 1;
    destination.address_json = json!({"session":"expired-hold-destination"}).to_string();
    assert!(matches!(
        backend
            .store
            .set_held_runner_head_residence(agent_id, &before, &destination, now + 60_000),
        Err(prefrontal_core_store::agent_registry::AgentRegistryError::MoveHoldMissing)
    ));
    assert_eq!(
        backend
            .store
            .get_agent_row(agent_id)
            .unwrap()
            .unwrap()
            .residence
            .as_ref(),
        Some(&before)
    );
    let fresh = runtime
        .runner_head_fresh_session_using(request, &backend)
        .await
        .unwrap();
    let started = runtime
        .runner_head_start_using(params, &backend)
        .await
        .unwrap();
    assert_eq!(started["session"], fresh["session"]);
    assert_eq!(started["awaiting_first_send"], true);
    assert!(backend.calls.lock().unwrap().is_empty());
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn broca_moved_head_adopt_refuses_instead_of_importing_or_starting() {
    let (runtime, backend, params, _dir) = broca_fixture();
    let agent_id = params["agent_id"].as_str().unwrap();
    let agent = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let destination = AgentResidence {
        machine_id: agent.residence.as_ref().unwrap().machine_id.clone(),
        harness: ResidenceHarness::Broca,
        address_json: json!({"session":format!("alfonso:head:{agent_id}"), "project_root":params["project_root"]}).to_string(),
        epoch: agent.residence.as_ref().unwrap().epoch + 1, state: ResidenceState::Live,
    };
    backend
        .store
        .set_runner_head_residence(agent_id, agent.residence.as_ref(), &destination, 5)
        .unwrap();
    let error = runtime
        .runner_head_adopt_using(
            json!({"agent_id":agent_id,
        "runner_module":"broca", "project_root":params["project_root"], "model":model()}),
            &backend,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_broca_import_unavailable");
    assert!(error.message.contains("runner_head.import_history"), "{}", error.message);
    assert!(backend.calls.lock().unwrap().is_empty());
    let binding = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(binding.native_session, format!("alfonso:head:{agent_id}"));
    assert!(binding.adopted_at_ms.is_none());
    assert_eq!(
        backend
            .store
            .get_agent_row(agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap(),
        destination
    );
}

#[test]
fn broca_missing_and_unreadable_descriptions_have_typed_refusals() {
    use crate::runner_head_runtime::check_runner_head_describe;
    let missing =
        check_runner_head_describe("broca", Err(ErrorBody::new("module_unavailable", "gone")))
            .unwrap_err();
    assert_eq!(missing.code, "runner_head_broca_describe_unavailable");
    let mut malformed = captured_describe();
    malformed["majors"] = json!("unreadable");
    let unreadable = check_runner_head_describe("broca", Ok(malformed)).unwrap_err();
    assert_eq!(unreadable.code, "runner_head_broca_describe_invalid");
    assert!(
        missing.message.starts_with("Broca didn't answer"),
        "{}",
        missing.message
    );
    assert!(
        unreadable.message.contains("runner contract"),
        "{}",
        unreadable.message
    );
}

#[tokio::test]
async fn broca_missing_features_or_operations_refuse_before_any_send() {
    for absent in [
        "plans",
        "head_selection",
        "transcript_reads",
        "host_history",
        "history_display",
        "live_events",
        "run_ops",
        "session_change",
        "delivery_order",
        "sender_succession",
        "session.send",
    ] {
        let (runtime, mut backend, params, _dir) = broca_fixture();
        let description = backend.broca_describe.as_mut().unwrap();
        if absent == "session.send" {
            description["majors"][0]["ops"]
                .as_array_mut()
                .unwrap()
                .retain(|op| op != absent);
        } else {
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != absent);
        }
        let error = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap_err();
        assert_eq!(
            error.code, "runner_head_broca_features_unadvertised",
            "{absent}"
        );
        assert!(
            error.message.contains("wasn't started"),
            "{}",
            error.message
        );
        assert!(backend.calls.lock().unwrap().is_empty());
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn broca_refused_first_inbox_send_allows_a_new_plan_bearing_send() {
    assert_refused_first_inbox_send(
        ErrorBody::new("invalid_params", "Sample fake Broca plan refusal")
            .with_detail(json!({"field":"plan.tool_items[0].params.model.id"})),
    ).await;
}

#[tokio::test]
async fn open_transient_1113_runner_head_runtime_and_inbox_backoff() {
    use crate::broca_open_transient_samples::{refusal, SEND};
    for pair in SEND {
        for bytes in [pair.before, pair.after] {
            assert_refused_first_inbox_send(refusal(bytes)).await;
        }
    }
}

/// Final and transient codes retain the inbox's ordinary unsent backoff.
#[tokio::test]
async fn broca_samples_runner_head_inbox_converting_codes_keep_unsent_backoff() {
    for sample in crate::broca_refusal_samples::CONVERTING {
        assert_refused_first_inbox_send(serde_json::from_slice(sample.bytes).unwrap()).await;
    }
}

#[tokio::test]
async fn broca_samples_runner_head_inbox_account_retry_time() {
    let bytes = crate::broca_refusal_samples::CONCURRENCY.bytes;
    assert_refused_first_inbox_send_at(serde_json::from_slice(bytes).unwrap(), Some((1_794_700_000_000, 1_794_700_030_000))).await;
    // A reset is authoritative even if a shorter relative hint accompanies it.
    assert_refused_first_inbox_send_at(serde_json::from_slice(bytes).unwrap(), Some((1_794_699_970_000, 1_794_700_030_000))).await;
    let mut no_reset = crate::broca_refusal_samples::CONCURRENCY.body();
    no_reset["detail"].as_object_mut().unwrap().remove("resets_at_ms");
    no_reset["detail"]["routing_detail"].as_object_mut().unwrap().remove("reset_at_ms");
    assert_refused_first_inbox_send_at(serde_json::from_value(no_reset).unwrap(), Some((1_794_700_000_000, 1_794_700_030_000))).await;
    let mut no_hint = crate::broca_refusal_samples::CONCURRENCY.body();
    no_hint["detail"] = json!({});
    assert_refused_first_inbox_send_at(serde_json::from_value(no_hint).unwrap(), Some((1_794_700_000_000, 1_794_700_005_000))).await;
    for code in ["transient", "session_unconverted"] {
        let mut not_account = crate::broca_refusal_samples::CONCURRENCY.body();
        not_account["code"] = json!(code);
        assert_refused_first_inbox_send_at(serde_json::from_value(not_account).unwrap(), Some((1_794_700_000_000, 1_794_700_005_000))).await;
    }
    // A capacity reset in the past does not prove a slot is free. Recheck after
    // 15 seconds, and don't wait more than 15 minutes for a future reset.
    assert_refused_first_inbox_send_at(serde_json::from_slice(bytes).unwrap(), Some((1_794_700_030_001, 1_794_700_045_001))).await;
    let now = 1_794_700_030_000 - 172_800_000;
    assert_refused_first_inbox_send_at(serde_json::from_slice(bytes).unwrap(), Some((now, now + 15 * 60_000))).await;
}

#[tokio::test]
async fn broca_samples_scenario_send_returns_refusal_without_retry() {
    struct Refuse {
        body: ErrorBody,
        calls: Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl RunnerHeadPort for Refuse {
        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, OP_SESSION_SEND);
            self.calls.lock().unwrap().push(request);
            Err(self.body.clone())
        }
    }
    for sample in crate::broca_refusal_samples::CONVERTING {
        let (runtime, backend, params, _dir) = broca_probe_fixture();
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        let agent = params["agent_id"].as_str().unwrap();
        let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
        let item = crate::scenario::person_item(agent, "Check the probe", "scenario:sample");
        let mut send = crate::scenario::send(&item, "scenario:sample", &binding.harness,
            crate::inbox::runner_head::send_model(&binding)).unwrap();
        send["_core_scenario_session"] = json!(binding.native_session);
        let port = Refuse { body: serde_json::from_slice(sample.bytes).unwrap(), calls: Default::default() };
        let error = runtime.runner_head_send_using(agent, send, &port, &captured_describe()).await.unwrap_err();
        assert_eq!(serde_json::to_value(error).unwrap(), sample.body(), "{}", sample.name);
        assert_eq!(port.calls.lock().unwrap().len(), 1);
    }
}

#[path = "runner_head_broca_pending_start_tests.rs"]
mod pending_start;

use crate::inbox::runner_head::RunnerHeadAdapter;
use prefrontal_core_store::inbox::*;

async fn deliver_first_inbox_attempt(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    adapter: &RunnerHeadAdapter,
    claim: &InboxClaim,
) -> InboxAttempt {
    use crate::inbox::scheduler::InboxAdapter;

    let reply = store.inbox_claim(claim).unwrap();
    let ClaimReply::Claimed(claimed) = reply else {
        panic!("the pending inbox item should be claimable at {}: {reply:?}", claim.now_ms);
    };
    let bytes = b"Hello from the inbox";
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: claimed.attempt.attempt_id.clone(),
                members: claimed
                    .items
                    .iter()
                    .map(|item| RenderedMember {
                        item_id: item.item_id.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    })
                    .collect(),
                bytes: bytes.to_vec(),
                bytes_hash: "first-send-test".into(),
                wire_request: adapter.wire_request(&claimed.attempt, bytes),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: claim.now_ms,
            })
            .unwrap(),
        BytesReply::Ready
    );
    let id = &claimed.attempt.attempt_id;
    assert!(store.inbox_mark_sending(id, claim.now_ms).unwrap());
    adapter.send(&store.inbox_attempt(id).unwrap().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let attempt = store.inbox_attempt(id).unwrap().unwrap();
            if attempt.phase == AttemptPhase::Settled {
                return attempt;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

async fn assert_refused_first_inbox_send(refusal: ErrorBody) {
    assert_refused_first_inbox_send_at(refusal, None).await;
}

async fn assert_refused_first_inbox_send_at(refusal: ErrorBody, account_clock: Option<(i64, i64)>) {
    use crate::inbox::runner_head::{RunnerHeadAdapter, RunnerHeadSender};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use cortexkit_role_agent_inbox::read::ItemState;
    use prefrontal_core_store::inbox::*;

    struct RefuseFirstBroca {
        runtime: Arc<crate::manager_runtime::ManagerRuntime>,
        calls: Mutex<Vec<Value>>,
        refusal: ErrorBody,
    }

    #[async_trait]
    impl RunnerHeadPort for RefuseFirstBroca {
        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, OP_SESSION_SEND);
            assert!(request["plan"].is_object());
            let mut calls = self.calls.lock().unwrap();
            calls.push(request);
            if calls.len() == 1 {
                Err(self.refusal.clone())
            } else {
                Ok(json!({"state":"active", "run_id":"run-after-refusal"}))
            }
        }
    }

    #[async_trait]
    impl RunnerHeadSender for RefuseFirstBroca {
        async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody> {
            let reply = self.runtime
                .runner_head_send_using(agent_id, request, self, &captured_describe())
                .await;
            if let Err(error) = &reply {
                assert_eq!(serde_json::to_value(error).unwrap(), serde_json::to_value(&self.refusal).unwrap());
            }
            reply
        }
    }

    let (runtime, backend, params, _dir) = broca_fixture();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let port = Arc::new(RefuseFirstBroca {
        runtime: Arc::new(runtime),
        calls: Mutex::new(vec![]),
        refusal,
    });
    let now = account_clock.map_or_else(crate::clock::now_ms, |(now, _)| now);
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
    let adapter = RunnerHeadAdapter::new(backend.store.clone(), port.clone()).with_receipt_clock(clock.clone());
    let target = InboxTarget::Head(agent_id.into());
    let item_id = backend
        .store
        .inbox_insert(
            &InboxContext::core("first-send-test", Attention::Wake),
            &target,
            &Notice::new(
                "first-send",
                Content::text("Hello from the inbox"),
                Attention::Wake,
            ),
            &[],
            now - 60_000,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let mut claim = InboxClaim {
        target,
        candidate_ids: vec![item_id.clone()],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: backend
            .store
            .get_agent_row(agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .epoch,
        observation: ActivityObservation {
            boot_id: "first-send-test".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: now,
    };
    let first = deliver_first_inbox_attempt(&backend.store, &adapter, &claim).await;
    // Inspect the persisted state without canceling the pending retry by pull.
    let item = backend.store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(item.state, ItemState::Pending);
    assert_eq!(
        backend.store.inbox_claim(&claim).unwrap(),
        ClaimReply::NothingClaimable
    );
    assert!(backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_none());
    assert!(
        saved_first_send(&backend.store, agent_id).unwrap().awaited_identity.is_some()
    );

    if let Some((_, due)) = account_clock {
        assert_eq!(backend.store.inbox_scheduler_next_action_at(now).unwrap(), Some(due));
        claim.now_ms = due - 1;
        assert_eq!(backend.store.inbox_claim(&claim).unwrap(), ClaimReply::NothingClaimable, "no resend before the account retry time");
        assert_eq!(port.calls.lock().unwrap().len(), 1);
    }
    claim.now_ms = account_clock.map_or_else(|| crate::clock::now_ms() + 5_000, |(_, due)| due);
    clock.store(claim.now_ms, std::sync::atomic::Ordering::Relaxed);
    let second = deliver_first_inbox_attempt(&backend.store, &adapter, &claim).await;
    assert_ne!(first.send_id, second.send_id);
    let InboxReadOutcome::Read { item, .. } = backend
        .store
        .inbox_read_item(agent_id, &item_id, claim.now_ms)
        .unwrap()
    else {
        panic!("the inbox item should remain readable");
    };
    assert_eq!(item.state, ItemState::Landed);
    let binding = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    assert!(binding.adopted_at_ms.is_some());
    let calls = port.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["send_id"], first.send_id);
    assert_eq!(calls[1]["send_id"], second.send_id);
    assert_eq!(calls[0]["plan"], binding.plan);
    assert_eq!(calls[1]["plan"], binding.plan);
    let state = saved_first_send(&backend.store, agent_id).unwrap();
    assert!(state.awaited_identity.is_none());
    assert_eq!(state.send_id.as_deref(), Some(second.send_id.as_str()));
}

#[tokio::test]
async fn restart_pause_completes_runner_head_onboarding_with_or_without_a_receipt() {
    use prefrontal_base::runner_restart_resume_samples as samples;

    struct RestartPort {
        requests: Mutex<Vec<Value>>,
        reply: Value,
    }

    #[async_trait]
    impl RunnerHeadPort for RestartPort {
        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, OP_SESSION_SEND);
            let mut requests = self.requests.lock().unwrap();
            requests.push(request);
            match requests.len() {
                1 => Err(ErrorBody::new("runner_head_outcome_unknown", "reply lost")),
                2 => Ok(self.reply.clone()),
                _ => panic!("the paused receipt must not trigger another send"),
            }
        }
    }

    for (reply, run_id, _) in samples::send_cases() {
        let (runtime, backend, params, _dir) = broca_fixture();
        let started = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        assert_eq!(started["awaiting_first_send"], true);
        let agent_id = params["agent_id"].as_str().unwrap();
        let request = json!({"send_id":"repeated-send", "prompt":"Hello", "model":model()});
        let port = RestartPort { requests: Mutex::default(), reply };
        let describe = captured_describe();
        assert_eq!(
            runtime.runner_head_send_using(agent_id, request.clone(), &port, &describe)
                .await.unwrap_err().code,
            "runner_head_outcome_unknown"
        );
        let reply = runtime.runner_head_send_using(agent_id, request, &port, &describe).await.unwrap();
        assert_eq!(reply["run_id"], run_id);
        let binding = backend.store.runner_head_binding(agent_id).unwrap().unwrap();
        assert!(!saved_first_send(&backend.store, agent_id).unwrap().is_awaiting(&binding));
        assert!(binding.adopted_at_ms.is_some());
        let requests = port.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
    }
}

#[tokio::test]
async fn broca_first_send_installs_the_saved_plan_only_after_acceptance_and_replays_exactly() {
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    let agent_id = params["agent_id"].as_str().unwrap();
    let port = StandInRunner {
        store: backend.store.clone(),
        agent_id: agent_id.into(),
        calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(),
        refusal_once: Default::default(),
    };
    let send = json!({"send_id":"first-core-send", "prompt":"Hello", "model":model()});
    backend.fail_adopt_once.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime
            .runner_head_send_using(agent_id, send.clone(), &port, &captured_describe())
            .await
            .unwrap_err()
            .code,
        "runner_head_outcome_unknown"
    );
    assert!(backend
        .store
        .live_runner_head_bindings()
        .unwrap()
        .is_empty());
    assert!(backend
        .store
        .live_runner_head_subscription_bindings()
        .unwrap()
        .is_empty());
    let pending = saved_first_send(&backend.store, agent_id).unwrap();
    assert_eq!(pending.send_id.as_deref(), send["send_id"].as_str());
    struct NoDispatch;
    #[async_trait]
    impl RunnerHeadPort for NoDispatch {
        async fn call(&self, _: &str, _: Value) -> Result<Value, ErrorBody> {
            Err(ErrorBody::new("runner_head_not_sent", "route unavailable"))
        }
    }
    let refusal = runtime.runner_head_send_using(agent_id, send.clone(), &NoDispatch, &captured_describe()).await.unwrap_err();
    assert_eq!(refusal.code, "runner_head_outcome_unknown");
    let mut replacement = params.clone();
    replacement["model"]["variant"] = json!("low");
    let refusal = runtime.runner_head_start_using(replacement, &backend).await.unwrap_err();
    assert_eq!(refusal.code, "runner_head_first_send_pending");
    assert!(refusal.message.contains("hasn't confirmed whether this head's first message arrived"));
    let replay = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    assert_eq!(replay["plan_identity"].as_str(), pending.awaited_identity.as_deref());
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime
            .runner_head_send_using(
                agent_id,
                json!({"send_id":"different", "prompt":"Other"}),
                &port,
                &captured_describe()
            )
            .await
            .unwrap_err()
            .code,
        "runner_head_first_send_pending"
    );
    assert_eq!(backend.calls.lock().unwrap().len(), 1);
    assert_eq!(
        saved_first_send(&backend.store, agent_id).unwrap(),
        pending
    );
    runtime
        .runner_head_send_using(
            agent_id,
            json!({"send_id":send["send_id"], "prompt":"Retry with changed bytes"}),
            &port,
            &captured_describe(),
        )
        .await
        .unwrap();
    let binding = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    assert!(binding.host_started_at_ms.is_some());
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(backend.store.live_runner_head_bindings().unwrap().len(), 1);
    assert_eq!(
        backend
            .store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .len(),
        1
    );
    runtime
        .runner_head_send_using(agent_id, send, &port, &captured_describe())
        .await
        .unwrap();
    let calls = backend.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|(method, _)| method == OP_SESSION_SEND));
    assert_eq!(calls[0], calls[1]);
    assert_eq!(calls[1], calls[2]);
    assert_eq!(calls[0].1["plan"], binding.plan);
    assert_eq!(calls[0].1["session_class"], "head");
    runtime
        .runner_head_send_using(
            agent_id,
            json!({"send_id":"later", "prompt":"Next"}),
            &port,
            &captured_describe(),
        )
        .await
        .unwrap();
    assert!(backend.calls.lock().unwrap()[3].1.get("plan").is_none());
    assert_eq!(backend.calls.lock().unwrap()[3].1["session_class"], "head");
}

#[tokio::test]
async fn final_unknown_send_releases_the_fonso_first_send_gate_without_applying_the_plan() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR;
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    let port = StandInRunner {
        store: backend.store.clone(),
        agent_id: agent.into(),
        calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(),
        refusal_once: Arc::new(Mutex::new(Some((OP_SESSION_SEND, subc_client_rs::CallError::Module(
            serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap(),
        ))))),
    };
    let first = json!({"send_id":"first","prompt":"may already be there"});
    for _ in 0..2 {
        let error = runtime.runner_head_send_using(agent, first.clone(), &port, &captured_describe()).await.unwrap_err();
        assert_eq!(error.code, "outcome_unknown");
    }
    assert_eq!(backend.calls.lock().unwrap().len(), 1);
    let pending = backend.store.runner_head_binding(agent).unwrap().unwrap();
    assert!(pending.adopted_at_ms.is_none());
    // Broca accepts the same plan on an existing session without applying it twice.
    runtime.runner_head_send_using(agent, json!({"send_id":"second","prompt":"different"}), &port, &captured_describe()).await.unwrap();
    let calls = backend.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1["plan"], calls[0].1["plan"]);
    assert_eq!(calls[1].1["send_id"], "second");
    assert!(backend.store.runner_head_binding(agent).unwrap().unwrap().adopted_at_ms.is_some());
}

#[tokio::test]
async fn an_exact_first_send_repeat_refused_for_its_unnamed_model_keeps_its_id() {
    let (runtime, backend, params, _dir) = broca_fixture();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    let refuse = |body: &str| subc_client_rs::CallError::Module(serde_json::from_str(body).unwrap());
    let model = include_str!("../../../../../../test-vectors/broca-creating-repeat-0297/1-session.send.error.json");
    let prompt = include_str!("../../../../../../test-vectors/broca-llm-runner-0811-v1/core-after/session.send.refused.json");
    let port = StandInRunner {
        store: backend.store.clone(),
        agent_id: agent.into(),
        calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(),
        refusal_once: Arc::new(Mutex::new(None)),
    };
    let first = json!({"send_id":"first","prompt":"may already be there"});
    for (refusal, code, kept) in [
        (subc_client_rs::CallError::OutcomeUnknown("the answer was lost".into()),
            "runner_head_outcome_unknown", Some("first")),
        (refuse(model), "runner_head_outcome_unknown", Some("first")),
        (refuse(prompt), "send_id_reuse", None),
    ] {
        *port.refusal_once.lock().unwrap() = Some((OP_SESSION_SEND, refusal));
        let error = runtime.runner_head_send_using(agent, first.clone(), &port, &captured_describe()).await.unwrap_err();
        assert_eq!(error.code, code);
        let saved = saved_first_send(&backend.store, agent).and_then(|first| first.send_id);
        assert_eq!(saved.as_deref(), kept);
    }
    let calls = backend.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1].1, calls[0].1);
}

#[tokio::test]
async fn plan_stale_broca_first_send_replaces_the_saved_plan_and_recomposes_once() {
    use crate::fetch_plan::{plan::FetchPlan, step_transform::tests::ChangingDeclaration};
    use prefrontal_core_store::runner_head::RunnerHeadBinding;

    struct TransformRunner<'a> {
        backend: &'a Backend,
        agent: &'a str,
        provider: Arc<ChangingDeclaration>,
        sent: Mutex<Vec<Value>>,
        recompositions: AtomicUsize,
        refuse_replacement: bool,
    }

    #[async_trait]
    impl RunnerHeadPort for TransformRunner<'_> {
        async fn recompose_plan(&self, binding: &RunnerHeadBinding, _: &Value, refresh: bool) -> Result<Option<FetchPlan>, ErrorBody> {
            assert!(!refresh);
            self.recompositions.fetch_add(1, Ordering::SeqCst);
            let mut plan = self.provider.compose().await;
            select_plan_model(&mut plan, &captured_describe(), &binding_model(binding)?)?;
            Ok(Some(plan))
        }

        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, OP_SESSION_SEND);
            let binding = self.backend.store.runner_head_binding(self.agent).unwrap().unwrap();
            let state = saved_first_send(&self.backend.store, self.agent).unwrap();
            let replay = self.backend.store.replay_typed_runner_head_first_send(&binding, request["send_id"].as_str().unwrap()).unwrap().unwrap();
            assert_eq!(binding.plan, request["plan"]);
            assert!(state.is_awaiting(&binding));
            assert_eq!(replay["plan"], request["plan"]);
            let mut sent = self.sent.lock().unwrap();
            sent.push(request.clone());
            if sent.len() == 1 {
                return Err(ErrorBody::new("runner_head_outcome_unknown", "lost first send"));
            }
            if sent.len() == 3 && self.refuse_replacement {
                self.provider.drop_hook();
            }
            self.provider.check(&request["plan"])?;
            if sent.len() == 3 {
                assert_eq!(replay, request);
                return Err(ErrorBody::new("runner_head_outcome_unknown", "lost replacement send"));
            }
            Ok(json!({"state":"active", "run_id":"run-first"}))
        }
    }

    for refuse_replacement in [false, true] {
        let (runtime, mut backend, params, _dir) = broca_fixture();
        let provider = Arc::new(ChangingDeclaration::new());
        backend.changing_transform = Some(provider.clone());
        let start = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        let agent = params["agent_id"].as_str().unwrap();
        let port = TransformRunner {
            backend: &backend,
            agent,
            provider: provider.clone(),
            sent: Mutex::default(),
            recompositions: AtomicUsize::default(),
            refuse_replacement,
        };
        let send = json!({"send_id":"first-transform", "prompt":"Hello", "model":model()});
        let describe = captured_describe();
        let first = runtime.runner_head_send_using(agent, send.clone(), &port, &describe).await.unwrap_err();
        assert_eq!(first.code, "runner_head_outcome_unknown");
        provider.drop_prepend();
        let second = runtime.runner_head_send_using(agent, send.clone(), &port, &describe).await.unwrap_err();
        assert_eq!(port.recompositions.load(Ordering::SeqCst), 1);
        assert_eq!(port.sent.lock().unwrap().len(), 3);
        let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
        assert_ne!(start["plan_identity"], binding.plan_identity);
        assert!(binding.adopted_at_ms.is_none());
        if refuse_replacement {
            assert_eq!(second.code, "plan_stale");
            assert_eq!(second.detail.unwrap()["differences"][0]["kind"], "subscription_missing");
            assert!(saved_first_send(&backend.store, agent).unwrap().send_id.is_none());
        } else {
            assert_eq!(second.code, "runner_head_outcome_unknown");
            runtime.runner_head_send_using(agent, json!({"send_id":send["send_id"],"prompt":"different"}), &port, &describe).await.unwrap();
            assert!(backend.store.runner_head_binding(agent).unwrap().unwrap().adopted_at_ms.is_some());
        }
        let sent = port.sent.lock().unwrap();
        assert_eq!(sent[0], sent[1]);
        assert_eq!(sent[2]["send_id"], sent[1]["send_id"]);
        assert_eq!(sent[2]["prompt"], sent[1]["prompt"]);
        assert_eq!(sent[2]["plan"]["step_transform_items"][0]["subscriptions"][0]["ops"], json!(["append"]));
        assert_eq!(binding.plan, sent[2]["plan"]);
        if !refuse_replacement {
            assert_eq!(sent[2], sent[3]);
        }
    }
}
