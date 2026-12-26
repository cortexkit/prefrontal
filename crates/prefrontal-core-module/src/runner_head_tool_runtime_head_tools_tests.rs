//! The head tools for onboarding, boards and Athena consultations,
//! driven through the runner's tool route as the runner calls them.

use super::*;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::CreateConsultInput;
use prefrontal_core_module::routing_cooldown::{
    RouteCooldownRecorder, RouteCooldownUpdate, RouteSelectInput, RouteSelectResult,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use std::future::Future;
use std::pin::Pin;
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_protocol::Principal;

#[path = "runner_head_tool_runtime_coding_worker_admission_tests.rs"]
mod coding_worker_admission_tests;

const RUNNER: &str = "thalamus-harness";
const CATALOG: [&str; 2] = ["giraffe/stripes-1", "interchange/thoroughfare-1"];

/// Routing as these tools read it: a fixed catalog, and a text rendering that
/// records the params it was asked for.
#[derive(Default)]
struct Routing {
    rendered: std::sync::Mutex<Vec<Value>>,
}

impl RouteCooldownRecorder for Routing {
    fn record_cooldown<'a>(
        &'a self,
        _update: RouteCooldownUpdate,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn select_route<'a>(
        &'a self,
        _input: RouteSelectInput,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, String>> + Send + 'a>> {
        Box::pin(async { Err("route.select is not served in this test".to_owned()) })
    }

    fn catalog_model_keys<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send + 'a>> {
        Box::pin(async { Ok(CATALOG.map(str::to_owned).to_vec()) })
    }

    fn available_models_text<'a>(
        &'a self,
        params: Value,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        self.rendered.lock().unwrap().push(params);
        Box::pin(async { Ok("MODEL  ELO  EQ  COST  CTX  VISION".to_owned()) })
    }
}

struct Fixture {
    handler: CoreHandler,
    state: Arc<CoreState>,
    head: RouteContext,
    agent_id: String,
}

impl Fixture {
    /// An OpenCode head moved onto [`RUNNER`] whose plan composed `tools`,
    /// with routing answered by [`Routing`].
    async fn new(tools: &[&str]) -> Self {
        Self::with_fleet(tools, crate::fleet_share_test_support::TestFleet::new(None)).await
    }

    async fn with_fleet(
        tools: &[&str],
        fleet: Arc<crate::fleet_share_test_support::TestFleet>,
    ) -> Self {
        let routing = Arc::new(Routing::default());
        let recorder = Arc::clone(&routing) as Arc<dyn RouteCooldownRecorder>;
        let (handler, head) = crate::bind_identity_tests::session_state_fixture_with_manager(
            "opencode",
            true,
            |manager| {
                manager.use_route_cooldown_recorder_for_test(recorder);
                manager.fleet_share = fleet.client();
            },
        )
        .await;
        let state = handler.state().unwrap();
        state.manager.shared_projects_consumer().store(Arc::new(
            prefrontal_base::task_lifecycle::launch_admission::tests::SingleRootAuthority,
        ));
        let agent_id = head
            .scope
            .as_ref()
            .unwrap()
            .attributes
            .agent_id
            .clone()
            .unwrap();
        let tools: Vec<Value> = tools.iter().map(|name| json!({"name": name})).collect();
        // Calls read the project's applied settings, so publish a view for it.
        let root = head.route_origin_path.clone();
        prefrontal_core_module::core_config::applied::fixtures::publish_project(
            state.manager.core_config_files(),
            &root,
            json!({}),
        );
        state
            .store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: agent_id.clone(),
                    runner_module: RUNNER.into(),
                    harness: "opencode".into(),
                    native_session: "ses_caller".into(),
                    project_root: head.route_origin_path.to_string_lossy().into_owned(),
                    model: json!({"provider": "p", "model": "m"}),
                    plan: json!({"composition": {"providers": [
                        {"provider": prefrontal_core::MODULE_ID, "tools": tools},
                    ]}}),
                    plan_identity: "plan-test".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                1,
            )
            .unwrap();
        Self {
            handler,
            state,
            head,
            agent_id,
        }
    }

    async fn bind(&self, module: &mut ModuleHarness, id: u16) -> RouteHandle {
        module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(id, 1),
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("opencode", "ses_caller"),
                )
                .with_principal(Principal::Reserved {
                    module_id: RUNNER.into(),
                })
                .with_scope(self.head.scope.clone().unwrap()),
            )
            .await
    }

    /// The route core runs a call on `handle` as: the head's own session.
    fn head_route(&self, handle: RouteHandle) -> RouteContext {
        let runner = self
            .state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&handle)
            .unwrap()
            .clone();
        let binding = self
            .state
            .store
            .runner_head_route(&self.agent_id)
            .unwrap()
            .unwrap();
        codemode_head_runtime::runner_head_route(&self.state.store, &runner, &binding, "athena")
            .unwrap()
    }

    fn seed_consult(&self, id: &str, session: &str) {
        let directory = self.head.route_origin_path.to_string_lossy().into_owned();
        self.seed_consult_from(id, session, &directory, "fixture-project");
    }

    fn seed_consult_from(&self, id: &str, session: &str, directory: &str, project: &str) {
        let project =
            prefrontal_core_store::ProjectIdentitySnapshot::new(directory, project, false, None)
                .unwrap();
        self.state
            .store
            .create_consult_with_project_identity(
                &CreateConsultInput {
                    consult_id: id.into(),
                    caller_kind: "primary".into(),
                    caller_session: Some(session.into()),
                    caller_directory: directory.into(),
                    prompt_json: json!({"prompt":"Inspect the consult."}).to_string(),
                    panel_context: None,
                    resolved_scope_json: json!({"root":directory}).to_string(),
                    roster_json: json!([{"model":CATALOG[0],"promptParams":{}}]).to_string(),
                    selection_mode: "roster".into(),
                    effective_config_json: None,
                    available_models_json: json!(CATALOG).to_string(),
                    exclude_route_keys_json: "[]".into(),
                    subscription_keys_json: "[]".into(),
                    caller_provider_id: format!("runner-head:{}", self.agent_id),
                    evidence_head_sha: String::new(),
                    evidence_ref: None,
                    evidence_includes_json: "[]".into(),
                    spec_draft_snapshot: None,
                },
                &project,
                now_ms() as i64,
            )
            .unwrap();
    }
}

#[tokio::test]
async fn fleet_share_board_waits_use_the_holder_and_never_end_on_an_error() {
    use crate::fleet_share_test_support::{TestFleet, BOX_ID};
    use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    use std::sync::atomic::Ordering;

    let remote = Fixture::new(&[]).await;
    let holder = "remote-holder";
    let remote_session = "remote-holder-session";
    remote
        .state
        .store
        .register_inbox_test_head(holder, "opencode", remote_session)
        .unwrap();
    let claim = |store: &SharedStore, status: &str, epoch| {
        store.set_entorhinal_residence_current(true);
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: holder.into(),
                status: status.into(),
                holder: None,
                holder_box: Some(BOX_ID.into()),
                holder_name: None,
                epoch,
                observed_at_ms: 10,
            })
            .unwrap();
    };
    claim(&remote.state.store, "held_here", 1);
    let fleet = TestFleet::new(Some(remote.state.store.clone()));
    let origin = Fixture::with_fleet(&["board"], fleet.clone()).await;
    remote
        .state
        .store
        .register_inbox_test_head(&origin.agent_id, "opencode", "replica-of-cto")
        .unwrap();
    claim(&origin.state.store, "held_elsewhere", 1);
    let owner = RoomIdentity::new("opencode", remote_session);
    let update = |op| {
        let output = remote
            .state
            .store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(1000),
                },
            )
            .unwrap();
        assert_eq!(output.refused_count, 0, "{output:?}");
        output.results.into_iter().next().unwrap()["result"].clone()
    };
    let lane = update(
        json!({"op":"lane","lane":{"title":"Release","status":"Working","items":[
            {"text":"Ship release","state":"pending"},
            {"text":"Waiting on the CTO","state":"blocked","wait":{"ref":format!("peer:{}", origin.agent_id)}}
        ]}}),
    );
    let id = lane["items"][0]["id"].as_str().unwrap();
    let wait = |reference| {
        json!({"verb":"update","ops":[{"op":"lane","lane":{
            "title":"Coordination","status":"Working","items":[{"text":"Deploy release","state":"blocked","wait":{"ref":reference}}]
        }}]})
    };
    let mut module = ModuleHarness::start(|_| origin.handler.clone(), std::iter::empty()).await;
    let handle = origin.bind(&mut module, 976).await;
    let reference = format!("item:{holder}/{id}");
    fleet.offline.store(true, Ordering::Relaxed);
    let (text, is_error, code) = call(&mut module, handle, "board", wait(reference.clone())).await;
    assert!(is_error, "{text}");
    assert_eq!(code, "board_wait_holder_unreachable", "{text}");
    fleet.offline.store(false, Ordering::Relaxed);
    let (text, is_error, _) = call(&mut module, handle, "board", wait(reference)).await;
    assert!(!is_error && !text.contains("refused"), "{text}");
    let read = || {
        let reply = origin
            .state
            .store
            .board_agent_show(
                &RoomIdentity::new("opencode", &origin.head.session),
                now_ms() as i64,
            )
            .unwrap();
        let value = serde_json::to_value(reply).unwrap();
        let wait = value["laneBlocks"][0]["items"][0]["wait"].clone();
        assert!(!wait.is_null(), "{value}");
        wait
    };
    assert_eq!(read()["ref_state"], "pending");
    update(json!({"op":"item","lane":"Release","item":id,"state":"done"}));
    // A changed claim cannot use the cached reply from before the change.
    claim(&origin.state.store, "held_elsewhere", 2);
    fleet.offline.store(true, Ordering::Relaxed);
    origin
        .state
        .manager
        .run_board_liveness_pass(now_ms() as i64)
        .await;
    assert_eq!(read()["ref_state"], "unknown");
    fleet.offline.store(false, Ordering::Relaxed);
    claim(&origin.state.store, "held_elsewhere", 3);
    let (_, is_error, _) = call(&mut module, handle, "board", json!({"verb":"show"})).await;
    assert!(!is_error);
    origin
        .state
        .manager
        .fleet_share
        .refresh_board_waits(&origin.state.store, Some(&origin.agent_id))
        .await;
    assert_eq!(read()["ref_state"], "terminal");
    claim(&origin.state.store, "held_elsewhere", 4);
    origin
        .state
        .manager
        .run_board_liveness_pass(now_ms() as i64)
        .await;
    assert_eq!(read()["ref_state"], "terminal");
    let (text, is_error, _) = call(
        &mut module,
        handle,
        "board",
        json!({"verb":"show","waits_on_me":true}),
    )
    .await;
    assert!(
        !is_error
            && text.contains("Waiting on the CTO")
            && text.contains("offline")
            && text.contains("Other"),
        "{text}"
    );
    module.shutdown().await;
}

#[tokio::test]
async fn fleet_share_board_reads_return_from_cache_while_holder_hangs() {
    use crate::fleet_share_test_support::{TestFleet, BOX_ID};
    use prefrontal_core::rooms::types::{BoardLaneItemState, BoardUpdateInput, RoomIdentity};
    use prefrontal_core_store::{
        entorhinal_residence::EntorhinalResidence,
        fleet_waits::{Admissions, BoardItem},
    };
    use std::{sync::atomic::Ordering, time::Duration};

    let remote = Fixture::new(&[]).await;
    let fleet = TestFleet::new(Some(remote.state.store.clone()));
    let origin = Fixture::with_fleet(&["board"], fleet.clone()).await;
    let store = &origin.state.store;
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: "remote-owner".into(),
            status: "held_elsewhere".into(),
            holder: None,
            holder_box: Some(BOX_ID.into()),
            holder_name: None,
            epoch: 1,
            observed_at_ms: 10,
        })
        .unwrap();
    // Install a wait whose holder has not been queried since the board was opened.
    let mut admitted = Admissions::default();
    admitted.insert(
        store
            .remote_board_wait_key("remote-owner/other-item")
            .unwrap()
            .unwrap(),
        BoardItem::Present {
            state: BoardLaneItemState::Pending,
            changed_at_ms: 10,
            retired_at_ms: None,
        },
    );
    let seeded = store.board_update_with_fleet_waits(
        &RoomIdentity::new("opencode", &origin.head.session),
        &BoardUpdateInput { now: Some(10), ops: vec![json!({"op":"lane","lane":{
            "title":"Coordination","status":"Working","items":[{"text":"Deploy release","state":"blocked","wait":{"ref":"item:remote-owner/other-item"}}]
        }})] },
        false,
        Some(&admitted),
    ).unwrap();
    assert_eq!(seeded.refused_count, 0, "{seeded:?}");
    let lane = &seeded.results[0]["result"]["blockId"];
    assert!(lane.is_string(), "{seeded:?}");

    fleet.hang_board_items.store(true, Ordering::Relaxed);
    let mut module = ModuleHarness::start(|_| origin.handler.clone(), std::iter::empty()).await;
    let app = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            974,
            "desktop",
            "fixture-app",
        ))
        .await;
    let head = origin.bind(&mut module, 975).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        for (method, params) in [
            ("board.state", json!({"agentId":origin.agent_id})),
            ("board.versions", json!({"agentIds":[origin.agent_id]})),
        ] {
            let corr = module
                .send_request(
                    app,
                    serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
                )
                .await;
            let reply = module.read_reply(app, corr).await;
            let value: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{method}: {value}");
            if method == "board.state" {
                assert_eq!(
                    value["result"]["laneBlocks"][0]["items"][0]["wait"]["ref_state"], "unknown",
                    "{value}"
                );
                fleet.board_item_started.notified().await;
            }
        }
        let (_, is_error, _) = call(&mut module, head, "board", json!({"verb":"show"})).await;
        assert!(!is_error);
    })
    .await
    .expect("board reads must finish while the holder is still waiting");
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            fleet.board_item_started.notified()
        )
        .await
        .is_err(),
        "reads for the same in-flight item must share the refresh"
    );
    assert_eq!(fleet.board_item_calls.load(Ordering::Relaxed), 1);
    module.shutdown().await;
}

/// Call `name` on `route`; the reply's text, `isError` and `errorCode`.
async fn call(
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    args: Value,
) -> (String, bool, Value) {
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(
                &json!({"name": name, "arguments": args, "call_key": format!("runner-{name}")}),
            )
            .unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    (
        body["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("no text in {body}"))
            .to_owned(),
        body["isError"] == true,
        body["errorCode"].clone(),
    )
}

#[tokio::test]
async fn runner_head_board_waits_on_me_lists_all_open_peer_waits() {
    use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};

    let f = Fixture::new(&["board"]).await;
    let store = &f.state.store;
    for (agent, session) in [("ag_waiting", "ses_waiting"), ("ag_else", "ses_else")] {
        store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
    }
    let update = |session, items: Value| {
        let outcome = store.board_owner_update(
            &RoomIdentity::new("opencode", session),
            &BoardUpdateInput {
                ops: vec![json!({"op":"lane","lane":{"title":"Release","status":"Working","items":items}})],
                now: Some(1_000),
            },
        ).unwrap();
        assert_eq!(outcome.refused_count, 0, "{outcome:?}");
        outcome.results[0]["result"]["items"]
            .as_array()
            .unwrap()
            .clone()
    };
    let peer = format!("peer:{}", f.agent_id);
    let mine = update(
        "ses_caller",
        json!([
            {"text":"Ship release","state":"pending"},
            {"text":"Not another agent","state":"blocked","wait":{"ref":peer}},
        ]),
    );
    let target = mine[0]["id"].as_str().unwrap();
    let reference = format!("item:{}/{target}", f.agent_id);
    let mut items = vec![
        json!({"text":"Deploy release","state":"blocked","wait":{"ref":reference},"eta_ms":180_000}),
        json!({"text":"Already done","state":"done"}),
        json!({"text":"Waiting on someone else","state":"blocked","wait":{"ref":"peer:ag_else"}}),
    ];
    items.extend((1..=17).map(
        |i| json!({"text":format!("Peer request {i}"),"state":"blocked","wait":{"ref":peer}}),
    ));
    let waiting = update("ses_waiting", json!(items));
    let deploy = waiting[0]["id"].as_str().unwrap();
    let name = store.get_agent_row("ag_waiting").unwrap().unwrap().name;
    // A done item with a stale wait reference must still stay out of the list.
    store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE board_item SET wait_ref=?1,wait_on=?1,wait_since=1000 WHERE agent='ag_waiting' AND text='Already done'",
        [&reference],
    )).unwrap();

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 991).await;
    let (text, is_error, _) = call(
        &mut module,
        route,
        "board",
        json!({"verb":"show","waits_on_me":true}),
    )
    .await;
    assert!(!is_error, "{text}");
    let (peers, targeted) = text.split_once(&format!("\n{target}:\n")).expect(&text);
    assert_eq!(
        targeted,
        // The target has no ETA, so the six-hour no-ETA due time replaces the
        // waiter's own date.
        format!("- {name} [ag_waiting] {deploy}: Deploy release · eta 1970-01-01T06:00Z")
    );
    assert_eq!(peers.lines().next(), Some("no item yet:"));
    assert_eq!(peers.lines().count(), 18, "{peers}");
    for item in &waiting[3..] {
        let id = item["id"].as_str().unwrap();
        let request = item["text"].as_str().unwrap();
        let expected = format!("- {name} [ag_waiting] {id}: {request}");
        assert!(
            peers
                .lines()
                .any(|line| line.split(" · eta ").next() == Some(expected.as_str())),
            "{text}"
        );
    }
}

#[tokio::test]
async fn runner_head_board_waits_on_me_refuses_other_views_and_updates() {
    let f = Fixture::new(&["board"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 992).await;
    for args in [
        json!({"verb":"update","waits_on_me":true}),
        json!({"verb":"show","waits_on_me":true,"lane":"Review"}),
        json!({"verb":"show","waits_on_me":true,"digest":true}),
        json!({"verb":"show","waits_on_me":true,"digest":false}),
    ] {
        let (text, is_error, code) = call(&mut module, route, "board", args.clone()).await;
        assert!(is_error, "{args}: {text}");
        assert_eq!(code, "invalid_request", "{args}: {text}");
        assert!(
            text.contains("waits_on_me works only with verb"),
            "{args}: {text}"
        );
    }
    let (text, is_error, _) = call(
        &mut module,
        route,
        "board",
        json!({"verb":"show","waits_on_me":false,"digest":true}),
    )
    .await;
    assert!(!is_error, "{text}");
}

#[tokio::test]
async fn athena_list_consults_is_operator_only_on_the_wire() {
    let f = Fixture::new(&[]).await;
    let own = "ct_list_own";
    let other = "ct_list_other";
    let other_session = "ses_other";
    f.seed_consult(own, &f.head.session);
    f.seed_consult(other, other_session);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let bind = |id, harness: &str, session: &str, principal| {
        RouteBindRequest::new(
            RouteHandle::detached(id, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new(harness, session),
        )
        .with_principal(principal)
    };
    let callosum = || Principal::Reserved {
        module_id: "callosum".into(),
    };
    for (request, code) in [
        (
            bind(961, &f.head.harness, &f.head.session, Principal::Direct)
                .with_scope(f.head.scope.clone().unwrap()),
            "carrier_op_not_permitted",
        ),
        (
            bind(962, &f.head.harness, &f.head.session, Principal::Direct),
            "operator_carrier_required",
        ),
        (
            bind(963, "alfonso", "prefrontal", Principal::Direct),
            "operator_carrier_required",
        ),
        (
            bind(964, "fed-app:spoof", &f.head.session, Principal::Direct),
            "operator_carrier_required",
        ),
        (
            bind(965, "fed-computer:list", &f.head.session, callosum()),
            "operator_carrier_required",
        ),
    ] {
        let route = module.bind_route(request).await;
        for params in [json!({}), json!({"callerSession": other_session})] {
            let (ty, reply) = list_consults_on_wire(&mut module, route, params).await;
            assert_eq!(ty, FrameType::Error, "{reply}");
            assert_eq!(reply["code"], code, "{reply}");
        }
    }

    for request in [
        crate::operator_app_authority::desktop_bind_request(966, "desktop", &f.head.session),
        bind(967, "fed-app:list", &f.head.session, callosum()),
        bind(968, "fed-phone:list", &f.head.session, callosum()),
    ] {
        let route = module.bind_route(request).await;
        for params in [json!({}), json!({"callerSession": other_session})] {
            let (ty, reply) = list_consults_on_wire(&mut module, route, params).await;
            assert_eq!(ty, FrameType::Response, "{reply}");
            assert_eq!(consult_ids(&reply), [other, own]);
        }
    }
    module.shutdown().await;
}

async fn list_consults_on_wire(
    module: &mut ModuleHarness,
    route: RouteHandle,
    params: Value,
) -> (FrameType, Value) {
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"method": "athena.list_consults", "params": params}))
                .unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    (
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}

fn consult_ids(reply: &Value) -> Vec<&str> {
    reply["result"]["consults"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["consultId"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn a_runner_heads_athena_list_excludes_other_sessions() {
    let f = Fixture::new(&["athena"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 969).await;
    f.seed_consult("ct_list_own", &f.head_route(route).session);
    f.seed_consult("ct_list_other", "ses_other");
    let (listed, is_error, _) = call(&mut module, route, "athena", json!({"action":"list"})).await;
    assert!(!is_error, "{listed}");
    let ids = listed
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|word| word.starts_with("ct_"))
        .collect::<Vec<_>>();
    assert_eq!(ids, ["ct_list_own"], "{listed}");
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_athena_starts_a_consult_on_routings_catalog() {
    let f = Fixture::new(&["athena"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let (text, is_error, code) = call(&mut module, route, "athena", json!({"prompt": "  "})).await;
    assert_eq!(text, "Error: athena requires prompt.");
    assert!(is_error);
    assert_eq!(code, "invalid_argument");

    let (text, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"prompt": "Review the runner head tools.", "panel_context": "core only"}),
    )
    .await;
    assert!(!is_error, "{text}");
    let consult_id = text
        .strip_prefix("Consult ")
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no consult id in {text}"));
    assert!(
        text.ends_with(&format!(
            "You'll be woken when it finishes; athena(action=\"show\", consult_id=\"{consult_id}\") shows progress."
        )),
        "{text}"
    );
    let consult = ConsultStore::get_consult(f.state.store.as_ref(), consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&consult.available_models_json).unwrap(),
        json!(CATALOG)
    );
    assert_eq!(
        consult.caller_provider_id,
        format!("runner-head:{}", f.agent_id)
    );

    let (listed, is_error, _) = call(&mut module, route, "athena", json!({"action":"list"})).await;
    assert!(!is_error, "{listed}");
    assert!(
        listed.lines().any(|line| line.starts_with(consult_id)),
        "{listed}"
    );
    let (shown, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"show","consult_id":consult_id}),
    )
    .await;
    assert!(!is_error, "{shown}");
    assert!(
        shown.starts_with(&format!("Athena consult: {consult_id}\n")),
        "{shown}"
    );

    let (explicit, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"start","prompt":"Explain this different question."}),
    )
    .await;
    assert!(!is_error, "{explicit}");
    assert!(
        explicit.starts_with("Consult ct_") && !explicit.contains(consult_id),
        "{explicit}"
    );
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_athena_controls_consults() {
    let f = Fixture::new(&["athena"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let session = f.head_route(route).session;
    let id = "ct_paused";
    f.seed_consult(id, &session);
    let (paused, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"pause","consult_id":id}),
    )
    .await;
    assert!(!is_error, "{paused}");
    assert_eq!(paused, format!("Paused {id}. Its running work stopped at a safe point, and finished work is kept. Resume it with athena(action=\"resume\", consult_id=\"{id}\")."));
    assert!(f.state.store.is_consult_paused(id).unwrap());

    let (resumed, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"resume","consult_id":id}),
    )
    .await;
    assert!(!is_error, "{resumed}");
    assert_eq!(
        resumed,
        format!("Resumed {id}. Its stopped work continues where it left off.")
    );
    assert!(!f.state.store.is_consult_paused(id).unwrap());

    // Resuming can start the driver in the background. Cancel an independent consult.
    let id = "ct_canceled";
    f.seed_consult(id, &session);
    let (canceled, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"cancel","consult_id":id}),
    )
    .await;
    assert!(!is_error, "{canceled}");
    assert_eq!(canceled, format!("Athena consult {id}: canceled."));
    let row = ConsultStore::get_consult(f.state.store.as_ref(), id)
        .unwrap()
        .unwrap();
    assert_eq!(row.terminal_reason.as_deref(), Some("canceled"));
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_athena_show_loads_the_evidence_once() {
    let f = Fixture::new(&["athena"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let id = "ct_shown";
    f.seed_consult(id, &f.head_route(route).session);
    let evidence_reads = || f.state.store.verdict_basis_reads_for_test()[2];
    let before = evidence_reads();
    let (shown, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"show","consult_id":id}),
    )
    .await;
    assert!(!is_error, "{shown}");
    assert!(
        shown.starts_with(&format!("Athena consult: {id}\n")),
        "{shown}"
    );
    assert_eq!(evidence_reads(), before + 1);

    let (missing, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"show","consult_id":"ct_missing"}),
    )
    .await;
    assert!(!is_error, "{missing}");
    assert_eq!(missing, "Athena consult ct_missing was not found.");
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_athena_cannot_control_another_heads_consult() {
    let f = Fixture::new(&["athena"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let id = "ct_other_head";
    f.seed_consult(id, "ses_other_head");
    let evidence_reads = || f.state.store.verdict_basis_reads_for_test()[2];
    let before = evidence_reads();
    for action in ["pause", "resume", "cancel"] {
        let (text, is_error, code) = call(
            &mut module,
            route,
            "athena",
            json!({"action":action,"consult_id":id}),
        )
        .await;
        assert!(is_error, "{action}: {text}");
        assert_eq!(code, "not_work_owner", "{action}: {text}");
    }
    assert_eq!(
        evidence_reads(),
        before,
        "a control needs only the consult's kind, never its evidence"
    );
    assert!(!f.state.store.is_consult_paused(id).unwrap());
    let row = ConsultStore::get_consult(f.state.store.as_ref(), id)
        .unwrap()
        .unwrap();
    assert_eq!(row.terminal_reason, None);

    let (text, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({"action":"cancel","consult_id":"ct_missing"}),
    )
    .await;
    assert!(!is_error, "{text}");
    assert_eq!(text, "Athena consult ct_missing was not found.");
    module.shutdown().await;
}

/// A consult's id proves nothing about who may read it. One of another project
/// gets the reply of an id that doesn't exist, through both tools that show it.
#[tokio::test]
async fn a_runner_head_shows_only_consults_of_its_project_or_its_own() {
    let f = Fixture::new(&["athena", "work"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let session = f.head_route(route).session;
    f.seed_consult_from("ct_foreign", "ses_other_head", "/elsewhere", "pj-other");
    f.seed_consult("ct_same_folder", "ses_other_head");
    f.seed_consult_from(
        "ct_same_project",
        "ses_other_head",
        "/second-root",
        "pj-caller",
    );
    f.seed_consult_from("ct_own", &session, "/elsewhere", "pj-other");

    let mut hidden = Vec::new();
    for id in ["ct_foreign", "ct_missing"] {
        for (tool, args) in [
            ("athena", json!({"action":"show","consult_id":id})),
            ("work", json!({"action":"show","id":id})),
            ("work", json!({"action":"show","id":id,"delivery":"full"})),
        ] {
            let (text, is_error, code) = call(&mut module, route, tool, args).await;
            hidden.push((text.replace(id, "ID"), is_error, code));
        }
    }
    let missing = hidden.split_off(3);
    assert_eq!(hidden, missing);
    assert_eq!(missing[0].0, "Athena consult ID was not found.");
    assert_eq!(missing[1].2, "not_found", "{missing:?}");

    for id in ["ct_same_folder", "ct_same_project", "ct_own"] {
        for (tool, args) in [
            ("athena", json!({"action":"show","consult_id":id})),
            ("work", json!({"action":"show","id":id})),
        ] {
            let (text, is_error, _) = call(&mut module, route, tool, args).await;
            assert!(!is_error, "{tool} {id}: {text}");
            assert!(
                text.contains(id) && !text.contains("was not found"),
                "{tool} {id}: {text}"
            );
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn a_runner_heads_athena_refuses_arguments_from_other_actions() {
    let f = Fixture::new(&["athena"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let id = "ct_unknown";
    let mut invalid = vec![
        json!({"prompt":"Ask","consult_id":id}),
        json!({"action":"start","prompt":"Ask","consult_id":id}),
        json!({"action":"list","consult_id":id}),
    ];
    for action in ["show", "pause", "resume", "cancel"] {
        invalid.push(json!({"action":action}));
        invalid.push(json!({"action":action,"consult_id":"  "}));
    }
    for action in ["list", "show", "pause", "resume", "cancel"] {
        for (field, value) in [
            ("prompt", json!("Ask")),
            ("evidence", json!({})),
            ("panel_context", json!("Scope")),
        ] {
            let mut args = json!({"action":action});
            if action != "list" {
                args["consult_id"] = json!(id);
            }
            args[field] = value;
            invalid.push(args);
        }
    }
    for args in invalid {
        let (text, is_error, code) = call(&mut module, route, "athena", args.clone()).await;
        assert!(is_error, "{args}: {text}");
        assert_eq!(code, "invalid_argument", "{args}: {text}");
        assert!(!text.contains("TODO(ALF)"), "{args}: {text}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn a_retired_hire_tool_in_a_saved_plan_returns_unknown_tool() {
    let retired_tool = "hire_list";
    let f = Fixture::new(&[retired_tool]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 974).await;

    let (_, is_error, code) = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        call(&mut module, route, retired_tool, json!({})),
    )
    .await
    .expect("a stale tool call must receive a reply");
    assert!(is_error);
    assert_eq!(code, "unknown_tool");
    module.shutdown().await;
}
