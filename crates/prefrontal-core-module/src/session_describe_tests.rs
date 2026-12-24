use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use prefrontal_base::fetch_plan::plan::{
    build_plan, head_persona_item, plan_identity, worker_role_item, ComposedTool, PlanItem,
    PlanModel, PlanSpec, RunnerCapabilities, StepHooks, StepItem, ToolItem,
};
use prefrontal_base::session_description::{
    describe, read_request, record_plan, HeadPackage, RolePackage, OP,
};
use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeOwner};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_protocol::scope::{
    FederatedAttributes, FederatedPeerClass, ScopeAttributes, ScopeKind, ScopeStamp,
};
use subc_protocol::Principal;

use crate::{RouteBindRequest, RouteHandle, RouteTarget};

const FONSO: &str = "agent_eeeeeeee";
const UNRECORDED_FONSO: &str = "agent_ffffffff";
const UNKNOWN_REF: &str = "00000000000000000000000000000000";
const NOW: i64 = 1_000;

struct Seeded {
    fonso: String,
    unrecorded_fonso: String,
    worker: String,
    package_worker: String,
    unrecorded_worker: String,
    reviewer: String,
    run: String,
    fonso_plan: Value,
    first_plan: Value,
    second_plan: Value,
    unrecorded_plan: Value,
}

fn tools(preset: &str, shell: bool) -> ToolItem {
    let mut tools = vec![ComposedTool::new("read", &["code.read/v1"])];
    if shell {
        tools.push(ComposedTool::new("bash", &["shell.exec/v1"]));
        tools.push(ComposedTool::new("write", &["code.edit/v1"]));
    }
    ToolItem {
        item: PlanItem::new("example-tools", preset, json!({})),
        tools,
    }
}

fn command_check() -> StepItem {
    StepItem {
        item: PlanItem::new(
            "command-check",
            "strict",
            json!({"word":"only for the provider"}),
        ),
        subscriptions: vec![
            json!({"hook":"pre_tool","phase":"validate","tools":["bash"],"ops":[],
                   "on_unavailable":"refuse","budget_ms":500}),
            json!({"hook":"post_assistant","ops":["append"],
                   "on_unavailable":"pass","budget_ms":500}),
        ],
    }
}

fn plan(tool: ToolItem, text: PlanItem, steps: Vec<StepItem>) -> Value {
    build_plan(&PlanSpec {
        tool_items: vec![tool],
        system_text_items: vec![text],
        step_transform_items: steps,
        runner_capabilities: RunnerCapabilities {
            step_hooks: StepHooks::ALL,
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap()
    .value
}

fn bind_head(store: &AlfonsoCoreStore, agent: &str, session: &str, plan: &Value) {
    let identity = plan_identity(plan).unwrap();
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: agent.into(),
                runner_module: "example-runner".into(),
                harness: "opencode2".into(),
                native_session: session.into(),
                project_root: "/garden".into(),
                model: json!({"provider":"example","model":"one"}),
                plan: plan.clone(),
                plan_identity: identity.clone(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            NOW,
        )
        .unwrap();
    store
        .mark_runner_head_adopted(agent, &identity, NOW)
        .unwrap();
}

fn seed(store: &AlfonsoCoreStore) -> Seeded {
    store.ensure_local_machine_binding().unwrap();
    let unrecorded_plan = plan(tools("worker", true), worker_role_item("mason"), vec![]);
    let state = json!({
        "plan": prefrontal_base::fetch_plan::admission::PlanRecord::from_plan(&unrecorded_plan, "send-old").unwrap(),
        "send_requests": {"send-old": {"send_id":"send-old","request":{"plan":unrecorded_plan}}},
    });
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(&format!(
                "INSERT INTO agent_placement(project_id,roots_json,name) VALUES('project-one','[\"/garden\"]','Garden planner'),('project-two','[\"/orchard\"]','Orchard');
                 INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                   SELECT '{FONSO}','Willow','willow','head','project-one',machine_id,'opencode2','{{\"project_root\":\"/garden\",\"session\":\"ses_one\"}}',0,'live',100,100
                     FROM machine_binding WHERE binding_kind='local' LIMIT 1;
                 INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                   SELECT '{UNRECORDED_FONSO}','Maple','maple','head','project-two',machine_id,'opencode2','{{\"project_root\":\"/garden\",\"session\":\"ses_two\"}}',0,'live',100,100
                     FROM machine_binding WHERE binding_kind='local' LIMIT 1;
                 INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,parent_origin_dir,parent_project_id,parent_project_id_provisional,worker_role_json)
                   VALUES('bg_built_in','ses_one','bg_built_in','A task','broca','running','running',100,100,100,'/garden','project-one',0,
                          '{{\"id\":\"builtin:mason\",\"digest\":null,\"source\":\"builtin\",\"agent_id\":null}}'),
                         ('bg_package','ses_one','bg_package','A task','broca','running','running',100,100,100,'/garden','project-one',0,
                          '{{\"id\":\"@example/role-coder@1.2.3\",\"digest\":\"one\",\"source\":\"computer\",\"agent_id\":null}}'),
                         ('bg_unrecorded','ses_one','bg_unrecorded','A task','broca','running','running',100,100,100,'/garden','project-one',0,NULL);
                 INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,
                                     resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                   VALUES('ct_review','verdict','primary','ses_one','/garden','{{\"prompt\":\"Review it.\"}}','{{}}','fanout',0,0,100,100,'/garden','project-one',0);
                 INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                                         payload_digest,registry_context_json,session_id,send_id,state,next_action_at,created_at,model_key,replacement_n)
                   VALUES('seat-one','ct_review','verdict','fanout',0,'member-one',1,0,'digest','{{\"repositorySession\":{{\"version\":1}}}}','seat-one','seat-one','prepared',100,100,'example/one',0);"
            ))?;
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='bg_unrecorded'",
                [state.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .reconcile_session_scopes(NOW, 12 * 60 * 60 * 1000)
        .unwrap();
    let head_text = head_persona_item(&PlanModel {
        provider: "example".into(),
        id: "one".into(),
        variant: None,
    });
    let fonso_plan = plan(tools("head", true), head_text, vec![command_check()]);
    let first_plan = plan(
        tools("worker", true),
        worker_role_item("mason"),
        vec![command_check()],
    );
    let second_plan = plan(tools("reader", false), worker_role_item("mason"), vec![]);
    let head_scope = |agent: &str| {
        store
            .session_scope_for_agent(agent)
            .unwrap()
            .unwrap()
            .scope_ref
    };
    let task_scope = |task: &str| {
        store
            .session_scope_for_task(task)
            .unwrap()
            .unwrap()
            .scope_ref
    };
    let record = |scope: &str, plan: &Value, now: i64| {
        let plan_id = record_plan(store, scope, None, plan, now, |agent| {
            assert_eq!(agent, FONSO);
            Ok(RolePackage {
                name: Some("@example/persona-gardener".into()),
                version: Some("1.4.0".into()),
            })
        })
        .unwrap()
        .unwrap();
        store
            .mark_session_description_applied(scope, &plan_id, now)
            .unwrap();
    };

    bind_head(store, FONSO, "ses_one", &fonso_plan);
    bind_head(store, UNRECORDED_FONSO, "ses_two", &fonso_plan);
    let fonso = head_scope(FONSO);
    record(&fonso, &fonso_plan, NOW);
    let worker = task_scope("bg_built_in");
    record(&worker, &first_plan, NOW);
    let package_worker = task_scope("bg_package");
    record(&package_worker, &first_plan, NOW);
    let reviewer = store
        .register_attempt_session_scope_at("seat-one", "/garden", NOW)
        .unwrap()
        .unwrap()
        .scope_ref;
    let seat_text = PlanItem::new(
        prefrontal_core::MODULE_ID,
        "reader",
        json!({"role":"seat-one"}),
    );
    record(
        &reviewer,
        &plan(tools("reader", false), seat_text, vec![]),
        NOW,
    );
    store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: "run-one".into(),
            outer_call_key: None,
            owner: RunScopeOwner::Worker("bg_built_in".into()),
            invoking_ref: worker.clone(),
            invoking_epoch: 1,
            expires_at_ms: i64::MAX,
            catalog_json: "[]".into(),
        })
        .unwrap();
    store.start_run_scope("run-one").unwrap();
    Seeded {
        unrecorded_fonso: head_scope(UNRECORDED_FONSO),
        unrecorded_worker: task_scope("bg_unrecorded"),
        run: "run:run-one".into(),
        fonso,
        worker,
        package_worker,
        reviewer,
        fonso_plan,
        first_plan,
        second_plan,
        unrecorded_plan,
    }
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

fn unbound(serial: u16, harness: &str, principal: Principal) -> RouteBindRequest {
    RouteBindRequest::new(
        RouteHandle::detached(serial, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, "session-describe"),
    )
    .with_principal(principal)
}

/// Every kind of caller the shared contract names, with its bound routes.
async fn callers(
    module: &mut ModuleHarness,
    seeded: &Seeded,
) -> BTreeMap<&'static str, Vec<RouteHandle>> {
    let computer = ScopeStamp::new(
        reserved("callosum"),
        "another-computer",
        1,
        ScopeKind::Federated,
    )
    .with_attributes(
        ScopeAttributes::default().with_federated(Some(
            FederatedAttributes::new(
                FederatedPeerClass::Computer,
                "peer".into(),
                "peer".into(),
                "Another computer".into(),
            )
            .with_origin_principal(Some(reserved("prefrontal"))),
        )),
    );
    let agent = ScopeStamp::new(
        reserved(prefrontal_core::MODULE_ID),
        seeded.worker.clone(),
        1,
        ScopeKind::Worker,
    );
    let mut bound = BTreeMap::new();
    for (caller, binds) in [
        (
            "local_module",
            vec![unbound(700, "one", reserved("command-check"))],
        ),
        (
            "local_program",
            vec![unbound(701, "two", Principal::Direct)],
        ),
        (
            "paired_computer",
            vec![
                unbound(702, "fed-computer:peer", reserved("callosum")).with_scope(computer),
                unbound(703, "fed-computer:peer", reserved("callosum")),
            ],
        ),
        (
            "app",
            vec![
                unbound(704, "fed-phone:peer", reserved("callosum")),
                unbound(705, "fed-app:peer", reserved("callosum")),
                crate::operator_app_authority::desktop_bind_request(
                    706,
                    "alfonso-desktop",
                    "session-describe",
                ),
            ],
        ),
        (
            "agent_scoped_route",
            vec![
                unbound(707, "three", reserved("command-check")).with_scope(agent.clone()),
                unbound(708, "four", Principal::Direct).with_scope(agent),
            ],
        ),
    ] {
        let mut routes = Vec::new();
        for bind in binds {
            routes.push(module.bind_route(bind).await);
        }
        bound.insert(caller, routes);
    }
    bound
}

async fn ask(
    module: &mut ModuleHarness,
    route: RouteHandle,
    params: &Value,
) -> (FrameType, Vec<u8>) {
    let request = serde_json::to_vec(&json!({"method":OP,"params":params})).unwrap();
    let corr = module.send_request(route, request).await;
    let reply = module.read_reply(route, corr).await;
    (reply.header.ty, reply.body.to_vec())
}

fn at(scope: &str, epoch: u64, plan_id: Option<&Value>) -> Value {
    let mut params = json!({"scope":{"ref":scope,"epoch":epoch}});
    if let Some(plan) = plan_id {
        params["plan_id"] = json!(plan_identity(plan).unwrap());
    }
    params
}

#[tokio::test]
async fn only_local_modules_and_programs_learn_whether_a_scope_exists() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let seeded = seed(&handler.state().unwrap().store);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let routes = callers(&mut module, &seeded).await;
    let file = cortexkit_session_description::vectors::file("callers.json").unwrap();
    let file: Value = serde_json::from_str(file).unwrap();
    let cases = file["cases"].as_array().unwrap();
    assert!(cases.len() > 20, "{}", cases.len());
    let mut asked = std::collections::BTreeSet::new();
    let mut unknown = std::collections::BTreeSet::new();
    for case in cases {
        let scope = match case["scope"].as_str().unwrap() {
            "live" => seeded.worker.as_str(),
            // The daemon knows these, but no row of ours is live.
            "never_existed" | "ended" | "another_owners" => UNKNOWN_REF,
            other => panic!("{other}"),
        };
        let epoch = if case["epoch"] == "current" { 1 } else { 9 };
        let mut params = at(scope, epoch, Some(&seeded.first_plan));
        if case["plan"] == "unknown" {
            params["plan_id"] = json!("9".repeat(64));
        }
        let caller = case["caller"].as_str().unwrap();
        asked.insert(caller);
        if case["owner"] == "starting" {
            // No route is bound before the store is open, so there is no
            // caller that could be told apart yet.
            if file["may_ask"].as_array().unwrap().contains(&json!(caller)) {
                let subc_client_rs::HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                } = super::before_start(&params)
                else {
                    panic!("a starting owner refuses");
                };
                assert_eq!(code, case["refusal"]["code"].as_str().unwrap());
                assert_eq!(message, case["refusal"]["message"].as_str().unwrap());
                assert!(detail["retry_after_ms"].as_u64().unwrap() > 0);
            }
            continue;
        }
        for route in &routes[caller] {
            let (ty, body) = ask(&mut module, *route, &params).await;
            let reply: Value = serde_json::from_slice(&body).unwrap();
            if case["refusal"].is_null() {
                assert_eq!(ty, FrameType::Response, "{case}: {reply}");
                continue;
            }
            assert_eq!(ty, FrameType::Error, "{case}: {reply}");
            for member in ["code", "message", "detail"] {
                assert_eq!(
                    reply.get(member),
                    case["refusal"].get(member),
                    "{case}: {reply}"
                );
            }
            if reply["code"] == "scope_unknown" {
                unknown.insert(body);
            }
        }
    }
    assert_eq!(asked.len(), routes.len(), "every caller was asked");
    assert_eq!(unknown.len(), 1, "scope_unknown has the same bytes for all");

    // The form of the request is checked first, for every caller.
    for route in routes.values().flatten() {
        let (_, body) = ask(&mut module, *route, &json!({"scope":{"ref":"x"}})).await;
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["code"], "invalid_params", "{reply}");
        assert_eq!(reply["detail"]["field"], "scope.epoch", "{reply}");
    }
    module.shutdown().await;
}

/// Knowing the ref is enough. A module that the person allowed a moment ago
/// can be asked under a plan that doesn't name it yet.
#[tokio::test]
async fn a_module_that_stands_in_no_plan_gets_an_answer() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let seeded = seed(&handler.state().unwrap().store);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(unbound(709, "one", reserved("just-allowed")))
        .await;
    let (ty, body) = ask(
        &mut module,
        route,
        &at(&seeded.worker, 1, Some(&seeded.first_plan)),
    )
    .await;
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ty, FrameType::Response, "{reply}");
    let steps = reply["result"]["step_transforms"].as_array().unwrap();
    assert!(!steps.is_empty());
    assert!(steps.iter().all(|step| step["provider"] != "just-allowed"));
    module.shutdown().await;
}

#[tokio::test]
async fn an_ended_scope_is_unknown_and_its_program_with_it() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = Arc::clone(&handler.state().unwrap().store);
    let seeded = seed(&store);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(unbound(710, "one", reserved("command-check")))
        .await;
    for scope in [&seeded.worker, &seeded.run] {
        let (ty, _) = ask(&mut module, route, &at(scope, 1, None)).await;
        assert_eq!(ty, FrameType::Response);
    }
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE session_scope SET removed_at=5 WHERE scope_ref=?1",
                [&seeded.worker],
            )?;
            Ok(())
        })
        .unwrap();
    for scope in [&seeded.worker, &seeded.run] {
        let (ty, body) = ask(&mut module, route, &at(scope, 1, None)).await;
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(ty, FrameType::Error);
        assert_eq!(reply["code"], "scope_unknown", "{reply}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn a_worker_from_before_the_records_is_described_by_its_stored_plan() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = Arc::clone(&handler.state().unwrap().store);
    let seeded = seed(&store);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(unbound(711, "one", reserved("command-check")))
        .await;
    let scope = seeded.unrecorded_worker.as_str();
    let plan_id = plan_identity(&seeded.unrecorded_plan).unwrap();

    let other = at(scope, 1, Some(&seeded.first_plan));
    let (_, body) = ask(&mut module, route, &other).await;
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["code"], "plan_unknown", "{reply}");
    assert!(store
        .session_description(scope, &plan_id)
        .unwrap()
        .is_none());

    let (_, first) = ask(&mut module, route, &at(scope, 1, None)).await;
    let reply: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(reply["result"]["plan_id"], plan_id, "{reply}");
    assert_eq!(
        reply["result"]["role"],
        json!({"kind":"worker","contract":"prefrontal/worker.swe@1","package":null,
               "package_version":null,"read_only":false})
    );
    // The record is written after the answer.
    for _ in 0..200 {
        if store
            .session_description(scope, &plan_id)
            .unwrap()
            .is_some()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(store
        .session_description(scope, &plan_id)
        .unwrap()
        .is_some());
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=NULL WHERE background_task_id='bg_unrecorded'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let named = at(scope, 1, Some(&seeded.unrecorded_plan));
    let (_, later) = ask(&mut module, route, &named).await;
    assert_eq!(first, later, "the record gives the same answer");
    module.shutdown().await;
}

#[test]
fn a_fonso_from_before_the_records_waits_for_its_personas_version() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    let seeded = seed(store);
    let request = read_request(&at(&seeded.unrecorded_fonso, 1, Some(&seeded.fonso_plan))).unwrap();
    let package = || RolePackage {
        name: Some("@example/persona-gardener".into()),
        version: Some("1.4.0".into()),
    };
    let refused = describe(store, &request, NOW, |_| {
        Ok(HeadPackage::NotReady(package()))
    });
    assert!(
        matches!(
            &refused,
            Err(prefrontal_base::session_description::DescribeError::Refused(refusal))
                if refusal.code == "not_ready"
        ),
        "{refused:?}"
    );
    let described = describe(store, &request, NOW, |agent| {
        assert_eq!(agent, UNRECORDED_FONSO);
        Ok(HeadPackage::Known(package()))
    })
    .unwrap();
    described.keep.unwrap().write(store, NOW).unwrap();
    let kept = describe(store, &request, NOW, |_| {
        panic!("a recorded plan needs no package")
    })
    .unwrap();
    assert_eq!(kept.answer, described.answer);
    let role = kept.answer.role.unwrap();
    assert_eq!(role.package.as_deref(), Some("@example/persona-gardener"));
    assert_eq!(role.package_version.as_deref(), Some("1.4.0"));
    assert!(kept.keep.is_none());
}

#[tokio::test]
async fn session_describe_samples_match_the_real_handler() {
    use sha2::{Digest, Sha256};

    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = Arc::clone(&handler.state().unwrap().store);
    let seeded = seed(&store);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let routes = callers(&mut module, &seeded).await;
    let local = routes["local_module"][0];
    let phone = routes["app"][0];

    // Scopes get random refs; a sample names one fixed ref per session.
    let stable = [
        (&seeded.fonso, "11111111111111111111111111111111"),
        (&seeded.worker, "22222222222222222222222222222222"),
        (&seeded.package_worker, "33333333333333333333333333333333"),
        (&seeded.reviewer, "44444444444444444444444444444444"),
        (&seeded.unrecorded_fonso, "55555555555555555555555555555555"),
    ];
    let first = Some(&seeded.first_plan);
    let mut malformed = at(&seeded.worker, 1, first);
    malformed["scope"]["epoch"] = json!("1");
    let mut samples = BTreeMap::new();
    for (name, route, params, expected) in [
        ("fonso", local, at(&seeded.fonso, 1, None), None),
        (
            "worker-built-in-role",
            local,
            at(&seeded.worker, 1, None),
            None,
        ),
        (
            "worker-package-role",
            local,
            at(&seeded.package_worker, 1, None),
            None,
        ),
        ("reviewer-seat", local, at(&seeded.reviewer, 1, None), None),
        ("program-run", local, at(&seeded.run, 1, first), None),
        // From here on the worker runs under its second plan.
        ("replaced-plan", local, at(&seeded.worker, 1, first), None),
        (
            "current-plan-after-a-change",
            local,
            at(&seeded.worker, 1, None),
            None,
        ),
        ("invalid-params", local, malformed, Some("invalid_params")),
        (
            "scope-unknown",
            local,
            at(UNKNOWN_REF, 1, None),
            Some("scope_unknown"),
        ),
        (
            "scope-unknown-from-a-phone",
            phone,
            at(&seeded.worker, 1, None),
            Some("scope_unknown"),
        ),
        (
            "scope-epoch-stale",
            local,
            at(&seeded.worker, 9, None),
            Some("scope_epoch_stale"),
        ),
        (
            "plan-unknown",
            local,
            at(&seeded.package_worker, 1, Some(&seeded.second_plan)),
            Some("plan_unknown"),
        ),
        (
            "not-ready",
            local,
            at(&seeded.unrecorded_fonso, 1, None),
            Some("not_ready"),
        ),
    ] {
        if name == "replaced-plan" {
            let plan_id = record_plan(
                &store,
                &seeded.worker,
                None,
                &seeded.second_plan,
                NOW + 1,
                |_| panic!("a worker has no persona"),
            )
            .unwrap()
            .unwrap();
            store
                .mark_session_description_applied(&seeded.worker, &plan_id, NOW + 1)
                .unwrap();
        }
        let (ty, body) = ask(&mut module, route, &params).await;
        let reply: Value = serde_json::from_slice(&body).unwrap();
        match expected {
            Some(code) => {
                assert_eq!(ty, FrameType::Error, "{name}: {reply}");
                assert_eq!(reply["code"], code, "{name}: {reply}");
            }
            None => {
                assert_eq!(ty, FrameType::Response, "{name}: {reply}");
                check_answer(name, &reply["result"], &seeded);
            }
        }
        let mut sample = json!({
            "request": {"method":OP,"params":params},
            "route": {
                "principal": if route == phone { "reserved:callosum" } else { "reserved:command-check" },
                "surface": "management",
            },
            "reply": reply,
        })
        .to_string();
        for (real, fixed) in stable {
            sample = sample.replace(real.as_str(), fixed);
        }
        assert!(!sample.contains("only for the provider"), "{sample}");
        samples.insert(
            format!("{name}.json"),
            serde_json::from_str::<Value>(&sample).unwrap(),
        );
    }
    module.shutdown().await;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/session-describe-v1");
    let update = std::env::var_os("UPDATE_SESSION_DESCRIBE_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(&name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

/// The members of each sampled answer that the sample is there to show.
fn check_answer(name: &str, answer: &Value, seeded: &Seeded) {
    let role = |kind: &str, contract: &str, package: Option<(&str, &str)>, read_only: bool| {
        json!({
            "kind": kind, "contract": contract,
            "package": package.map(|package| package.0),
            "package_version": package.map(|package| package.1),
            "read_only": read_only,
        })
    };
    let coder = |read_only| role("worker", "prefrontal/worker.swe@1", None, read_only);
    let checked = json!([{"provider":"command-check","subscriptions":[
        {"hook":"pre_tool","phase":"validate","tools":["bash"],"on_unavailable":"refuse"},
        {"hook":"post_assistant","phase":null,"tools":null,"on_unavailable":"pass"},
    ]}]);
    let (plan, role, steps, session, program) = match name {
        "fonso" => (
            Some(&seeded.fonso_plan),
            role(
                "head",
                "prefrontal/persona@1",
                Some(("@example/persona-gardener", "1.4.0")),
                false,
            ),
            checked,
            json!({"runner":"example-runner","harness":"opencode2","session":"ses_one"}),
            Value::Null,
        ),
        "worker-package-role" => (
            Some(&seeded.first_plan),
            role(
                "worker",
                "prefrontal/worker.swe@1",
                Some(("@example/role-coder", "1.2.3")),
                false,
            ),
            checked,
            json!({"runner":"broca","harness":"broca","session":"bg_package"}),
            Value::Null,
        ),
        "reviewer-seat" => (
            None,
            role("worker", "prefrontal/panelist@1", None, true),
            json!([]),
            json!({"runner":"broca","harness":"broca","session":"seat-one"}),
            Value::Null,
        ),
        "current-plan-after-a-change" => (
            Some(&seeded.second_plan),
            coder(true),
            json!([]),
            json!({"runner":"broca","harness":"broca","session":"bg_built_in"}),
            Value::Null,
        ),
        _ => (
            Some(&seeded.first_plan),
            coder(false),
            checked,
            json!({"runner":"broca","harness":"broca","session":"bg_built_in"}),
            if name == "program-run" {
                json!({"run_id":"run-one"})
            } else {
                Value::Null
            },
        ),
    };
    if let Some(plan) = plan {
        assert_eq!(answer["plan_id"], plan_identity(plan).unwrap(), "{name}");
    }
    assert_eq!(answer["role"], role, "{name}");
    assert_eq!(answer["step_transforms"], steps, "{name}");
    assert_eq!(answer["session"], session, "{name}");
    assert_eq!(answer["program"], program, "{name}");
    assert_eq!(
        answer["agent"],
        json!({"agent_id":FONSO,"name":"Willow"}),
        "{name}"
    );
    assert_eq!(
        answer["project"],
        json!({"project_id":"project-one","name":"Garden planner"}),
        "{name}"
    );
}
