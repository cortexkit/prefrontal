mod agent_manifest;
mod attribution_job_vectors;
mod fleet_status_vectors;
mod locate;
mod remote_invite_vectors;
mod runner_head_refresh;
#[test]
fn writes_census_is_a_manager_query() {
    let operations = super::manager_manifest_operations();
    let census = operations
        .iter()
        .find(|op| op.name == "diagnostics.writes_census")
        .unwrap();
    assert!(matches!(
        census.kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    ));
    assert!(prefrontal_core_module::manager_runtime::ManagerRuntime::handles(&census.name));
}
use super::*;
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core_module::projects_consumer::{
    LazyProjectsConsumer, ProjectResolveVia, ProjectStampError, ProjectsResolveResult,
    RegistryCallError, RegistryCatalogAnswer, RegistryDialer, RegistryLink, UnavailableCause,
};
use std::{future::Future, pin::Pin};
use subc_client_rs::test_support::{FrameType, ModuleHarness};

#[tokio::test]
async fn inbound_tool_provider_refuses_broad_roots_before_initialization() {
    use prefrontal_test_support::test_absolute_path;
    use subc_protocol::error_codes::BIND_BUSY;
    let handler = CoreHandler::new(
        prefrontal_core::MODULE_ID.into(),
        PathBuf::from("/missing/subc.json"),
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    for (root, code) in [
        (test_absolute_path!("/"), "project_root_too_broad"),
        (test_absolute_path!("/."), "project_root_too_broad"),
        (test_absolute_path!("//"), "project_root_too_broad"),
        (&std::env::var("HOME").unwrap(), "project_root_too_broad"),
        (test_absolute_path!("/work/project"), BIND_BUSY),
    ] {
        let stamp = head_scope_stamp().with_workdir(Some(root.into()));
        let decision = handler
            .on_bind(
                &RouteBindRequest::new(
                    RouteHandle::detached(94, 1),
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("opencode", "head"),
                )
                .with_scope(stamp),
            )
            .await;
        assert!(format!("{decision:?}").contains(code), "{decision:?}");
    }
}

pub(super) fn no_project_broca_bind(channel: u16, session: &str) -> RouteBindRequest {
    RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ToolProvider {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(BROCA_TOOL_ROUTE_HARNESS, session),
    )
    .with_principal(subc_protocol::Principal::Reserved {
        module_id: "broca".into(),
    })
}

include!("bind_identity_tests/workspace_placement.rs");

#[tokio::test]
async fn direct_root_management_bind_uses_global_config_and_serves_operator_requests() {
    let (handler, head) = session_state_fixture_with_manager("opencode", true, |manager| {
        use prefrontal_core_module::core_config::applied::fixtures::view;
        manager
            .apply_managed_settings(view(
                Some(json!({"plans":{"apply_at_next_view":false}})),
                None,
            ))
            .unwrap();
    })
    .await;
    let state = handler.state().unwrap();
    seed_desktop_workspace_placement(&state.store, &head.route_origin_path);
    let authority = Arc::new(SwitchableBindAuthority {
        stamp: std::sync::Mutex::new(ProjectStampOutcome::Unavailable {
            project_id: "must-not-be-used".into(),
            cause: UnavailableCause::UnknownModule,
        }),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    state.projects_consumer.store(authority.clone());
    seed_operator_room(
        &state,
        "rm_root_desktop",
        prefrontal_core::rooms::types::RoomKind::Channel,
    );
    crate::dispatch::dispatch(
        "ask.record",
        json!({"requestID":"ask-root-desktop", "recipientKind":"user",
            "askerSessionID":"ses_caller", "question":"Proceed?", "askedAt":1000}),
        &state.store,
        None,
    )
    .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let desktop = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(941, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_peer(operator_app_authority::desktop_operator_peer()),
        )
        .await;
    let context = state.route_contexts.lock().unwrap().records[&desktop].clone();
    assert_eq!(context.surface, RouteSurface::Management);
    assert_eq!(
        context.caller_project_from_stamp_or_unstamped_route(),
        CallerProject {
            folder: None,
            project_id: None
        }
    );
    assert!(context.binding_snapshot().is_none());
    assert_eq!(authority.calls.load(Ordering::SeqCst), 0);
    let call = |method: &str, params: Value| {
        serde_json::to_vec(&json!({"method": method, "params": params})).unwrap()
    };
    for (method, params) in [
        ("fleet.status", json!({})),
        (
            "board.state",
            json!({"agentId":state.store.find_live_agent_id_by_residence_session("opencode", "ses_caller").unwrap().unwrap()}),
        ),
        ("ask.list_pending_for_user", json!({})),
        (
            "rooms.post",
            json!({"roomId":"rm_root_desktop", "text":"From desktop",
            "harness":"ck-desktop", "sessionId":"ckdesk-install",
            "sendId":"root-post", "callerDirectory":"/forged"}),
        ),
        (
            "rooms.read_for_user",
            json!({"roomId":"rm_root_desktop", "sinceSeq":0}),
        ),
    ] {
        let corr = module.send_request(desktop, call(method, params)).await;
        let reply = module.read_reply(desktop, corr).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{method}: {}",
            String::from_utf8_lossy(&reply.body)
        );
        let value: Value = serde_json::from_slice(&reply.body).unwrap();
        assert!(value.get("result").is_some(), "{method}: {value}");
        if method == "ask.list_pending_for_user" {
            assert!(value["result"]
                .as_array()
                .unwrap()
                .iter()
                .any(|ask| ask["requestID"] == "ask-root-desktop"));
        }
    }
    let room = state.store.get_room("rm_root_desktop").unwrap().unwrap();
    let person = room
        .members
        .iter()
        .find(|member| member.identity == prefrontal_core_store::operator_identity())
        .unwrap();
    assert_eq!(person.last_route, None);

    assert!(state
        .manager
        .core_config_files()
        .project_id(Path::new("/"))
        .is_none());
    assert_eq!(
        state
            .manager
            .core_config_files()
            .latest(
                context
                    .caller_project_from_stamp_or_unstamped_route()
                    .folder
            )
            .unwrap()
            .pointer("/plans/apply_at_next_view"),
        Some(&json!(false))
    );
    module.shutdown().await;
}

#[tokio::test]
async fn no_project_bind_serves_metadata_and_held_call_controls() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let authority = Arc::new(SwitchableBindAuthority {
        stamp: std::sync::Mutex::new(ProjectStampOutcome::Unavailable {
            project_id: "must-not-be-used".into(),
            cause: UnavailableCause::UnknownModule,
        }),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    state.projects_consumer.store(authority.clone());
    let bind = no_project_broca_bind(94, "unscoped-broca");
    let decision = handler.on_bind(&bind).await;
    let context = state
        .route_contexts
        .lock()
        .unwrap()
        .records
        .get(&bind.handle)
        .unwrap_or_else(|| panic!("{decision:?}"))
        .clone();
    assert_eq!(authority.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        context.caller_project_from_stamp_or_unstamped_route(),
        CallerProject {
            folder: None,
            project_id: None,
        }
    );
    assert!(context.binding_snapshot().is_none());
    assert!(project_config_refusal(&state.manager, Some(&context), None)
        .await
        .is_none());
    state
        .manager
        .serve_core_config_project(None, None)
        .await
        .unwrap();
    assert!(state
        .manager
        .core_config_files()
        .project_id(Path::new("/"))
        .is_none());
    assert!(state
        .route_contexts
        .lock()
        .unwrap()
        .last_successful_classify
        .is_empty());

    let served =
        prefrontal_core_module::forwarding_provider::ServedTools::from_catalog_modules(&[]);
    let catalog = outcome_json(serve_tool_catalog(
        &state,
        &context,
        prefrontal_core::MODULE_ID,
        &json!({"preset":"head"}),
        &served,
    ))
    .unwrap();
    assert!(catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "sidekick"));
    let error = outcome_json(serve_tool_catalog(
        &state,
        &context,
        prefrontal_core::MODULE_ID,
        &persona_request(json!({"provider":"anthropic","id":"claude-opus-5"})),
        &served,
    ))
    .unwrap_err();
    assert!(error.starts_with("system_text_scope_required"), "{error}");
    assert!(matches!(
        held_worker_asks::hold(&context, Some("unscoped:ordinary")),
        Ok(None)
    ));
    assert!(state
        .store
        .held_worker_ask_scope("unscoped:ordinary")
        .unwrap()
        .is_none());

    for (id, key) in [
        ("answered", "unscoped:answered"),
        ("scoped", "unscoped:scoped"),
    ] {
        let input = serde_json::from_value(json!({
            "requestID":id,"recipientKind":"parent_session","askerSessionID":"worker",
            "taskID":format!("held-{id}"),"parentSessionID":"parent","question":"Pick?","blocking":true,"askedAt":1,
        })).unwrap();
        state
            .store
            .record_held_worker_ask(
                &input,
                &[],
                &[],
                1024,
                &prefrontal_core_store::held_worker_ask::HeldWorkerAsk {
                    call_key: key,
                    scope: cortexkit_role_tool_provider::scope::ScopeIdentity {
                        owner: prefrontal_core::module_name!("reserved:", "").into(),
                        scope_ref: "0123456789abcdef0123456789abcdef".into(),
                        scope_epoch: 1,
                    },
                },
            )
            .unwrap();
    }
    state
        .store
        .persist_answer("answered", "A stored answer", 2)
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module.bind_route(bind).await;
    for (name, arguments) in [
        ("role.describe", json!({})),
        ("tool.withdraw", json!({"call_key":"unscoped:cancelled"})),
    ] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"name":name,"arguments":arguments})).unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{name}: {:?}",
            reply.body
        );
        let answer: Value = serde_json::from_slice(&reply.body).unwrap();
        assert!(answer.is_object(), "{name}: {answer}");
        if name == "tool.withdraw" {
            assert_eq!(answer["answer"], "unknown_call");
        }
    }
    let corr = module
        .send_request(
            route,
            br#"{"name":"tool.withdraw","arguments":{"call_key":"unscoped:scoped"}}"#.to_vec(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&reply.body).unwrap()["code"],
        "withdraw_not_permitted"
    );
    assert!(state
        .store
        .get("scoped")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());
    let corr = module
        .send_request(
            route,
            br#"{"name":"late_results","arguments":{"since":null}}"#.to_vec(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let feed: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(feed["entries"].as_array().unwrap().len(), 1);
    assert_eq!(feed["entries"][0]["call_key"], "unscoped:answered");
    assert_eq!(
        feed["entries"][0]["result"]["content"][0]["text"],
        "A stored answer"
    );
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(
                &json!({"name":"late_results.ack","arguments":{"through":feed["cursor"]}}),
            )
            .unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    assert_eq!(
        serde_json::from_slice::<Value>(&reply.body).unwrap(),
        json!({})
    );
    assert!(!state
        .store
        .task_has_held_worker_ask("held-answered")
        .unwrap());
    assert!(state.store.task_has_held_worker_ask("held-scoped").unwrap());

    for name in [
        "transform.declare",
        "transform.hook",
        "compaction.setup",
        "view.get",
        "compaction.ride",
    ] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"name":name,"arguments":{}})).unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{name}");
        assert_eq!(
            serde_json::from_slice::<Value>(&reply.body).unwrap()["code"],
            "unknown_tool",
            "{name}"
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn no_project_tools_refuse_before_filesystem_or_relay_work() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    let handler = initialized_handler();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(no_project_broca_bind(94, "unscoped-broca"))
        .await;
    for (name, arguments) in [
        (
            "edit",
            json!({"filePath":"/never-open","oldString":"before","newString":"after"}),
        ),
        ("bash", json!({"command":"exit 99","workdir":"/"})),
        ("git_history", json!({"path":"/never-open"})),
        ("read_json", json!({"path":"/never-open"})),
        ("knowhow", json!({"id":"skill"})),
        ("sidekick", json!({"tasks":[{"map":"a question"}]})),
        ("review", json!({"action":"list"})),
    ] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(
                    &json!({"name":name,"arguments":arguments,"call_key":"no-project:1"}),
                )
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Error,
            "{name}: {:?}",
            reply.body
        );
        let error: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error["code"], "project_required", "{name}: {error}");
        assert_eq!(
            error["message"], "This tool works on a project's files, and this session isn't bound to a project, so it can't run here.",
            "{name}: {error}"
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn no_project_recording_tools_keep_their_session_validation() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    let handler = initialized_handler();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(no_project_broca_bind(94, "unbound-recording-session"))
        .await;
    // A bind grants no gather or merge attempt. These calls must reach the
    // existing session checks, not acquire a project or bypass authorization.
    for (name, arguments, message) in [
        (
            "record_evidence",
            json!({"kind":"snippet","path":"base","startLine":1,"endLine":1,"source":{"tool":"read","args":{}}}),
            "no active gather for this session",
        ),
        (
            "emit_section",
            json!({"section_name":"design","body":"A section"}),
            "emit_section requires an active spec merge attempt",
        ),
    ] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(
                    &json!({"name":name,"arguments":arguments,"tool_call_id":"recording:1"}),
                )
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{name}: {:?}",
            reply.body
        );
        let answer: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(answer["isError"], true, "{name}: {answer}");
        assert!(
            answer["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains(message),
            "{name}: {answer}"
        );
    }
    module.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn no_project_sidekick_catalog_and_reader_use_the_stored_checkout() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let session = "sidekick-no-project-reader";
    let _binding = state
        .manager
        .register_sidekick_reader_for_test(session, root.clone());
    std::fs::write(root.join("evidence.json"), r#"{"stored_checkout":true}"#).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module.bind_route(no_project_broca_bind(94, session)).await;
    for digest_only in [false, true] {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "name":"tool.catalog", "arguments":{
                        "preset":"reader", "params":{}, "digest_only":digest_only,
                        "system_text":{"preset":"reader","params":{"role":"sidekick.map"}},
                    }
                }))
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{:?}", reply.body);
        let answer: Value = serde_json::from_slice(&reply.body).unwrap();
        assert!(answer["catalog_digest"]
            .as_str()
            .is_some_and(|digest| !digest.is_empty()));
        if !digest_only {
            assert_eq!(
                answer["system_text"]["text"],
                "Frozen sidekick reader instructions"
            );
            assert!(answer["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == "read_json"));
        }
    }
    let corr = module
        .send_request(
            route,
            br#"{"name":"read_json","arguments":{"path":"evidence.json"},"call_key":"read:1"}"#
                .to_vec(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let answer: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(answer["isError"], false, "{answer}");
    assert!(answer["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("stored_checkout"));
    module.shutdown().await;
}

#[tokio::test]
async fn no_project_sentinel_does_not_override_a_scoped_workdir() {
    let (handler, root) = initialized_handler_at();
    let mut stamp = head_scope_stamp();
    stamp.workdir = Some(root.to_string_lossy().into_owned());
    stamp.project_id = Some("pj-stamped".into());
    let bind = no_project_broca_bind(94, "scoped-broca").with_scope(stamp);
    let decision = handler.on_bind(&bind).await;
    let state = handler.state().unwrap();
    let bindings = state.route_contexts.lock().unwrap();
    let caller = bindings
        .records
        .get(&bind.handle)
        .unwrap_or_else(|| panic!("{decision:?}"))
        .caller_project_from_stamp_or_unstamped_route();
    assert_eq!(caller.folder, Some(root.as_path()));
    assert_eq!(caller.project_id, Some("pj-stamped"));
    drop(bindings);
    let decision = handler
        .on_bind(
            &no_project_broca_bind(95, "scoped-without-workdir").with_scope(head_scope_stamp()),
        )
        .await;
    assert_eq!(
        state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&RouteHandle::detached(95, 1))
            .unwrap_or_else(|| panic!("{decision:?}"))
            .caller_project_from_stamp_or_unstamped_route(),
        CallerProject {
            folder: None,
            project_id: None
        }
    );
}

struct FakeBindAuthority {
    stamp: ProjectStampOutcome,
}

impl prefrontal_core_module::projects_consumer::ProjectsConsumer for FakeBindAuthority {
    fn resolve<'a>(
        &'a self,
        _canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn stamp_project_id<'a>(
        &'a self,
        _input_path: &'a Path,
        _deadline: &'a prefrontal_core_module::projects_consumer::ProjectDeadlineContext,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectStampOutcome, ProjectStampError>> + Send + 'a>>
    {
        let stamp = self.stamp.clone();
        Box::pin(async move { Ok(stamp) })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[test]
fn agent_project_ids_bypass_route_scope_and_reach_registry_authority() {
    assert!(!route_project_scope_applies("agent.create"));
    assert!(!route_project_scope_applies("agent.list"));
    assert!(route_project_scope_applies("work.list"));
}

#[test]
fn policy_project_ids_are_domain_data_never_route_scope_claims() {
    // The id-form resolve exists for rootless pollers whose route bind can never match
    // the project they ask about; the cross-check would make the form unusable for its
    // intended consumer. The shared test vectors can't catch this, because they pin
    // params, not bindings.
    assert!(!route_project_scope_applies("policy.resolve"));
    assert!(!route_project_scope_applies("policy.park"));
    assert!(!route_project_scope_applies("policy.set"));
    assert!(route_project_scope_applies("work.list"));
}

#[test]
fn work_delegations_is_a_query_served_by_manager_runtime_and_the_boot_breaker() {
    let operation = manager_manifest_operations()
        .into_iter()
        .find(|operation| {
            operation.name == prefrontal_core_module::work_delegations::OP_DELEGATIONS
        })
        .expect("work.delegations manifest entry");
    assert!(matches!(
        operation.kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    ));
    assert!(ManagerRuntime::handles(
        prefrontal_core_module::work_delegations::OP_DELEGATIONS
    ));
    assert!(breaker_allows_method(
        prefrontal_core_module::work_delegations::OP_DELEGATIONS
    ));
}

#[test]
fn harness_delivery_operations_have_exact_kinds_and_manager_handles() {
    use subc_protocol::manifest::ManagementOperationKind;
    for (name, kind) in [
        ("delivery.still_current", ManagementOperationKind::Query),
        ("delivery.receipt", ManagementOperationKind::Mutate),
    ] {
        let operations = manager_manifest_operations();
        let matches = operations
            .iter()
            .filter(|op| op.name == name)
            .collect::<Vec<_>>();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].kind, kind);
        assert!(ManagerRuntime::handles(name));
    }
}

#[test]
fn codemode_scope_operations_are_manager_mutations() {
    for name in [
        prefrontal_core_module::codemode_scope::OPEN,
        prefrontal_core_module::codemode_scope::CLOSE,
    ] {
        assert!(ManagerRuntime::handles(name));
        let matches: Vec<_> = manager_manifest_operations()
            .into_iter()
            .filter(|op| op.name == name)
            .collect();
        assert_eq!(matches.len(), 1);
        assert_eq!(
            matches[0].kind,
            subc_protocol::manifest::ManagementOperationKind::Mutate
        );
    }
}

#[test]
fn athena_pause_controls_are_manager_mutations() {
    for name in ["athena.pause", "athena.resume"] {
        let operations: Vec<_> = manager_manifest_operations()
            .into_iter()
            .filter(|op| op.name == name)
            .collect();
        assert_eq!(operations.len(), 1);
        assert_eq!(operations[0].kind, ManagementOperationKind::Mutate);
        assert!(ManagerRuntime::handles(name));
    }
}

#[tokio::test]
async fn retired_elicitation_ops_are_absent_from_manifest_handles_and_dispatch() {
    let operations = manifest_operations()
        .into_iter()
        .chain(manager_manifest_operations())
        .collect::<Vec<_>>();
    assert!(operations
        .iter()
        .all(|op| !op.name.starts_with("elicitation.")));
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let manager = &state.manager;
    for suffix in [
        "request",
        "get",
        "verify_approval",
        "answers",
        "ack",
        "await",
        "report_execution",
        "list_pending_for_user",
        "answer",
        "withdraw",
        "freeze",
        "retire",
    ] {
        let method = format!("elicitation.{suffix}");
        assert!(
            !ManagerRuntime::handles(&method),
            "retired operation is handled: {method}"
        );
        assert_eq!(
            manager.dispatch(&method, json!({})).await.unwrap_err().code,
            "unknown_method",
            "{method}"
        );
    }
}

#[tokio::test]
async fn operator_import_scoped_session_passes_primary_gate_without_importing() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    let (handler, scoped) = session_state_fixture("opencode", true).await;
    let root = scoped.route_origin_path.clone();
    let state = handler.state().unwrap();
    let session = "ses_caller";
    prefrontal_core_module::identity_test_support::await_first_identity_import(&state.store);
    state.store.with_board_write_for_test(|conn| conn.execute("INSERT INTO agent_identity_replica_agent (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json) SELECT agent_id,'Caller',1,1,'caller','[]','head','pj-caller',1,1,1,'{}' FROM agent_residence WHERE json_extract(residence_address_json,'$.session')=?1", [session])).unwrap();
    // An absent source proves admission reached source verification, but
    // prevents enrollment, any relay call, and any actual import.
    let source = root.join("never-created-snapshot.db");
    assert!(!source.exists());
    let params = json!({
        "snapshot_path": source,
        "expected_digest": format!("sha256:{}", "0".repeat(64)),
        "request_key": "operator-route-proof",
        "actor": "ALF"
    });
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (channel, harness, bound_session, forged_caller, expected_code) in [
        (
            121,
            "opencode",
            "ses_foreign",
            Some(session),
            "session_scope_mismatch",
        ),
        (122, "opencode", session, None, "invalid_request"),
        (
            123,
            "opencode",
            session,
            Some("ses_foreign"),
            "session_scope_mismatch",
        ),
    ] {
        let route = module
            .bind_route(
                full_request_route_bind(
                    channel,
                    harness,
                    bound_session,
                    subc_protocol::Principal::Direct,
                )
                .with_scope(scoped.scope.clone().unwrap()),
            )
            .await;
        let mut request_params = params.clone();
        if let Some(caller) = forged_caller {
            request_params["callerHarness"] = json!("opencode");
            request_params["callerSession"] = json!(caller);
        }
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":"agent.import","params":request_params}))
                    .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let reply: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            reply["code"], expected_code,
            "{harness}/{bound_session}: {reply}"
        );
        if expected_code == "invalid_request" {
            assert_eq!(reply["message"], "import source failed source_unreadable");
            assert_eq!(reply["detail"]["check"], "source_unreadable");
            assert_eq!(reply["detail"]["snapshot_path"], json!(source));
        }
        assert!(state
            .store
            .agent_identity_import_enrollment()
            .unwrap()
            .is_none());
        assert!(state
            .store
            .agent_identity_relay_intent("operator-route-proof")
            .unwrap()
            .is_none());
    }
    assert!(!source.exists());
    module.shutdown().await;
}

fn core_request_vector_dir(family: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(family)
}

fn core_request_vectors(family: &str) -> Vec<(String, Vec<u8>)> {
    let directory = core_request_vector_dir(family);
    let mut vectors = std::fs::read_dir(&directory)
        .unwrap_or_else(|error| panic!("read {}: {error}", directory.display()))
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.path(),
            )
        })
        .filter(|(name, path)| {
            name.starts_with("request.") && path.extension().is_some_and(|ext| ext == "json")
        })
        .map(|(name, path)| (name, std::fs::read(path).unwrap()))
        .collect::<Vec<_>>();
    vectors.sort_by(|left, right| left.0.cmp(&right.0));
    assert!(!vectors.is_empty(), "{family} must contain request vectors");
    vectors
}

fn full_request_route_bind(
    channel: usize,
    harness: &str,
    session: &str,
    principal: subc_protocol::Principal,
) -> RouteBindRequest {
    RouteBindRequest::new(
        RouteHandle::detached(channel as _, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, session),
    )
    .with_principal(principal)
}

fn seed_notice_route_scopes(
    handler: &CoreHandler,
    root: &Path,
    head_scope_ref: &str,
    head_epoch: i64,
    worker: bool,
) {
    let state = handler.state().unwrap();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let head = state
        .store
        .create_agent_row(&prefrontal_core_store::agent_registry::CreateAgentRow {
            name: "Notice Vector Head".into(),
            tag: "notice-vector-head".into(),
            role: prefrontal_core_store::agent_registry::AgentRole::Head,
            project_id: Some("pj-scoped".into()),
            workspace_id: None,
            persona_ref: None,
            residence: prefrontal_core_store::agent_registry::AgentResidence {
                machine_id: machine.machine_id,
                harness: prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode,
                address_json: json!({
                    "version": 1,
                    "server": "local",
                    "session": "ses_head"
                })
                .to_string(),
                epoch: 1,
                state: prefrontal_core_store::agent_registry::ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    state
        .store
        .register_head_session_scope(&head.agent_id, head_epoch)
        .unwrap();
    let connection = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    connection
        .execute(
            "UPDATE session_scope SET scope_ref=?1, scope_epoch=?2 WHERE agent_id=?3",
            rusqlite::params![head_scope_ref, head_epoch, head.agent_id],
        )
        .unwrap();

    if worker {
        state
            .store
            .record_task(
                &prefrontal_core::manager::RecordTaskInput {
                    background_task_id: "bg_notice_vector".into(),
                    parent_session_id: Some("ses_head".into()),
                    parent_directory: Some(root.to_string_lossy().into_owned()),
                    owner_provider_id: Some("provider-vector".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    agent: Some("mason".into()),
                    ..Default::default()
                },
                now_ms() as i64,
            )
            .unwrap();
        let task = state.store.get_task("bg_notice_vector").unwrap().unwrap();
        state
            .store
            .set_task_session(
                "bg_notice_vector",
                "ses_worker",
                task.row_version,
                now_ms() as i64,
            )
            .unwrap();
        connection
            .execute(
                "UPDATE session_scope SET scope_ref='22222222222222222222222222222222', scope_epoch=3 WHERE task_id='bg_notice_vector'",
                [],
            )
            .unwrap();
    }
}

#[tokio::test]
async fn tool_permission_notice_full_request_vectors_reach_the_route_handler() {
    let (handler, root) = initialized_handler_at();
    seed_notice_route_scopes(&handler, &root, "11111111111111111111111111111111", 7, true);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(full_request_route_bind(
            201,
            "cingulate",
            "permission-notices",
            subc_protocol::Principal::Reserved {
                module_id: "cingulate".into(),
            },
        ))
        .await;

    for (name, request) in core_request_vectors("tool-permission-notices-v1") {
        let corr = module.send_request(route, request).await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{name}");
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["result"]["ok"], true, "{name}: {body}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn consent_late_answer_full_request_vectors_reach_the_route_handler() {
    let (handler, root) = initialized_handler_at();
    seed_notice_route_scopes(
        &handler,
        &root,
        "33333333333333333333333333333333",
        3,
        false,
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(full_request_route_bind(
            202,
            "cingulate",
            "permission-notices",
            subc_protocol::Principal::Reserved {
                module_id: "cingulate".into(),
            },
        ))
        .await;

    for (name, request) in core_request_vectors("consent-late-answer-v1") {
        let corr = module.send_request(route, request).await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{name}");
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["result"]["ok"], true, "{name}: {body}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn former_marker_matches_an_ordinary_unstamped_route_on_the_wire() {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core_store::artifact::ArtifactQueryScope;
    use prefrontal_core_store::reviews::{CreateReviewInput, NoteInput, ReviewParty};
    use subc_protocol::Principal;

    let (handler, root) = initialized_handler_at();
    seed_notice_route_scopes(&handler, &root, "11111111111111111111111111111111", 7, true);
    let state = handler.state().unwrap();
    let agent = state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_head")
        .unwrap()
        .unwrap();
    let review = state
        .store
        .review_create(&CreateReviewInput {
            review_id: Some("rv_marker_regression".into()),
            agent_id: agent.clone(),
            opened_by: ReviewParty::user(),
            subject_kind: "artifact".into(),
            subject: json!({"artifact":"art_0000000000000001"}),
            file_computer: None,
            file_path: None,
            attachment_source: None,
            version: "v1".into(),
            snapshot: None,
            notes: vec![NoteInput {
                client_note_id: None,
                kind: "comment".into(),
                anchor: None,
                text: "Review note".into(),
                replacement: None,
                severity: None,
                attachments: vec![],
            }],
            send: None,
            ask_request_id: None,
            notify_agent: false,
            now: 1,
        })
        .unwrap()
        .unwrap();
    let before_review = state.store.review_get(&review.review_id).unwrap().unwrap();

    async fn send(
        module: &mut ModuleHarness,
        route: RouteHandle,
        request: Value,
    ) -> (FrameType, Value) {
        let corr = module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let reply = module.read_reply(route, corr).await;
        (
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        )
    }

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let cingulate = module
        .bind_route(full_request_route_bind(
            205,
            "cingulate",
            "permission-notices",
            Principal::Reserved {
                module_id: "cingulate".into(),
            },
        ))
        .await;
    let (kind, body) = send(
        &mut module,
        cingulate,
        serde_json::from_str(include_str!(
            "../../../test-vectors/tool-permission-notices-v1/request.notice-head_ask.json"
        ))
        .unwrap(),
    )
    .await;
    assert_eq!(kind, FrameType::Response, "{body}");
    assert_eq!(body["result"]["ok"], true, "{body}");
    let before_ask = AskStore::get(state.store.as_ref(), "acc_1")
        .unwrap()
        .unwrap();
    let revision = state
        .store
        .ask_reminder_state("acc_1")
        .unwrap()
        .unwrap()
        .revision;
    let mut first_replies = None;
    for (channel, harness, session) in [
        (206, "alfonso", "prefrontal"),
        (208, "terminal", "other-bind"),
    ] {
        let route = module
            .bind_route(full_request_route_bind(
                channel,
                harness,
                session,
                Principal::Direct,
            ))
            .await;
        let tools = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached((channel + 1) as _, 1),
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new(harness, session),
                )
                .with_principal(Principal::Direct),
            )
            .await;
        let mut replies = Vec::new();
        for (method, params, code) in [
            (
                "manager.prompt",
                json!({"backgroundTaskId":"acc_1","prompt":"deny","callerSession":"ses_head"}),
                "unauthorized_caller",
            ),
            (
                "artifact.create",
                json!({"callerSession":"ses_head","kind":"link","title":"proof","mime":"text/html","url":"https://example.com/proof"}),
                "plain_connection_refused",
            ),
            // The persona flow handler classifies the actor before it decodes the body.
            (
                "persona.flows.list",
                json!({"agent":agent,"correlation":{"session_id":"ses_head"}}),
                "unauthorized",
            ),
            (
                "policy.set",
                json!({"callerHarness":"opencode","callerSession":"ses_head","domain":"release","gate_id":"publish","scope_kind":"agent","scope_id":agent,"verdict":"allow"}),
                "plain_connection_refused",
            ),
        ] {
            let (kind, body) =
                send(&mut module, route, json!({"method":method,"params":params})).await;
            assert_eq!(kind, FrameType::Error, "{harness} {method}: {body}");
            assert_eq!(body["code"], code, "{harness} {method}: {body}");
            replies.push(body);
        }
        let (kind, inbox) = send(
            &mut module,
            tools,
            json!({"name":"inbox","arguments":{"action":"dnd_set","minutes":1,"callerSession":"ses_head"}}),
        ).await;
        assert_eq!(kind, FrameType::Response, "{inbox}");
        assert_eq!(inbox["isError"], true, "{inbox}");
        assert_eq!(inbox["errorCode"], "caller_not_found", "{inbox}");
        replies.push(inbox);
        let (kind, review_reply) = send(
            &mut module,
            tools,
            json!({"name":"review","arguments":{"action":"reply","review":review.review_id,"note":review.notes[0].1,"text":"No change","callerSession":"ses_head"}}),
        ).await;
        assert_eq!(kind, FrameType::Error, "{review_reply}");
        assert_eq!(review_reply["code"], "project_required", "{review_reply}");
        replies.push(review_reply);
        let (kind, read) = send(
            &mut module,
            route,
            json!({"method":"policy.list","params":{"domain":"release","callerSession":"ses_head"}}),
        ).await;
        assert_eq!(kind, FrameType::Response, "{read}");
        assert_eq!(read["result"]["rules"], json!([]), "{read}");
        replies.push(read);
        if let Some(first) = &first_replies {
            assert_eq!(first, &replies);
        } else {
            first_replies = Some(replies);
        }
    }

    assert_eq!(
        AskStore::get(state.store.as_ref(), "acc_1").unwrap(),
        Some(before_ask)
    );
    assert!(!state
        .store
        .inbox_permission_explanation_recorded("acc_1", revision)
        .unwrap());
    assert!(state
        .store
        .list_artifacts(ArtifactQueryScope::Project("pj-scoped"), None)
        .unwrap()
        .is_empty());
    assert!(state.store.inbox_dnd_layers().unwrap().is_empty());
    assert_eq!(
        state.store.review_get(&review.review_id).unwrap(),
        Some(before_review)
    );
    module.shutdown().await;
}

#[tokio::test]
async fn artifact_lifecycle_notifies_the_bound_session_not_the_requested_actor() {
    let (handler, root) = initialized_handler_at();
    // Seeds a live head agent whose OpenCode session is "ses_head".
    seed_notice_route_scopes(
        &handler,
        &root,
        "44444444444444444444444444444444",
        1,
        false,
    );
    let state = handler.state().unwrap();
    let row = state
        .store
        .session_scope_for_ref("44444444444444444444444444444444")
        .unwrap()
        .unwrap();
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_attributes(record.attributes)
    .with_parent(record.parent)
    .with_workdir(Some(root.to_string_lossy().into_owned()))
    .with_project_id(Some("pj-scoped".into()))
    .with_owner_authorized(true);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            full_request_route_bind(
                205,
                "opencode",
                "ses_head",
                subc_protocol::Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
            )
            .with_scope(stamp),
        )
        .await;
    let request = json!({
        "method": "artifact.create",
        "params": {
            "callerSession": "ses_other",
            "kind": "link",
            "title": "proof",
            "mime": "text/html",
            "url": "https://example.com/proof"
        }
    });
    let context = state.route_contexts.lock().unwrap().records[&route].clone();
    let params = request["params"].clone();
    let principal = bound_session(Some(&context));
    assert_eq!(principal, Some("ses_head"));
    let binding = context.binding_snapshot();
    let result = dispatch::dispatch_with_attestation(
        "artifact.create",
        params,
        &state.store,
        context
            .caller_project_from_stamp_or_unstamped_route()
            .folder,
        principal,
        binding,
        None,
        false,
        &[],
        None,
    )
    .unwrap();
    emit_artifact_lifecycle_from_result(&state, principal, "artifact.create", &result, false);
    let artifact_id = result["artifact_id"]
        .as_str()
        .unwrap_or_else(|| panic!("artifact.create returned no id: {result}"))
        .to_string();

    let frame = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        state.manager.next_harness_v1_frame("ses_head"),
    )
    .await
    .expect("the calling session's projection has a queued event")
    .expect("the calling session received the artifact lifecycle event");
    let frame: Value = serde_json::from_slice(&frame).unwrap();
    assert_eq!(frame["body"]["kind"], "artifact_created", "{frame}");
    assert_eq!(
        frame["body"]["payload"]["artifactId"], artifact_id,
        "{frame}"
    );
    assert!(
        matches!(
            tokio::time::timeout(
                std::time::Duration::from_millis(200),
                state.manager.next_harness_v1_frame("ses_other"),
            )
            .await,
            Ok(Err(_))
        ),
        "the requested actor must not receive the artifact event"
    );
    module.shutdown().await;
}

#[tokio::test]
async fn session_management_full_request_vectors_reach_the_route_handler() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state
        .store
        .register_inbox_test_head("session-vector-head", "broca", "session-vector")
        .unwrap();
    state
        .store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "session-vector-head".into(),
                runner_module: "broca".into(),
                harness: "broca".into(),
                native_session: "session-vector".into(),
                project_root: root.to_string_lossy().into_owned(),
                model: json!({}),
                plan: json!({}),
                plan_identity: "session-vector-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(state
        .store
        .mark_runner_head_adopted("session-vector-head", "session-vector-plan", 1)
        .unwrap());
    // Capability discovery still reads manager-owned session lineage rather
    // than runner bindings. Seed that lineage without plugin registration.
    let task = state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "session-vector-lineage".into(),
                substrate: Some("broca".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    state
        .store
        .set_task_session(
            "session-vector-lineage",
            "session-vector",
            task.row_version,
            2,
        )
        .unwrap();
    state
        .manager
        .prepare_harness_subscription(&json!({"session_id":"session-vector"}))
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(full_request_route_bind(
            204,
            "opencode",
            "session-vector",
            subc_protocol::Principal::Direct,
        ))
        .await;

    let vectors = core_request_vectors("session-management-requests-v1");
    for (name, request) in vectors
        .iter()
        .filter(|(name, _)| name != "request.session-subscribe.json")
    {
        let corr = module.send_request(route, request.clone()).await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if name == "request.op-key.json" {
            let expected: Value = serde_json::from_slice(
                &std::fs::read(
                    core_request_vector_dir("session-management-requests-v1")
                        .join("expect.op-key.json"),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(reply.header.ty, FrameType::Error, "{name}: {body}");
            assert_eq!(body["code"], expected["code"], "{name}: {body}");
        } else {
            assert_eq!(reply.header.ty, FrameType::Response, "{name}: {body}");
            assert!(body.get("result").is_some(), "{name}: {body}");
        }
    }

    let (name, request) = vectors
        .iter()
        .find(|(name, _)| name == "request.session-subscribe.json")
        .expect("the session stream request is pinned");
    let corr = module.send_request(route, request.clone()).await;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if handler
                .inner
                .requests
                .unfinished()
                .iter()
                .any(|label| label.contains("session.subscribe"))
            {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                assert!(handler
                    .inner
                    .requests
                    .unfinished()
                    .iter()
                    .any(|label| label.contains("session.subscribe")));
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} did not remain open as a harness stream"));
    let _ = corr;
    module.shutdown().await;
}

#[tokio::test]
async fn delivery_full_request_vectors_reach_the_route_handler() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};

    let (handler, _) = initialized_handler_at();
    let vectors = core_request_vectors("delivery-requests-v1");
    let state = handler.state().unwrap();
    let mut seeded = std::collections::BTreeSet::new();
    for (name, request) in &vectors {
        let request: Value = serde_json::from_slice(request).unwrap();
        if request["method"] != "delivery.receipt" {
            continue;
        }
        let callback_request = &request["params"]["receipt"]["request"];
        let effect_id = callback_request["delivery_id"].as_str().unwrap();
        if !seeded.insert(effect_id.to_string()) {
            continue;
        }
        state
            .store
            .record_intent(
                &RecordIntentInput {
                    effect_id: effect_id.into(),
                    task_id: None,
                    effect_type: "notify_parent".into(),
                    target_session: Some(callback_request["session"].as_str().unwrap().into()),
                    owner_provider: "provider-vector".into(),
                    intent_epoch: 1,
                    transport: Some("live_server".into()),
                    payload_json:
                        json!({"parts":[{"type":"text","text":callback_request["text"]}]})
                            .to_string(),
                    reconcile_deadline: None,
                },
                10,
            )
            .unwrap_or_else(|error| panic!("seed {name}: {error}"));
    }

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(full_request_route_bind(
            205,
            "thalamus",
            "delivery-vector",
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core_module::flow_relay::HARNESS_MODULE_ID.into(),
            },
        ))
        .await;
    let order = [
        "request.still-current.json",
        "request.receipt-outcome-unknown.json",
        "request.receipt-withdrawn.json",
        "request.receipt-host-exited-resolution.json",
        "request.receipt-notice-landed.json",
        "request.receipt-unknown-reason.json",
    ];
    assert_eq!(
        vectors.len(),
        order.len(),
        "all delivery request bytes are replayed"
    );
    for expected_name in order {
        let (name, request) = vectors
            .iter()
            .find(|(name, _)| name == expected_name)
            .unwrap_or_else(|| panic!("missing {expected_name}"));
        let corr = module.send_request(route, request.clone()).await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if name == "request.receipt-unknown-reason.json" {
            let expected: Value = serde_json::from_slice(
                &std::fs::read(
                    core_request_vector_dir("delivery-requests-v1")
                        .join("expect.receipt-unknown-reason.json"),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(reply.header.ty, FrameType::Error, "{name}: {body}");
            assert_eq!(body["code"], expected["code"], "{name}: {body}");
        } else {
            assert_eq!(reply.header.ty, FrameType::Response, "{name}: {body}");
        }
        if name == "request.still-current.json" {
            assert_eq!(body["result"]["current"], true, "{name}: {body}");
        } else if name != "request.receipt-unknown-reason.json" {
            assert_eq!(body["result"]["ok"], true, "{name}: {body}");
        }
    }
    module.shutdown().await;
}

fn activate_empty_identity_registry(handler: &CoreHandler, root: &Path) {
    let state = handler.state().unwrap();
    prefrontal_core_module::identity_test_support::await_first_identity_import(&state.store);
    let connection = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    connection
        .execute(
            "UPDATE agent_identity_cutover SET state='import_committed'",
            [],
        )
        .unwrap();
    let snapshot: prefrontal_core_store::agent_identity_replica::IdentitySnapshot =
        serde_json::from_value(json!({
            "incarnation":"0123456789abcdef",
            "generation":17,
            "agents":[],
            "claims":[]
        }))
        .unwrap();
    let epoch = state
        .store
        .begin_agent_identity_sync("request-vector-test")
        .unwrap();
    state
        .store
        .replace_agent_identity_snapshot(&snapshot, epoch, 9_000)
        .unwrap();
}

#[tokio::test]
async fn gather_wait_status_full_request_vectors_reach_the_route_handler() {
    let (handler, _) = initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(full_request_route_bind(
            207,
            "pi",
            "pi-session",
            subc_protocol::Principal::Direct,
        ))
        .await;

    for (name, request) in core_request_vectors("gather-wait-status-requests-v1") {
        let corr = module.send_request(route, request).await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{name}");
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert!(body.get("result").is_some(), "{name}: {body}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn attribution_read_admits_only_operator_and_unscoped_astrocyte_and_validates_cursors() {
    assert!(ManagerRuntime::handles("attribution.read"));
    assert_eq!(
        manager_manifest_operations()
            .iter()
            .filter(|operation| operation.name == "attribution.read"
                && operation.kind == subc_protocol::manifest::ManagementOperationKind::Query)
            .count(),
        1
    );
    let (handler, _) = initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (channel, principal, allowed) in [
        (
            321,
            subc_protocol::Principal::Reserved {
                module_id: "astrocyte".into(),
            },
            true,
        ),
        (
            322,
            subc_protocol::Principal::Reserved {
                module_id: "other".into(),
            },
            false,
        ),
        (323, subc_protocol::Principal::Direct, true),
        (324, subc_protocol::Principal::Unverified, false),
        (325, subc_protocol::Principal::Direct, false),
    ] {
        let mut bind =
            full_request_route_bind(channel, "external-reader", "attribution-reader", principal);
        if channel == 323 {
            bind = bind.with_peer(operator_app_authority::desktop_operator_peer());
        }
        let route = module.bind_route(bind).await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":"attribution.read","params":{}})).unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if allowed {
            assert_ne!(reply.header.ty, FrameType::Error, "{body}");
            assert_eq!(body["result"]["next"], "0");
            assert_eq!(body["result"]["through"], 0);
            for params in [
                json!({"after":1}),
                json!({"after":"-1"}),
                json!({"after":""}),
                json!({"after":"9223372036854775808"}),
                json!({"limit":"bad"}),
            ] {
                let corr = module
                    .send_request(
                        route,
                        serde_json::to_vec(&json!({"method":"attribution.read","params":params}))
                            .unwrap(),
                    )
                    .await;
                let reply = module.read_reply(route, corr).await;
                assert_eq!(reply.header.ty, FrameType::Error);
                let body: Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(body["code"], "invalid_params", "{body}");
            }
        } else if channel == 325 {
            assert_eq!(body["code"], "operator_carrier_required", "{body}");
        } else {
            assert_eq!(body["code"], "not_permitted", "{body}");
        }
    }
    let route = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: "/project".into(),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: None,
        active_identity_aware: false,
        surface: RouteSurface::Management,
        harness: "broca".into(),
        session: "session".into(),
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "astrocyte".into(),
        }),
        principal: Some("reserved:astrocyte".into()),
        scope: Some(head_scope_stamp()),
        fed_operator: false,
    };
    let mut envelope = MethodEnvelope {
        method: "attribution.read".into(),
        params: json!({}),
        payload: None,
    };
    assert!(admit_read_request(
        &handler.state().unwrap(),
        PREFRONTAL_MODULE_ID,
        Some(&route),
        &mut envelope,
        SessionStateStamp::Run
    )
    .is_err());
    module.shutdown().await;
}

#[tokio::test]
async fn attribution_read_acknowledges_only_the_tracker_and_never_rewinds() {
    let (handler, root) = initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let conn = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    let mut tracker = None;
    for (channel, principal, after, admitted, expected_ack) in [
        (331, subc_protocol::Principal::Direct, "99", true, None),
        (
            332,
            subc_protocol::Principal::Reserved {
                module_id: "other".into(),
            },
            "99",
            false,
            None,
        ),
        (
            333,
            subc_protocol::Principal::Reserved {
                module_id: "astrocyte".into(),
            },
            "18",
            true,
            Some(18),
        ),
        (
            333,
            subc_protocol::Principal::Reserved {
                module_id: "astrocyte".into(),
            },
            "0",
            true,
            Some(18),
        ),
        (
            333,
            subc_protocol::Principal::Reserved {
                module_id: "astrocyte".into(),
            },
            "9",
            true,
            Some(18),
        ),
    ] {
        let route = if channel == 333 && tracker.is_some() {
            tracker.unwrap()
        } else {
            let mut bind = full_request_route_bind(
                channel,
                "external-reader",
                "attribution-reader",
                principal,
            );
            if channel == 331 {
                bind = bind.with_peer(operator_app_authority::desktop_operator_peer());
            }
            let route = module.bind_route(bind).await;
            if channel == 333 {
                tracker = Some(route);
            }
            route
        };
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "method": "attribution.read",
                    "params": {"after": after},
                }))
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty == FrameType::Response, admitted);
        let acknowledged: Option<i64> = conn
            .query_row(
                "SELECT acknowledged_seq FROM attribution_retention WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(acknowledged, expected_ack, "route {channel} after {after}");
    }
    module.shutdown().await;
}

#[test]
fn agent_for_host_session_is_a_query_in_manifest_and_manager_dispatch() {
    let name = prefrontal_core_module::agent_sync::OP_FOR_HOST_SESSION;
    assert!(ManagerRuntime::handles(name));
    let operations = manager_manifest_operations();
    let matches: Vec<_> = operations
        .iter()
        .filter(|operation| operation.name == name)
        .collect();
    assert_eq!(matches.len(), 1);
    assert_eq!(
        matches[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
}

#[tokio::test]
async fn agent_for_host_session_admits_direct_readers() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let direct = RouteContext {
        carrier: Some(subc_protocol::Principal::Direct),
        principal: Some("direct".into()),
        ..RouteContext::from_project_stamp(
            PathBuf::from("/retained/origin"),
            "pi".into(),
            "native-session".into(),
            RouteSurface::Management,
            1,
            ProjectStampOutcome::Resolved {
                project_id: "pj-scoped".into(),
                via: ProjectResolveVia::Registered,
            },
            1,
            false,
        )
    };
    let method = prefrontal_core_module::agent_sync::OP_FOR_HOST_SESSION;
    let params = json!({"harness":"pi","session":"native-session"});
    check_scoped_carrier_operation(&state, Some(&direct), method, &params).unwrap();
    assert_eq!(
        state
            .manager
            .dispatch_with_scope(None, method, params)
            .await
            .unwrap(),
        json!({"agent_id":null})
    );
}

#[tokio::test]
async fn retired_github_app_ops_are_absent_from_manifest_handles_and_dispatch() {
    let operations = manifest_operations()
        .into_iter()
        .chain(manager_manifest_operations())
        .collect::<Vec<_>>();
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    for method in [
        "github_identity.mint_begin",
        "github_identity.mint_complete",
    ] {
        assert!(!operations.iter().any(|op| op.name == method), "{method}");
        assert!(!agent_registry_ops::handles(method), "{method}");
        assert!(!ManagerRuntime::handles(method), "{method}");
        assert_eq!(
            state
                .manager
                .dispatch(method, json!({}))
                .await
                .unwrap_err()
                .code,
            "unknown_method",
            "{method}"
        );
    }
}

#[tokio::test]
async fn bind_uses_the_live_authoritys_non_derived_opaque_project_id() {
    let consumer = SharedProjectsConsumer::new(Arc::new(FakeBindAuthority {
        stamp: ProjectStampOutcome::Resolved {
            project_id: "opaque-authority:id:that-cannot-be-derived".to_string(),
            via: ProjectResolveVia::Registered,
        },
    }));
    let route = stamp_route_context(
        &consumer,
        PathBuf::from("/retained/origin"),
        "opencode".to_string(),
        "ses_bind".to_string(),
        RouteSurface::Management,
        1,
        10,
        false,
    )
    .await
    .unwrap();

    assert_eq!(
        route.classified_project_id.as_deref(),
        Some("opaque-authority:id:that-cannot-be-derived")
    );
    assert!(!route.provisional);
    assert_eq!(route.provisional_since, None);
}

/// A bind authority whose answer the test can switch, counting each stamp
/// it is asked for.
struct SwitchableBindAuthority {
    stamp: std::sync::Mutex<ProjectStampOutcome>,
    calls: std::sync::atomic::AtomicUsize,
}

impl prefrontal_core_module::projects_consumer::ProjectsConsumer for SwitchableBindAuthority {
    fn resolve<'a>(
        &'a self,
        _canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn stamp_project_id<'a>(
        &'a self,
        _input_path: &'a Path,
        _deadline: &'a prefrontal_core_module::projects_consumer::ProjectDeadlineContext,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectStampOutcome, ProjectStampError>> + Send + 'a>>
    {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let stamp = self.stamp.lock().unwrap().clone();
        Box::pin(async move { Ok(stamp) })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

/// A checkout that already bound reuses its stamp without asking
/// entorhinal again, even while entorhinal is down; a checkout that never
/// bound still refuses retryably during the outage, exactly as before.
#[tokio::test]
async fn repeat_binds_reuse_the_stamp_and_an_uncached_origin_still_refuses_while_entorhinal_is_down(
) {
    let scratch = |label: &str| {
        let origin = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-bind-stamp-cache-{label}-{}-{}",
            std::process::id(),
            now_ms()
        ));
        std::fs::create_dir_all(&origin).unwrap();
        origin
    };
    let bound = scratch("bound");
    let fresh = scratch("fresh");
    let authority = Arc::new(SwitchableBindAuthority {
        stamp: std::sync::Mutex::new(ProjectStampOutcome::Resolved {
            project_id: "pj-registered".to_string(),
            via: ProjectResolveVia::Registered,
        }),
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let consumer = SharedProjectsConsumer::new(authority.clone());
    let bind = |origin: &Path| {
        stamp_route_context(
            &consumer,
            origin.to_path_buf(),
            "opencode".to_string(),
            "ses_bind".to_string(),
            RouteSurface::Management,
            1,
            10,
            false,
        )
    };

    for _ in 0..2 {
        let route = bind(&bound).await.unwrap();
        assert_eq!(
            route.classified_project_id.as_deref(),
            Some("pj-registered")
        );
    }
    assert_eq!(
        authority.calls.load(Ordering::SeqCst),
        1,
        "the repeat bind made no entorhinal call"
    );

    *authority.stamp.lock().unwrap() = ProjectStampOutcome::Unavailable {
        project_id: "pj-derived".to_string(),
        cause: UnavailableCause::Transport,
    };
    let route = bind(&bound).await.unwrap();
    assert_eq!(
        route.classified_project_id.as_deref(),
        Some("pj-registered")
    );
    assert_eq!(authority.calls.load(Ordering::SeqCst), 1);

    match bind(&fresh).await {
        Err(error) => assert_eq!(
            error,
            RouteStampError::ClassificationUnavailable(UnavailableCause::Transport)
        ),
        Ok(route) => panic!(
            "an uncached origin bound during an outage as {:?}",
            route.classified_project_id
        ),
    }
    assert_eq!(authority.calls.load(Ordering::SeqCst), 2);
    let _ = std::fs::remove_dir_all(bound);
    let _ = std::fs::remove_dir_all(fresh);
}

#[tokio::test]
async fn mutation_proof_transport_failure_is_retryable_never_terminal() {
    let consumer = SharedProjectsConsumer::new(Arc::new(FakeBindAuthority {
        stamp: ProjectStampOutcome::Unavailable {
            project_id: "provisional-project-id".to_string(),
            cause: UnavailableCause::Transport,
        },
    }));
    let error = match stamp_route_context(
        &consumer,
        PathBuf::from("/retained/origin"),
        "opencode".to_string(),
        "ses_bind".to_string(),
        RouteSurface::Management,
        1,
        77,
        false,
    )
    .await
    {
        Err(error) => error,
        Ok(_) => panic!("transport failure must refuse the route bind"),
    };

    assert_eq!(
        error,
        RouteStampError::ClassificationUnavailable(UnavailableCause::Transport)
    );
    let never_classified =
        classification_unavailable_refusal(UnavailableCause::Transport, None, 30_000);
    assert_eq!(never_classified.code, "classification_unavailable");
    assert_ne!(never_classified.code, "project_origin_unclassifiable");
    assert!(never_classified.message.contains("retry_after_ms=100"));
    assert!(never_classified
        .message
        .contains("no successful classify observation"));
    assert!(!never_classified
        .message
        .contains("last successful classify"));

    let previously_classified =
        classification_unavailable_refusal(UnavailableCause::Transport, Some(12_000), 30_999);
    assert!(previously_classified
        .message
        .contains("last successful classify 18s ago"));
    assert!(!previously_classified
        .message
        .contains("no successful classify observation"));
}

/// A daemon whose registry answers come from the test. The dial always
/// succeeds and resolve always fails, so only the catalog answer decides
/// between binding and refusing.
struct ScriptedDaemon {
    resolve_error: RegistryCallError,
    catalog: Result<RegistryCatalogAnswer, String>,
}

impl RegistryLink for ScriptedDaemon {
    fn call(
        &self,
        _body: Vec<u8>,
        _timeout: std::time::Duration,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, RegistryCallError>> + Send + '_>> {
        let error = self.resolve_error.clone();
        Box::pin(async move { Err(error) })
    }

    fn registry_in_catalog(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<RegistryCatalogAnswer, String>> + Send + '_>> {
        let answer = self.catalog.clone();
        Box::pin(async move { answer })
    }
}

struct ScriptedDialer(Arc<ScriptedDaemon>);

impl RegistryDialer for ScriptedDialer {
    fn dial(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Arc<dyn RegistryLink>, String>> + Send + '_>> {
        let link = Arc::clone(&self.0) as Arc<dyn RegistryLink>;
        Box::pin(async move { Ok(link) })
    }
}

async fn stamp_against_scripted_daemon(
    origin: &Path,
    resolve_error: RegistryCallError,
    catalog: Result<RegistryCatalogAnswer, String>,
) -> Result<RouteContext, RouteStampError> {
    let consumer = SharedProjectsConsumer::new(Arc::new(LazyProjectsConsumer::with_dialer(
        Arc::new(ScriptedDialer(Arc::new(ScriptedDaemon {
            resolve_error,
            catalog,
        }))),
        Arc::new(|_: &str| {}),
    )));
    stamp_route_context(
        &consumer,
        origin.to_path_buf(),
        "opencode".to_string(),
        "ses_bind".to_string(),
        RouteSurface::Management,
        1,
        50,
        false,
    )
    .await
}

/// Entorhinal is a required capability, so a daemon whose catalog lacks it
/// is mid-outage (a restart or a crash). A bind stamped with the
/// directory-derived id then would keep that id for the route's life while
/// peer messages carry the registered id, so every outcome below refuses
/// retryably, whether the catalog lacks the registry or it is only down.
#[tokio::test]
async fn bind_refuses_retryably_while_the_registry_is_absent_or_down() {
    let origin = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-bind-registry-absent-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&origin).unwrap();
    let transport = || {
        RegistryCallError::Transport(
            "route.open failed for target entorhinal: unknown_module".to_string(),
        )
    };

    for (resolve_error, catalog, cause) in [
        (
            transport(),
            Ok(RegistryCatalogAnswer::NotRegistered),
            UnavailableCause::UnknownModule,
        ),
        (
            RegistryCallError::Module {
                code: "module_timeout".to_string(),
                message: String::new(),
            },
            Ok(RegistryCatalogAnswer::NotRegistered),
            UnavailableCause::ModuleTimeout,
        ),
        (
            transport(),
            Ok(RegistryCatalogAnswer::Registered),
            UnavailableCause::Transport,
        ),
        (
            transport(),
            Err("catalog.list failed".to_string()),
            UnavailableCause::Transport,
        ),
    ] {
        match stamp_against_scripted_daemon(&origin, resolve_error, catalog).await {
            Err(error) => {
                assert_eq!(error, RouteStampError::ClassificationUnavailable(cause))
            }
            Ok(_) => panic!("a registry that can recover must refuse as retryable ({cause:?})"),
        }
    }
    let _ = std::fs::remove_dir_all(origin);
}

/// The stamp a daemon puts on a route admitted under a core-owned head
/// scope, with the attributes a head carries.
#[tokio::test]
async fn elicitation_c9_bound_host_plain_ask_record_uses_residence_not_payload_session() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let db = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    db.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('machine-ask-head','local','local')", []).unwrap();
    db.execute("INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES ('agent_head','ALF','alf','assistant','machine-ask-head','opencode','{\"server\":\"srv\",\"session\":\"ses_head\",\"version\":1}',0,'live',1,1)", []).unwrap();
    let route = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: root.clone(),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: None,
        active_identity_aware: true,
        harness: "opencode".into(),
        session: "ses_head".into(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: Some("direct".into()),
        carrier: Some(subc_protocol::Principal::Direct),
        scope: None,
    };
    for (id, session, bound, expected) in [
        ("ask_head", "ses_head", Some(&route), Some("agent_head")),
        (
            "ask_other",
            "different-payload-session",
            Some(&route),
            Some("agent_head"),
        ),
        ("ask_missing", "ses_head", None, None),
    ] {
        let mut params = json!({"requestID":id,"recipientKind":"user","askerSessionID":session,"question":"Proceed?","askedAt":1000,"__ask_head_agent_id":"forged-agent"});
        stamp_plain_ask_head(&mut params, bound, &state).await;
        dispatch::dispatch("ask.record", params, &state.store, None).unwrap();
        // Placement is stored; a head's own ask keeps it off the wire.
        let stored: Option<String> = db
            .query_row(
                "SELECT head_agent_id FROM ask_requests WHERE request_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored.as_deref(), expected);
        let get =
            dispatch::dispatch("ask.get", json!({"requestID":id}), &state.store, None).unwrap();
        assert!(get.get("headAgentId").is_none(), "{get}");
    }
    let missing = RouteContext {
        session: "no-live-residence".into(),
        ..route
    };
    let mut params = json!({"requestID":"ask_no_residence","recipientKind":"user","askerSessionID":"ses_head","question":"Proceed?","askedAt":1000,"__ask_head_agent_id":"forged-agent"});
    stamp_plain_ask_head(&mut params, Some(&missing), &state).await;
    dispatch::dispatch("ask.record", params, &state.store, None).unwrap();
    let get = dispatch::dispatch(
        "ask.get",
        json!({"requestID":"ask_no_residence"}),
        &state.store,
        None,
    )
    .unwrap();
    assert!(get.get("headAgentId").is_none());
    let placed: i64 = db
        .query_row(
            "SELECT count(*) FROM ask_requests WHERE head_agent_id IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(placed, 2);
}

#[test]
fn thalamus_opencode_worker_helper_route_requires_worker_scope_and_runner_carrier() {
    let mut stamp = head_scope_stamp();
    stamp.kind = subc_protocol::scope::ScopeKind::Worker;
    let mut route = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: "/project".into(),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: None,
        active_identity_aware: false,
        surface: RouteSurface::ToolProvider,
        harness: "opencode".into(),
        session: "alfonso:bg_thalamus".into(),
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        }),
        principal: Some("reserved:thalamus-harness".into()),
        scope: Some(stamp),
        fed_operator: false,
    };
    assert!(is_worker_runner_route(&route));
    route.scope.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    assert!(!is_worker_runner_route(&route));
    route.scope.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Worker;
    route.carrier = Some(subc_protocol::Principal::Direct);
    assert!(!is_worker_runner_route(&route));
    route.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: "thalamus-harness".into(),
    });
    route.scope = None;
    assert!(!is_worker_runner_route(&route));
}

fn head_scope_stamp() -> subc_protocol::scope::ScopeStamp {
    subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.to_string(),
        },
        "0123456789abcdef0123456789abcdef",
        3,
        subc_protocol::scope::ScopeKind::Head,
    )
    .with_attributes(
        subc_protocol::scope::ScopeAttributes::new()
            .with_agent_id(Some("agent_head".to_string()))
            .with_delegates(true),
    )
    .with_owner_authorized(true)
}

fn flow_scope_wire() -> Value {
    json!({
        "owner": { "kind": "reserved", "module_id": prefrontal_core::MODULE_ID },
        "ref": "0123456789abcdef0123456789abcdef",
        "scope_epoch": 3,
        "kind": "head",
        "attributes": {
            "agent_id": "agent_head",
            "delegates": true,
            "flow_id": "flow:reader-compatibility"
        },
        "owner_authorized": true
    })
}

#[test]
fn flow_id_decodes_in_scope_attributes_records_and_describe_replies() {
    use subc_protocol::scope::{ScopeAttributes, ScopeRecord, ScopeStamp};
    use subc_protocol::session::ModuleControlResponseToModule;

    let stamp = flow_scope_wire();
    let attributes: ScopeAttributes = serde_json::from_value(stamp["attributes"].clone()).unwrap();
    assert_eq!(
        attributes.flow_id.as_deref(),
        Some("flow:reader-compatibility")
    );
    let decoded_stamp: ScopeStamp = serde_json::from_value(stamp.clone()).unwrap();
    assert_eq!(decoded_stamp.attributes, attributes);
    let record: ScopeRecord = serde_json::from_value(json!({
        "ref": stamp["ref"],
        "scope_epoch": stamp["scope_epoch"],
        "kind": stamp["kind"],
        "attributes": stamp["attributes"]
    }))
    .unwrap();
    assert_eq!(record.attributes, attributes);
    // ModuleHandle uses this exact envelope to decode scope.describe
    // replies, including those read by core's scope-owner E2E readers.
    let reply: ModuleControlResponseToModule = serde_json::from_value(json!({
        "op": "scope.describe",
        "status": "live",
        "scope_epoch": 3,
        "daemon_incarnation": "reader-compatibility",
        "owner_synced": true,
        "owner_configured": true,
        "scope": stamp
    }))
    .unwrap();
    let ModuleControlResponseToModule::ScopeDescribe {
        scope: Some(scope),
        daemon_incarnation,
        ..
    } = reply
    else {
        panic!("scope.describe must contain the live stamp");
    };
    assert_eq!(daemon_incarnation, "reader-compatibility");
    assert_eq!(
        scope.attributes.flow_id.as_deref(),
        Some("flow:reader-compatibility")
    );
    assert_eq!(scope, decoded_stamp);
}

/// A serving handler over a fresh post-cut store whose project authority resolves every origin.
fn initialized_handler() -> CoreHandler {
    initialized_handler_at().0
}

#[tokio::test]
async fn catalog_consumer_bind_admits_only_daemon_verified_entorhinal() {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    for (index, principal) in [
        None,
        Some(subc_protocol::Principal::Direct),
        Some(subc_protocol::Principal::Unverified),
        Some(subc_protocol::Principal::Reserved {
            module_id: "other".into(),
        }),
        Some(subc_protocol::Principal::Reserved {
            module_id: "entorhinal".into(),
        }),
    ]
    .into_iter()
    .enumerate()
    {
        let handle = RouteHandle::detached((180 + index) as _, 1);
        let mut request = RouteBindRequest::new(
            handle,
            RouteTarget::InternalService {
                module_id: prefrontal_core::MODULE_ID.into(),
                service_id: prefrontal_core_module::catalog_generation::CATALOG_CONSUMER_SERVICE_ID
                    .into(),
            },
            subc_protocol::BindIdentity::new("forged-entorhinal", "catalog"),
        );
        if let Some(principal) = principal {
            request = request.with_principal(principal);
        }
        let decision = handler.on_bind(&request).await;
        let records = state.route_contexts.lock().unwrap();
        if index == 4 {
            assert_eq!(
                records.records.get(&handle).unwrap().surface,
                RouteSurface::CatalogConsumer
            );
        } else {
            assert!(!records.records.contains_key(&handle));
            assert!(format!("{decision:?}").contains("catalog_entorhinal_required"));
        }
    }
}

/// [`initialized_handler`], also returning the scratch root that holds the
/// store file (`store.sqlite`).
pub(crate) fn initialized_handler_at() -> (CoreHandler, PathBuf) {
    initialized_handler_with_manager(|_| {})
}

pub(crate) fn initialized_handler_with_manager(
    configure: impl FnOnce(&mut ManagerRuntime),
) -> (CoreHandler, PathBuf) {
    initialized_handler_with_store(prefrontal_core_store::open_migrated_for_tests, configure)
}

pub(crate) fn initialized_handler_with_store(
    open: impl FnOnce(
        &StorageDescriptor,
    ) -> Result<AlfonsoCoreStore, prefrontal_core_store::CoreStoreError>,
    configure: impl FnOnce(&mut ManagerRuntime),
) -> (CoreHandler, PathBuf) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = prefrontal_test_support::scratch_root().join(format!(
        "route-bind-scope-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&root).unwrap();
    let sqlite_path = root.join("store.sqlite");
    let store: SharedStore = Arc::new(
        open(&dev_descriptor(
            "route-bind-scope-test",
            sqlite_path.to_string_lossy(),
        ))
        .unwrap(),
    );

    let mut manager = ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        root.join("subc.json"),
        sqlite_path,
        root.clone(),
    );
    configure(&mut manager);
    let manager = Arc::new(manager);
    let state = Arc::new(CoreState {
        tool_control: Default::default(),
        store,
        catalog: None,
        manager: Arc::clone(&manager),
        harness_switch_drivers: Default::default(),
        breaker: Default::default(),
        _background_tasks: BackgroundTasks::default(),
        bus_health: Arc::new(std::sync::Mutex::new(
            prefrontal_core_module::bus::health::BusHealth::default(),
        )),
        projects_consumer: SharedProjectsConsumer::new(Arc::new(FakeBindAuthority {
            stamp: ProjectStampOutcome::Resolved {
                project_id: "pj-scoped".to_string(),
                via: ProjectResolveVia::Registered,
            },
        })),
        route_contexts: Arc::new(std::sync::Mutex::new(RouteBindings::default())),
    });
    let handler = CoreHandler::new(
        prefrontal_core::MODULE_ID.to_string(),
        root.join("subc.json"),
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    assert!(handler.inner.state.set(state).is_ok());
    (handler, root)
}

/// Project attribution comes only from the daemon's scope stamp.
#[tokio::test]
async fn bind_uses_scope_location_and_unscoped_routes_have_no_project() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let folder = root.join("stamped-checkout");
    std::fs::create_dir_all(&folder).unwrap();
    let mut stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "0123456789abcdef0123456789abcdef",
        1,
        subc_protocol::scope::ScopeKind::Worker,
    );
    stamp.workdir = Some(folder.to_string_lossy().into_owned());
    stamp.project_id = Some("pj-stamped".into());
    let request = |channel, scope: Option<subc_protocol::scope::ScopeStamp>| {
        let request = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("broca", "alfonso:ses_worker"),
        )
        .with_principal(subc_protocol::Principal::Direct);
        match scope {
            Some(scope) => request.with_scope(scope),
            None => request,
        }
    };
    let bound = |channel| {
        state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&RouteHandle::detached(channel, 1))
            .cloned()
            .expect("route bound")
    };
    let _ = handler.on_bind(&request(71, Some(stamp))).await;
    let scoped = bound(71);
    let caller = scoped.caller_project_from_stamp_or_unstamped_route();
    assert_eq!(caller.folder, Some(folder.as_path()));
    assert_eq!(caller.project_id, Some("pj-stamped"));
    let binding = scoped.binding_snapshot().unwrap();
    assert_eq!(binding.origin_path, folder);
    assert_eq!(binding.project_id, "pj-stamped");
    let _ = handler.on_bind(&request(72, None)).await;
    let unscoped = bound(72);
    let caller = unscoped.caller_project_from_stamp_or_unstamped_route();
    assert_eq!(caller.folder, None);
    assert_eq!(caller.project_id, None);
}

#[tokio::test]
async fn cingulate_notices_use_the_management_surface_and_typed_bind_principal() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    state.projects_consumer.store(Arc::new(FakeBindAuthority {
        stamp: ProjectStampOutcome::Resolved {
            project_id: "implicit-root".into(),
            via: ProjectResolveVia::Implicit,
        },
    }));
    let target = RouteTarget::ManagementSurface {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let identity = subc_protocol::BindIdentity::new("cingulate", "permission-notices");
    let principal = subc_protocol::Principal::Reserved {
        module_id: "cingulate".into(),
    };
    let handle = RouteHandle::detached(94, 1);
    let decision = handler
        .on_bind(&RouteBindRequest::new(handle, target, identity).with_principal(principal.clone()))
        .await;
    let route = state
        .route_contexts
        .lock()
        .unwrap()
        .records
        .get(&handle)
        .cloned()
        .unwrap_or_else(|| panic!("Cingulate's management bind was refused: {decision:?}"));
    assert_eq!(route.surface, RouteSurface::Management);
    assert_eq!(route.route_origin_path, PathBuf::from("/"));
    assert_eq!(route.harness, "cingulate");
    assert_eq!(route.session, "permission-notices");
    assert_eq!(route.carrier, Some(principal));
    let body: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/tool-permission-notices-v1/notice-withdrawn.json"
    ))
    .unwrap();
    let envelope: MethodEnvelope =
        serde_json::from_value(json!({"method":"session.notice","params":body})).unwrap();
    check_scoped_carrier_operation(&state, Some(&route), &envelope.method, &envelope.params)
        .unwrap();
    assert_eq!(
        state
            .manager
            .dispatch_session_notice(route.carrier.as_ref(), envelope.params.clone())
            .await
            .unwrap(),
        json!({"ok":true})
    );
    let mut spoofed = route;
    spoofed.carrier = Some(subc_protocol::Principal::Direct);
    assert_eq!(
        check_scoped_carrier_operation(&state, Some(&spoofed), &envelope.method, &envelope.params)
            .unwrap_err()
            .code,
        "unauthorized_caller"
    );
    let served = serde_json::to_value(manifest(
        prefrontal_core::MODULE_ID,
        &ProjectsRegistryConfig::default(),
    ))
    .unwrap();
    let management = served["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["operations"].is_array())
        .unwrap();
    let rows: Vec<_> = management["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|op| op["name"] == "session.notice")
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["kind"], "mutate");
}

/// The daemon's scope stamp on a route.bind reaches the route's context
/// unchanged, and an unscoped bind records no scope. Scoped tool-catalog
/// serving reads the stamp from there.
#[tokio::test]
async fn route_bind_scope_stamp_reaches_the_route_context() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let target = RouteTarget::ToolProvider {
        module_id: prefrontal_core::MODULE_ID.to_string(),
    };
    let scoped = RouteHandle::detached(7, 1);
    // The SDK decodes this envelope before invoking on_bind. Start
    // with wire JSON so unknown-field rejection cannot be bypassed by
    // constructing a typed stamp directly in the test.
    let request: subc_protocol::session::ModuleControlRequest = serde_json::from_value(json!({
        "op": "route.bind",
        "route_channel": 7,
        "epoch": 1,
        "target": target,
        "identity": {
            "project_root": "/retained/origin",
            "harness": "broca",
            "session": "ses_head"
        },
        "scope": flow_scope_wire()
    }))
    .unwrap();
    let subc_protocol::session::ModuleControlRequest::RouteBind {
        target: decoded_target,
        identity,
        scope: Some(stamp),
        ..
    } = request
    else {
        panic!("route.bind must contain the scope stamp");
    };
    let decision = handler
        .on_bind(&RouteBindRequest::new(scoped, decoded_target, identity).with_scope(stamp))
        .await;
    let unscoped = RouteHandle::detached(8, 1);
    handler
        .on_bind(&RouteBindRequest::new(
            unscoped,
            target,
            subc_protocol::BindIdentity::new("opencode", "ses_other"),
        ))
        .await;

    let bindings = state.route_contexts.lock().unwrap();
    let scoped_route = bindings
        .records
        .get(&scoped)
        .unwrap_or_else(|| panic!("scoped bind was not recorded: {decision:?}"));
    assert_eq!(scoped_route.surface, RouteSurface::ToolProvider);
    assert_eq!(
        scoped_route
            .scope
            .as_ref()
            .unwrap()
            .attributes
            .flow_id
            .as_deref(),
        Some("flow:reader-compatibility"),
    );
    assert_eq!(
        scoped_route.scope,
        Some(
            head_scope_stamp().with_attributes(
                head_scope_stamp()
                    .attributes
                    .with_flow_id(Some("flow:reader-compatibility".to_string()))
            )
        ),
    );
    assert_eq!(
        bindings.records.get(&unscoped).map(|route| &route.scope),
        Some(&None),
    );
}

fn outcome_json(outcome: HandlerOutcome) -> Result<Value, String> {
    match outcome {
        HandlerOutcome::Response(body) => Ok(serde_json::from_slice(&body).unwrap()),
        HandlerOutcome::Error { code, message }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            Err(format!("{code}: {message}"))
        }
        HandlerOutcome::Streamed => Err("streamed".to_string()),
    }
}

#[tokio::test]
async fn forwarding_provider_result_format_is_negotiated_from_bind_only() {
    let handler = initialized_handler();
    let screenshot = json!({
        "content":[{"type":"text","text":"screenshot"},{"type":"image","mimeType":"image/png","data":"YWJj".repeat(100_000),"id":"img-1","width":1454,"height":840}],
        "isError":false,
        "structuredContent":{"outcome":"completed"}
    });
    for (index, capabilities, v1) in [
        (0, vec![], false),
        (1, vec!["held-reply/v1".into()], false),
        (2, vec!["tool-result/v1".into()], true),
        (
            3,
            vec!["tool-result/v1".into(), "held-reply/v1".into()],
            true,
        ),
    ] {
        let handle = RouteHandle::detached(800 + index, 1);
        handler
            .on_bind(
                &RouteBindRequest::new(
                    handle,
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("broca", "ses_worker"),
                )
                .with_principal(subc_protocol::Principal::Reserved {
                    module_id: "broca".into(),
                })
                .with_scope(head_scope_stamp())
                .with_consumer_capabilities(capabilities),
            )
            .await;
        let state = handler.state().unwrap();
        let route = state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&handle)
            .unwrap()
            .clone();
        assert_eq!(route.tool_result_v1, v1);
        let reply = prefrontal_core_module::forwarding_provider::response_value(
            screenshot.clone(),
            route.tool_result_v1,
        );
        if v1 {
            assert_eq!(reply, screenshot);
        } else {
            assert!(reply.get("content").is_none());
            assert_eq!(reply["image"]["data_b64"], screenshot["content"][1]["data"]);
            assert_eq!(reply["image"]["image_id"], "img-1");
            assert_eq!(reply["image"]["width_px"], 1454);
            assert_eq!(reply["image"]["height_px"], 840);
        }
    }
}

#[tokio::test]
async fn held_worker_ask_capability_is_negotiated_from_bind_only() {
    let handler = initialized_handler();
    for (index, capabilities, held) in [
        (0, vec![], false),
        (1, vec!["held-reply/v1".into()], false),
        (
            2,
            vec!["tool-result/v1".into(), "held-reply/v1".into()],
            true,
        ),
    ] {
        let handle = RouteHandle::detached(20 + index, 1);
        handler
            .on_bind(
                &RouteBindRequest::new(
                    handle,
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("broca", "ses_worker"),
                )
                .with_principal(subc_protocol::Principal::Reserved {
                    module_id: "broca".into(),
                })
                .with_scope(head_scope_stamp())
                .with_consumer_capabilities(capabilities),
            )
            .await;
        let state = handler.state().unwrap();
        assert_eq!(
            state
                .route_contexts
                .lock()
                .unwrap()
                .records
                .get(&handle)
                .unwrap()
                .held_reply_v1,
            held
        );
    }
}

#[test]
fn scoped_dispatch_uses_the_attested_carrier_not_session_or_params() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let mut route = RouteContext {
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "aft".into(),
        }),
        principal: Some("reserved:aft".into()),
        scope: Some(head_scope_stamp()),
        // A session/harness that looks like a runner grants no runner rights.
        ..RouteContext::from_project_stamp(
            PathBuf::from("/retained/origin"),
            "broca".into(),
            "ses_head".into(),
            RouteSurface::Management,
            1,
            ProjectStampOutcome::Resolved {
                project_id: "pj-scoped".into(),
                via: ProjectResolveVia::Registered,
            },
            1,
            false,
        )
    };
    let spoofed = json!({"carrier": "reserved:broca", "principal": "reserved:broca", "callerSession": "ses_head"});
    for surface in [RouteSurface::Management, RouteSurface::ToolProvider] {
        route.surface = surface;
        for operation in [
            "provider.browser_call",
            "browser_use",
            "provider.web_search_call",
            "web_search",
        ] {
            let error = check_scoped_carrier_operation(&state, Some(&route), operation, &spoofed)
                .unwrap_err();
            assert_eq!(
                error.code,
                prefrontal_core_module::carrier_ops::NOT_PERMITTED
            );
        }
    }
}

#[test]
fn unstamped_ask_get_does_not_trust_request_identity() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let plugin = RouteContext {
        carrier: Some(subc_protocol::Principal::Direct),
        principal: Some("direct".into()),
        ..RouteContext::from_project_stamp(
            PathBuf::from("/retained/origin"),
            "alfonso".into(),
            prefrontal_core::MODULE_ID.into(),
            RouteSurface::Management,
            1,
            ProjectStampOutcome::Resolved {
                project_id: "pj-scoped".into(),
                via: ProjectResolveVia::Registered,
            },
            1,
            false,
        )
    };
    dispatch::dispatch("ask.record", json!({"requestID":"ask-legacy","recipientKind":"user","askerSessionID":"ses_legacy","question":"Legacy read?","askedAt":1000}), &state.store, None).unwrap();
    let terminal = RouteContext {
        harness: "terminal".into(),
        session: "other-bind".into(),
        ..plugin.clone()
    };
    for (route, code) in [
        (Some(&plugin), "operator_carrier_required:"),
        (Some(&terminal), "operator_carrier_required:"),
        (None, "session_scope_required:"),
    ] {
        for params in [
            json!({"requestID":"ask-legacy"}),
            json!({"requestID":"ask-legacy","callerSession":"ses_legacy","callerHarness":"opencode","callerIsHead":true}),
            json!({"requestID":"ask-missing"}),
        ] {
            let mut envelope: MethodEnvelope = serde_json::from_value(json!({
                "method":"ask.get", "params":params
            }))
            .unwrap();
            let error = admit_read_request(
                &state,
                prefrontal_core::MODULE_ID,
                route,
                &mut envelope,
                SessionStateStamp::Run,
            )
            .unwrap_err();
            let error = outcome_json(error).unwrap_err();
            assert!(error.starts_with(code), "{error}");
        }
    }
    for operation in ["work.list", "ask.list_pending_for_parent"] {
        let params = json!({
            "harness": "opencode", "session": "ses_host", "callerSession": "ses_host",
            "callerIsPrimary": true, "args": {"verb": "show"}, "nowMs": 4_102_444_800_000_i64,
        });
        check_scoped_carrier_operation(&state, Some(&plugin), operation, &params).unwrap();
        let principal = bound_session(Some(&plugin));
        let result = dispatch_with_identity_and_config_with_workspace_roster(
            operation,
            params,
            &state.store,
            Some(plugin.route_origin_path.as_path()),
            principal,
            None,
            None,
            false,
        );
        assert!(result.is_ok(), "{operation}: {result:?}");
    }
}

#[test]
fn core_bash_admission_does_not_have_an_unscoped_bypass() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let mut route = RouteContext::from_project_stamp(
        PathBuf::from("/retained/origin"),
        "broca".into(),
        "ses_worker".into(),
        RouteSurface::ToolProvider,
        1,
        ProjectStampOutcome::Resolved {
            project_id: "pj-scoped".into(),
            via: ProjectResolveVia::Registered,
        },
        1,
        false,
    );
    let spoofed = json!({"principal": "reserved:broca", "carrier": "reserved:broca"});
    assert!(check_scoped_carrier_operation(&state, None, "bash", &spoofed).is_err());
    route.principal = Some("reserved:broca".into());
    for carrier in [
        None,
        Some(subc_protocol::Principal::Direct),
        Some(subc_protocol::Principal::Reserved {
            module_id: "aft".into(),
        }),
    ] {
        route.carrier = carrier;
        assert!(check_scoped_carrier_operation(&state, Some(&route), "bash", &spoofed).is_err());
    }
    route.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: "broca".into(),
    });
    check_scoped_carrier_operation(&state, Some(&route), "bash", &spoofed).unwrap();
}

#[tokio::test]
async fn module_bash_tool_returns_typed_limits_and_preserves_normal_text() {
    let route = RouteContext::from_project_stamp(
        std::env::current_dir().unwrap(),
        "broca".into(),
        "ses_worker".into(),
        RouteSurface::ToolProvider,
        1,
        ProjectStampOutcome::Resolved {
            project_id: "pj-scoped".into(),
            via: ProjectResolveVia::Registered,
        },
        1,
        false,
    );
    let reply = outcome_json(
        handle_module_bash_tool_call(
            route.clone(),
            ToolCallEnvelope {
                name: "bash".into(),
                arguments: json!({"command": "printf hello; printf err >&2; exit 7"}),
                tool_call_id: None,
                ..Default::default()
            },
        )
        .await,
    )
    .unwrap();
    assert_eq!(reply["content"][0]["text"], "helloerr");
    assert_eq!(reply["isError"], true);
    assert_eq!(reply["structuredContent"]["exitCode"], 7);
    assert_eq!(reply["structuredContent"]["timedOut"], false);
    assert_eq!(reply["structuredContent"]["truncated"], false);
    assert_eq!(reply["structuredContent"]["timeoutMs"], 120_000);
    assert_eq!(reply["structuredContent"]["outputCapBytes"], 262_144);
    let reply = outcome_json(
        handle_module_bash_tool_call(
            route,
            ToolCallEnvelope {
                name: "bash".into(),
                arguments: json!({"command": "sleep 30", "timeout_ms": 50}),
                tool_call_id: None,
                ..Default::default()
            },
        )
        .await,
    )
    .unwrap();
    assert_eq!(reply["isError"], true);
    assert_eq!(reply["structuredContent"]["timedOut"], true);
    assert_eq!(reply["structuredContent"]["success"], false);
    assert!(reply["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("CORE_BASH_TIMED_OUT"));
}

/// Register a host session as a head agent and give its management route the
/// daemon's live session-scope stamp for the selected OpenCode or Pi host.
pub(crate) async fn session_state_fixture(
    harness: &str,
    primary: bool,
) -> (CoreHandler, RouteContext) {
    session_state_fixture_with_manager(harness, primary, |_| {}).await
}

pub(crate) async fn session_state_fixture_with_manager(
    harness: &str,
    primary: bool,
    configure: impl FnOnce(&mut ManagerRuntime),
) -> (CoreHandler, RouteContext) {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let (handler, root) = initialized_handler_with_manager(configure);
    let state = handler.state().unwrap();
    if primary {
        state.projects_consumer.store(Arc::new(FakeBindAuthority {
            stamp: ProjectStampOutcome::Resolved {
                project_id: "pj-caller".into(),
                via: ProjectResolveVia::Registered,
            },
        }));
    }
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let agent = state
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Caller".into(),
            tag: "caller".into(),
            role: if primary {
                AgentRole::Head
            } else {
                AgentRole::Assistant
            },
            project_id: primary.then(|| "pj-caller".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: if harness == "opencode2" { ResidenceHarness::OpenCode2 } else if harness == "broca" { ResidenceHarness::Broca } else if harness == "pi" {
                    ResidenceHarness::Pi
                } else {
                    ResidenceHarness::OpenCode
                },
                address_json: if harness == "opencode2" { json!({"session":"ses_caller","project_root":root}).to_string() } else if harness == "broca" { json!({"version":1,"lineage":"ses_caller"}).to_string() } else if harness == "pi" {
                    json!({"v":1,"route":"pi_plugin","session":"ses_caller", "registration_id":"test-registration", "project_root":root, "project_id":"pj-caller", "connection_epoch":1, "generation":1}).to_string()
                } else {
                    json!({"version":1,"server":"srv","session":"ses_caller"}).to_string()
                },
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    state
        .store
        .register_head_session_scope(&agent.agent_id, 2)
        .unwrap();
    let row = state
        .store
        .session_scope_for_agent(&agent.agent_id)
        .unwrap()
        .unwrap();
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_attributes(record.attributes)
    .with_parent(record.parent)
    .with_workdir(Some(root.to_string_lossy().into_owned()))
    .with_project_id(primary.then(|| "pj-caller".to_owned()))
    .with_owner_authorized(true);
    let handle = RouteHandle::detached(91, 1);
    let _decision = handler
        .on_bind(
            &RouteBindRequest::new(
                handle,
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "ses_caller"),
            )
            .with_principal(if harness == "broca" {
                subc_protocol::Principal::Reserved {
                    module_id: "broca".into(),
                }
            } else {
                subc_protocol::Principal::Direct
            })
            .with_scope(stamp),
        )
        .await;

    let route = state
        .route_contexts
        .lock()
        .unwrap()
        .records
        .get(&handle)
        .unwrap()
        .clone();
    (handler, route)
}

pub(crate) fn session_state_admit(
    handler: &CoreHandler,
    route: Option<&RouteContext>,
    method: &str,
    params: &mut Value,
) -> Result<(), subc_protocol::ErrorBody> {
    let state = handler.state().unwrap();
    check_scoped_carrier_operation(&state, route, method, params)?;
    stamp_session_state_caller(&state, prefrontal_core::MODULE_ID, route, method, params)
}

#[tokio::test]
async fn scoped_head_ask_reads_and_lists_are_limited_to_its_verified_session() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    for harness in ["opencode", "pi"] {
        let (handler, head) = session_state_fixture(harness, true).await;
        let state = handler.state().unwrap();
        for (id, session) in [("ask-own", "ses_caller"), ("ask-other", "ses_other")] {
            dispatch::dispatch("ask.record", json!({"requestID":id,"recipientKind":"user","askerSessionID":session,"question":"Proceed?","askedAt":1000}), &state.store, None).unwrap();
        }
        let all =
            dispatch::dispatch("ask.list_pending_for_user", json!({}), &state.store, None).unwrap();
        assert_eq!(
            all.as_array().unwrap().len(),
            2,
            "both ask owners must be present in the control data"
        );
        let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
        let handle = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(209, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new(harness, "ses_caller"),
                )
                .with_principal(subc_protocol::Principal::Direct)
                .with_scope(head.scope.clone().unwrap()),
            )
            .await;
        for params in [
            json!({}),
            Value::Null,
            json!({"askerSessionID":"ses_caller"}),
            json!({"askerSessionID":format!("{harness}:ses_caller")}),
        ] {
            let corr = module
                .send_request(
                    handle,
                    serde_json::to_vec(
                        &json!({"method":"ask.list_pending_for_user", "params":params}),
                    )
                    .unwrap(),
                )
                .await;
            let reply = module.read_reply(handle, corr).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{harness}: {body}");
            let asks = body["result"].as_array().unwrap();
            assert_eq!(asks.len(), 1, "{harness}: {body}");
            assert_eq!(asks[0]["requestID"], "ask-own");
        }
        let corr = module.send_request(handle, serde_json::to_vec(&json!({"method":"ask.list_pending_for_user", "params":{"askerSessionID":"ses_other"}})).unwrap()).await;
        let reply = module.read_reply(handle, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Error);
        assert_eq!(body["code"], "session_scope_mismatch", "{harness}: {body}");

        for id in ["ask-own", "ask-other", "ask-missing"] {
            let corr = module
                .send_request(
                    handle,
                    serde_json::to_vec(&json!({
                        "method":"ask.get", "params":{"requestID":id}
                    }))
                    .unwrap(),
                )
                .await;
            let reply = module.read_reply(handle, corr).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{harness}: {body}");
            if id == "ask-own" {
                assert_eq!(body["result"]["requestID"], "ask-own");
            } else {
                assert_eq!(
                    body["result"],
                    json!({"ok":false,"code":"not_found","error":crate::dispatch::ask::ASK_NOT_VISIBLE})
                );
            }
        }

        // The paired phone is the operator: its unscoped callosum route lists
        // every session's pending user asks with the ambient keys it always sends.
        let phone = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(210, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("fed-phone:baa6a4f7006ef70e", "ckios-install"),
                )
                .with_principal(subc_protocol::Principal::Reserved {
                    module_id: "callosum".into(),
                }),
            )
            .await;
        let corr = module.send_request(phone, serde_json::to_vec(&json!({"method":"ask.list_pending_for_user", "params":{"harness":"ck-app","session":"ckios-install","sessionId":"ckios-install","callerDirectory":"/app"}})).unwrap()).await;
        let reply = module.read_reply(phone, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{harness} phone: {body}"
        );
        assert_eq!(
            body["result"].as_array().unwrap().len(),
            2,
            "{harness} phone: {body}"
        );
        let desktop = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(211, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
                )
                .with_principal(subc_protocol::Principal::Direct)
                .with_peer(operator_app_authority::desktop_operator_peer()),
            )
            .await;
        for operator in [phone, desktop] {
            for id in ["ask-own", "ask-other"] {
                let corr = module
                    .send_request(
                        operator,
                        serde_json::to_vec(&json!({
                            "method":"ask.get", "params":{"requestID":id}
                        }))
                        .unwrap(),
                    )
                    .await;
                let reply = module.read_reply(operator, corr).await;
                let body: Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(reply.header.ty, FrameType::Response, "{harness}: {body}");
                assert_eq!(body["result"]["requestID"], id, "{harness}: {body}");
            }
        }
        module.shutdown().await;
    }
}

/// A direct desktop route needs a daemon stamp to request clarification.
#[test]
fn clarification_unscoped_route_outside_operator_admissions_is_refused_before_dispatch() {
    let handler = initialized_handler();
    let state = handler.state().unwrap();
    let mut unscoped = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: true,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/route-origin"),
        classified_project_id: Some("pj-test".to_string()),
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: "opencode".to_string(),
        session: "ses_caller".to_string(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: None,
        carrier: Some(subc_protocol::Principal::Direct),
        scope: None,
    };
    let envelope = || -> MethodEnvelope {
        serde_json::from_value(json!({
            "method": "ask.request_clarification",
            "params": { "requestID": "ask_1", "requestText": "Which?" }
        }))
        .unwrap()
    };
    admit_read_request(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&unscoped),
        &mut envelope(),
        SessionStateStamp::Run,
    )
    .expect("the stamped desktop passes clarification admission");
    unscoped.daemon_stamped_desktop = false;
    let refused = admit_read_request(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&unscoped),
        &mut envelope(),
        SessionStateStamp::Run,
    )
    .expect_err("an unstamped desktop clarification is refused");
    let body = match refused {
        HandlerOutcome::Error { code, .. } => code,
        HandlerOutcome::ErrorWithDetail { code, .. } => code,
        other => panic!("expected an error outcome, got {other:?}"),
    };
    assert_eq!(body, "operator_carrier_required");
}

#[tokio::test]
async fn clarification_scoped_head_route_passes_admission_but_is_refused_at_dispatch() {
    for harness in ["opencode", "pi"] {
        let (handler, head) = session_state_fixture(harness, true).await;
        let state = handler.state().unwrap();
        dispatch::dispatch(
            "ask.record",
            json!({"requestID":"ask-clarify-scoped","recipientKind":"user","askerSessionID":"ses_caller","question":"Proceed?","askedAt":1000}),
            &state.store,
            None,
        )
        .unwrap();
        // A scoped head passes session admission like `ask.persist_answer` does.
        let mut envelope: MethodEnvelope = serde_json::from_value(json!({
            "method": "ask.request_clarification",
            "params": { "requestID": "ask-clarify-scoped", "requestText": "Which?" }
        }))
        .unwrap();
        admit_read_request(
            &state,
            prefrontal_core::MODULE_ID,
            Some(&head),
            &mut envelope,
            SessionStateStamp::Run,
        )
        .expect("{harness}: a scoped head passes clarification admission");
        // Stamping leaves no operator flag on a head route, so dispatch refuses
        // it with the answer-authority refusal. Workers share this path: the
        // dispatch check looks only at the attested operator flag.
        stamp_ask_mutation_caller_identity(
            "ask.request_clarification",
            &mut envelope.params,
            Some(&head),
        );
        assert!(envelope.params.get("callerOperatorAuthenticated").is_none());
        let refused = dispatch::dispatch(
            "ask.request_clarification",
            envelope.params.clone(),
            &state.store,
            None,
        )
        .expect_err("{harness}: a scoped head clarification is refused");
        assert_eq!(
            refused.code, "ask_answer_authority_required",
            "{harness}: {}",
            refused.message
        );
        // The operator on the same ask still serves.
        let served = dispatch::dispatch(
            "ask.request_clarification",
            json!({"requestID":"ask-clarify-scoped","requestText":"Which?","callerOperatorAuthenticated": true}),
            &state.store,
            None,
        )
        .expect("{harness}: the operator's clarification serves");
        assert_eq!(served["thread"][0]["who"], json!("user"));
    }
}

async fn dispatch_session_scope_case(method: &str, params: Value, tool: bool) {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    let harness = if tool { "broca" } else { "opencode" };
    let (handler, route) = session_state_fixture(harness, true).await;
    let state = handler.state().unwrap();
    if method == "rooms.create" {
        crate::room_hub_test_support::attach(&state.store);
    }
    let mut params = params;
    if matches!(method, "agent.rename" | "agent.update_tag") {
        use prefrontal_core_store::agent_identity_replica::{IdentityAgent, IdentitySnapshot};
        let id = route
            .scope
            .as_ref()
            .unwrap()
            .attributes
            .agent_id
            .as_ref()
            .unwrap();
        let row = state.store.get_agent_row(id).unwrap().unwrap();
        params["agent_id"] = json!(id);
        prefrontal_core_module::identity_test_support::await_first_identity_import(&state.store);
        let snapshot = IdentitySnapshot {
            incarnation: "0123456789abcdef".into(),
            generation: 1,
            claims: vec![],
            agents: vec![IdentityAgent {
                agent_id: row.agent_id,
                name: row.name,
                name_version: 1,
                name_normalization_version: 1,
                tag: row.tag,
                labels: vec![],
                role: row.role,
                project_id: row.project_id,
                workspace_id: row.workspace_id,
                avatar: None,
                github_identity: None,
                status: "live".into(),
                merged_into: None,
                supervisor_agent_id: None,
                request_key: None,
                created_at_ms: 1,
                updated_at_ms: 2,
                terminal_at_ms: None,
                agent_generation: 1,
            }],
        };
        let epoch = state.store.begin_agent_identity_sync("scope-test").unwrap();
        state
            .store
            .replace_agent_identity_snapshot(&snapshot, epoch, 4)
            .unwrap();
        state.store.activate_agent_identity_replica(5).unwrap();
        struct AdmittedRelay;
        #[async_trait::async_trait]
        impl prefrontal_core_module::agent_identity_relay::IdentityRelay for AdmittedRelay {
            async fn call(
                &self,
                _: &str,
                body: Value,
            ) -> Result<Value, prefrontal_core_module::agent_identity_relay::RelayFailure>
            {
                Ok(
                    json!({"agent":{"agent_id":body["agent_id"],"name":"Caller","name_version":1,"tag":"caller","labels":[],"role":"head","project_id":"pj-caller","workspace_id":null,"created_at":1,"agent_generation":1},"incarnation":"0123456789abcdef","generation":1}),
                )
            }
        }
        state.manager.set_identity_relay(Arc::new(AdmittedRelay));
    }
    if tool || method == "ask.append_context" {
        dispatch::dispatch("ask.record", json!({"requestID":"scope-ask","askerSessionID":"ses_caller","directory":"/tmp","question":"Proceed?","recipientKind":"user","askedAt":1000}), &state.store, None).unwrap();
    }
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let mut routes = vec![];
    for (channel, harness, session, scope) in [
        (191, harness, "ses_caller", None),
        (192, "alfonso", prefrontal_core::MODULE_ID, None),
        (193, harness, "ses_foreign", route.scope.clone()),
        (194, harness, "ses_caller", route.scope.clone()),
        (195, harness, "ses_caller", route.scope.clone()),
    ] {
        let target = if tool {
            RouteTarget::ToolProvider {
                module_id: prefrontal_core::MODULE_ID.into(),
            }
        } else {
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            }
        };
        let mut bind = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            target,
            subc_protocol::BindIdentity::new(harness, session),
        )
        .with_principal(if tool {
            subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            }
        } else {
            subc_protocol::Principal::Direct
        });
        if let Some(scope) = scope {
            bind = bind.with_scope(scope);
        }
        routes.push(module.bind_route(bind).await);
    }
    for (index, handle) in routes.into_iter().enumerate() {
        let mut request_params = params.clone();
        if index == 3 {
            request_params["callerSession"] = json!("ses_foreign");
        }
        let request = if tool {
            json!({"name":"ask","arguments":request_params})
        } else {
            json!({"method":method,"params":request_params})
        };
        let corr = module
            .send_request(handle, serde_json::to_vec(&request).unwrap())
            .await;
        let reply = module.read_reply(handle, corr).await;
        let value: Value = serde_json::from_slice(&reply.body).unwrap();
        if index < 4 {
            assert_eq!(reply.header.ty, FrameType::Error, "{method}: {value}");
            assert_eq!(
                value["code"],
                if index >= 2 {
                    "session_scope_mismatch"
                } else {
                    "session_scope_required"
                },
                "{method}: {value}"
            );
        } else {
            assert_eq!(reply.header.ty, FrameType::Response, "{method}: {value}");
            if tool {
                assert_eq!(value["isError"], false, "{value}");
            } else {
                assert!(value.get("result").is_some(), "{value}");
                if method == "rooms.create" {
                    assert_eq!(value["result"]["state"], "sending", "{value}");
                }
            }
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn room_dispatch_requires_session_scope() {
    dispatch_session_scope_case("rooms.create", json!({"callerDirectory":"/tmp","harness":"opencode","sessionId":"ses_caller","roomId":"rm_scope_auth","mode":"channel","title":"Scoped","invitees":[]}), false).await;
}

#[tokio::test]
async fn board_dispatch_requires_session_scope() {
    dispatch_session_scope_case("board.post", json!({"harness":"opencode","session":"ses_caller","blockId":"status","lane":"status","kind":"status","props":{"text":"Scoped"},"sendId":"scope-post"}), false).await;
}

#[tokio::test]
async fn ask_append_dispatch_requires_session_scope() {
    dispatch_session_scope_case("ask.append_context", json!({"callerHarness":"opencode","callerSession":"ses_caller","requestID":"scope-ask","text":"management context"}), false).await;
    dispatch_session_scope_case(
        "ask",
        json!({"action":"append","request_id":"scope-ask","text":"tool context"}),
        true,
    )
    .await;
}

/// One committed upload in the attachment spool, the way the phone's chunked
/// upload leaves it before an ask names it by attachment id.
fn staged_ask_upload(state: &CoreState, bytes: &[u8]) -> (String, PathBuf) {
    use sha2::Digest as _;
    let ambient = prefrontal_core_store::test_ambient_root()
        .expect("the core test store enables the scratch ambient root");
    let spool_root = prefrontal_core_module::attachments::attachment_spool_location();
    assert!(
        spool_root.starts_with(ambient),
        "the attachment spool must resolve inside test scratch: {}",
        spool_root.display()
    );
    let upload = state
        .store
        .create_attachment_upload(&prefrontal_core_store::CreateAttachmentUpload {
            sha256: format!("{:x}", sha2::Sha256::digest(bytes)),
            size: bytes.len() as i64,
            mime: "text/plain".into(),
            chunk_bytes: bytes.len() as i64,
            created_at: 1_000,
            expires_at: i64::MAX / 2,
        })
        .unwrap();
    std::fs::create_dir_all(&spool_root).unwrap();
    let spool_path = spool_root.join(&upload.attachment_id);
    std::fs::write(&spool_path, bytes).unwrap();
    state
        .store
        .mark_attachment_committed(&upload.attachment_id, 1_100)
        .unwrap();
    (upload.attachment_id, spool_path)
}

/// After a refused ask write the upload must be exactly as staged: no
/// artifact minted from it, its row still committed, its spool file present,
/// and the database free of foreign-key violations.
fn assert_staged_upload_untouched(
    state: &CoreState,
    route: &RouteContext,
    attachment_id: &str,
    spool_path: &Path,
) {
    assert!(
        state
            .store
            .artifact_staged_from(attachment_id)
            .unwrap()
            .is_none(),
        "a refused ask write must not mint an artifact from the staged upload"
    );
    assert_eq!(
        state
            .store
            .attachment_upload(attachment_id)
            .unwrap()
            .expect("the upload row must survive a refused ask write")
            .state,
        "committed"
    );
    assert!(
        spool_path.exists(),
        "the spool file must survive a refused ask write"
    );
    assert_eq!(store_foreign_key_violations(route), 0);
}

fn store_foreign_key_violations(route: &RouteContext) -> i64 {
    rusqlite::Connection::open(route.route_origin_path.join("store.sqlite"))
        .unwrap()
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn record_caller_user_ask(state: &CoreState, request_id: &str) {
    dispatch::dispatch(
        "ask.record",
        json!({"requestID":request_id,"recipientKind":"user","askerSessionID":"ses_caller","question":"Proceed?","askedAt":1000}),
        &state.store,
        None,
    )
    .unwrap();
}

/// The duplicate-association check refuses an append before anything is
/// written, so the staged upload in the same call stays unadopted and the
/// retry without the duplicate adopts it.
#[tokio::test]
async fn ask_append_duplicate_refusal_leaves_its_staged_upload_unadopted() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    record_caller_user_ask(&state, "ask-staged-duplicate");
    let caller = prefrontal_core_module::artifacts_v2::caller_from_route(
        state.store.as_ref(),
        Some(&route.session),
        route
            .caller_project_from_stamp_or_unstamped_route()
            .project_id,
    )
    .unwrap();
    let existing = state
        .store
        .create_artifact(&prefrontal_core_store::CreateArtifact {
            owner_agent_id: caller.agent_id.clone(),
            project_id: caller.project_id.clone(),
            title: "earlier proof".into(),
            mime: "text/uri-list".into(),
            kind: prefrontal_core_store::ArtifactKind::Link,
            sealed: true,
            digest: None,
            byte_count: None,
            url: Some("https://example.test/proof".into()),
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1_000,
            sealed_at: None,
        })
        .unwrap();
    state
        .store
        .append_ask_context_with_artifacts(
            "ask-staged-duplicate",
            "first context",
            &[],
            std::slice::from_ref(&existing.artifact_id),
            ASK_ATTACHMENT_TOTAL_BYTES,
            1_050,
        )
        .unwrap();
    let (attachment_id, spool_path) = staged_ask_upload(&state, b"staged evidence");
    let staged =
        json!([{"attachment_id":attachment_id,"title":"evidence.txt","mime":"text/plain"}]);

    let refused = outcome_json(
        handle_ask_append_tool_call(
            Arc::clone(&state),
            &route,
            json!({
                "request_id": "ask-staged-duplicate",
                "text": "more context",
                "artifact_ids": [existing.artifact_id],
                "attachments": staged,
            })
            .as_object()
            .unwrap(),
        )
        .await,
    )
    .unwrap();
    assert_eq!(refused["isError"], true, "{refused}");
    assert!(
        refused["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("failed the duplicate-association check"),
        "{refused}"
    );
    assert_staged_upload_untouched(&state, &route, &attachment_id, &spool_path);

    let accepted = outcome_json(
        handle_ask_append_tool_call(
            Arc::clone(&state),
            &route,
            json!({
                "request_id": "ask-staged-duplicate",
                "text": "more context",
                "attachments": staged,
            })
            .as_object()
            .unwrap(),
        )
        .await,
    )
    .unwrap();
    assert_eq!(accepted["isError"], false, "{accepted}");
    let minted = state
        .store
        .artifact_staged_from(&attachment_id)
        .unwrap()
        .expect("the retry adopts the staged upload");
    assert_eq!(
        accepted["structuredContent"]["artifact_id"], minted.artifact_id,
        "{accepted}"
    );
    assert!(state
        .store
        .ask_has_artifact("ask-staged-duplicate", &minted.artifact_id)
        .unwrap());
    assert!(state
        .store
        .attachment_upload(&attachment_id)
        .unwrap()
        .is_none());
    assert!(!spool_path.exists(), "adoption removes the spool name");
    assert_eq!(store_foreign_key_violations(&route), 0);
}

/// An append the ask store refuses inside its transaction (the ask is
/// already answered) rolls back the mint of the staged upload with it.
#[tokio::test]
async fn ask_append_to_answered_ask_leaves_its_staged_upload_unadopted() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    record_caller_user_ask(&state, "ask-staged-answered");
    prefrontal_core::ask::store::AskStore::persist_answer(
        state.store.as_ref(),
        "ask-staged-answered",
        "yes",
        1_100,
    )
    .unwrap();
    let (attachment_id, spool_path) = staged_ask_upload(&state, b"late evidence");

    let refused = outcome_json(
        handle_ask_append_tool_call(
            Arc::clone(&state),
            &route,
            json!({
                "request_id": "ask-staged-answered",
                "text": "late context",
                "attachments": [{"attachment_id":attachment_id,"title":"late.txt","mime":"text/plain"}],
            })
            .as_object()
            .unwrap(),
        )
        .await,
    )
    .unwrap();
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(
        refused["structuredContent"]["code"],
        prefrontal_core_store::ASK_NOT_OPEN,
        "{refused}"
    );
    assert_staged_upload_untouched(&state, &route, &attachment_id, &spool_path);
}

#[tokio::test]
async fn identity_dispatch_requires_session_scope() {
    for (method, params) in [
        (
            "agent.rename",
            json!({"callerHarness":"opencode","callerSession":"ses_caller","name":"Scoped Name"}),
        ),
        (
            "agent.update_tag",
            json!({"callerHarness":"opencode","callerSession":"ses_caller","tag":"scoped-tag"}),
        ),
    ] {
        dispatch_session_scope_case(method, params, false).await;
    }
}

/// Launching a worker needs the caller's registered head route, like an
/// ask does: a worker's asks reach only a registered head, so a session
/// without one must not be able to start workers it can never be asked by.
#[tokio::test]
async fn worker_launches_require_a_registered_head_route() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let bind = |channel: u16, harness: &str, session: &str, scoped: bool| {
        let request = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new(harness, session),
        )
        // The paired phone also needs a registered head to launch a worker.
        .with_principal(if channel == 224 {
            subc_protocol::Principal::Reserved {
                module_id: "callosum".into(),
            }
        } else {
            subc_protocol::Principal::Direct
        });
        if scoped {
            request.with_scope(head.scope.clone().unwrap())
        } else {
            request
        }
    };
    let unregistered = module
        .bind_route(bind(221, "opencode", "ses_unregistered", false))
        .await;
    let plugin_channel = module
        .bind_route(bind(222, "alfonso", prefrontal_core::MODULE_ID, false))
        .await;
    let registered = module
        .bind_route(bind(223, "opencode", "ses_caller", true))
        .await;
    let phone = module
        .bind_route(bind(224, "fed-phone:launch", "ckios-launch", false))
        .await;
    {
        // An invalid task id is refused by launch validation, which runs
        // only after every admission gate has passed.
        let (method, admitted_marker) = ("manager.launch", "backgroundTaskId must match");
        let mut send = async |handle, parent: &str| {
            let params = json!({"parentSessionId": parent, "backgroundTaskId": "not a task id"});
            let corr = module
                .send_request(
                    handle,
                    serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
                )
                .await;
            let reply = module.read_reply(handle, corr).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            (reply.header.ty, body)
        };
        for (handle, parent) in [
            (unregistered, "ses_unregistered"),
            (plugin_channel, "ses_caller"),
            (phone, "ses_caller"),
        ] {
            let (ty, body) = send(handle, parent).await;
            assert_eq!(ty, FrameType::Error, "{method}: {body}");
            assert_eq!(body["code"], "head_not_registered", "{method}: {body}");
            let message = body["message"].as_str().unwrap();
            assert!(
                message.contains("isn't a registered head")
                    && message.contains("run work from a registered head session"),
                "{method}: {body}"
            );
        }
        // A registered head may not launch a worker for another session.
        let (ty, body) = send(registered, "ses_other").await;
        assert_eq!(ty, FrameType::Error, "{method}: {body}");
        assert_eq!(body["code"], "session_scope_mismatch", "{method}: {body}");
        let (_, body) = send(registered, "ses_caller").await;
        assert!(
            body.to_string().contains(admitted_marker),
            "{method} from the registered head reaches launch: {body}"
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn scoped_worker_ask_reads_and_append_keep_own_authority_and_internal_dispatch_unchanged() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};
    let (handler, head) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let task = state
        .store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: "bg_scope_worker".into(),
                parent_session_id: Some("ses_caller".into()),
                substrate: Some("broca".into()),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    state
        .store
        .set_task_session("bg_scope_worker", "ses_worker", task.row_version, 2)
        .unwrap();
    let row = state
        .store
        .session_scope_for_task("bg_scope_worker")
        .unwrap()
        .unwrap();
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let stamp = serde_json::from_value(json!({
        "owner": head.scope.as_ref().unwrap().owner,
        "ref": record.scope_ref,
        "scope_epoch": record.scope_epoch,
        "kind": record.kind,
        "attributes": record.attributes,
        "parent": record.parent,
        "parent_state": "linked",
        "owner_authorized": true,
    }))
    .unwrap();
    dispatch::dispatch("ask.record", json!({"requestID":"ask-worker","recipientKind":"user","askerSessionID":"ses_worker","question":"Proceed?","askedAt":1000}), &state.store, None).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let handle = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(195, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("broca", "alfonso:ses_worker"),
            )
            .with_principal(subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            })
            .with_scope(stamp),
        )
        .await;
    let corr = module.send_request(handle, serde_json::to_vec(&json!({"method":"ask.append_context","params":{"callerSession":"alfonso:ses_worker","requestID":"ask-worker","text":"worker context"}})).unwrap()).await;
    let reply = module.read_reply(handle, corr).await;
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    for method in ["agent.rename", "agent.update_tag"] {
        let corr = module
            .send_request(
                handle,
                serde_json::to_vec(
                    &json!({"method":method,"params":{"callerSession":"alfonso:ses_worker"}}),
                )
                .unwrap(),
            )
            .await;
        let reply = module.read_reply(handle, corr).await;
        let value: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            value["code"],
            prefrontal_core_module::carrier_ops::NOT_PERMITTED,
            "{method}: {value}"
        );
    }
    dispatch::dispatch("ask.record", json!({"requestID":"ask-foreign","recipientKind":"user","askerSessionID":"ses_other","question":"Private?","askedAt":1000}), &state.store, None).unwrap();
    for (method, params) in [
        (
            "ask.list_pending_for_user",
            json!({"state":"all","callerIsHead":true}),
        ),
        (
            "ask.get",
            json!({"requestID":"ask-worker","callerIsHead":true}),
        ),
        (
            "ask.get",
            json!({"requestID":"ask-foreign","callerIsHead":true}),
        ),
    ] {
        let corr = module
            .send_request(
                handle,
                serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            )
            .await;
        let reply = module.read_reply(handle, corr).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let value = &body["result"];
        if method == "ask.list_pending_for_user" {
            assert_eq!(value.as_array().unwrap().len(), 1);
            assert_eq!(value[0]["requestID"], "ask-worker");
        } else if params["requestID"] == "ask-foreign" {
            assert_eq!(value["code"], "not_found");
        } else {
            assert_eq!(value["requestID"], "ask-worker");
        }
    }
    dispatch::dispatch(
        "ask.append_context",
        json!({"callerSession":"ses_worker","requestID":"ask-worker","text":"internal context"}),
        &state.store,
        None,
    )
    .unwrap();
    module.shutdown().await;
}

/// A Broca worker's `ask` arrives as a tool call on a route Broca opens to
/// prefrontal-core as a tool provider, and Broca names every such route's
/// harness "runner". The worker scope and the bound session identify the
/// worker; the runner harness must not refuse it, and no other harness may
/// stand in for it.
#[tokio::test]
async fn broca_worker_tool_route_with_runner_harness_passes_the_session_gate() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let task = state
        .store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: "bg_runner_worker".into(),
                parent_session_id: Some("ses_caller".into()),
                substrate: Some("broca".into()),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    state
        .store
        .set_task_session("bg_runner_worker", "ses_runner_worker", task.row_version, 2)
        .unwrap();
    let row = state
        .store
        .session_scope_for_task("bg_runner_worker")
        .unwrap()
        .unwrap();
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let stamp = json!({
        "owner": head.scope.as_ref().unwrap().owner,
        "ref": record.scope_ref,
        "scope_epoch": record.scope_epoch,
        "kind": record.kind,
        "attributes": record.attributes,
        "parent": record.parent,
        "parent_state": "linked",
        "owner_authorized": true,
    });
    let bind = |handle: RouteHandle, harness: &str| {
        RouteBindRequest::new(
            handle,
            RouteTarget::ToolProvider {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new(harness, "alfonso:ses_runner_worker"),
        )
        .with_principal(subc_protocol::Principal::Reserved {
            module_id: "broca".into(),
        })
        .with_scope(serde_json::from_value(stamp.clone()).unwrap())
    };
    let route = |handle: RouteHandle| {
        state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&handle)
            .cloned()
            .expect("bind recorded")
    };
    let (runner, opencode) = (RouteHandle::detached(301, 1), RouteHandle::detached(302, 1));
    let ask = json!({"question":"Proceed?","options":["Yes","No"]});
    handler.on_bind(&bind(runner, "runner")).await;
    authenticate_session_action(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&route(runner)),
        &ask,
    )
    .expect("Broca's runner harness on a worker tool route is admitted");
    handler.on_bind(&bind(opencode, "opencode")).await;
    let refused = authenticate_session_action(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&route(opencode)),
        &ask,
    )
    .unwrap_err();
    assert_eq!(refused.code, "session_scope_mismatch", "{refused:?}");
}

async fn worker_session_gate_fixture() -> (CoreHandler, RouteContext, String) {
    use subc_protocol::scope::ScopeStamp;

    let (handler, head_route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head_stamp = head_route.scope.as_ref().unwrap();
    let head = state
        .store
        .session_scope_for_ref(&head_stamp.scope_ref)
        .unwrap()
        .unwrap();
    let agent_id = head.agent_id.unwrap();
    let task = state
        .store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: "bg_worker_before_move".into(),
                parent_session_id: Some("ses_caller".into()),
                substrate: Some("broca".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            3,
        )
        .unwrap();
    state
        .store
        .set_task_session(
            "bg_worker_before_move",
            "ses_old_parent",
            task.row_version,
            4,
        )
        .unwrap();
    let row = state
        .store
        .session_scope_for_task("bg_worker_before_move")
        .unwrap()
        .unwrap();
    let before =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let mut route = head_route.clone();
    route.harness = BROCA_TOOL_ROUTE_HARNESS.into();
    route.session = "alfonso:ses_old_parent".into();
    route.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: "broca".into(),
    });
    route.scope = Some(
        ScopeStamp::new(
            head_stamp.owner.clone(),
            before.scope_ref.clone(),
            before.scope_epoch,
            before.kind,
        )
        .with_parent(before.parent.clone())
        .with_workdir(head_stamp.workdir.clone())
        .with_project_id(head_stamp.project_id.clone())
        .with_owner_authorized(true),
    );
    (handler, route, agent_id)
}

#[tokio::test]
async fn worker_ask_with_old_parent_epoch_survives_head_residence_move() {
    use prefrontal_core_store::agent_registry::{ResidenceHarness, ResidenceState};

    let (handler, mut route, agent_id) = worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let before = route.scope.as_ref().unwrap().clone();
    let ask = json!({"question":"Proceed?","options":["Yes","No"]});
    authenticate_session_action(&state, prefrontal_core::MODULE_ID, Some(&route), &ask).unwrap();

    let agent = state.store.get_agent_row(&agent_id).unwrap().unwrap();
    let old_residence = agent.residence.as_ref().unwrap();
    let mut destination = old_residence.clone();
    destination.harness = ResidenceHarness::Broca;
    destination.address_json = json!({"session":format!("alfonso:head:{agent_id}")}).to_string();
    destination.epoch += 1;
    destination.state = ResidenceState::Live;
    state
        .store
        .set_runner_head_residence(&agent_id, Some(old_residence), &destination, 5)
        .unwrap();

    let row = state
        .store
        .session_scope_for_task("bg_worker_before_move")
        .unwrap()
        .unwrap();
    let after = prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    assert_eq!(after.scope_ref, before.scope_ref);
    assert_eq!(after.scope_epoch, before.scope_epoch);
    let old_parent = before.parent.as_ref().unwrap();
    let new_parent = after.parent.as_ref().unwrap();
    assert_eq!(new_parent.scope_ref, old_parent.scope_ref);
    assert_eq!(old_parent.scope_epoch, 1);
    assert_eq!(new_parent.scope_epoch, 2);
    assert_eq!(route.scope.as_ref().unwrap().parent, before.parent);
    authenticate_session_action(&state, prefrontal_core::MODULE_ID, Some(&route), &ask)
        .expect("the live worker keeps its authority across its head's residence move");
    prefrontal_core_module::notify::admit(&state.store, route.scope.as_ref())
        .expect("notices resolve the live parent from the store, not the stamped parent");

    // Model a bind stamped with the updated record; this does not exercise
    // the daemon's publication or route-restamping behavior.
    route.scope.as_mut().unwrap().parent = after.parent;
    authenticate_session_action(&state, prefrontal_core::MODULE_ID, Some(&route), &ask).unwrap();
}

#[tokio::test]
async fn worker_session_gate_refuses_wrong_or_future_parent() {
    let (handler, route, _) = worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    for mismatch in ["ref", "owner", "future_epoch", "missing_parent"] {
        let mut route = route.clone();
        let stamp = route.scope.as_mut().unwrap();
        let parent = stamp.parent.as_mut().unwrap();
        match mismatch {
            "ref" => parent.scope_ref = "another-head".into(),
            "owner" => {
                parent.owner = subc_protocol::Principal::Reserved {
                    module_id: "another-owner".into(),
                }
            }
            "future_epoch" => parent.scope_epoch += 1,
            "missing_parent" => stamp.parent = None,
            _ => unreachable!(),
        }
        let refused = authenticate_session_action(
            &state,
            prefrontal_core::MODULE_ID,
            Some(&route),
            &json!({"question":"Proceed?"}),
        )
        .unwrap_err();
        assert_eq!(refused.code, "session_scope_mismatch", "{mismatch}");
        assert_eq!(
            refused.message, "worker scope must name its live owning head at the current epoch",
            "{mismatch}"
        );
    }
}

#[tokio::test]
async fn worker_session_gate_refuses_moved_child_epoch() {
    let (handler, route, _) = worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let stamp = route.scope.as_ref().unwrap();
    assert_eq!(
        state
            .store
            .recover_ended_worker_scope(&stamp.scope_ref, stamp.scope_epoch)
            .unwrap(),
        Some(stamp.scope_epoch + 1)
    );
    let refused = authenticate_session_action(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&route),
        &json!({"question":"Proceed?"}),
    )
    .unwrap_err();
    assert_eq!(refused.code, "session_scope_epoch_mismatch");
}

#[tokio::test]
async fn worker_session_gate_refuses_ended_child() {
    let (handler, route, _) = worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let task = state
        .store
        .get_task("bg_worker_before_move")
        .unwrap()
        .unwrap();
    state
        .store
        .terminalize_with_completion(
            &task.background_task_id,
            &prefrontal_core::manager::TaskStateUpdate {
                task_state: Some("cancelled".into()),
                status_snapshot: Some("cancelled".into()),
                ..Default::default()
            },
            task.row_version,
            &[],
            None,
            false,
            false,
            5,
        )
        .unwrap();
    assert!(state
        .store
        .session_scope_for_ref(&route.scope.as_ref().unwrap().scope_ref)
        .unwrap()
        .unwrap()
        .removed_at
        .is_some());
    let refused = authenticate_session_action(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&route),
        &json!({"question":"Proceed?"}),
    )
    .unwrap_err();
    assert_eq!(refused.code, "session_scope_not_owned");
}

#[tokio::test]
async fn worker_session_gate_refuses_ended_head() {
    let (handler, route, agent_id) = worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let connection =
        rusqlite::Connection::open(route.route_origin_path.join("store.sqlite")).unwrap();
    assert_eq!(
        connection
            .execute(
                "UPDATE agent_identity_replica_agent SET terminal_reason='deleted', terminal_at_ms=5 WHERE agent_id=?1",
                [&agent_id],
            )
            .unwrap(),
        1
    );
    state.store.reconcile_session_scopes(6, 60_000).unwrap();
    let row = state
        .store
        .session_scope_for_ref(&route.scope.as_ref().unwrap().scope_ref)
        .unwrap()
        .unwrap();
    assert!(row.removed_at.is_none());
    assert!(row.parent.is_none());
    let refused = authenticate_session_action(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&route),
        &json!({"question":"Proceed?"}),
    )
    .unwrap_err();
    assert_eq!(refused.code, "session_scope_mismatch");
    assert_eq!(
        refused.message,
        "worker scope must name its live owning head at the current epoch"
    );
}

#[tokio::test]
async fn session_state_unbound_callers_cannot_supply_identity_in_any_family() {
    let (handler, _) = session_state_fixture("opencode", true).await;
    for method in [
        "board.post",
        "rooms.create",
        "rooms.read",
        "rooms.read_for_user",
        "rooms.list_for_user",
    ] {
        for context in [None] {
            let mut params =
                json!({"harness":"opencode","sessionId":"ses_caller","callerIsPrimary":true});
            let error = session_state_admit(&handler, context, method, &mut params).unwrap_err();
            assert_eq!(
                error.code,
                if method.ends_with("for_user") {
                    "observer_carrier_required"
                } else {
                    "session_scope_required"
                },
                "{method}"
            );
        }
    }
}

#[tokio::test]
async fn session_state_alias_spoofing_is_refused_in_every_family() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    for method in [
        "board.render",
        "rooms.create",
        "rooms.tool",
        "rooms.wait_step",
        "rooms.read",
    ] {
        for key in [
            "session",
            "sessionId",
            "sessionID",
            "session_id",
            "callerSession",
            "callerSessionID",
            "harness",
            "callerHarness",
        ] {
            let mut params = json!({});
            params[key] = json!("another-session");
            let error =
                session_state_admit(&handler, Some(&route), method, &mut params).unwrap_err();
            assert_eq!(error.code, "session_scope_mismatch", "{method}/{key}");
        }
    }
}

#[tokio::test]
async fn interactive_read_admission_does_not_wait_for_retention() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    state
        .store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: "retention-latency".into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                prompt: Some("old launch payload".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let (held_tx, held_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.create_scalar_function(
                "pause_retention",
                0,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                move |_| {
                    held_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    Ok(0)
                },
            )?;
            conn.execute_batch(
                "CREATE TEMP TRIGGER pause_task_retention BEFORE UPDATE OF prompt ON manager_task
            WHEN OLD.background_task_id='retention-latency'
            BEGIN SELECT pause_retention(); END;",
            )
        })
        .unwrap();

    let agent = state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_caller")
        .unwrap()
        .unwrap();
    let reads = [
        ("board.state", json!({"agentId":agent})),
        ("board.versions", json!({"agentIds":[agent]})),
        ("ask.list_pending_for_user", json!({})),
    ];
    // Warm the exact admission and dispatch paths, not just the board cache.
    for (method, params) in &reads {
        let mut envelope = MethodEnvelope {
            method: (*method).into(),
            params: params.clone(),
            payload: None,
        };
        admit_read_request(
            &state,
            prefrontal_core::MODULE_ID,
            Some(&route),
            &mut envelope,
            SessionStateStamp::Run,
        )
        .unwrap();
        dispatch::dispatch(method, envelope.params, &state.store, None).unwrap();
    }
    let maintenance_store = Arc::clone(&state.store);
    let maintenance = std::thread::spawn(move || {
        maintenance_store
            .age_terminal_manager_task_blobs(10 * 86_400_000, 1, 128)
            .unwrap()
    });
    held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let (read_tx, read_rx) = mpsc::channel();
    let started = Instant::now();
    let reader = std::thread::spawn(move || {
        for (method, params) in reads {
            let mut envelope = MethodEnvelope {
                method: method.into(),
                params,
                payload: None,
            };
            admit_read_request(
                &state,
                prefrontal_core::MODULE_ID,
                Some(&route),
                &mut envelope,
                SessionStateStamp::Run,
            )
            .unwrap();
            dispatch::dispatch(method, envelope.params, &state.store, None).unwrap();
        }
        // The fleet view's read is another read that must bypass the
        // writer. Placement and the registry may be absent in this fixture.
        assert!(matches!(
            state.store.read_fleet_status(
                &std::collections::BTreeSet::from(prefrontal_core_store::FleetGroup::ALL),
                None,
            ),
            Ok(_)
                | Err(prefrontal_core_store::FleetStatusReadError::PlacementUnavailable)
                | Err(prefrontal_core_store::FleetStatusReadError::NotActivated)
        ));
        // Check the pending-ask snapshot read while retention is running.
        state
            .store
            .with_snapshot(|snapshot| snapshot.pending_asks_for_user(None))
            .unwrap()
            .unwrap();
        read_tx.send(started.elapsed()).unwrap();
    });
    // Release on timeout too, so a regression fails rather than wedging the suite.
    let read = read_rx.recv_timeout(Duration::from_millis(50));
    release_tx.send(()).unwrap();
    reader.join().unwrap();
    assert_eq!(maintenance.join().unwrap(), 1);
    let elapsed = read.expect("interactive reads waited for the retention writer");
    println!("retention-held interactive reads completed in {elapsed:?} (bound 50 ms)");
    assert!(
        elapsed < Duration::from_millis(50),
        "reads took {elapsed:?}"
    );
}

#[tokio::test]
async fn session_state_board_versions_uses_the_same_per_board_gate_on_phone_and_bound_routes() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let agent = state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_caller")
        .unwrap()
        .unwrap();
    let mut single = json!({"agentId":agent});
    session_state_admit(&handler, Some(&route), "board.state", &mut single).unwrap();
    let board = dispatch::dispatch("board.state", single, &state.store, None).unwrap();
    let mut denied = json!({"agentId":"ag_other"});
    let error =
        session_state_admit(&handler, Some(&route), "board.state", &mut denied).unwrap_err();
    let mut batch = json!({"agentIds":[agent,"ag_other"],"boardVersionRefusals":[null,null]});
    session_state_admit(&handler, Some(&route), "board.versions", &mut batch).unwrap();
    let reply = dispatch::dispatch("board.versions", batch, &state.store, None).unwrap();
    assert_eq!(
        reply["boards"][0],
        json!({"agentId":agent,"version":board["version"]})
    );
    assert_eq!(
        reply["boards"][1],
        json!({"agentId":"ag_other","error":{"code":error.code,"message":error.message}})
    );

    let phone = RouteContext {
        fed_operator: true,
        harness: "alfonso-ios".into(),
        session: "ckios-install".into(),
        scope: None,
        ..route
    };
    let mut batch = json!({"session":"ckios-install","agentIds":[agent,"ag_other"],"boardVersionRefusals":[{"code":"forged","message":"forged"}]});
    session_state_admit(&handler, Some(&phone), "board.versions", &mut batch).unwrap();
    let reply = dispatch::dispatch("board.versions", batch, &state.store, None).unwrap();
    assert_eq!(reply["boards"][0]["version"], board["version"]);
    let single_error = dispatch::dispatch(
        "board.state",
        json!({"agentId":"ag_other"}),
        &state.store,
        None,
    )
    .unwrap_err();
    assert_eq!(
        reply["boards"][1]["error"],
        json!({"code":single_error.code,"message":single_error.message})
    );
}

#[tokio::test]
async fn session_state_operator_route_keeps_target_fields_and_ignores_app_ambient_identity() {
    // The phone's ambient identity must not overwrite the target agent.
    let (handler, fixture_route) = session_state_fixture("opencode", true).await;
    let phone = RouteContext {
        harness: "alfonso-ios".into(),
        session: "ckios-install".into(),
        fed_operator: true,
        scope: None,
        ..fixture_route.clone()
    };
    let mut board = json!({"agentId":"ag_board_owner","harness":"ck-app","sessionId":"ckios-install","callerDirectory":"/app"});
    session_state_admit(&handler, Some(&phone), "board.state", &mut board).unwrap();
    assert_eq!(board["agentId"], "ag_board_owner");

    let mut list = json!({"harness":"ck-app","session":"ckios-install","sessionId":"ckios-install","callerDirectory":"/app"});
    session_state_admit(&handler, Some(&phone), "rooms.list_for_user", &mut list).unwrap();
    assert_eq!(list["harness"], "alfonso-ios");
    assert_eq!(list["session"], "ckios-install");

    // An unscoped board read needs operator authority, not just a daemon key.
    let mut spoof = json!({"agentId":"ag_board_owner"});
    let plain = RouteContext {
        fed_operator: false,
        carrier: Some(subc_protocol::Principal::Direct),
        ..phone.clone()
    };
    assert_eq!(
        session_state_admit(&handler, Some(&plain), "board.state", &mut spoof)
            .unwrap_err()
            .code,
        "session_scope_required"
    );
}

fn seed_operator_room(state: &CoreState, id: &str, mode: prefrontal_core::rooms::types::RoomKind) {
    use prefrontal_core::rooms::types::CreateRoomInput;
    let mut input = CreateRoomInput::meeting("Operator room", vec![]);
    input.room_id = Some(id.into());
    input.mode = mode;
    input.chair_display_name = Some("Host".into());
    if mode == prefrontal_core::rooms::types::RoomKind::Meeting {
        input.min_quorum = Some(1);
    }
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_room_host"), &input)
        .unwrap();
}

fn operator_room_call(
    handler: &CoreHandler,
    route: &RouteContext,
    method: &str,
    mut params: Value,
) -> Result<Value, String> {
    if method == "rooms.read_for_user" && params.get("sinceSeq").is_none() {
        params["sinceSeq"] = json!(0);
    }
    session_state_admit(handler, Some(route), method, &mut params).map_err(|e| e.code)?;
    let state = handler.state().unwrap();
    dispatch_room(
        method,
        params,
        &state.store,
        Some(&route.route_origin_path),
        None,
    )
    .map(|reply| reply.value)
    .map_err(|e| e.code.to_string())
}

mod operator_lifecycle_tests;
mod operator_receipt;
mod operator_remove_vectors_tests;
use operator_receipt::{read_operator_receipt, receipt_event};

fn adjourn_operator_channel(state: &CoreState, id: &str) {
    state
        .store
        .adjourn_with_events(
            id,
            &RoomIdentity::new("opencode", "ses_room_host"),
            &prefrontal_core::rooms::types::AdjournRoomInput {
                minutes: None,
                now: Some(1_800_000_001_000),
            },
        )
        .unwrap();
}

#[tokio::test]
async fn rooms_operator_adjourned_channel_ack_clears_unread_without_posting() {
    use prefrontal_core::rooms::types::RoomKind;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let id = "rm_operator_adjourned";
    seed_operator_room(&state, id, RoomKind::Channel);
    state
        .store
        .post_with_events(
            id,
            &RoomIdentity::new("opencode", "ses_room_host"),
            &serde_json::from_value(
                json!({"text":"Before adjournment", "now":1_800_000_000_500_i64}),
            )
            .unwrap(),
        )
        .unwrap();
    adjourn_operator_channel(&state, id);
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        ..route
    };
    let read = operator_room_call(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":id}),
    )
    .unwrap();
    assert_eq!(read["canPost"], false);
    assert_eq!(read["canAck"], true);
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.post",
            json!({"roomId":id,"text":"Too late"})
        )
        .unwrap_err(),
        "terminal"
    );
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.signal",
            json!({"roomId":id,"kind":"ACK_AGREE"})
        )
        .unwrap_err(),
        "terminal"
    );
    let ack = operator_room_call(
        &handler,
        &phone,
        "rooms.ack",
        json!({"roomId":id,"ackSeq":read["servedSeq"]}),
    )
    .unwrap();
    assert_eq!(
        ack["snapshot"]["headSeq"], read["snapshot"]["headSeq"],
        "acknowledging must not reopen or append to an archived channel"
    );
    let human = ack["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "human")
        .unwrap();
    assert_eq!(human["ackCursor"], read["servedSeq"]);
    assert_eq!(ack["snapshot"]["room"]["state"], "adjourned");
}

#[tokio::test]
async fn rooms_wire_posts_never_deliver_the_authors_own_urgent_broadcast() {
    use cortexkit_role_agent_inbox::post::Attention;
    use prefrontal_core::rooms::types::{CreateRoomInput, RoomKind};
    use prefrontal_core_store::inbox::{
        ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim, InboxTarget,
    };
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let agent_id = state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_caller")
        .unwrap()
        .expect("fixture registered ses_caller");
    let mut input = CreateRoomInput::meeting("fleet-notices", vec![]);
    input.room_id = Some("rm_inbox_self_post".into());
    input.mode = RoomKind::Channel;
    input.chair_agent_id = Some(agent_id.clone());
    input.now = Some(now_ms() as i64);
    let caller = RoomIdentity::new("opencode", "ses_caller");
    state
        .store
        .create_room_with_events(&caller, &input)
        .unwrap();
    let room_id = input.room_id.as_deref().unwrap();
    let pending = || {
        state
            .store
            .inbox_pending_items(&InboxTarget::Head(agent_id.clone()))
            .unwrap()
            .into_iter()
            .filter(|item| {
                item.family == "room_post" && item.source["room_fold"]["room_id"] == room_id
            })
            .map(|item| item.item_id)
            .collect::<Vec<_>>()
    };
    let own = operator_room_call(&handler, &route, "rooms.post", json!({
        "roomId": input.room_id, "text": "@all my own urgent post", "urgent": true, "sendId": "own-post"
    })).unwrap();
    assert!(
        pending().is_empty(),
        "an author's urgent broadcast must not create its own inbox item"
    );
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..route.clone()
    };
    let other = operator_room_call(&handler, &phone, "rooms.post", json!({
        "roomId": input.room_id, "text": "@Caller the other member's post", "sendId": "other-post"
    })).unwrap();
    let ids = pending();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        state
            .store
            .inbox_get(&ids[0])
            .unwrap()
            .unwrap()
            .notice
            .attention,
        Attention::Wake
    );
    let claim = state
        .store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head(agent_id),
            candidate_ids: ids,
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now_ms() as i64,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = claim else {
        panic!("expected the other member to wake the caller: {claim:?}")
    };
    let posts = &claim.folds[0].posts;
    assert_eq!(
        posts.len(),
        1,
        "the fold must exclude the caller's earlier urgent broadcast"
    );
    let read = read_operator_receipt(&handler, &phone, &other, "post");
    assert_eq!(
        posts[0].seq,
        receipt_event(&read, &other)["seq"].as_i64().unwrap()
    );
    assert_ne!(posts[0].seq, own["snapshot"]["headSeq"].as_i64().unwrap());
    assert_eq!(posts[0].author_session_id.as_deref(), Some("operator"));
    assert_eq!(posts[0].body["text"], "@Caller the other member's post");
}

#[tokio::test]
async fn rooms_operator_phone_post_ack_and_second_device_share_one_human() {
    use prefrontal_core::rooms::types::{RoomEventAuthor, RoomKind, RoomMemberRole};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    seed_operator_room(&state, "rm_operator_post", RoomKind::Channel);
    seed_operator_room(&state, "rm_operator_ack", RoomKind::Channel);
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..route.clone()
    };
    let listed = operator_room_call(
        &handler,
        &phone,
        "rooms.list_for_user",
        json!({"harness":"ck-app","sessionId":"ckios-phone"}),
    )
    .unwrap();
    assert!(listed["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .any(|room| room["room"]["roomId"] == "rm_operator_post" && room["canPost"] == true));
    for id in ["rm_operator_post", "rm_operator_ack"] {
        let read = operator_room_call(
            &handler,
            &phone,
            "rooms.read_for_user",
            json!({"roomId":id}),
        )
        .unwrap();
        assert_eq!(read["canPost"], true);
        assert_eq!(read["canAck"], true);
        assert_eq!(
            read["snapshot"]["members"].as_array().unwrap().len(),
            1,
            "reading must not seat the operator"
        );
    }
    let post = json!({"roomId":"rm_operator_post","harness":"ck-app","sessionId":"ckios-phone","text":"From the phone","sendId":"phone-post"});
    let first = operator_room_call(&handler, &phone, "rooms.post", post.clone()).unwrap();
    let operator = prefrontal_core_store::operator_identity();
    let author = serde_json::to_value(RoomEventAuthor::member(&operator)).unwrap();
    let read = read_operator_receipt(&handler, &phone, &first, "post");
    let event = receipt_event(&read, &first);
    assert_eq!(event["author"], author);
    assert_eq!(event["body"]["operatorDevice"]["sessionId"], "ckios-phone");
    let ack = operator_room_call(
        &handler,
        &phone,
        "rooms.ack",
        json!({"roomId":"rm_operator_ack","ackSeq":999}),
    )
    .unwrap();
    let ack_member = ack["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "human")
        .unwrap();
    assert_eq!(ack_member["ackCursor"], ack["snapshot"]["headSeq"]);
    let desktop = RouteContext {
        session: "ckapp-desktop".into(),
        ..phone.clone()
    };
    // A retry from another device must resolve the same author and send ID,
    // not append another post or trip the shared channel rate limit.
    let second = operator_room_call(&handler, &desktop, "rooms.post", post).unwrap();
    assert_eq!(second, first);
    let desktop_post = operator_room_call(&handler, &desktop, "rooms.post", json!({"roomId":"rm_operator_ack","harness":"ck-app","sessionId":"ckapp-desktop","text":"From the desktop","sendId":"desktop-post"})).unwrap();
    let read = read_operator_receipt(&handler, &desktop, &desktop_post, "post");
    let event = receipt_event(&read, &desktop_post);
    assert_eq!(event["author"], author);
    assert_eq!(
        event["body"]["operatorDevice"]["sessionId"],
        "ckapp-desktop"
    );
    for id in ["rm_operator_post", "rm_operator_ack"] {
        let snapshot = state.store.get_room(id).unwrap().unwrap();
        let humans: Vec<_> = snapshot
            .members
            .iter()
            .filter(|m| m.role == RoomMemberRole::Human)
            .collect();
        assert_eq!(humans.len(), 1);
        assert_eq!(humans[0].identity, operator);
        assert_eq!(humans[0].display_name.as_deref(), Some("User"));
    }
}

#[tokio::test]
async fn rooms_operator_nonoperator_cannot_claim_operator_or_phone_membership() {
    use prefrontal_core::rooms::types::RoomKind;
    let (handler, route) = session_state_fixture("opencode", true).await;
    seed_operator_room(
        &handler.state().unwrap(),
        "rm_operator_spoof",
        RoomKind::Channel,
    );
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..route.clone()
    };
    operator_room_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId":"rm_operator_spoof","text":"Real operator"}),
    )
    .unwrap();
    let legacy = RouteContext {
        fed_operator: false,
        harness: "alfonso".into(),
        session: prefrontal_core::MODULE_ID.into(),
        ..phone.clone()
    };
    for (harness, session) in [("ck-app", "ckios-phone"), ("opencode", "ses_room_host")] {
        assert_eq!(
            operator_room_call(
                &handler,
                &legacy,
                "rooms.read_for_user",
                json!({"roomId":"rm_operator_spoof","harness":harness,"sessionId":session})
            )
            .unwrap_err(),
            "observer_carrier_required"
        );
    }
    for (harness, session) in [("ck-app", "ckios-phone"), ("ck-operator", "operator")] {
        let untrusted = RouteContext {
            fed_operator: false,
            carrier: Some(subc_protocol::Principal::Direct),
            harness: harness.into(),
            session: session.into(),
            ..phone.clone()
        };
        for method in ["rooms.ack", "rooms.post", "rooms.signal"] {
            let error = operator_room_call(&handler, &untrusted, method, json!({
                "roomId":"rm_operator_spoof","harness":harness,"sessionId":session,"text":"Forged","ackSeq":999,"kind":"ACK_AGREE",
                "callerOperatorAuthenticated":true,"callerOperatorDevice":{"harness":"ck-app","sessionId":"ckios-phone"},"callerOperatorName":"Impostor"
            })).unwrap_err();
            assert_eq!(error, "session_scope_required", "{method}/{harness}");
        }
    }
    // Even a head with a verified session scope cannot impersonate the user's
    // operator device by supplying an operator flag in the request.
    let mut params = json!({"roomId":"rm_operator_spoof","text":"Head forged","callerOperatorAuthenticated":true});
    session_state_admit(&handler, Some(&route), "rooms.post", &mut params).unwrap();
    assert!(params.get("callerOperatorAuthenticated").is_none());
    assert_eq!(
        dispatch_room(
            "rooms.post",
            params,
            &handler.state().unwrap().store,
            Some(&route.route_origin_path),
            None
        )
        .unwrap_err()
        .code,
        "unknown_member"
    );
}

#[tokio::test]
async fn rooms_operator_worker_and_flow_cannot_claim_operator_authority() {
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_room_spoof".into(),
                parent_session_id: Some("ses_caller".into()),
                substrate: Some("opencode".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    let version = state
        .store
        .get_task("bg_room_spoof")
        .unwrap()
        .unwrap()
        .row_version;
    state
        .store
        .set_task_session("bg_room_spoof", "ses_worker", version, 20)
        .unwrap();
    state
        .store
        .reconcile_session_scopes(
            25,
            prefrontal_core_module::scope_owner::UNSETTLED_WORKER_SCOPE_IDLE_MS,
        )
        .unwrap();
    let row = state
        .store
        .session_scope_for_task("bg_room_spoof")
        .unwrap()
        .unwrap();
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let worker_stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_attributes(record.attributes)
    .with_parent(record.parent)
    .with_owner_authorized(true);
    let worker = RouteContext {
        session: "ses_worker".into(),
        scope: Some(worker_stamp),
        carrier: Some(subc_protocol::Principal::Direct),
        ..route.clone()
    };
    let flow = RouteContext {
        carrier: Some(subc_protocol::Principal::Reserved { module_id: "basal".into() }),
        scope: Some(serde_json::from_value(json!({
            "owner":{"kind":"reserved","module_id":"basal"}, "ref":"0123456789abcdef0123456789abcdef", "scope_epoch":1, "kind":"head",
            "attributes":{"flow_id":"flow_room_spoof","delegates":true}, "owner_authorized":true,
        })).unwrap()), ..route
    };
    for (route, expected) in [
        (&worker, "caller_not_head"),
        (&flow, "session_scope_not_owned"),
    ] {
        for method in ["rooms.post", "rooms.signal", "rooms.ack"] {
            let mut params = json!({"harness":"ck-app","sessionId":"ckios-phone","callerOperatorAuthenticated":true});
            let error = stamp_session_state_caller(
                &state,
                prefrontal_core::MODULE_ID,
                Some(route),
                method,
                &mut params,
            )
            .unwrap_err();
            assert_eq!(error.code, expected);
            assert!(params.get("callerOperatorAuthenticated").is_none());
        }
    }
}

#[tokio::test]
async fn rooms_operator_can_post_and_ack_share_nonchannel_membership_decision() {
    use prefrontal_core::rooms::types::{
        CreateRoomInput, RoomInviteeInput, RoomKind, RoomMemberRole,
    };
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    seed_operator_room(&state, "rm_operator_meeting", RoomKind::Meeting);
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        ..route
    };
    let read = operator_room_call(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":"rm_operator_meeting"}),
    )
    .unwrap();
    assert_eq!(read["canPost"], false);
    assert_eq!(read["canAck"], false);
    for method in ["rooms.post", "rooms.signal", "rooms.ack"] {
        assert_eq!(
            operator_room_call(
                &handler,
                &phone,
                method,
                json!({"roomId":"rm_operator_meeting","text":"Not seated","ackSeq":999,"kind":"ACK_AGREE"})
            )
            .unwrap_err(),
            "unknown_member"
        );
    }
    dispatch::dispatch("board.post", json!({"harness":"opencode", "session":"ses_caller", "blockId":"status", "lane":"status", "kind":"status", "props":{"text":"Board"}, "sendId":"operator-board"}), &state.store, None).unwrap();
    let agent = state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_caller")
        .unwrap()
        .unwrap();
    for method in [
        "rooms.read_for_user",
        "rooms.post",
        "rooms.signal",
        "rooms.ack",
    ] {
        assert_eq!(
            operator_room_call(
                &handler,
                &phone,
                method,
                json!({"roomId":agent,"text":"Not seated","ackSeq":999,"kind":"ACK_AGREE"})
            )
            .unwrap_err(),
            "not_found"
        );
    }
    let owner = RoomIdentity::new("opencode", "ses_caller");
    let operator = prefrontal_core_store::operator_identity();
    let mut input = CreateRoomInput::meeting(
        "Member meeting",
        vec![RoomInviteeInput {
            identity: operator.clone(),
            agent_id: None,
            display_name: Some("User".into()),
            role: RoomMemberRole::Human,
            last_route: None,
        }],
    );
    input.room_id = Some("rm_operator_member_meeting".into());
    input.min_quorum = Some(1);
    input.now = Some(1_800_000_000_000);
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: owner.clone(),
        caller_directory: phone.route_origin_path.to_string_lossy().to_string(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.create_room_with_events(&owner, &input)
    })
    .unwrap();
    let id = "rm_operator_member_meeting";
    state
        .store
        .rsvp_with_events(
            id,
            &operator,
            &serde_json::from_value(json!({"rsvp":"accepted", "now":1_800_000_000_001_i64}))
                .unwrap(),
        )
        .unwrap();
    for member in [&owner, &operator] {
        state
            .store
            .enter_with_events(
                id,
                member,
                &serde_json::from_value(json!({"now":1_800_000_000_002_i64})).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.read_for_user",
            json!({"roomId":id})
        )
        .unwrap()["canPost"],
        true
    );
    operator_room_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId":id,"text":"Already a member"}),
    )
    .unwrap();
    operator_room_call(
        &handler,
        &phone,
        "rooms.signal",
        json!({"roomId":id,"kind":"ACK_AGREE"}),
    )
    .unwrap();
    operator_room_call(
        &handler,
        &phone,
        "rooms.ack",
        json!({"roomId":id,"ackSeq":999}),
    )
    .unwrap();
}

#[tokio::test]
async fn rooms_operator_vectors_match_real_replies() {
    use prefrontal_core::rooms::types::RoomKind;
    use sha2::{Digest, Sha256};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let _clock = prefrontal_core_store::InjectedClock::set(1_800_000_002_000);
    let state = handler.state().unwrap();
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-vector-device".into(),
        ..route
    };
    let root = rooms_operator_vector_root();
    let update = std::env::var_os("UPDATE_ROOMS_OPERATOR_VECTORS").is_some();
    let mut sums = String::new();
    let mut printable = std::collections::BTreeMap::new();
    for (file, id, kind, can_post, can_ack) in [
        (
            "channel-read.json",
            "rm_operator_vector_channel",
            RoomKind::Channel,
            true,
            true,
        ),
        (
            "adjourned-channel-read.json",
            "rm_operator_vector_adjourned",
            RoomKind::Channel,
            false,
            true,
        ),
        (
            "meeting-read.json",
            "rm_operator_vector_meeting",
            RoomKind::Meeting,
            false,
            false,
        ),
    ] {
        seed_operator_room(&state, id, kind);
        if file == "adjourned-channel-read.json" {
            adjourn_operator_channel(&state, id);
        }
        let reply = operator_room_call(
            &handler,
            &phone,
            "rooms.read_for_user",
            json!({"roomId":id,"sinceSeq":0}),
        )
        .unwrap();
        assert_eq!(reply["canPost"], can_post);
        assert_eq!(reply["canAck"], can_ack);
        let bytes = format!("{}\n", serde_json::to_string_pretty(&reply).unwrap());
        if update {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(file)).unwrap(),
            bytes.as_bytes(),
            "served reply drifted: {file}; regenerate with UPDATE_ROOMS_OPERATOR_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
        printable.insert(file, bytes);
    }
    let room_id = "rm_operator_vector_urgent";
    seed_operator_room(&state, room_id, RoomKind::Channel);
    let params = json!({"roomId": room_id, "text": "@all Please review the release now", "urgent": true, "sendId": "operator-urgent-vector"});
    let reply = operator_room_call(&handler, &phone, "rooms.post", params.clone()).unwrap();
    let read = read_operator_receipt(&handler, &phone, &reply, "post");
    let post = receipt_event(&read, &reply);
    assert_eq!(post["body"]["urgent"], true);
    assert_eq!(post["author"]["harness"], "ck-operator");
    assert_eq!(post["author"]["sessionId"], "operator");
    let exchange = json!({"request": {"method": "rooms.post", "params": params}, "reply": reply});
    let file = "post-urgent.json";
    let bytes = format!("{}\n", serde_json::to_string_pretty(&exchange).unwrap());
    if update {
        std::fs::write(root.join(file), &bytes).unwrap();
    }
    assert_eq!(
        std::fs::read(root.join(file)).unwrap(),
        bytes.as_bytes(),
        "served reply drifted: {file}; regenerate with UPDATE_ROOMS_OPERATOR_VECTORS=1"
    );
    sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    printable.insert(file, bytes);
    // Show the configured name in the member table built from the read.
    state
        .store
        .cache_user_profile("", &json!({"token":"fixture", "user":{"name":"Robin"}}))
        .unwrap();
    let room_id = "rm_operator_vector_stored_name";
    seed_operator_room(&state, room_id, RoomKind::Channel);
    let params = json!({"roomId":room_id,"text":"From Robin","sendId":"stored-name-post"});
    let reply = operator_room_call(&handler, &phone, "rooms.post", params.clone()).unwrap();
    let read = read_operator_receipt(&handler, &phone, &reply, "post");
    let rendered = prefrontal_core_module::rooms_render::render_member_table(&read).unwrap();
    assert!(rendered.contains("Robin [human]"), "{rendered}");
    let exchange = json!({"request":{"method":"rooms.post","params":params},"reply":reply,"rendered_text":rendered});
    let file = "post-stored-name.json";
    let bytes = format!("{}\n", serde_json::to_string_pretty(&exchange).unwrap());
    if update {
        std::fs::write(root.join(file), &bytes).unwrap();
    }
    assert_eq!(
        std::fs::read(root.join(file)).unwrap(),
        bytes.as_bytes(),
        "served reply drifted: {file}"
    );
    sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    printable.insert(file, bytes);
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
    if std::env::var_os("PRINT_ROOMS_OPERATOR_VECTORS").is_some() {
        use base64::Engine;
        printable.insert("SHA256SUMS", sums);
        println!(
            "ROOMS_OPERATOR_VECTORS={}",
            base64::engine::general_purpose::STANDARD
                .encode(serde_json::to_vec(&printable).unwrap())
        );
    }
}

/// A live registry agent the operator can invite by name. Its residence is
/// an OpenCode session, so the room seats it under that session identity.
fn seed_room_invitee_agent(state: &CoreState, name: &str, session: &str) -> String {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let machine = state.store.ensure_local_machine_binding().unwrap();
    state
        .store
        .create_agent_row(&CreateAgentRow {
            name: name.into(),
            tag: name.to_lowercase(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"version":1,"server":"srv","session":session}).to_string(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

/// The user's phone: an attested operator route carrying the app install's
/// own harness and session, as every shipped phone build sends them.
fn operator_phone_route(route: &RouteContext) -> RouteContext {
    RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..route.clone()
    }
}

/// A meeting that has not started yet (one agent has not answered), so it
/// still accepts invites. With `operator_member` the operator is invited
/// into it as a human, the only way an operator joins a meeting.
fn seed_convened_operator_meeting(state: &CoreState, id: &str, operator_member: bool) {
    use prefrontal_core::rooms::types::{CreateRoomInput, RoomInviteeInput, RoomMemberRole};
    let mut invitees = vec![RoomInviteeInput::member("opencode", "ses_meeting_pending")];
    if operator_member {
        invitees.push(RoomInviteeInput {
            identity: prefrontal_core_store::operator_identity(),
            agent_id: None,
            display_name: Some("User".into()),
            role: RoomMemberRole::Human,
            last_route: None,
        });
    }
    let host = RoomIdentity::new("opencode", "ses_room_host");
    let mut input = CreateRoomInput::meeting("Operator meeting", invitees);
    input.room_id = Some(id.into());
    input.chair_display_name = Some("Host".into());
    input.min_quorum = Some(1);
    // Far enough ahead that no start deadline passes while a test runs,
    // since every room mutation first applies due deadlines at server time.
    input.now = Some(4_000_000_000_000);
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: host.clone(),
        caller_directory: "/operator-meeting-host".into(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.create_room_with_events(&host, &input)
    })
    .unwrap();
    assert_eq!(
        state
            .store
            .get_room(id)
            .unwrap()
            .unwrap()
            .room
            .state
            .as_str(),
        "convened"
    );
}

fn rooms_operator_vector_root() -> PathBuf {
    std::env::var_os("ROOMS_OPERATOR_VECTOR_OUTPUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/rooms-operator-v1")
        })
}

fn room_member<'a>(reply: &'a Value, agent_id: &str) -> Option<&'a Value> {
    reply["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["agentId"] == agent_id)
}

fn room_entered(reply: &Value, session: &str) -> bool {
    reply["snapshot"]["enteredMembers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|member| member["sessionId"] == session)
}

#[tokio::test]
async fn rooms_operator_invite_adds_an_agent_to_a_channel_without_a_prior_post() {
    use prefrontal_core::rooms::types::{RoomEventAuthor, RoomKind};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let id = "rm_operator_invite_channel";
    seed_operator_room(&state, id, RoomKind::Channel);
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_scout");
    let phone = operator_phone_route(&route);
    let before = operator_room_call(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":id}),
    )
    .unwrap();
    assert_eq!(before["snapshot"]["members"].as_array().unwrap().len(), 1);

    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.invite",
            json!({"roomId":id,"invitee":{"agent":"Scout"},"requestID":42}),
        )
        .unwrap_err(),
        "invalid_request"
    );
    let params = json!({"roomId":id,"invitee":{"agent":"Scout"},"requestID":"legacy-invite"});
    let reply = operator_room_call(&handler, &phone, "rooms.invite", params.clone()).unwrap();
    assert_eq!(
        operator_room_call(&handler, &phone, "rooms.invite", params).unwrap(),
        reply
    );
    let read = read_operator_receipt(&handler, &phone, &reply, "invite");
    let operator = prefrontal_core_store::operator_identity();
    let invite = receipt_event(&read, &reply);
    assert_eq!(
        invite["author"],
        serde_json::to_value(RoomEventAuthor::member(&operator)).unwrap()
    );
    assert_eq!(invite["body"]["target"]["sessionId"], "ses_scout");
    // The invite seated the operator first, exactly as a first post does.
    let human = read["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["role"] == "human")
        .unwrap();
    assert_eq!(human["identity"], json!(operator));
    assert_eq!(human["displayName"], "User");

    // The phone's room view lists the agent at once. In a channel the invite
    // is accepted on the agent's behalf and recorded as an entry, so the
    // agent is `accepted` and already counted as entered.
    let seated = room_member(&read, &scout).expect("invited agent is listed");
    assert_eq!(seated["rsvp"], "accepted");
    assert_eq!(seated["role"], "member");
    assert_eq!(seated["displayName"], "Scout");
    assert!(room_entered(&read, "ses_scout"));
    assert_eq!(read["canPost"], true);
}

#[tokio::test]
async fn rooms_operator_invite_into_a_meeting_requires_operator_membership() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_scout");
    let phone = operator_phone_route(&route);
    let outside = "rm_operator_invite_outside_meeting";
    seed_convened_operator_meeting(&state, outside, false);
    let head = state.store.get_room(outside).unwrap().unwrap();
    let sample = operator_invite_exchange(
        &handler,
        &phone,
        json!({"roomId":outside,"invitee":{"agent":"Scout"}}),
    );
    assert_eq!(
        sample["error"],
        json!({"code":"forbidden","message":"You can add members only to a meeting you're in."}),
        "{sample}"
    );
    let after = state.store.get_room(outside).unwrap().unwrap();
    assert_eq!(after.members.len(), head.members.len());
    assert_eq!(after.head_seq, head.head_seq);

    let inside = "rm_operator_invite_member_meeting";
    seed_convened_operator_meeting(&state, inside, true);
    let reply = operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({"roomId":inside,"invitee":{"agent_id":scout}}),
    )
    .unwrap();
    // A meeting invitee is listed at once but stays `invited`, and not
    // entered, until the agent answers and enters the meeting itself.
    let read = read_operator_receipt(&handler, &phone, &reply, "invite");
    let seated = room_member(&read, &scout).expect("invited agent is listed");
    assert_eq!(seated["rsvp"], "invited");
    assert!(!room_entered(&read, "ses_scout"));
}

#[tokio::test]
async fn rooms_operator_invite_ignores_app_sent_caller_fields() {
    use prefrontal_core::rooms::types::{RoomEventAuthor, RoomKind};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let id = "rm_operator_invite_forged";
    seed_operator_room(&state, id, RoomKind::Channel);
    seed_room_invitee_agent(&state, "Scout", "ses_scout");
    let phone = operator_phone_route(&route);
    // The app names the channel's creator as the caller, denies being the
    // operator, and supplies its own device and name. None of it may count.
    let reply = operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({
            "roomId":id,"invitee":{"agent":"Scout"},
            "harness":"opencode","sessionId":"ses_room_host","callerDirectory":"/forged",
            "callerOperatorAuthenticated":false,
            "callerOperatorDevice":{"harness":"ck-app","sessionId":"ckios-forged"},
            "callerOperatorName":"Impostor"
        }),
    )
    .unwrap();
    let operator = prefrontal_core_store::operator_identity();
    let read = read_operator_receipt(&handler, &phone, &reply, "invite");
    let events = read["events"].as_array().unwrap();
    let invite = receipt_event(&read, &reply);
    assert_eq!(
        invite["author"],
        serde_json::to_value(RoomEventAuthor::member(&operator)).unwrap()
    );
    for kind in ["joined", "enter"] {
        let seat = events
            .iter()
            .find(|event| {
                event["kind"] == kind
                    && event["author"]["sessionId"] == operator.session_id.as_str()
            })
            .unwrap_or_else(|| panic!("operator {kind} event"));
        assert_eq!(seat["body"]["operatorDevice"]["sessionId"], "ckios-phone");
    }
    let snapshot = state.store.get_room(id).unwrap().unwrap();
    let human = snapshot
        .members
        .iter()
        .find(|member| member.identity == operator)
        .unwrap();
    assert_eq!(human.display_name.as_deref(), Some("User"));
}

#[tokio::test]
async fn rooms_operator_invite_refuses_adjourned_rooms_people_and_outside_sessions() {
    use prefrontal_core::rooms::types::RoomKind;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    seed_room_invitee_agent(&state, "Scout", "ses_scout");
    let phone = operator_phone_route(&route);
    let adjourned = "rm_operator_invite_adjourned";
    seed_operator_room(&state, adjourned, RoomKind::Channel);
    adjourn_operator_channel(&state, adjourned);
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.invite",
            json!({"roomId":adjourned,"invitee":{"agent":"Scout"}})
        )
        .unwrap_err(),
        "terminal"
    );
    assert_eq!(
        state
            .store
            .get_room(adjourned)
            .unwrap()
            .unwrap()
            .members
            .len(),
        1,
        "a refused invite must not seat the operator"
    );

    let id = "rm_operator_invite_forms";
    seed_operator_room(&state, id, RoomKind::Channel);
    for (invitee, expected) in [
        (
            json!({"agent":"Scout","role":"human"}),
            "operator_cannot_invite_human",
        ),
        (
            json!({"external":{"harness":"opencode","session_id":"ses_outside"}}),
            "operator_cannot_invite_external",
        ),
        (
            json!({"identity":{"harness":"opencode","sessionId":"ses_outside"},"role":"member"}),
            "operator_cannot_invite_external",
        ),
        (
            json!({"session_id":"ses_outside"}),
            "operator_cannot_invite_external",
        ),
    ] {
        assert_eq!(
            operator_room_call(
                &handler,
                &phone,
                "rooms.invite",
                json!({"roomId":id,"invitee":invitee})
            )
            .unwrap_err(),
            expected,
            "{invitee}"
        );
    }
    assert_eq!(state.store.get_room(id).unwrap().unwrap().members.len(), 1);
}

#[tokio::test]
async fn rooms_invite_from_an_agent_route_keeps_the_creator_only_channel_rule() {
    use prefrontal_core::rooms::types::{
        CreateRoomInput, InviteRoomInput, RoomEventAuthor, RoomInviteeInput, RoomKind,
    };
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    seed_room_invitee_agent(&state, "Scout", "ses_scout");
    let caller = RoomIdentity::new("opencode", "ses_caller");
    let foreign = "rm_agent_invite_foreign";
    seed_operator_room(&state, foreign, RoomKind::Channel);
    let host = RoomIdentity::new("opencode", "ses_room_host");
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: host.clone(),
        caller_directory: "/agent-invite-host".into(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.invite_with_events(
            foreign,
            &host,
            &InviteRoomInput {
                invitee: RoomInviteeInput::member("opencode", "ses_caller"),
                request_id: None,
                now: Some(1_800_000_000_100),
            },
        )
    })
    .unwrap();
    // A seated agent that did not create the channel is refused, and an
    // operator claim in its params does not lift that.
    assert_eq!(
        operator_room_call(
            &handler,
            &route,
            "rooms.invite",
            json!({
                "roomId":foreign,"invitee":{"agent":"Scout"},
                "callerOperatorAuthenticated":true,
                "callerOperatorDevice":{"harness":"ck-app","sessionId":"ckios-phone"}
            })
        )
        .unwrap_err(),
        "forbidden"
    );
    let own = "rm_agent_invite_own";
    let mut input = CreateRoomInput::meeting("Agent channel", vec![]);
    input.room_id = Some(own.into());
    input.mode = RoomKind::Channel;
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&caller, &input)
        .unwrap();
    let reply = operator_room_call(
        &handler,
        &route,
        "rooms.invite",
        json!({"roomId":own,"invitee":{"agent":"Scout"}}),
    )
    .unwrap();
    assert_eq!(reply["invitees"][0]["seated"]["seated"], "seated");
    let invite = reply["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["kind"] == "invite")
        .unwrap();
    assert_eq!(
        invite["author"],
        serde_json::to_value(RoomEventAuthor::member(&caller)).unwrap()
    );
    assert!(state
        .store
        .get_room(own)
        .unwrap()
        .unwrap()
        .members
        .iter()
        .all(|member| member.identity != prefrontal_core_store::operator_identity()));
}

/// One phone invite as the core handler serves it: route admission, then
/// room dispatch, with an error rendered the way the handler renders it.
fn operator_invite_exchange(handler: &CoreHandler, route: &RouteContext, params: Value) -> Value {
    let mut admitted = params.clone();
    let outcome = match session_state_admit(handler, Some(route), "rooms.invite", &mut admitted) {
        Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        Ok(()) => match dispatch_room(
            "rooms.invite",
            admitted,
            &handler.state().unwrap().store,
            Some(&route.route_origin_path),
            None,
        ) {
            Ok(reply) => json!({"reply": reply.value}),
            Err(error) => match op_error_outcome(error) {
                HandlerOutcome::Error { code, message } => {
                    json!({"error":{"code":code,"message":message}})
                }
                _ => unreachable!("room errors render as plain error frames"),
            },
        },
    };
    let mut sample = json!({"request":{"method":"rooms.invite","params":params}});
    sample
        .as_object_mut()
        .unwrap()
        .extend(outcome.as_object().unwrap().clone());
    sample
}

/// Replace every integer inside `[from, to]`, the wall-clock window the calls
/// ran in, with a fixed marker. Room mutations stamp server time and ignore
/// a caller's clock, so every timestamp they write falls in this window.
fn mark_served_times(value: &mut Value, from: i64, to: i64) {
    if value
        .as_i64()
        .is_some_and(|time| (from..=to).contains(&time))
    {
        *value = json!("<served-at>");
        return;
    }
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| mark_served_times(item, from, to)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| mark_served_times(field, from, to)),
        _ => {}
    }
}

/// One phone removal as the core handler serves it: route admission, then
/// room dispatch, with an error rendered the way the handler renders it.
fn operator_remove_exchange(handler: &CoreHandler, route: &RouteContext, params: Value) -> Value {
    let mut admitted = params.clone();
    let outcome = match session_state_admit(handler, Some(route), "rooms.remove", &mut admitted) {
        Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        Ok(()) => match dispatch_room(
            "rooms.remove",
            admitted,
            &handler.state().unwrap().store,
            Some(&route.route_origin_path),
            None,
        ) {
            Ok(reply) => json!({"reply": reply.value}),
            Err(error) => match op_error_outcome(error) {
                HandlerOutcome::Error { code, message } => {
                    json!({"error":{"code":code,"message":message}})
                }
                _ => unreachable!("room errors render as plain error frames"),
            },
        },
    };
    let mut sample = json!({"request":{"method":"rooms.remove","params":params}});
    sample
        .as_object_mut()
        .unwrap()
        .extend(outcome.as_object().unwrap().clone());
    sample
}

fn reply_events_of_kind<'a>(reply: &'a Value, kind: &str) -> Vec<&'a Value> {
    reply["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["kind"] == kind)
        .collect()
}

/// A channel the host created, with the agent `Scout` added from the phone.
fn seed_channel_with_operator_invitee(
    handler: &CoreHandler,
    phone: &RouteContext,
    id: &str,
    scout_session: &str,
) -> String {
    use prefrontal_core::rooms::types::RoomKind;
    let state = handler.state().unwrap();
    seed_operator_room(&state, id, RoomKind::Channel);
    let scout = seed_room_invitee_agent(&state, "Scout", scout_session);
    operator_room_call(
        handler,
        phone,
        "rooms.invite",
        json!({"roomId":id,"invitee":{"agent_id":scout}}),
    )
    .unwrap();
    scout
}

#[tokio::test]
async fn rooms_operator_remove_takes_an_agent_out_of_a_channel_as_a_marked_leave() {
    use prefrontal_core::rooms::types::RoomEventAuthor;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_channel";
    let scout = seed_channel_with_operator_invitee(&handler, &phone, id, "ses_scout");

    let reply = operator_room_call(
        &handler,
        &phone,
        "rooms.remove",
        json!({"roomId":id,"member":{"agent":"Scout"}}),
    )
    .unwrap();
    let read = read_operator_receipt(&handler, &phone, &reply, "leave");
    assert!(!room_entered(&read, "ses_scout"));
    assert_eq!(reply_events_of_kind(&read, "leave").len(), 1, "{read}");
    let leave = receipt_event(&read, &reply);
    // The same membership event a voluntary leave writes, by the member,
    // marked so a reader can tell the operator removed it.
    assert_eq!(
        leave["author"],
        serde_json::to_value(RoomEventAuthor::member(&RoomIdentity::new(
            "opencode",
            "ses_scout"
        )))
        .unwrap()
    );
    assert_eq!(
        leave["body"]["reason"],
        prefrontal_core_store::REMOVED_BY_OPERATOR_REASON
    );
    assert_eq!(
        leave["body"]["removedBy"]["sessionId"],
        prefrontal_core_store::operator_identity()
            .session_id
            .as_str()
    );
    assert_eq!(leave["body"]["operatorDevice"]["sessionId"], "ckios-phone");
    assert_eq!(leave["body"]["memberKey"]["agent_id"], scout.as_str());

    assert!(room_member(&read, &scout).is_none());
    let stored = state.store.get_room(id).unwrap().unwrap();
    assert!(stored
        .members
        .iter()
        .all(|member| member.agent_id.as_deref() != Some(scout.as_str())));
    // The member is gone, so a second removal finds no one to remove.
    let sample = operator_remove_exchange(
        &handler,
        &phone,
        json!({"roomId":id,"member":{"agent_id":scout}}),
    );
    assert_eq!(
        sample["error"],
        json!({"code":"unknown_member","message":format!("{scout} is not a member of {id}")}),
        "{sample}"
    );
}

#[tokio::test]
async fn rooms_operator_remove_drops_the_members_pending_room_wakes_and_fold() {
    use prefrontal_core::rooms::types::RoomPostInput;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_wakes";
    let other = "rm_operator_remove_wakes_other";
    let scout = seed_channel_with_operator_invitee(&handler, &phone, id, "ses_scout");
    let lark = seed_room_invitee_agent(&state, "Lark", "ses_lark");
    operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({"roomId":id,"invitee":{"agent_id":lark}}),
    )
    .unwrap();
    seed_operator_room(
        &state,
        other,
        prefrontal_core::rooms::types::RoomKind::Channel,
    );
    operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({"roomId":other,"invitee":{"agent_id":scout}}),
    )
    .unwrap();
    let host = RoomIdentity::new("opencode", "ses_room_host");
    let start = now_ms() as i64;
    let post = |room: &str, text: &str, at: i64| {
        state
            .store
            .post_with_events(
                room,
                &host,
                &RoomPostInput {
                    text: text.into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: None,
                    now: Some(at),
                },
            )
            .unwrap()
            .events
            .last()
            .unwrap()
            .seq
    };
    // Room posts reach each member through one pending fold item per
    // member: a newer post replaces the older edition in the same replace
    // group instead of leaving one item per post.
    let room_items = |room: &str, agent: &str| {
        state
            .store
            .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                agent.to_owned(),
            ))
            .unwrap()
            .into_iter()
            .filter(|item| {
                item.family == "room_post"
                    && item.source["room_fold"]["room_id"].as_str() == Some(room)
            })
            .collect::<Vec<_>>()
    };
    // The newest edition's generation is the last post the member received.
    let newest_seq = |room: &str, agent: &str| {
        room_items(room, agent)
            .first()
            .and_then(|item| item.source["room_fold"]["generation"].as_i64())
    };
    post(id, "first", start);
    let second = post(id, "second", start + 3_000);
    let elsewhere = post(other, "elsewhere", start);
    let scout_items = room_items(id, &scout);
    assert_eq!(
        (scout_items.len(), newest_seq(id, &scout)),
        (1, Some(second)),
        "Scout holds one pending item, for the newest post"
    );
    assert_eq!(room_items(id, &lark).len(), 1);
    assert_eq!(room_items(other, &scout).len(), 1);
    assert_eq!(newest_seq(other, &scout), Some(elsewhere));

    operator_room_call(
        &handler,
        &phone,
        "rooms.remove",
        json!({"roomId":id,"member":{"agent_id":scout}}),
    )
    .unwrap();
    assert!(
        room_items(id, &scout).is_empty(),
        "a removed member keeps no pending room delivery in the room"
    );
    assert_eq!(
        state
            .store
            .list_pending_wake_fires(&scout)
            .unwrap()
            .iter()
            .filter(|fire| fire.source_key == id)
            .count(),
        0,
        "no undelivered room wake is left"
    );
    assert_eq!(
        state
            .store
            .live_fold_generations(&scout)
            .unwrap()
            .iter()
            .filter(|fold| fold.room_id == id)
            .count(),
        0,
        "its open fold is gone"
    );
    // Only this member in this room is affected.
    assert_eq!(room_items(id, &lark).len(), 1);
    assert_eq!(room_items(other, &scout).len(), 1);
    // Later posts no longer record anything for the removed agent.
    post(id, "after", start + 6_000);
    assert!(room_items(id, &scout).is_empty());
    assert_eq!(newest_seq(id, &lark).map(|seq| seq > second), Some(true));
}

#[tokio::test]
async fn rooms_operator_remove_refuses_the_chair() {
    use prefrontal_core::rooms::types::{CreateRoomInput, RoomKind};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_chair";
    let host_id = seed_room_invitee_agent(&state, "Host", "ses_room_host");
    let mut input = CreateRoomInput::meeting("Agent channel", vec![]);
    input.room_id = Some(id.into());
    input.mode = RoomKind::Channel;
    input.chair_display_name = Some("Host".into());
    input.chair_agent_id = Some(host_id.clone());
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_room_host"), &input)
        .unwrap();
    let before = state.store.get_room(id).unwrap().unwrap();
    for member in [json!({"agent":"Host"}), json!({"agent_id":host_id})] {
        let sample =
            operator_remove_exchange(&handler, &phone, json!({"roomId":id,"member":member}));
        assert_eq!(sample["error"]["code"], "forbidden", "{sample}");
        assert_eq!(
            sample["error"]["message"], "The chair can't be removed from the room.",
            "{sample}"
        );
    }
    let after = state.store.get_room(id).unwrap().unwrap();
    assert_eq!(
        after.head_seq, before.head_seq,
        "a refused removal writes nothing"
    );
    assert_eq!(after.members.len(), before.members.len());
}

#[tokio::test]
async fn rooms_operator_remove_refuses_the_operator_itself() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_self";
    seed_channel_with_operator_invitee(&handler, &phone, id, "ses_scout");
    let before = state.store.get_room(id).unwrap().unwrap();
    assert!(before
        .members
        .iter()
        .any(|member| member.identity == prefrontal_core_store::operator_identity()));
    for key in ["identity", "external"] {
        let mut member = serde_json::Map::new();
        member.insert(
            key.to_string(),
            json!({"harness":"ck-operator","sessionId":"operator"}),
        );
        let sample =
            operator_remove_exchange(&handler, &phone, json!({"roomId":id,"member":member}));
        assert_eq!(sample["error"]["code"], "forbidden", "{sample}");
        assert_eq!(
            sample["error"]["message"], "You can't remove yourself from a room from the app.",
            "{sample}"
        );
    }
    assert_eq!(
        state.store.get_room(id).unwrap().unwrap().head_seq,
        before.head_seq
    );
}

#[tokio::test]
async fn rooms_operator_remove_refuses_people_and_non_agent_forms() {
    use prefrontal_core::rooms::types::{InviteRoomInput, RoomInviteeInput, RoomMemberRole};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_person";
    seed_channel_with_operator_invitee(&handler, &phone, id, "ses_scout");
    // A person seated with a registry id: naming it by that id still
    // reaches a human member, which removal refuses.
    let person = seed_room_invitee_agent(&state, "Pat", "ses_person");
    let host = RoomIdentity::new("opencode", "ses_room_host");
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: host.clone(),
        caller_directory: "/operator-remove-host".into(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.invite_with_events(
            id,
            &host,
            &InviteRoomInput {
                invitee: RoomInviteeInput {
                    identity: RoomIdentity::new("opencode", "ses_person"),
                    agent_id: Some(person.clone()),
                    display_name: Some("Pat".into()),
                    role: RoomMemberRole::Human,
                    last_route: None,
                },
                request_id: None,
                now: None,
            },
        )
    })
    .unwrap();
    let before = state.store.get_room(id).unwrap().unwrap();
    for member in [
        json!({"agent_id":person}),
        json!({"agent":"Scout","role":"human"}),
        json!({"external":{"harness":"opencode","session_id":"ses_person"}}),
        json!({"identity":{"harness":"opencode","sessionId":"ses_scout"}}),
        json!({"session_id":"ses_scout"}),
        json!({}),
    ] {
        let sample =
            operator_remove_exchange(&handler, &phone, json!({"roomId":id,"member":member}));
        assert_eq!(sample["error"]["code"], "forbidden", "{sample}");
        assert_eq!(
            sample["error"]["message"],
            prefrontal_core_store::REMOVE_PERSON_REFUSAL,
            "{sample}"
        );
    }
    let after = state.store.get_room(id).unwrap().unwrap();
    assert_eq!(after.head_seq, before.head_seq);
    assert_eq!(after.members.len(), before.members.len());
}

#[tokio::test]
async fn rooms_operator_remove_has_the_reach_of_invite() {
    use prefrontal_core::rooms::types::RoomKind;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_scout");
    // Caller reach is checked even when the target is also absent.
    let outside = "rm_operator_remove_outside_meeting";
    seed_convened_operator_meeting(&state, outside, false);
    let sample = operator_remove_exchange(
        &handler,
        &phone,
        json!({"roomId":outside,"member":{"agent_id":scout}}),
    );
    assert_eq!(
        sample["error"],
        json!({"code":"forbidden","message":"You can remove members only from a meeting you're in."}),
        "{sample}"
    );
    // In a meeting the operator belongs to, an agent it added can be removed.
    let inside = "rm_operator_remove_member_meeting";
    seed_convened_operator_meeting(&state, inside, true);
    operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({"roomId":inside,"invitee":{"agent_id":scout}}),
    )
    .unwrap();
    let reply = operator_room_call(
        &handler,
        &phone,
        "rooms.remove",
        json!({"roomId":inside,"member":{"agent_id":scout}}),
    )
    .unwrap();
    let read = read_operator_receipt(&handler, &phone, &reply, "leave");
    assert!(room_member(&read, &scout).is_none(), "{read}");
    // A closed channel and a missing room refuse with their usual codes.
    let adjourned = "rm_operator_remove_adjourned";
    seed_operator_room(&state, adjourned, RoomKind::Channel);
    adjourn_operator_channel(&state, adjourned);
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.remove",
            json!({"roomId":adjourned,"member":{"agent_id":scout}}),
        )
        .unwrap_err(),
        "terminal"
    );
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.remove",
            json!({"roomId":"rm_operator_remove_missing","member":{"agent_id":scout}}),
        )
        .unwrap_err(),
        "not_found"
    );
}

#[tokio::test]
async fn rooms_remove_is_refused_off_the_operator_route() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_agent_route";
    let scout = seed_channel_with_operator_invitee(&handler, &phone, id, "ses_scout");
    let before = state.store.get_room(id).unwrap().unwrap();
    // An agent's own route, even the channel creator's and even claiming
    // to be the operator, cannot remove a member.
    let sample = operator_remove_exchange(
        &handler,
        &route,
        json!({
            "roomId":id,"member":{"agent_id":scout},
            "callerOperatorAuthenticated":true,
            "callerOperatorDevice":{"harness":"ck-app","sessionId":"ckios-phone"}
        }),
    );
    assert_eq!(sample["error"]["code"], "forbidden", "{sample}");
    assert_eq!(
        sample["error"]["message"],
        "Only the user's paired device can remove a member from a room.",
        "{sample}"
    );
    assert_eq!(
        state.store.get_room(id).unwrap().unwrap().head_seq,
        before.head_seq
    );
}

#[tokio::test]
async fn rooms_operator_remove_send_id_makes_a_retry_a_quiet_success() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_retry";
    let scout = seed_channel_with_operator_invitee(&handler, &phone, id, "ses_scout");
    let lark = seed_room_invitee_agent(&state, "Lark", "ses_lark");
    operator_room_call(
        &handler,
        &phone,
        "rooms.invite",
        json!({"roomId":id,"invitee":{"agent_id":lark}}),
    )
    .unwrap();
    let params = json!({"roomId":id,"member":{"agent_id":scout},"sendId":"remove-1"});
    let first = operator_room_call(&handler, &phone, "rooms.remove", params.clone()).unwrap();
    let read = read_operator_receipt(&handler, &phone, &first, "leave");
    assert_eq!(reply_events_of_kind(&read, "leave").len(), 1);
    assert!(room_member(&read, &scout).is_none());
    let head = state.store.get_room(id).unwrap().unwrap().head_seq;
    // The same request again, by name this time: success, nothing written.
    let repeat = operator_room_call(
        &handler,
        &phone,
        "rooms.remove",
        json!({"roomId":id,"member":{"agent":"Scout"},"sendId":"remove-1"}),
    )
    .unwrap();
    assert_eq!(repeat, first);
    assert_eq!(state.store.get_room(id).unwrap().unwrap().head_seq, head);
    // The token cannot be reused to remove someone else.
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.remove",
            json!({"roomId":id,"member":{"agent_id":lark},"sendId":"remove-1"}),
        )
        .unwrap_err(),
        "invalid_request"
    );
    // Nor can a token the operator already spent on a post.
    operator_room_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId":id,"text":"hello","sendId":"post-1"}),
    )
    .unwrap();
    assert_eq!(
        operator_room_call(
            &handler,
            &phone,
            "rooms.remove",
            json!({"roomId":id,"member":{"agent_id":lark},"sendId":"post-1"}),
        )
        .unwrap_err(),
        "invalid_request"
    );
    assert!(room_member(
        &operator_room_call(
            &handler,
            &phone,
            "rooms.read_for_user",
            json!({"roomId":id}),
        )
        .unwrap(),
        &lark
    )
    .is_some());
}

#[tokio::test]
async fn rooms_operator_remove_releases_a_stage_the_member_holds() {
    use prefrontal_core::rooms::types::{
        CreateRoomInput, EnterRoomInput, GrantStageInput, RoomInviteeInput, RoomMemberRole,
        RoomRsvp, RsvpRoomInput,
    };
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let phone = operator_phone_route(&route);
    let id = "rm_operator_remove_stage";
    let scout = seed_room_invitee_agent(&state, "Scout", "ses_scout");
    let host = RoomIdentity::new("opencode", "ses_room_host");
    let scout_identity = RoomIdentity::new("opencode", "ses_scout");
    let mut input = CreateRoomInput::meeting(
        "Staged meeting",
        vec![
            RoomInviteeInput {
                identity: scout_identity.clone(),
                agent_id: Some(scout.clone()),
                display_name: Some("Scout".into()),
                role: RoomMemberRole::Member,
                last_route: None,
            },
            RoomInviteeInput {
                identity: prefrontal_core_store::operator_identity(),
                agent_id: None,
                display_name: Some("User".into()),
                role: RoomMemberRole::Human,
                last_route: None,
            },
        ],
    );
    input.room_id = Some(id.into());
    input.chair_display_name = Some("Host".into());
    input.min_quorum = Some(1);
    let context = prefrontal_core_store::bus_outbox::RoomAnnounceContext {
        caller: host.clone(),
        caller_directory: "/operator-remove-stage-host".into(),
    };
    prefrontal_core_store::bus_outbox::with_room_announce_context(&context, || {
        state.store.create_room_with_events(&host, &input).unwrap();
        for member in [&scout_identity, &prefrontal_core_store::operator_identity()] {
            state
                .store
                .rsvp_with_events(
                    id,
                    member,
                    &RsvpRoomInput {
                        rsvp: RoomRsvp::Accepted,
                        now: None,
                    },
                )
                .unwrap();
        }
        for member in [&host, &scout_identity] {
            state
                .store
                .enter_with_events(
                    id,
                    member,
                    &EnterRoomInput {
                        last_route: None,
                        send_id: None,
                        now: None,
                    },
                )
                .unwrap();
        }
        state
            .store
            .grant_stage_with_events(
                id,
                &host,
                &GrantStageInput {
                    target: scout_identity.clone(),
                    send_id: None,
                    expected_lease_generation: None,
                    ack_seq: None,
                    watermark_seq: None,
                    now: None,
                },
            )
            .unwrap();
    });
    let staged = state.store.get_room(id).unwrap().unwrap();
    assert_eq!(
        staged.stage.as_ref().map(|stage| &stage.holder),
        Some(&scout_identity)
    );
    let reply = operator_room_call(
        &handler,
        &phone,
        "rooms.remove",
        json!({"roomId":id,"member":{"agent_id":scout}}),
    )
    .unwrap();
    let read = read_operator_receipt(&handler, &phone, &reply, "leave");
    let releases = reply_events_of_kind(&read, "stage_release");
    assert_eq!(releases.len(), 1, "{reply}");
    assert_eq!(releases[0]["author"]["sessionId"], "ses_scout");
    assert!(state.store.get_room(id).unwrap().unwrap().stage.is_none());
}

#[tokio::test]
async fn rooms_operator_signal_uses_post_permission_and_one_human_identity() {
    use prefrontal_core::rooms::types::{RoomEventAuthor, RoomKind};
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let id = "rm_operator_signal";
    seed_operator_room(&state, id, RoomKind::Channel);
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..route
    };
    let read = operator_room_call(
        &handler,
        &phone,
        "rooms.read_for_user",
        json!({"roomId":id}),
    )
    .unwrap();
    assert_eq!(read["canPost"], true);
    for device in ["ckios-phone", "ckapp-desktop"] {
        let route = RouteContext {
            session: device.into(),
            ..phone.clone()
        };
        let params = json!({"roomId":id,"kind":"ACK_AGREE","sendId":device,"harness":"ck-app","sessionId":device});
        let reply = operator_room_call(&handler, &route, "rooms.signal", params.clone()).unwrap();
        let read = read_operator_receipt(&handler, &route, &reply, "signal");
        let signal = receipt_event(&read, &reply);
        assert_eq!(
            operator_room_call(&handler, &route, "rooms.signal", params).unwrap(),
            reply
        );
        assert_eq!(signal["body"]["kind"], "ACK_AGREE");
        assert_eq!(
            signal["author"],
            serde_json::to_value(RoomEventAuthor::member(
                &prefrontal_core_store::operator_identity()
            ))
            .unwrap()
        );
        assert_eq!(signal["body"]["operatorDevice"]["sessionId"], device);
        assert_eq!(
            read["snapshot"]["members"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["role"] == "human")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn rooms_operator_uses_entorhinal_address_as_not_onboarding_name() {
    use prefrontal_core::rooms::types::RoomKind;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    state
        .store
        .seed_legacy_onboarding_name("Obsolete onboarding name")
        .unwrap();
    state
        .store
        .cache_user_profile(
            "",
            &json!({"token":"fixture", "user":{"name":"Avery Full Name", "address_as":"Avery"}}),
        )
        .unwrap();
    seed_operator_room(&state, "rm_operator_name", RoomKind::Channel);
    let phone = RouteContext {
        fed_operator: true,
        scope: None,
        ..route
    };
    let reply = operator_room_call(
        &handler,
        &phone,
        "rooms.post",
        json!({"roomId":"rm_operator_name","text":"Profile display test", "sendId":"profile-display"}),
    )
    .unwrap();
    let read = read_operator_receipt(&handler, &phone, &reply, "post");
    let human = read["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "human")
        .unwrap();
    assert_eq!(human["displayName"], "Avery");
    let rendered = prefrontal_core_module::rooms_render::render_member_table(&read).unwrap();
    assert!(rendered.contains("Avery [human]"), "{rendered}");
    assert!(!rendered.contains("Obsolete onboarding name"), "{rendered}");
}

#[tokio::test]
async fn session_state_board_bound_identity_mismatch_is_refused() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let mut post = json!({"harness":"opencode", "session":"ses_victim", "callerIsPrimary":true,
        "blockId":"status", "lane":"status", "kind":"status", "props":{"text":"Forged"}, "sendId":"forged"});
    let error = session_state_admit(&handler, Some(&route), "board.post", &mut post).unwrap_err();
    assert_eq!(error.code, "session_scope_mismatch");
}

#[tokio::test]
async fn session_state_board_route_session_mismatch_hits_bind_identity_guard() {
    let (handler, mut route) = session_state_fixture("opencode", true).await;
    let post = json!({"harness":"opencode", "session":"ses_caller", "callerIsPrimary":true,
        "blockId":"status", "lane":"status", "kind":"status", "props":{"text":"Working"}, "sendId":"route-session"});
    session_state_admit(&handler, Some(&route), "board.post", &mut post.clone()).unwrap();

    // Keep the payload, route.carrier, route.harness and route.scope unchanged.
    // Only route.session lies, so the shared session authenticator must reject it
    // before the later board-specific identity and payload checks run.
    route.session = "ses_victim".into();
    let error =
        session_state_admit(&handler, Some(&route), "board.post", &mut post.clone()).unwrap_err();
    assert_eq!(error.code, "session_scope_mismatch");
    assert_eq!(
        error.message,
        "bind identity does not match the daemon-stamped session"
    );
}

#[tokio::test]
async fn session_state_unscoped_bound_routes_refuse_board_and_rooms() {
    for harness in ["opencode", "pi"] {
        let (handler, mut route) = session_state_fixture(harness, true).await;
        route.scope = None;
        route.carrier = Some(subc_protocol::Principal::Direct);
        for method in ["board.post", "rooms.create", "rooms.read"] {
            let mut params = json!({"harness":harness,"sessionId":"ses_caller"});
            assert_eq!(
                session_state_admit(&handler, Some(&route), method, &mut params)
                    .unwrap_err()
                    .code,
                "session_scope_required"
            );
        }
    }
}

#[tokio::test]
async fn session_state_scoped_heads_keep_board_and_rooms_operations() {
    for harness in ["opencode", "pi"] {
        let (handler, route) = session_state_fixture(harness, true).await;
        let state = handler.state().unwrap();
        let mut post = json!({"harness":harness,"session":"ses_caller", "callerIsPrimary":false,
            "blockId":"status", "lane":"status", "kind":"status", "props":{"text":"Scoped"}, "sendId":"p1"});
        session_state_admit(&handler, Some(&route), "board.post", &mut post).unwrap();
        let posted = dispatch::dispatch(
            "board.post",
            post,
            &state.store,
            Some(&route.route_origin_path),
        )
        .unwrap();
        let agent = state
            .store
            .find_live_agent_id_by_residence_session(harness, "ses_caller")
            .unwrap()
            .unwrap();
        let board = dispatch::dispatch("board.state", json!({"agentId":agent}), &state.store, None)
            .unwrap();
        assert_eq!(board["servedSeq"], posted["seq"]);
        let mut create = json!({"harness":harness, "sessionId":"ses_caller", "callerDirectory":"/stale-bundle-origin", "roomId":"rm_scoped", "mode":"channel", "title":"Scoped", "invitees":[]});
        session_state_admit(&handler, Some(&route), "rooms.create", &mut create).unwrap();
        assert_eq!(create["callerDirectory"], json!(route.route_origin_path));
        crate::room_hub_test_support::attach(&state.store);
        dispatch_room(
            "rooms.create",
            create,
            &state.store,
            Some(&route.route_origin_path),
            None,
        )
        .unwrap();
        assert_eq!(
            operator_lifecycle_tests::echo(&state, &route),
            prefrontal_core_store::room_hub::HubIntake::Applied
        );
        let mut list = json!({});
        session_state_admit(&handler, Some(&route), "rooms.list", &mut list).unwrap();
        let rooms = dispatch_room(
            "rooms.list",
            list,
            &state.store,
            Some(&route.route_origin_path),
            None,
        )
        .unwrap();
        assert!(rooms.value.to_string().contains("rm_scoped"));
    }
}

#[tokio::test]
async fn session_state_primary_is_core_registry_state_not_a_request_flag() {
    let (handler, route) = session_state_fixture("opencode", false).await;
    let state = handler.state().unwrap();
    let mut post = json!({"callerIsPrimary":true, "blockId":"status", "lane":"status", "kind":"status", "props":{"text":"Not primary"}, "sendId":"p1"});
    session_state_admit(&handler, Some(&route), "board.post", &mut post).unwrap();
    // Leave a forged flag at the lower dispatch boundary too: it must never
    // authorize the write even if a future request handler fails to remove it.
    post["callerIsPrimary"] = json!(true);
    let result = dispatch::dispatch(
        "board.post",
        post,
        &state.store,
        Some(&route.route_origin_path),
    );
    assert!(result.is_err());
    let registered = dispatch::dispatch(
        "board.register_primary",
        json!({"harness":"opencode","session":"ses_caller","callerIsPrimary":true}),
        &state.store,
        None,
    )
    .unwrap();
    assert_eq!(registered["applied"], false);
}

#[tokio::test]
async fn session_state_shared_plugin_marker_cannot_select_a_head() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let plugin = RouteContext {
        harness: "alfonso".into(),
        session: prefrontal_core::MODULE_ID.into(),
        scope: None,
        ..route
    };
    for method in ["board.post", "rooms.create", "rooms.read"] {
        let mut params =
            json!({"harness":"opencode","sessionID":"ses_caller","callerIsPrimary":true});
        assert_eq!(
            session_state_admit(&handler, Some(&plugin), method, &mut params)
                .unwrap_err()
                .code,
            "session_scope_required"
        );
    }
}

#[tokio::test]
async fn session_state_observer_reads_require_attested_operator_not_identity_prose() {
    let (handler, mut route) = session_state_fixture("opencode", true).await;
    route.scope = None;
    route.fed_operator = true;
    for method in ["rooms.read_for_user", "rooms.list_for_user"] {
        let mut params = json!({"harness":"opencode", "session":"ses_caller"});
        session_state_admit(&handler, Some(&route), method, &mut params).unwrap();
        // Every shipped phone build adds its own `harness`/`session` values
        // ("ck-app", "ckios-<install>") to each call. From the user's phone the
        // route's identity replaces them; refusing them instead left the phone
        // unable to list any boards.
        let mut ambient = json!({"harness":"ck-app", "session":"another-session"});
        session_state_admit(&handler, Some(&route), method, &mut ambient).unwrap();
        assert_eq!(ambient["harness"], json!(route.harness));
        assert_eq!(ambient["session"], json!(route.session));
    }
    route.fed_operator = false;
    route.carrier = Some(subc_protocol::Principal::Direct);
    let mut params = json!({"fed_operator":true,"callerIsPrimary":true});
    assert_eq!(
        session_state_admit(&handler, Some(&route), "rooms.list_for_user", &mut params,)
            .unwrap_err()
            .code,
        "observer_carrier_required"
    );
}

struct StampedHead {
    _handler: CoreHandler,
    state: Arc<CoreState>,
    db: rusqlite::Connection,
    scoped: RouteContext,
    unscoped: RouteContext,
}

impl StampedHead {
    fn fetch(&self, route: &RouteContext, request: &Value) -> Result<Value, String> {
        // No Cerebellum in the catalog, and web_search excluded: core serves no tools.
        let served =
            prefrontal_core_module::forwarding_provider::ServedTools::from_catalog_modules(&[]);
        outcome_json(serve_tool_catalog(
            &self.state,
            route,
            prefrontal_core::MODULE_ID,
            request,
            &served,
        ))
    }

    fn serve_rows(&self) -> Vec<String> {
        let mut statement = self
            .db
            .prepare("SELECT invocation_id FROM persona_served_material ORDER BY rowid")
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, Option<String>>(0))
            .unwrap()
            .map(|row| row.unwrap().unwrap_or_default())
            .collect()
    }
}

fn persona_request(model: Value) -> Value {
    json!({
        "preset": "head",
        "params": {"exclude": ["web_search"]},
        "system_text": {"preset": "head", "params": {"model": model}},
        "composition": {"providers": [
            {"provider": "aft", "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]},
            {"provider": prefrontal_core::MODULE_ID, "tools": []}
        ]},
    })
}

async fn stamped_broca_head() -> StampedHead {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let db = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    db.execute(
        "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
         VALUES ('machine-system-text','local','local')",
        [],
    )
    .unwrap();
    // The head already applied a plan before it moves from OpenCode to Broca.
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    db.execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
           residence_harness,residence_address_json,residence_epoch,residence_state,
           created_at_ms,updated_at_ms)
         VALUES ('agent_head','agent_head','t','head','pj-scoped','machine-system-text',
           'opencode','{\"server\":\"srv\",\"session\":\"ses_head\",\"version\":1}',0,'live',1,1)",
        [],
    )
    .unwrap();
    prefrontal_core_module::persona_selection_test_support::seed_applied_head_persona(
        &state.store,
        "agent_head",
    );
    db.execute(
        "INSERT INTO agent_placement(project_id,roots_json) VALUES ('pj-scoped',json_array(?1))",
        [project.to_string_lossy().as_ref()],
    )
    .unwrap();
    let tools: Vec<&str> = vec!["read"];
    let mut context = prefrontal_core_module::persona::context::dispatch_context(
        prefrontal_core_module::persona::context::DispatchContextInputs {
            role: "swe-head",
            workload: "alfonso",
            provider: Some("anthropic"),
            model_id: Some("claude-opus-5"),
            variant: Some("max"),
            model_family: None,
            tools: &tools,
            mcp: &[],
            project_id: Some("pj-scoped"),
            workspace_id: None,
            iq: 100,
            eq: 90,
            harness_override: Some(prefrontal_core::manager::substrate::WorkerSubstrate::Opencode),
            substrate_project_id: None,
        },
    );
    context["agent"]["name"] = json!("agent_head");
    context["agent"]["agent_id"] = json!("agent_head");
    let catalog = prefrontal_core_module::persona::ToolCatalog {
        version: "test".to_string(),
        tools: ["read".to_string()].into(),
        mcp_tools: Default::default(),
    };
    let opencode_serve = state.manager.dispatch_persona_with_project_and_catalog(
        "persona.material",
        json!({
            "context_version": "persona-context/v2",
            "kind": "agent",
            "target": {"kind": "agent", "role": "swe-head", "agent_id": "agent_head"},
            "context": context,
            "correlation": {"session_id": "ses_head", "turn_id": "t1"},
        }),
        Some("ses_head"),
        Some(&project),
        Some(&catalog),
    );
    assert!(
        opencode_serve.get("bytes_utf8").is_some(),
        "OpenCode serves the applied persona: {opencode_serve}"
    );
    // The head moves to Broca: a new residence, a new scope epoch.
    db.execute(
        "UPDATE agent SET residence_harness='broca',
           residence_address_json='{\"lineage\":\"lin_head\",\"version\":1}'
         WHERE agent_id='agent_head'",
        [],
    )
    .unwrap();
    state
        .store
        .reconcile_session_scopes(
            5,
            prefrontal_core_module::scope_owner::UNSETTLED_WORKER_SCOPE_IDLE_MS,
        )
        .unwrap();
    let row = state
        .store
        .session_scope_for_agent("agent_head")
        .unwrap()
        .expect("the Broca head has a scope");
    assert_eq!(
        row.harness,
        prefrontal_core_store::session_scope::ScopeHarness::Broca
    );
    let mut stamp = head_scope_stamp();
    stamp.scope_ref = row.scope_ref.clone();
    stamp.scope_epoch = row.scope_epoch;
    stamp.workdir = Some(project.to_string_lossy().into_owned());
    stamp.project_id = Some("pj-scoped".into());
    let broca = subc_protocol::Principal::Reserved {
        module_id: "broca".to_string(),
    };
    let target = RouteTarget::ToolProvider {
        module_id: prefrontal_core::MODULE_ID.to_string(),
    };
    let identity = || subc_protocol::BindIdentity::new("broca", "lin_head");
    let scoped = RouteHandle::detached(11, 1);
    let unscoped = RouteHandle::detached(12, 1);
    handler
        .on_bind(
            &RouteBindRequest::new(scoped, target.clone(), identity())
                .with_principal(broca.clone())
                .with_scope(stamp),
        )
        .await;
    handler
        .on_bind(&RouteBindRequest::new(unscoped, target, identity()).with_principal(broca))
        .await;
    let route = |handle: &RouteHandle| {
        state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(handle)
            .cloned()
            .expect("bind recorded")
    };
    let (scoped, unscoped) = (route(&scoped), route(&unscoped));
    StampedHead {
        _handler: handler,
        state,
        db,
        scoped,
        unscoped,
    }
}

/// A program's open reply carries core's own catalog, made without a route. It
/// must be what core's tool route answers Basal on that program's scope.
#[tokio::test]
async fn the_catalog_in_an_open_reply_is_what_core_answers_on_the_programs_scope() {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeParent, ScopeStamp};

    let head = stamped_broca_head().await;
    let parent = head.scoped.scope.clone().unwrap();
    let mut route = head.scoped.clone();
    route.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: "basal".into(),
    });
    route.session = "basal:codemode:kestrel-run".into();
    route.scope = Some(
        ScopeStamp::new(
            parent.owner.clone(),
            "run:kestrel-run",
            1,
            ScopeKind::Ephemeral,
        )
        .with_parent(Some(ScopeParent::new(
            parent.owner,
            parent.scope_ref,
            parent.scope_epoch,
        )))
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(Some("agent_head".into()))
                .with_run_id(Some("kestrel-run".into())),
        ),
    );
    let served = head.fetch(&route, &json!({"params":{}})).unwrap();
    let carried = prefrontal_core_module::forwarding_provider::answer_program_scope_catalog(
        &prefrontal_core_module::forwarding_provider::ServedTools::from_catalog_modules(&[]),
    )
    .unwrap();
    let tools = |answer: &Value| answer["tools"].as_array().unwrap().clone();
    assert!(!tools(&served).is_empty());
    assert_eq!(tools(&served).len(), tools(&carried).len());
    for (served, carried) in tools(&served).iter().zip(tools(&carried)) {
        assert_eq!(served, &carried, "{}", served["name"]);
    }
    assert_eq!(served, carried);
}

/// The production `system_text` path end to end below the transport: a
/// Broca head registered in the store, a route bound with the daemon's
/// stamp for that head's scope and carried by Broca, and the catalog
/// served through `serve_tool_catalog` with core's real text source. The
/// head's persona is served; the same request on an unscoped bind is
/// refused at the gate. Two `digest_only` fetches of an unchanged persona
/// write no persona serve rows.
#[tokio::test]
async fn a_stamped_bind_serves_the_head_persona_and_digest_only_writes_no_serve() {
    let head = stamped_broca_head().await;
    let request =
        persona_request(json!({"provider": "anthropic", "id": "claude-opus-5", "variant": "max"}));
    let refused = head.fetch(&head.unscoped, &request).unwrap_err();
    assert!(
        refused.starts_with("system_text_scope_required"),
        "{refused}"
    );

    let before_full = head.serve_rows().len();
    let full = head
        .fetch(&head.scoped, &request)
        .unwrap_or_else(|error| panic!("{error}"));
    let text = &full["system_text"];
    assert!(
        !text["text"].as_str().unwrap().trim().is_empty(),
        "the head's persona text is served: {full}"
    );
    // Without Cerebellum the head preset keeps only core's own sidekick.
    assert_eq!(text["tool_names"], json!(["sidekick"]));
    let after_full = head.serve_rows().len();
    assert_eq!(
        after_full,
        before_full + 1,
        "the full fetch records one serve"
    );

    let mut digest_request = request.clone();
    digest_request["digest_only"] = json!(true);
    for _ in 0..2 {
        let digest = head
            .fetch(&head.scoped, &digest_request)
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(digest["catalog_digest"], full["catalog_digest"]);
    }
    assert_eq!(
        head.serve_rows().len(),
        after_full,
        "digest_only fetches of an unchanged persona write no serve rows"
    );
}

#[tokio::test]
async fn scoped_dispatch_preserves_owner_and_rendering_text_and_model_grants() {
    let head = stamped_broca_head().await;
    let request = persona_request(json!({"provider": "anthropic", "id": "claude-opus-5"}));
    for module_id in [
        prefrontal_core::MODULE_ID,
        "broca",
        "aft",
        "plexus",
        "subc-mcp",
    ] {
        let route = RouteContext {
            carrier: Some(subc_protocol::Principal::Reserved {
                module_id: module_id.into(),
            }),
            principal: Some(format!("reserved:{module_id}")),
            ..head.scoped.clone()
        };
        for operation in ["tool.catalog", prefrontal_core_module::session_model::OP] {
            let result =
                check_scoped_carrier_operation(&head.state, Some(&route), operation, &request);
            assert_eq!(
                result.is_ok(),
                matches!(module_id, prefrontal_core::MODULE_ID | "broca"),
                "{module_id} → {operation}: {result:?}"
            );
        }
        if matches!(module_id, prefrontal_core::MODULE_ID | "broca") {
            assert!(head.fetch(&route, &request).unwrap()["system_text"]["text"]
                .as_str()
                .is_some());
            let mut other_agent = request.clone();
            other_agent["system_text"]["params"]["agent_id"] = json!("agent_other");
            assert!(head
                .fetch(&route, &other_agent)
                .unwrap_err()
                .starts_with("system_text_agent_mismatch"));
        }
    }
}

#[tokio::test]
async fn retained_runner_session_model_change_succeeds_on_the_management_route() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    let head = stamped_broca_head().await;
    let handler = head._handler;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let runner = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(950, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("broca", &head.scoped.session),
            )
            .with_principal(head.scoped.carrier.unwrap())
            .with_scope(head.scoped.scope.unwrap()),
        )
        .await;
    let to = json!({"provider":"anthropic", "id":"claude-sonnet-5"});
    let request = json!({
        "method": "session.model_changed",
        "params": {
            "session": head.scoped.session,
            "from": {"provider":"anthropic", "id":"claude-opus-5"},
            "to": to,
        }
    });
    let corr = module
        .send_request(runner, serde_json::to_vec(&request).unwrap())
        .await;
    let reply = module.read_reply(runner, corr).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, FrameType::Response, "{body}");
    assert_eq!(body["result"]["model"], to);
    assert_eq!(body["result"]["recorded"], true);
    module.shutdown().await;
}

/// A head's model may change outside core's plan (a Claude Code head's
/// `/model`), and its runner refetches the persona with the new model. The
/// persona gate requires a model but never checks it against an earlier
/// fetch, so the refetch is served, and its serve record names the new
/// model.
#[tokio::test]
async fn a_persona_refetch_with_a_new_model_is_served_and_recorded_under_it() {
    let head = stamped_broca_head().await;
    let opus = head
        .fetch(
            &head.scoped,
            &persona_request(
                json!({"provider": "anthropic", "id": "claude-opus-5", "variant": "max"}),
            ),
        )
        .unwrap_or_else(|error| panic!("{error}"));
    let sonnet = head
        .fetch(
            &head.scoped,
            &persona_request(json!({"provider": "anthropic", "id": "claude-sonnet-5"})),
        )
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(sonnet["system_text"]["text"]
        .as_str()
        .is_some_and(|text| !text.is_empty()));
    assert_ne!(
        opus["system_text"]["preflight_digest"], sonnet["system_text"]["preflight_digest"],
        "the model is one of the persona item's inputs"
    );
    let rows = head.serve_rows();
    let last = rows.last().unwrap();
    assert!(
        last.contains(":anthropic/claude-sonnet-5:"),
        "the newest serve names the new model: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|row| row.contains(":anthropic/claude-opus-5/max:")),
        "{rows:?}"
    );
}
