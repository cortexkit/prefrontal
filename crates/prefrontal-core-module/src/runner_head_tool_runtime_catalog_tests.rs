use super::*;

#[tokio::test]
async fn runner_head_catalog_lists_hire_for_project_heads_but_not_hirees() {
    let f = Fixture::new(&["hire"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = route_context(&f, f.bind(&mut module, RUNNER, 951).await);
    let lists_hire = || {
        let answer = catalog(
            &f,
            &route,
            json!({"preset": runner_head_tools::PRESET, "params": {"omit_head_tools": []}}),
        )
        .unwrap();
        catalog_names(&answer).iter().any(|name| name == "hire")
    };

    assert!(lists_hire(), "an ordinary project head can hire");
    f.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET role='hiree' WHERE agent_id=?1",
                [&f.agent_id],
            )
        })
        .unwrap();
    assert!(!lists_hire(), "a hired Alfonso must not be offered hire");
    module.shutdown().await;
}

#[tokio::test]
async fn non_head_dispatch_refuses_retired_relay_tools_and_ops() {
    use prefrontal_core_module::carrier_ops::NOT_PERMITTED;
    use subc_protocol::scope::ScopeKind;

    let retired_ops = [
        "provider.browser_call",
        "provider.computer_call",
        "provider.web_search_call",
    ];
    let f = Fixture::new(&[]).await;
    let db = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    let data_version = || {
        db.query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let mut id = 100;
    for (principal, kind) in [
        (
            Principal::Reserved {
                module_id: "subc-mcp".into(),
            },
            ScopeKind::Head,
        ),
        (Principal::Direct, ScopeKind::Head),
        (
            Principal::Reserved {
                module_id: "broca".into(),
            },
            ScopeKind::Worker,
        ),
    ] {
        for stamped in [false, true] {
            let mut context = f.head.clone();
            context.carrier = Some(principal.clone());
            context.scope = context.scope.take().filter(|_| stamped).map(|mut stamp| {
                stamp.kind = kind;
                stamp
            });
            let mut bind = |target| {
                id += 1;
                let request = RouteBindRequest::new(
                    RouteHandle::detached(id, 1),
                    target,
                    subc_protocol::BindIdentity::new("runner", "non-head-transport"),
                )
                .with_principal(principal.clone());
                match &context.scope {
                    Some(stamp) => request.with_scope(stamp.clone()),
                    None => request,
                }
            };
            let tools = module
                .bind_route(bind(RouteTarget::ToolProvider {
                    module_id: prefrontal_core::MODULE_ID.into(),
                }))
                .await;
            let management = module
                .bind_route(bind(RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                }))
                .await;
            let before = data_version();
            for name in [
                "browser_use",
                "computer_use",
                "code_search",
                "web_search",
                "edit",
                "bash",
                "record_evidence",
                "research",
                "changed_text",
            ] {
                let grant = check_scoped_carrier_grant(&f.state, Some(&context), name, &json!({}));
                if stamped {
                    assert_eq!(grant.unwrap_err().code, NOT_PERMITTED);
                } else {
                    grant.unwrap();
                }
                let (ty, reply) = call(&mut module, tools, name, json!({"query":"rust"})).await;
                assert_eq!(
                    ty,
                    FrameType::Error,
                    "{principal:?}/{stamped}/{name}: {reply}"
                );
                let expected = match (name, stamped) {
                    ("web_search", true) => NOT_PERMITTED,
                    ("web_search", false) => "web_search_caller_not_registered",
                    _ => "unknown_tool",
                };
                assert_eq!(
                    reply["code"], expected,
                    "{principal:?}/{stamped}/{name}: {reply}"
                );
                if expected == "unknown_tool" {
                    assert_eq!(reply["detail"]["tool"], name);
                }
            }
            for method in retired_ops {
                let corr = module
                    .send_request(
                        management,
                        serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
                    )
                    .await;
                let reply = module.read_reply(management, corr).await;
                assert_eq!(
                    reply.header.ty,
                    FrameType::Error,
                    "{principal:?}/{stamped}/{method}"
                );
                let error: Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(
                    error["code"], "unknown_method",
                    "{principal:?}/{stamped}/{method}: {error}"
                );
            }
            assert_eq!(data_version(), before, "no relay custody or plan refresh");
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn retired_plugin_operations_are_unknown_on_the_management_wire() {
    let printed: Value =
        serde_json::from_str(&printed_manifest_json("retired-operations-test").unwrap()).unwrap();
    let advertised: ModuleManifest = serde_json::from_value(printed["manifest"].clone()).unwrap();
    let operations = advertised
        .provides
        .iter()
        .filter_map(|role| match role {
            ProviderRole::ManagementSurface { operations, .. } => Some(operations),
            _ => None,
        })
        .flatten()
        .map(|op| op.name.as_str())
        .collect::<Vec<_>>();
    for kept in [
        "manager.launch",
        "persona.render",
        "persona.check",
        "persona.active_revision",
        "persona.flush",
        "runner_head.attach",
        // Ask photos upload through these four, so they stay with the plugins gone.
        "attachment.begin",
        "attachment.append",
        "attachment.status",
        "attachment.commit",
    ] {
        assert!(operations.contains(&kept), "{kept}");
    }
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    // Use a daemon-stamped desktop route so the handler looks up each retired
    // method instead of rejecting the caller before lookup.
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            949,
            "runner",
            "retired-relays",
        ))
        .await;
    for method in [
        "provider.tools",
        "provider.tool_call",
        "provider.browser_call",
        "provider.computer_call",
        "provider.web_search_call",
        "flow.approvals_export",
        "flow.audience",
        "flow.display",
        "flow.relay",
        "flow.install_request",
        "flow.install_status",
        "flow.revoke",
        "flow.target_scope",
        "package.approved_versions",
        "persona.flows.revoke_version",
        "persona.material",
        "plugin_session.register",
        "plugin_session.renew",
        "plugin_session.unregister",
        "plugin_session.deliver",
        "plugin_session.recheck_ask",
        "plugin_session.subscribe",
        "plugin_session.acknowledge",
        "plugin_session.ingest",
        "manager.set_concurrency",
        "manager.concurrency_slots",
        "manager.register_provider",
        "manager.heartbeat_provider",
        "manager.provider_alive",
        "manager.set_provider_health",
        "manager.run_tracer",
        "manager.resolve_launch_substrate",
        "manager.is_subagent_session",
        "manager.list_subagent_sessions",
        "manager.get_task_by_session",
        "manager.set_module_config",
        "manager.set_cadence_config",
        "manager.wake_parent_for_ask",
        "manager.primary_session_evidence",
        "manager.nodark_snooze",
        "ask.owner_heartbeat",
        "policy.subscribe",
        "rooms.hint_wait",
        "session.transcript_page",
        "session.enqueue_user_message",
        "session.transcript_watch",
        "session.display_watch",
        "session.display_read",
        "session.attachment_thumbnail",
        "session.attachment_full",
        "agent.role_tool_permissions",
        "persona.agent_surface",
        "persona.tool_surface",
        "registry.resolve_active_identity",
        "session.identity",
        "init.gate_tool_call",
        "persona.context_from_host_facts",
        "persona.delivery_invalidate",
        "persona.delivery_release",
        "persona.assembly_record",
        "host.webfetch_result",
        "host.startup_notice",
        "host.diagnose",
        "host.install_plan",
        "host.run_event_text",
        "host.notice_vocabulary",
        "board.evaluate_turn_text",
        "manager.ingest_event",
        "manager.set_worktrees_config",
        "manager.set_substrate_config",
        "manager.set_attachments_config",
        "manager.set_artifacts_config",
        "manager.set_retention_config",
        "manager.set_projects_registry_config",
        "init.get_state",
        "init.resolve_phase",
        "init.claim",
        "init.save_global",
        "init.hire_head_with_handoff",
        "init.get_latest_handoff_for_project",
        "init.get_handoff",
        "init.list_pending_handoffs",
        "init.mark_handoff_delivered",
        "init.increment_handoff_attempt",
        "init.claim_handoff_attempt",
        "init.mark_handoff_failed",
        "ask.plan_deliver_sweep",
        "attachment.prepare_for_model",
        "session.scope_identity",
        "status.publish",
        "status.line",
        "status.stamp",
    ] {
        assert!(!operations.contains(&method), "{method}");
        assert!(!ManagerRuntime::handles(method), "{method}");
        assert_eq!(
            state
                .manager
                .dispatch_with_scope(None, method, json!({}))
                .await
                .unwrap_err()
                .code,
            "unknown_method",
            "{method}"
        );
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
            )
            .await;
        let reply = module.read_reply(route, corr).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{method}");
        let error: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error["code"], "unknown_method", "{method}: {error}");
        assert_eq!(error["message"], format!("unknown method '{method}'"));
    }
    module.shutdown().await;
}

#[tokio::test]
async fn retained_persona_operation_succeeds_on_the_management_route() {
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let operator_session = "ses_operator";
    state
        .store
        .seed_board_agent_for_tests(
            "persona-operator",
            &RoomIdentity::new("opencode", operator_session),
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let operator = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            949,
            "opencode",
            operator_session,
        ))
        .await;
    let target = "agent:missing";
    let corr = module
        .send_request(
            operator,
            serde_json::to_vec(&json!({
                "method": "persona.active_revision", "params": {"targets": [target]},
            }))
            .unwrap(),
        )
        .await;
    let reply = module.read_reply(operator, corr).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, FrameType::Response, "{body}");
    assert_eq!(
        body["result"]["revisions"],
        json!([
            {"target":target, "source_revision_hash":null, "activation_id":null}
        ])
    );
    module.shutdown().await;
}
