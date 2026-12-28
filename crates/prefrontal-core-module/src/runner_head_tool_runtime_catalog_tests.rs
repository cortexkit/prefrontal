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
                let grant =
                    check_scoped_carrier_operation(&f.state, Some(&context), name, &json!({}));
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
                    // Any program of the same user can open such a route. It hears
                    // about the missing session only for a tool that exists.
                    ("web_search", false) if matches!(principal, Principal::Direct) => {
                        "session_scope_required"
                    }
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
