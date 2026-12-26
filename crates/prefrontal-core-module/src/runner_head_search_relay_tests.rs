use super::*;
use prefrontal_core_module::web_search_relay::{BoxFuture, PlexusCallFailure, PlexusToolCall};
use prefrontal_core_store::relay_record::RelayContext;
use std::sync::Mutex;
use subc_protocol::scope::ScopeKind;

const RETIRED_TOOLS: [&str; 4] = ["browser_use", "computer_use", "web_search", "code_search"];

#[derive(Default)]
struct Plexus {
    calls: Mutex<Vec<(Value, RelayContext)>>,
}

impl PlexusToolCall for Plexus {
    fn call(&self, _: Vec<u8>) -> BoxFuture<'_, Result<Value, PlexusCallFailure>> {
        panic!("these searches must use the scoped Plexus adapter")
    }

    fn call_scoped<'a>(
        &'a self,
        frame: Vec<u8>,
        context: &'a RelayContext,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
        let frame: Value = serde_json::from_slice(&frame).unwrap();
        self.calls.lock().unwrap().push((frame, context.clone()));
        Box::pin(async {
            Ok(
                json!({"result":{"results":[{"title":"Scoped search", "url":"https://example.com"}]}}),
            )
        })
    }
}

#[tokio::test]
async fn stale_runner_head_relays_get_pin_refusal_before_tool_checks() {
    use prefrontal_core_module::carrier_ops::NOT_PERMITTED;

    for (harness, runner) in [("opencode", RUNNER), ("broca", "broca")] {
        let plexus = Arc::new(Plexus::default());
        let port = plexus.clone();
        let f = Fixture::with_runner(harness, runner, &RETIRED_TOOLS, move |manager| {
            manager.use_web_search_plexus_for_test(port);
        })
        .await;
        let mut binding = f
            .state
            .store
            .runner_head_binding(&f.agent_id)
            .unwrap()
            .unwrap();
        let mut head = f.head.clone();
        head.carrier = Some(Principal::Reserved {
            module_id: runner.into(),
        });
        prefrontal_core_module::core_config::applied::fixtures::publish_project(
            f.state.manager.core_config_files(),
            &f.head.route_origin_path,
            json!({}),
        );
        let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(998, 1),
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("runner", "runner-transport-session"),
                )
                .with_principal(Principal::Reserved {
                    module_id: runner.into(),
                })
                .with_scope(f.head.scope.clone().unwrap())
                .with_consumer_capabilities(vec!["tool-result/v1".into()]),
            )
            .await;
        let db = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
        for rebuilt in [false, true] {
            if rebuilt {
                let search = if runner == "broca" {
                    json!([{"name":"code_search"}])
                } else {
                    json!([{"name":"web_search"},{"name":"code_search"}])
                };
                binding.plan["composition"]["providers"] = json!([
                    {"provider":prefrontal_core::MODULE_ID, "tools":[{"name":"work"}]},
                    {"provider":"cerebellum", "tools":[{"name":"browser_use"},{"name":"computer_use"}]},
                    {"provider":"plexus", "tools":search},
                ]);
                binding.plan_identity = "rebuilt".into();
                f.state.store.record_runner_head_plan(&binding, 2).unwrap();
            }
            let before: i64 = db
                .query_row("PRAGMA data_version", [], |row| row.get(0))
                .unwrap();
            for name in RETIRED_TOOLS {
                check_scoped_carrier_operation(&f.state, Some(&head), name, &json!({})).unwrap();
                let request = json!({
                    "name": name,
                    "arguments": {"query":"fixture", "action":"click"},
                    "call_key": name,
                    "schema_pin":"not-a-valid-pin",
                });
                let expected = json!({"code":"tool_schema_changed", "message":crate::forwarding_tool_runtime::STALE_RELAY_MESSAGE, "detail":{"tool":name}});
                let bytes = serde_json::to_vec(&request).unwrap();
                match handle_forwarding_call(&f.state, &head, &bytes, None).await {
                    HandlerOutcome::ErrorWithDetail {
                        code,
                        message,
                        detail,
                    } => {
                        assert_eq!(
                            json!({"code":code,"message":message,"detail":detail}),
                            expected
                        );
                    }
                    other => panic!("{runner}/{rebuilt}/{name}: {other:?}"),
                }
                let corr = module.send_request(route, bytes).await;
                let reply = module.read_reply(route, corr).await;
                assert_eq!(
                    reply.header.ty,
                    FrameType::Error,
                    "{runner}/{rebuilt}/{name}"
                );
                assert_eq!(
                    serde_json::from_slice::<Value>(&reply.body).unwrap(),
                    expected,
                    "{runner}/{rebuilt}/{name}"
                );
            }
            // While the plan still routes these tools through core, a stale
            // call asks the plan watcher for the recomposed plan its refusal
            // promises. Once the plan places them with their owners, it doesn't.
            let requested = f
                .state
                .manager
                .take_runner_head_recompose_requests_for_test();
            assert_eq!(
                requested.contains(&f.agent_id),
                !rebuilt,
                "{runner}/{rebuilt}: {requested:?}"
            );
            let (ty, unlisted) = call(&mut module, route, "unlisted_tool", json!({})).await;
            assert_eq!(ty, FrameType::Error);
            assert_eq!(unlisted["code"], NOT_PERMITTED);
            assert!(plexus.calls.lock().unwrap().is_empty());
            let after: i64 = db
                .query_row("PRAGMA data_version", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                after, before,
                "a stale call changed the plan or took relay custody"
            );
        }

        // Even a worker stamp that names the same agent must not inherit the head grant.
        let mut worker = head.clone();
        worker.scope.as_mut().unwrap().kind = ScopeKind::Worker;
        for name in RETIRED_TOOLS {
            assert!(
                runner_head_admission::check_runner_head_grant(&f.state, &worker, name)
                    .unwrap()
                    .is_none()
            );
        }
        for name in ["code_search", "web_search"] {
            let error = check_scoped_carrier_operation(&f.state, Some(&worker), name, &json!({}))
                .unwrap_err();
            assert_eq!(error.code, NOT_PERMITTED);
        }
        module.shutdown().await;
    }
}

#[tokio::test]
async fn registered_sidekick_reader_wire_search_is_admitted_and_budgeted() {
    use prefrontal_core_module::sidekick::lanes::web_search::{
        WebSearchBudget, WebSearchCounts, WEB_SEARCH_CALL_BUDGET,
    };
    use prefrontal_core_store::session_scope::NewSidekickScope;

    let plexus = Arc::new(Plexus::default());
    let port = plexus.clone();
    let f = Fixture::with_manager(&[], move |manager| {
        manager.use_web_search_plexus_for_test(port)
    })
    .await;
    let session = "sidekick-reader-1";
    let row = f
        .state
        .store
        .register_sidekick_session_scope(
            &NewSidekickScope {
                session: session.into(),
                request_id: "reader-request".into(),
                task_position: 1,
                binding_root: f.head.route_origin_path.to_string_lossy().into_owned(),
                tools_json: json!({"web_search":prefrontal_core::MODULE_ID}).to_string(),
                parent_ref: Some(f.head.scope.as_ref().unwrap().scope_ref.clone()),
                expires_at_ms: None,
            },
            3,
        )
        .unwrap()
        .unwrap();
    let owner = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let stamp = subc_protocol::scope::ScopeStamp::new(
        owner,
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_attributes(record.attributes)
    .with_parent(record.parent)
    .with_workdir(Some(
        f.head.route_origin_path.to_string_lossy().into_owned(),
    ))
    .with_owner_authorized(true);
    // Broca binds the reader's wire session, which is also the budget registry key.
    let session = prefrontal_core_store::attribution::wrap_broca_session(session);
    let budget = Arc::new(WebSearchBudget::default());
    let _registration = f
        .state
        .manager
        .bind_sidekick_web_search_for_test(session.clone(), budget.clone());
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(999, 1),
                RouteTarget::ToolProvider {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(BROCA_TOOL_ROUTE_HARNESS, session),
            )
            .with_principal(Principal::Reserved {
                module_id: "broca".into(),
            })
            .with_scope(stamp.clone()),
        )
        .await;
    // The runner pins the definition in the sidekick's plan. That is the search
    // provider's, which may be newer than core's own.
    let pin = "tp1:web_search:bb1cb93661317195944ef73b2ab7ac7a7821c50340ad1907e95ab9655e6729e1:1";
    for i in 0..WEB_SEARCH_CALL_BUDGET {
        let body = json!({
            "name": "web_search",
            "arguments": {"query":"fixture"},
            "call_key": format!("search-{i}"),
            "schema_pin": pin,
        });
        let corr = module
            .send_request(route, serde_json::to_vec(&body).unwrap())
            .await;
        let frame = module.read_reply(route, corr).await;
        let reply: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(frame.header.ty, FrameType::Response, "{reply}");
        assert_eq!(reply["isError"], false, "{reply}");
        assert!(reply_text(&reply).contains("Scoped search"), "{reply}");
    }
    let (ty, refusal) = call(
        &mut module,
        route,
        "web_search",
        json!({"query":"overflow"}),
    )
    .await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "web_search_budget_exhausted");
    assert_eq!(
        budget.counts(),
        WebSearchCounts {
            calls: WEB_SEARCH_CALL_BUDGET + 1,
            admitted: WEB_SEARCH_CALL_BUDGET,
            refused: 1
        }
    );
    assert_eq!(
        plexus.calls.lock().unwrap().len() as u64,
        WEB_SEARCH_CALL_BUDGET
    );
    // The session's next run holds the scope under a new epoch. A route that
    // still carries the earlier epoch must not keep the reader's access.
    let mut stale = stamp;
    stale.scope_epoch += 1;
    let context = RouteContext {
        scope: Some(stale),
        carrier: Some(Principal::Reserved {
            module_id: "broca".into(),
        }),
        ..f.head.clone()
    };
    let refusal =
        check_scoped_carrier_operation(&f.state, Some(&context), "web_search", &json!({}))
            .unwrap_err();
    assert_eq!(refusal.code, "session_scope_epoch_mismatch");
    module.shutdown().await;
}
