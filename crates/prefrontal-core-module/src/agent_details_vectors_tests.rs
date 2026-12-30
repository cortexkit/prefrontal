use super::*;
use base64::Engine;
use std::collections::BTreeMap;
use subc_client_rs::test_support::ModuleHarness;

#[path = "agent_details_vectors_tests/persona_pending.rs"]
mod persona_pending;
#[path = "agent_details_vectors_tests/private_persona_switch.rs"]
mod private_persona_switch;
#[path = "agent_details_vectors_tests/runner_failure.rs"]
mod runner_failure;

pub(crate) use prefrontal_core_module::persona_selection_test_support::publish_picker_catalog;

async fn request(module: &mut ModuleHarness, handle: RouteHandle, params: Value) -> Value {
    request_op(module, handle, "agent.details", params).await
}

async fn request_op(
    module: &mut ModuleHarness,
    handle: RouteHandle,
    method: &str,
    params: Value,
) -> Value {
    let corr = module
        .send_request(
            handle,
            serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
        )
        .await;
    let reply = module.read_reply(handle, corr).await;
    serde_json::from_slice(&reply.body).unwrap()
}

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    harness: &str,
    principal: subc_protocol::Principal,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(serial, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "ckios-details"),
            )
            .with_principal(principal),
        )
        .await
}

#[tokio::test]
async fn agent_details_admission_refuses_every_non_operator_route() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
    let methods = [
        "agent.details",
        prefrontal_core_module::agent_persona::CHOICES_OP,
    ];
    let operations = served_operations();
    for method in methods {
        let advertised: Vec<_> = operations.iter().filter(|op| op.name == method).collect();
        assert_eq!(advertised.len(), 1);
        assert_eq!(
            advertised[0].kind,
            subc_protocol::manifest::ManagementOperationKind::Query
        );
    }
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let callosum = || subc_protocol::Principal::Reserved {
        module_id: "callosum".into(),
    };
    for (i, harness) in [(910, "fed-phone:details"), (916, "fed-app:details")] {
        let route = bind(&mut module, i, harness, callosum()).await;
        for method in methods {
            let reply = request_op(
                &mut module,
                route,
                method,
                json!({"agentId":"agent_aaaaaaaa"}),
            )
            .await;
            assert!(reply.get("result").is_some(), "{method} {harness}: {reply}");
        }
    }
    for (i, harness, principal) in [
        (911, "fed-phone:spoof", subc_protocol::Principal::Direct),
        (912, "fed-sim:sim", callosum()),
        (913, "fed-phone:", callosum()),
        (917, "fed-app:details", subc_protocol::Principal::Direct),
        (918, "fed-app:", callosum()),
        (914, "opencode", subc_protocol::Principal::Unverified),
        (
            915,
            "fed-phone:other",
            subc_protocol::Principal::Reserved {
                module_id: "plexus".into(),
            },
        ),
    ] {
        let route = bind(&mut module, i, harness, principal).await;
        for method in methods {
            let reply = request_op(
                &mut module,
                route,
                method,
                json!({"agentId":"agent_aaaaaaaa"}),
            )
            .await;
            assert_eq!(
                reply["code"], "operator_carrier_required",
                "{method} {harness}: {reply}"
            );
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn agent_details_large_run_documents_preserve_the_wire_reply() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| manager.set_work_view_clock_for_tests(1_700_000_100_000),
    )
    .await;
    let store = &handler.state().unwrap().store;
    prefrontal_core_store::agent_details_fixtures::seed(store).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            924,
            "alfonso-desktop",
            "large-run-details",
        ))
        .await;
    let mut baseline = None;
    for prompt in ["small".to_owned(), "large recorded request".repeat(65_536)] {
        let run = json!({
            "active_run_id": "active",
            "latest_run_id": "active",
            "run_sends": {"active":{"send_id":"send-2", "request":{"prompt":prompt}},
                          "older":{"send_id":"send-1", "request":{"prompt":prompt}}},
        });
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='bg_broca'",
                    [run.to_string()],
                )
            })
            .unwrap();
        let corr = module
            .send_request(
                desktop,
                br#"{"method":"agent.details","params":{"agentId":"agent_aaaaaaaa"}}"#.to_vec(),
            )
            .await;
        let bytes = module.read_reply(desktop, corr).await.body;
        if let Some(baseline) = &baseline {
            assert_eq!(baseline, &bytes);
        } else {
            let reply: Value = serde_json::from_slice(&bytes).unwrap();
            let row = reply["result"]["work"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == "wi_bg_broca")
                .unwrap();
            assert_eq!(row["executions"][0]["runIds"], json!(["older", "active"]));
            assert_eq!(row["runState"]["state"], "running");
            baseline = Some(bytes);
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn agent_details_vectors_match_real_serving_builder() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| {
            manager.set_work_view_clock_for_tests(1_700_000_100_000);
        },
    )
    .await;
    prefrontal_core_store::agent_details_fixtures::seed(&handler.state().unwrap().store).unwrap();
    handler.state().unwrap().store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO agent_placement_workspace(workspace_id,name) VALUES('workspace-ocean','Ocean Lab');
         INSERT INTO agent(agent_id,name,tag,role,workspace_id,created_at_ms,updated_at_ms)
         VALUES('agent_workspace_head','Atlas','fixture','workspace_head','workspace-ocean',100,100);"
    )).unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_tree(&handler.state().unwrap().store)
        .unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_executions(&handler.state().unwrap().store)
        .unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_running(&handler.state().unwrap().store)
        .unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_busy(&handler.state().unwrap().store)
        .unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_revived(&handler.state().unwrap().store)
        .unwrap();
    handler
        .state()
        .unwrap()
        .store
        .record_agent_work_session("alfonso:bg_revived-context-revival-run-sid-before-2", 600)
        .unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_sidekick_lanes(
        &handler.state().unwrap().store,
    )
    .unwrap();
    let store = &handler.state().unwrap().store;
    for (task, session, model_json) in [
        (
            1,
            "sidekick-map-z-first",
            r#"{"routeKey":"fixture/accounts/mapper/high","route":{"provider":"fixture","model":"accounts/mapper","variant":"high"}}"#,
        ),
        (
            1,
            "sidekick-map-a-retry",
            r#"{"routeKey":"fixture/retry/low"}"#,
        ),
        (
            2,
            "sidekick-explore-first",
            r#"{"routeKey":"fixture/namespace/explorer"}"#,
        ),
    ] {
        store
            .bind_agent_sidekick_task_session("sk_lane_executions", task, session, model_json)
            .unwrap();
    }
    store
        .save_sidekick_lane_journal(
            "sk_lane_executions",
            "sidekick-map-a-retry",
            r#"{"route":{"model":{"provider":"fixture","model":"retry","variant":"low"}}}"#,
            false,
        )
        .unwrap();
    store
        .bind_agent_sidekick_task_session(
            "sk_lane_single",
            1,
            "sidekick-review-single",
            r#"{"routeKey":"fixture/reviewer","route":{"provider":"fixture","model":"reviewer"}}"#,
        )
        .unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_timeline(
        &handler.state().unwrap().store,
        1_700_000_000_000,
    )
    .unwrap();
    // The `bg_broca` task carries a stored variant with a slashed model id,
    // so its recorded entry shows the split `model` and `variant` fields.
    handler
        .state()
        .unwrap()
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET model_json=?1 WHERE background_task_id='bg_broca'",
                [r#"{"providerID":"fixture","modelID":"accounts/fireworks/models/deepseek-v3","variant":"high"}"#],
            )
        })
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(
        &mut module,
        920,
        "fed-phone:details",
        subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        },
    )
    .await;
    let other = bind(
        &mut module,
        921,
        "fed-phone:spoof",
        subc_protocol::Principal::Direct,
    )
    .await;
    let mut vectors = BTreeMap::new();
    let mut next = None;
    for (name, params, handle, principal, harness) in [
        (
            "workspace-head",
            json!({"agentId":"agent_workspace_head"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "delegation-tree",
            json!({"agentId":"agent_tree"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "broca-work",
            json!({"agentId":"agent_aaaaaaaa"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "no-session-work",
            json!({"agentId":"agent_bbbbbbbb","limit":1}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "consult-work",
            json!({"agentId":"agent_aaaaaaaa","kinds":["consult"]}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "running-work",
            json!({"agentId":"agent_cccccccc"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "running-first-page",
            json!({"agentId":"agent_dddddddd"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "running-masons-page",
            json!({"agentId":"agent_dddddddd","kinds":["mason"]}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "sidekick-lane-executions",
            json!({"agentId":"agent_eeeeeeee"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "revived-running-work",
            json!({"agentId":"agent_ffffffff"}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "closed-asks-first",
            json!({"agentId":"agent_aaaaaaaa","limit":2}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "timeline-first",
            json!({"agentId":"agent_aaaaaaaa","limit":10}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "refused-non-operator",
            json!({"agentId":"agent_aaaaaaaa"}),
            other,
            "direct",
            "fed-phone:spoof",
        ),
        (
            "refused-unknown-kind",
            json!({"agentId":"agent_aaaaaaaa","kinds":["athena"]}),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
    ] {
        let reply = request(&mut module, handle, params.clone()).await;
        if name == "workspace-head" {
            assert_eq!(reply["result"]["seat"], "workspace_head");
            assert_eq!(
                reply["result"]["workspace"],
                json!({"id":"workspace-ocean", "name":"Ocean Lab"})
            );
        }
        if name == "closed-asks-first" {
            next = reply["result"].get("asksCursor").cloned();
        }
        if name == "running-work" {
            assert_eq!(
                reply["result"]["activeCounts"],
                json!({"mason":5,"sidekick":1,"spec_campaign":1})
            );
            assert_eq!(
                reply["result"]["runningCounts"],
                json!({"mason":2,"sidekick":1,"spec_campaign":1})
            );
        }
        if name == "running-first-page" {
            assert_eq!(
                reply["result"]["runningCounts"],
                json!({"mason":3,"sidekick":1})
            );
            assert_eq!(
                reply["result"]["running"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                [
                    "sk_d_live",
                    "wi_bg_d_running_2",
                    "wi_bg_d_running_1",
                    "wi_bg_d_running_0"
                ]
            );
        }
        if name == "running-masons-page" {
            assert_eq!(reply["result"]["running"].as_array().unwrap().len(), 3);
            assert_eq!(
                reply["result"]["runningCounts"],
                json!({"mason":3,"sidekick":1})
            );
        }
        if name == "sidekick-lane-executions" {
            let expected = json!([
                {"runner":"broca","harness":"broca","session":"alfonso:sidekick-map-z-first","rawSession":"sidekick-map-z-first","executionId":null,"runIds":[],"label":"Map the reader.","task":1,"route":{"provider":"fixture","model":"accounts/mapper","variant":"high"}},
                {"runner":"broca","harness":"broca","session":"alfonso:sidekick-map-a-retry","rawSession":"sidekick-map-a-retry","executionId":null,"runIds":[],"label":"Map the reader.","task":1,"route":{"provider":"fixture","model":"retry","variant":"low"}},
                {"runner":"broca","harness":"broca","session":null,"rawSession":"sidekick-explore-first","executionId":null,"runIds":[],"label":"Explore its retry policy.","task":2,"route":{"provider":"fixture","model":"namespace/explorer"}}
            ]);
            for section in ["work", "running"] {
                let rows = reply["result"][section].as_array().unwrap();
                assert_eq!(rows.len(), 2);
                let multiple = rows
                    .iter()
                    .find(|row| row["id"] == "sk_lane_executions")
                    .unwrap();
                assert_eq!(multiple["executions"], expected);
                assert!(multiple.get("session").is_none());
                let single = rows
                    .iter()
                    .find(|row| row["id"] == "sk_lane_single")
                    .unwrap();
                assert_eq!(
                    single["session"],
                    json!({"runner":"broca","harness":"broca","session":"alfonso:sidekick-review-single"})
                );
                assert_eq!(
                    single["executions"],
                    json!([
                        {"runner":"broca","harness":"broca","session":"alfonso:sidekick-review-single","rawSession":"sidekick-review-single","executionId":null,"runIds":[],"label":"staged","task":1,"route":{"provider":"fixture","model":"reviewer"}}
                    ])
                );
            }
        }
        if name == "refused-unknown-kind" {
            assert_eq!(reply["code"], "invalid_request");
            assert_eq!(reply["message"], "unknown work kind: athena");
        }
        if name == "revived-running-work" {
            for section in ["work", "running"] {
                let row = &reply["result"][section][0];
                assert_eq!(row["executions"].as_array().unwrap().len(), 2);
                assert_eq!(
                    row["session"],
                    json!({"runner":"broca","harness":"broca","session":row["executions"][1]["session"]})
                );
                assert_eq!(row["executions"][0]["rawSession"], "bg_revived");
            }
        }
        vectors.insert(format!("{name}.json"),json!({"request":{"method":"agent.details","params":params},"route":{"principal":principal,"harness":harness},"reply":reply}));
    }
    let first = request(
        &mut module,
        phone,
        json!({"agentId":"agent_tree","limit":1}),
    )
    .await;
    let params =
        json!({"agentId":"agent_tree","limit":1,"workCursor":first["result"]["workCursor"]});
    let reply = request(&mut module, phone, params.clone()).await;
    assert_eq!(reply["result"]["work"].as_array().unwrap().len(), 1);
    assert_eq!(reply["result"]["work"][0]["id"], "tree-slice-a");
    assert_eq!(reply["result"]["parents"][0]["id"], "ct_tree");
    assert!(reply["result"].get("running").is_none());
    vectors.insert("slice-with-parent-off-page.json".into(),json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    let params = json!({"agentId":"agent_aaaaaaaa","limit":2,"asksCursor":next.unwrap()});
    let reply = request(&mut module, phone, params.clone()).await;
    vectors.insert("closed-asks-next.json".into(),json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    let filtered = request(
        &mut module,
        phone,
        json!({"agentId":"agent_aaaaaaaa","kinds":["mason"],"limit":1}),
    )
    .await;
    assert_eq!(filtered["result"]["work"][0]["kind"], "mason");
    let cursor = filtered["result"]["workCursor"].as_str().unwrap();
    let params =
        json!({"agentId":"agent_aaaaaaaa","kinds":["consult"],"workCursor":cursor,"limit":1});
    let reply = request(&mut module, phone, params.clone()).await;
    assert_eq!(reply["code"], "invalid_request");
    assert_eq!(reply["message"], "cursor belongs to another kinds filter");
    vectors.insert("refused-work-filter.json".into(),json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    let cursor =
        vectors["timeline-first.json"]["reply"]["result"]["timeline"]["nextCursor"].clone();
    let params = json!({"agentId":"agent_aaaaaaaa","limit":10,"timelineCursor":cursor});
    let reply = request(&mut module, phone, params.clone()).await;
    vectors.insert("timeline-next.json".into(),json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    for (name, state) in [
        ("run-state-running", "running"),
        ("run-state-research", "research"),
        ("run-state-answer", "answer"),
    ] {
        prefrontal_core_store::agent_details_fixtures::seed_run_state(
            &handler.state().unwrap().store,
            "bg_broca",
            state,
            600,
        )
        .unwrap();
        let params = json!({"agentId":"agent_aaaaaaaa"});
        let reply = request(&mut module, phone, params.clone()).await;
        let row = reply["result"]["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(
            row["runState"]["state"],
            if state == "running" {
                "running"
            } else {
                "waiting"
            }
        );
        assert_eq!(row["runState"]["sinceMs"], 600);
        #[derive(serde::Deserialize)]
        struct OldWork {
            status: String,
            activity: Option<String>,
        }
        let old: OldWork = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(old.status, "running");
        assert_eq!(old.activity.is_some(), state != "running");
        if state != "running" {
            assert_eq!(row["runState"]["waitingOn"], state);
        }
        vectors.insert(format!("{name}.json"), json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    }
    let store = &handler.state().unwrap().store;
    assert!(store
        .record_task_pause("bg_broca", "head-a", "Earlier hold", None, 625)
        .unwrap());
    store.complete_task_resume("bg_broca", 650).unwrap();
    assert!(handler
        .state()
        .unwrap()
        .store
        .record_task_pause(
            "bg_broca",
            "head-a",
            "Review the routing switch before continuing",
            None,
            700,
        )
        .unwrap());
    let params = json!({"agentId":"agent_aaaaaaaa"});
    let reply = request(&mut module, phone, params.clone()).await;
    assert_eq!(reply["result"]["pausedCounts"], json!({"mason":1}));
    assert_eq!(reply["result"]["runningCounts"]["mason"], 1);
    let paused = &reply["result"]["paused"][0];
    assert_eq!(paused["status"], "paused");
    assert_eq!(paused["pausedAtMs"], 700);
    assert_eq!(paused["runState"], json!({"state":"paused","sinceMs":700}));
    assert_eq!(paused["pausedTotalMs"], 1_700_000_099_325_i64);
    assert!(paused["session"]["session"].is_string());
    assert!(!reply["result"]["running"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == paused["id"]));
    vectors.insert(
        "paused-work.json".into(),
        json!({
            "request":{"method":"agent.details","params":params},
            "route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply,
        }),
    );
    let params = json!({"agentId":"agent_aaaaaaaa","omit":["prompt"]});
    let reply = request(&mut module, phone, params.clone()).await;
    let mut expected = vectors["paused-work.json"]["reply"].clone();
    for section in ["work", "running", "paused"] {
        let rows = expected["result"][section].as_array_mut().unwrap();
        assert!(
            rows.iter().any(|row| row.get("prompt").is_some()),
            "{section} fixture must carry prompts"
        );
        for row in rows {
            row.as_object_mut().unwrap().remove("prompt");
        }
    }
    assert_eq!(reply, expected);
    vectors.insert(
        "omit-prompt.json".into(),
        json!({
            "request":{"method":"agent.details","params":params},
            "route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply,
        }),
    );
    for id in ["ct_athena", "ct_spec"] {
        assert!(handler
            .state()
            .unwrap()
            .store
            .record_consult_pause(
                id,
                &format!("pause-{id}"),
                "head-a",
                "Waiting for the routing fix",
                700
            )
            .unwrap());
    }
    let params = json!({"agentId":"agent_aaaaaaaa","limit":1});
    let reply = request(&mut module, phone, params.clone()).await;
    assert_eq!(
        reply["result"]["pausedCounts"],
        json!({"mason":1,"consult":1,"spec_campaign":1})
    );
    vectors.insert("paused-consults-and-campaigns.json".into(),json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    store.complete_task_resume("bg_broca", 725).unwrap();
    for (name, card) in [
        ("spend-limit-with-card", true),
        ("spend-limit-no-card", false),
    ] {
        let detail = seed_spend_limit_status(&handler.state().unwrap().manager, store, card);
        let params = json!({"agentId":"agent_aaaaaaaa"});
        let reply = request(&mut module, phone, params.clone()).await;
        let row = reply["result"]["running"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "wi_bg_broca")
            .unwrap();
        assert_eq!(
            row["runState"],
            json!({"state":"paused","sinceMs":750,"waitingOn":"spend_limit"})
        );
        assert_eq!(row["spendLimit"], detail);
        vectors.insert(format!("{name}.json"), json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply}));
    }
    prefrontal_core_store::agent_details_fixtures::seed_failed(store).unwrap();
    let params = json!({"agentId":"agent_99999999"});
    let mut reply = request(&mut module, phone, params.clone()).await;
    let failures: Vec<_> = reply["result"]["work"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["id"].as_str().unwrap(),
                row.get("failure").and_then(Value::as_str),
            )
        })
        .collect();
    assert_eq!(
        failures,
        [
            ("wi_bg_f_delivered", None),
            (
                "wi_bg_f_silent",
                Some("It ended with an error and delivered nothing.")
            ),
            (
                "wi_bg_f_refused",
                Some("The model's provider refused the request under its usage rules. provider openai: cyber_policy")
            ),
        ]
    );
    let first = request(
        &mut module,
        phone,
        json!({"agentId":"agent_99999999","limit":2}),
    )
    .await;
    let older = request(
        &mut module,
        phone,
        json!({"agentId":"agent_99999999","limit":2,"workCursor":first["result"]["workCursor"]}),
    )
    .await;
    assert_eq!(older["result"]["work"][0], reply["result"]["work"][2]);
    reply = without_persona(reply);
    let failed_work = json!({"request":{"method":"agent.details","params":params},"route":{"principal":"reserved:callosum","harness":"fed-phone:details"},"reply":reply});
    capture_waiting_launch(&mut module, phone, store, &mut vectors).await;
    module.shutdown().await;
    // The v1 and v2 details captures predate the persona field. Keep their reply bytes pinned.
    for vector in vectors.values_mut() {
        vector["reply"] = without_persona(vector["reply"].take());
    }
    let broca_work = vectors["broca-work.json"].clone();
    assert_eq!(
        broca_work["reply"]["result"]["work"][0]["executions"][1]["executionId"],
        "bg_broca"
    );
    // Keep the historical v1 execution shape and label limit in its pinned samples.
    for vector in vectors.values_mut() {
        let Some(result) = vector["reply"].get_mut("result") else {
            continue;
        };
        for section in ["work", "running", "paused", "waiting", "parents"] {
            if let Some(rows) = result.get_mut(section).and_then(Value::as_array_mut) {
                for row in rows {
                    if let Some(executions) =
                        row.get_mut("executions").and_then(Value::as_array_mut)
                    {
                        for execution in executions {
                            let execution = execution.as_object_mut().unwrap();
                            execution.remove("executionId");
                            execution.remove("task");
                            execution.remove("released");
                            if let Some(label) = execution.get_mut("label") {
                                let text = label.as_str().unwrap();
                                if text.chars().count() > 80 {
                                    *label = json!(format!(
                                        "{}…",
                                        text.chars().take(79).collect::<String>()
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    let mut tree =
        crate::dispatch::agent_hire::samples::reporting_tree::capture_reporting_tree().await;
    for name in ["reporting-tree", "workspace-report", "project-report"] {
        let mut sample = tree[name].take();
        sample["route"] = json!({"principal":"reserved:callosum","harness":"fed-phone:details"});
        vectors.insert(format!("{name}.json"), sample);
    }
    let mut sample =
        crate::dispatch::agent_hire::samples::start_failure::capture_agent_details().await;
    sample["reply"] = without_persona(sample["reply"].take());
    sample["route"] = json!({"principal":"reserved:callosum","harness":"fed-phone:details"});
    vectors.insert("start-failed.json".into(), sample);
    if std::env::var_os("PRINT_AGENT_DETAILS_VECTORS").is_some() {
        println!(
            "AGENT_DETAILS_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&vectors).unwrap())
        );
        return;
    }
    pin_vectors(
        "agent-details-v1",
        vectors,
        std::env::var_os("UPDATE_AGENT_DETAILS_VECTORS").is_some(),
    );
    pin_vectors(
        "agent-details-v2",
        BTreeMap::from([
            ("broca-work.json".into(), broca_work),
            ("failed-work.json".into(), failed_work),
        ]),
        std::env::var_os("UPDATE_WORK_ROW_VECTORS").is_some(),
    );
}

async fn capture_waiting_launch(
    module: &mut ModuleHarness,
    phone: RouteHandle,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    vectors: &mut BTreeMap<String, Value>,
) {
    let refusal = serde_json::from_str(include_str!(
        "../../../test-vectors/route-paid-choice-v1/refused-job.json"
    ))
    .unwrap();
    let evidence = prefrontal_base::routing_cooldown::v1_select_refusal_error(&refusal);
    let since = 1_700_000_099_000_i64;
    let wait = prefrontal_base::routing_wait::mason_selection_wait(&evidence, since, 0).unwrap();
    // Drop the generic queue fixture's session to model a launch that never bound one.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET session_id=NULL WHERE background_task_id='bg_c_queued'",
                [],
            )
        })
        .unwrap();
    let token = store.fleet_work_token().unwrap();
    store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='bg_c_queued'",
        [json!({"masonAccountLaunchWait":{"since":since,"wait":wait,"params":{"_routing_launch_error":evidence}}}).to_string()],
    )).unwrap();
    assert_ne!(
        store.fleet_work_token().unwrap(),
        token,
        "a progress-only routing hold wakes fleet work reads"
    );
    let params = json!({"agentId":"agent_cccccccc"});
    let reply = request(module, phone, params.clone()).await;
    let result = &reply["result"];
    assert_eq!(result["waitingCounts"], json!({"mason":1}));
    assert_eq!(result["runningCounts"]["mason"], 2);
    let row = &result["waiting"][0];
    assert_eq!(row["id"], "wi_bg_c_queued");
    assert_eq!(row["wait"]["since_ms"], since);
    assert_eq!(row["wait"]["next_try_at_ms"], wait.retry_at);
    assert_eq!(row["wait"]["causes"][0]["code"], "task_waits_for_model");
    assert!(row.get("session").is_none());
    vectors.insert(
        "waiting-launch.json".into(),
        json!({
            "request":{"method":"agent.details","params":params},
            "route":{"principal":"reserved:callosum","harness":"fed-phone:details"},
            "reply":reply,
        }),
    );
    // A full account, and a wait that `waits_for` has no word for.
    for (name, refusal, waits_for) in [
        (
            "waiting-launch-concurrency.json",
            include_str!("../../../test-vectors/route-concurrency-full-v1/select.reply.json"),
            json!("concurrency_full"),
        ),
        (
            "waiting-launch-limit.json",
            include_str!("../../../test-vectors/route-refusal-reset-v1/short-pause-only.json"),
            Value::Null,
        ),
    ] {
        let evidence = prefrontal_base::routing_cooldown::v1_select_refusal_error(
            &serde_json::from_str(refusal).unwrap(),
        );
        let wait =
            prefrontal_base::routing_wait::mason_selection_wait(&evidence, since, 0).unwrap();
        store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='bg_c_queued'",
            [json!({"masonAccountLaunchWait":{"since":since,"wait":wait,"params":{"_routing_launch_error":evidence}}}).to_string()],
        )).unwrap();
        let reply = request(module, phone, params.clone()).await;
        let cause = &reply["result"]["waiting"][0]["wait"]["causes"][0];
        assert_eq!(cause["code"], "task_waits_for_model");
        assert_eq!(cause["values"]["waits_for"], waits_for);
        vectors.insert(
            name.into(),
            json!({
                "request":{"method":"agent.details","params":params},
                "route":{"principal":"reserved:callosum","harness":"fed-phone:details"},
                "reply":reply,
            }),
        );
    }
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='running', status_snapshot='running',
                 started_at=1700000100000, session_id='session-bg_c_queued', progress_json=NULL
                 WHERE background_task_id='bg_c_queued'",
                [],
            )
        })
        .unwrap();
    let reply = request(module, phone, params.clone()).await;
    let result = &reply["result"];
    assert!(result.get("waiting").is_none() && result.get("waitingCounts").is_none());
    assert_eq!(result["runningCounts"]["mason"], 3);
    assert!(result["running"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == "wi_bg_c_queued"));
    assert_eq!(
        result["activeCounts"],
        vectors["waiting-launch.json"]["reply"]["result"]["activeCounts"]
    );
    vectors.insert(
        "waiting-launch-started.json".into(),
        json!({
            "request":{"method":"agent.details","params":params},
            "route":{"principal":"reserved:callosum","harness":"fed-phone:details"},
            "reply":reply,
        }),
    );
}

fn without_persona(mut reply: Value) -> Value {
    if let Some(result) = reply.get_mut("result").and_then(Value::as_object_mut) {
        result.remove("persona");
        result.remove("persona_pending");
    }
    reply
}

fn pin_vectors(directory: &str, vectors: BTreeMap<String, Value>, update: bool) {
    use sha2::{Digest, Sha256};
    let output = match (update, directory) {
        (false, _) => None,
        (_, "agent-details-v1") => std::env::var_os("AGENT_DETAILS_VECTORS_OUTPUT"),
        (_, "agent-persona-v1") => std::env::var_os("AGENT_PERSONA_VECTORS_OUTPUT"),
        _ => std::env::var_os("WORK_ROW_VECTORS_OUTPUT"),
    };
    let root = output
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors"))
        .join(directory);
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in vectors {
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

#[test]
fn agent_details_samples_never_report_a_null_persona_version() {
    fn check(value: &Value, path: &Path) -> usize {
        match value {
            Value::Object(fields) => {
                let mut catalog_sources = 0;
                if let Some(source) = value.pointer("/persona/source") {
                    let version = source.get("version");
                    assert!(
                        !version.is_some_and(Value::is_null),
                        "null persona version in {}",
                        path.display()
                    );
                    if source["kind"] == "catalog" {
                        assert!(
                            version.is_some_and(Value::is_string),
                            "catalog persona needs a string version in {}",
                            path.display()
                        );
                        catalog_sources = 1;
                    }
                }
                catalog_sources
                    + fields
                        .values()
                        .map(|value| check(value, path))
                        .sum::<usize>()
            }
            Value::Array(values) => values.iter().map(|value| check(value, path)).sum(),
            _ => 0,
        }
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let mut catalog_sources = 0;
    for directory in [
        "agent-details-v1",
        "agent-persona-v1",
        "agent-probe-v1",
        "fed-app-reads-v1",
        "project-information-v1",
        "runner-head-flush-v1",
        "runner-head-set-model-v1",
        "session-ended-v1",
    ] {
        for entry in std::fs::read_dir(root.join(directory)).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "json") {
                let sample = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                catalog_sources += check(&sample, &path);
            }
        }
    }
    assert!(
        catalog_sources > 0,
        "expected catalog personas in the samples"
    );
}

const PERSONA_AGENT: &str = "agent_aaaaaaaa";

fn seed_catalog_persona(store: &AlfonsoCoreStore, root: &Path) -> String {
    use prefrontal_core_module::catalog_blob::digest;
    use prefrontal_core_module::catalog_generation::{CatalogPin, PackageKind};
    use prefrontal_core_module::persona::revision::{
        CatalogBuiltinDigest, CatalogRevisionCapabilities, CatalogRevisionPin,
    };
    let cache = root.join("store.catalog-blobs");
    std::fs::create_dir_all(&cache).unwrap();
    let package = |name: &str, summary: &str, kind: PackageKind| {
        let manifest = serde_json::to_vec(&json!({
            "schema":"ck-package/v1", "name":name, "version":"1.2.3", "kind":kind,
            "summary":summary, "license":"MIT", "source":"https://example.test/personas",
            "requires":{"packages":{},"capabilities":[]}, "files":[], "body":{}
        }))
        .unwrap();
        let manifest_sha256 = digest(&manifest);
        std::fs::write(cache.join(&manifest_sha256), manifest).unwrap();
        CatalogPin {
            incarnation: None,
            name: name.into(),
            version: "1.2.3".into(),
            kind,
            manifest_sha256,
            archive_sha256: digest(name.as_bytes()),
            github: None,
            publisher_fingerprint: "f".repeat(64),
            publisher: None,
            root: false,
        }
    };
    let head = package(
        "@example/persona",
        "Catalog persona.\nSecond line.",
        PackageKind::Persona,
    );
    let base = package("@example/base", "Catalog base.", PackageKind::Persona);
    let skill = package("@example/skill", "Not a persona.", PackageKind::Skill);
    let pin = CatalogRevisionPin {
        head: (&head).into(),
        chain: vec![(&base).into()],
        builtin: Some(CatalogBuiltinDigest {
            role: "swe-head".into(),
            sha256: "b".repeat(64),
        }),
        skills: vec![(&skill).into()],
        flows: vec![],
        capabilities: CatalogRevisionCapabilities::new(vec![], vec![]),
        memory_profile: None,
    };
    // The compiled ledger role need not be the catalog package's public id.
    let role = "catalog-persona-fixture";
    seed_persona_revision(store, role, json!({"role":role,"catalog_pin":pin}))
}

fn seed_persona_revision(store: &AlfonsoCoreStore, role: &str, payload: Value) -> String {
    use prefrontal_core_store::{
        PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
    };

    let target = format!("agent:{PERSONA_AGENT}");
    let payload_json = payload.to_string();
    let hash = prefrontal_core_module::catalog_blob::digest(payload_json.as_bytes());
    store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "agent_self".into(),
            actor_id: PERSONA_AGENT.into(),
            selector: target.clone(),
            reason: "persona vector fixture".into(),
            created_at: 2,
            changes: vec![PersonaPointerWrite {
                target,
                role: role.into(),
                source_revision_hash: hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: hash.clone(),
                role: role.into(),
                payload_json,
                template_bundle_json: "{}".into(),
                created_at: 2,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    hash
}

async fn capture_persona_op(
    module: &mut ModuleHarness,
    route: RouteHandle,
    vectors: &mut BTreeMap<String, Value>,
    filename: &str,
    method: &str,
    params: Value,
) -> Value {
    let reply = request_op(module, route, method, params.clone()).await;
    vectors.insert(
        filename.into(),
        json!({
            "request":{"method":method,"params":params},
            "route":{"principal":"direct","harness":"alfonso-desktop"},
            "reply":reply,
        }),
    );
    reply
}

#[tokio::test]
async fn agent_persona_vectors_match_real_handler() {
    use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
    use prefrontal_core_module::agent_persona::CHOICES_OP;
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, default_persona_pin, package_pin, picker_catalog_pins,
    };
    let set = agent_registry_ops::OP_SET_PERSONA;
    // The skill folders of whoever runs the test must never reach a recording. The process
    // belongs to this one test, so its home needs no way back.
    let home = prefrontal_test_support::scratch_root()
        .join(format!("persona-vectors-home-{}", std::process::id()));
    std::fs::create_dir_all(&home).unwrap();
    std::env::set_var("HOME", &home);
    let (handler, root) = super::bind_identity_tests::initialized_handler_with_manager(|manager| {
        manager.set_work_view_clock_for_tests(1_700_000_100_000);
    });
    let state = handler.state().unwrap();
    let store = &state.store;
    prefrontal_core_store::agent_details_fixtures::seed(store).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            925,
            "alfonso-desktop",
            "ckios-details",
        ))
        .await;
    let mut vectors = BTreeMap::new();
    let missing = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "refused-default-not-installed.json",
        set,
        json!({"agent_id":PERSONA_AGENT, "persona":null}),
    )
    .await;
    assert_eq!(missing["code"], "persona_not_ready");
    let details = json!({"agentId":PERSONA_AGENT,"limit":1});
    let not_installed = request(&mut module, desktop, details.clone()).await;
    assert!(not_installed["result"].is_object());
    assert!(not_installed["result"].get("persona").is_none());

    let titled_pin = |name: &str, version: &str, title: &str| {
        package_pin(
            &root,
            json!({
                "schema":"ck-package/v1", "name":name, "version":version, "kind":"persona",
                "title":title, "summary":"Catalog details fixture.", "license":"MIT",
                "source":"https://example.test/personas", "requires":{"capabilities":[],"packages":{}},
                "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
            }),
            None,
            "Catalog details fixture.\n",
            true,
        )
    };
    let picker_catalog = catalog_fixture(&state.manager, &root);
    picker_catalog
        .publish(1, &[titled_pin(DEFAULT_HEAD_PERSONA, "1.2.3", "SWE head")])
        .await;
    let default = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "details-default.json",
        "agent.details",
        details.clone(),
    )
    .await;
    assert_eq!(
        default["result"]["persona"],
        json!({"id":DEFAULT_HEAD_PERSONA,"title":"SWE head","source":{"kind":"catalog","package":DEFAULT_HEAD_PERSONA,"version":"1.2.3"}})
    );
    assert_eq!(without_persona(default), not_installed);
    picker_catalog
        .publish(2, &[default_persona_pin(&root)])
        .await;

    for (name, mode, selection) in [
        ("set-default.json", None, Value::Null),
        (
            "set-next-refresh.json",
            Some("next_refresh"),
            json!(DEFAULT_HEAD_PERSONA),
        ),
    ] {
        let mut params = json!({"agent_id":PERSONA_AGENT, "persona":selection});
        if let Some(mode) = mode {
            params["apply"] = json!(mode);
        }
        let reply = capture_persona_op(&mut module, desktop, &mut vectors, name, set, params).await;
        assert_eq!(
            reply["result"],
            json!({"agent_id":PERSONA_AGENT,"persona":selection,"plan_sent":false})
        );
    }
    let rejected = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "refused-apply.json",
        set,
        json!({"agent_id":PERSONA_AGENT, "persona":"swe-head", "apply":"later"}),
    )
    .await;
    assert_eq!(rejected["code"], "invalid_request");
    assert!(rejected["message"].as_str().unwrap().contains("apply"));
    for apply in [Value::Null, json!(true), json!({})] {
        let invalid = request_op(
            &mut module,
            desktop,
            set,
            json!({"agent_id":PERSONA_AGENT, "persona":"swe-head", "apply":apply}),
        )
        .await;
        assert_eq!(invalid["code"], "invalid_request", "{invalid}");
    }

    let params = json!({"agentId":PERSONA_AGENT});
    let choices = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "choices-default.json",
        CHOICES_OP,
        params.clone(),
    )
    .await;
    assert_eq!(
        choices["result"]["choices"],
        json!([
            {"id":DEFAULT_HEAD_PERSONA,"title":"SWE head","description":"Default catalog test persona.","source":{"kind":"catalog","package":DEFAULT_HEAD_PERSONA,"version":"1.2.3"},"current":true,"selectable":true,"default":true}
        ])
    );

    for (role, title) in [
        ("alfonso", "alfonso"),
        ("alfonso-say", "alfonso-say"),
        ("swe-head", "SWE head"),
    ] {
        seed_persona_revision(store, role, json!({"role":role}));
        let legacy = if role == "swe-head" {
            capture_persona_op(
                &mut module,
                desktop,
                &mut vectors,
                "details-legacy.json",
                "agent.details",
                details.clone(),
            )
            .await
        } else {
            request(&mut module, desktop, details.clone()).await
        };
        assert_eq!(
            legacy["result"]["persona"],
            json!({"id":role,"title":title,"source":{"kind":"builtin"}})
        );
    }
    let catalog_hash = seed_catalog_persona(store, &root);
    let catalog = request(&mut module, desktop, details.clone()).await;
    assert_eq!(
        catalog["result"]["persona"],
        json!({"id":"@example/persona","title":"@example/persona","source":{"kind":"catalog","package":"@example/persona","version":"1.2.3"}})
    );
    store
        .with_board_write_for_test(|c| {
            c.execute(
        "UPDATE agent_configuration SET persona_id='@example/persona',persona_incarnation=NULL WHERE agent_id=?1",
        [PERSONA_AGENT],
    )
        })
        .unwrap();
    let unready = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "choices-unready.json",
        CHOICES_OP,
        params.clone(),
    )
    .await;
    let current = &unready["result"]["choices"][1];
    assert_eq!(current["id"], "@example/persona");
    assert_eq!(current["source"]["version"], "1.2.3");
    assert_eq!(current["selectable"], false);
    assert_eq!(current["current"], true);
    let set_default = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "set-from-catalog.json",
        set,
        json!({"agent_id":PERSONA_AGENT, "persona":null}),
    )
    .await;
    assert_eq!(set_default["result"]["plan_sent"], false);
    picker_catalog.publish(3, &picker_catalog_pins(&root)).await;
    let now = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "set-now.json",
        set,
        json!({"agent_id":PERSONA_AGENT, "persona":"@example/persona", "apply":"now"}),
    )
    .await;
    assert_eq!(
        now["result"],
        json!({"agent_id":PERSONA_AGENT,"persona":"@example/persona","plan_sent":false})
    );
    assert_eq!(
        store
            .agent_configuration(PERSONA_AGENT)
            .unwrap()
            .unwrap()
            .persona_id,
        "@example/persona"
    );
    let reset = request_op(
        &mut module,
        desktop,
        set,
        json!({"agent_id":PERSONA_AGENT, "persona":null}),
    )
    .await;
    assert_eq!(reset["result"]["plan_sent"], false);
    let installed = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "set-catalog.json",
        set,
        json!({"agent_id":PERSONA_AGENT, "persona":"@example/persona"}),
    )
    .await;
    assert_eq!(installed["result"]["persona"], "@example/persona");
    let row = store.agent_configuration(PERSONA_AGENT).unwrap().unwrap();
    assert_eq!(row.persona_incarnation, Some("41".repeat(16)));
    let seq = store.change_feed().current_seq();
    let choices = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "choices-catalog.json",
        CHOICES_OP,
        params,
    )
    .await;
    let rows = choices["result"]["choices"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [DEFAULT_HEAD_PERSONA, "@example/persona"]
    );
    assert_eq!(
        rows.iter()
            .map(|row| row["current"].as_bool().unwrap())
            .collect::<Vec<_>>(),
        [false, true]
    );
    assert_eq!(rows[0]["default"], true);
    assert!(rows[1].get("default").is_none());
    assert_eq!(rows[1]["description"], "Catalog persona. Second line.");
    assert_eq!(rows[1]["selectable"], true);
    let other = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "choices-without-agent.json",
        CHOICES_OP,
        json!({}),
    )
    .await;
    let rows = other["result"]["choices"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.get("current").is_none()));
    assert_eq!(store.change_feed().current_seq(), seq);

    let refused = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "refused-catalog.json",
        set,
        json!({"agent_id":PERSONA_AGENT,"persona":"@example/base","apply":"now"}),
    )
    .await;
    assert_eq!(refused["code"], "unknown_persona");
    assert_eq!(
        store.agent_configuration(PERSONA_AGENT).unwrap().unwrap(),
        row
    );
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO hire_requests(request_key,params_json,placement,project_id,agent_id,last_completed_step,created_at_ms,updated_at_ms)
         VALUES ('picker-hire','{}','hiree','fixture',?1,'b',1,1)",
        [PERSONA_AGENT],
    )).unwrap();
    let params = json!({"agent_id":PERSONA_AGENT,"persona":"swe-head"});
    let held = request_op(&mut module, desktop, set, params.clone()).await;
    assert_eq!(held["code"], "hire_in_progress");
    store.with_board_write_for_test(|c| {
        c.execute("UPDATE hire_requests SET last_completed_step='c' WHERE request_key='picker-hire'", [])?;
        c.execute("INSERT INTO agent_catalog_hire_fence VALUES (?1,'picker-hire','@example/persona','1.2.3',42)", [PERSONA_AGENT])
    }).unwrap();
    let held_at_release = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "refused-hire-in-progress.json",
        set,
        params,
    )
    .await;
    assert_eq!(held, held_at_release);
    let local_agent = "agent_bbbbbbbb";
    let local_name = "local:persona-notes";
    let local = prefrontal_core_store::local_persona::LocalPersonaBytes::from_package(
        &prefrontal_core_store::local_persona::LocalPersona {
            name: local_name.into(),
            title: "Local Notes".into(),
            summary: "Local notes persona.".into(),
            prompt: "Keep good notes.".into(),
            body: json!({}),
            closure: json!([]),
        },
    )
    .unwrap();
    store
        .import_local_persona_pin_for_test(local_agent, &local)
        .unwrap();
    let local_choices = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "choices-local.json",
        CHOICES_OP,
        json!({"agentId":local_agent}),
    )
    .await;
    let choices = local_choices["result"]["choices"].as_array().unwrap();
    assert_eq!(
        choices.iter().filter(|row| row["current"] == true).count(),
        1
    );
    assert_eq!(choices[2]["id"], local_name);
    assert_eq!(choices[2]["selectable"], true);
    assert_eq!(choices[2]["source"]["digest"], local.digest);
    assert_eq!(
        choices[2]["selector"],
        json!({"package":local_name,"version":local.digest})
    );
    let replacement = request_op(
        &mut module,
        desktop,
        set,
        json!({"agent_id":local_agent, "persona":"@example/persona"}),
    )
    .await;
    assert_eq!(replacement["result"]["persona"], "@example/persona");
    assert!(!store.agent_has_local_persona(local_agent).unwrap());
    assert_eq!(
        store
            .agent_configuration(local_agent)
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        store.agent_configuration(PERSONA_AGENT).unwrap().unwrap(),
        row
    );
    assert_eq!(
        store
            .active_persona_revision(&format!("agent:{PERSONA_AGENT}"))
            .unwrap(),
        Some(catalog_hash)
    );
    assert_eq!(
        store
            .get_agent_row(PERSONA_AGENT)
            .unwrap()
            .unwrap()
            .persona_ref
            .as_deref(),
        None
    );
    const TITLED_CHOICES: [(&str, Option<&str>); 3] = [
        ("@cortexkit/persona-with-title", Some("Catalog choice")),
        ("@cortexkit/persona-without-title", None),
        ("@example/persona-external", Some("Outside choice")),
    ];
    let pins = TITLED_CHOICES.map(|(name, title)| {
        let mut manifest = json!({
            "schema":"ck-package/v1", "name":name, "version":"1.0.0", "kind":"persona",
            "summary":"A persona from the catalog.", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
        });
        if let Some(title) = title {
            manifest["title"] = json!(title);
        }
        prefrontal_core_module::persona_selection_test_support::package_pin(
            &root, manifest, None, "Fixture catalog choice.\n", true,
        )
    });
    let pins = pins
        .into_iter()
        .chain([prefrontal_core_module::persona_selection_test_support::default_persona_pin(&root)])
        .collect::<Vec<_>>();
    picker_catalog.publish(4, &pins).await;
    let choices = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "choices-catalog-titles.json",
        CHOICES_OP,
        json!({}),
    )
    .await;
    let choices = choices["result"]["choices"].as_array().unwrap();
    for (name, title) in TITLED_CHOICES {
        let row = choices
            .iter()
            .find(|row| row["id"] == name)
            .expect("catalog choice");
        assert_eq!(row["title"], title.unwrap_or(name));
        assert!(row["selectable"].as_bool().unwrap());
    }
    private_persona_switch::record(&mut module, desktop, &store, &mut vectors, local_agent).await;
    picker_catalog
        .publish(
            5,
            &[titled_pin("@example/persona", "2.0.0", "Example persona")],
        )
        .await;
    let catalog = capture_persona_op(
        &mut module,
        desktop,
        &mut vectors,
        "details-catalog.json",
        "agent.details",
        details,
    )
    .await;
    assert_eq!(
        catalog["result"]["persona"],
        json!({"id":"@example/persona","title":"Example persona","source":{"kind":"catalog","package":"@example/persona","version":"1.2.3"}})
    );
    module.shutdown().await;
    persona_pending::record(&mut vectors).await;
    pin_vectors(
        "agent-persona-v1",
        vectors,
        std::env::var_os("UPDATE_AGENT_PERSONA_VECTORS").is_some(),
    );
}

#[tokio::test]
async fn agent_open_work_vectors_match_real_handler() {
    use prefrontal_core_module::agent_details::OPEN_WORK_OP;

    let advertised: Vec<_> = served_operations()
        .into_iter()
        .filter(|op| op.name == OPEN_WORK_OP)
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(advertised[0].kind, ManagementOperationKind::Query);

    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    prefrontal_core_store::agent_move::seed_open_work(&handler.state().unwrap().store, "/fixture")
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            944,
            "ckdesk",
            "ckios-details",
        ))
        .await;
    let refused = bind(
        &mut module,
        945,
        "opencode",
        subc_protocol::Principal::Unverified,
    )
    .await;
    let expected_work = json!([
        {"kind":"module_work","id":"refresh","title":"Refresh the index","state":"open"},
        {"kind":"campaign","id":"ct_campaign","title":"Plan the rollout","state":"classify"},
        {"kind":"consult","id":"ct_review","title":"Review the change","state":"classify"},
        {"kind":"sidekick","id":"sk_research","title":"Find the format examples","state":"running"},
        {"kind":"delivery_review","id":"wi_delivered","title":"Write the regression test","state":"delivered_unsettled"},
        {"kind":"worker_question","id":"ask_worker","title":"Which format should I use?","state":"open"},
        {"kind":"worker","id":"bg_running","title":"Update the parser","state":"running"}
    ]);
    let mut vectors = BTreeMap::new();
    for (name, agent) in [
        ("empty", "agent_bbbbbbbb"),
        ("all-kinds", "agent_aaaaaaaa"),
        ("unknown-agent", "agent_cccccccc"),
    ] {
        let params = json!({"agentId":agent});
        let reply = request_op(&mut module, desktop, OPEN_WORK_OP, params.clone()).await;
        match name {
            "empty" => assert_eq!(reply, json!({"result":{"open_work":[],"total":0}})),
            "all-kinds" => assert_eq!(
                reply,
                json!({"result":{"open_work":expected_work,"total":7}})
            ),
            _ => assert_eq!(reply["code"], "agent_not_found"),
        }
        vectors.insert(
            format!("{name}.json"),
            json!({"request":{"method":OPEN_WORK_OP,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply}),
        );
    }
    let denied = request_op(
        &mut module,
        refused,
        OPEN_WORK_OP,
        json!({"agentId":"agent_aaaaaaaa"}),
    )
    .await;
    assert_eq!(denied["code"], "operator_carrier_required");
    module.shutdown().await;
    pin_vectors(
        "agent-open-work-v1",
        vectors,
        std::env::var_os("UPDATE_AGENT_OPEN_WORK_VECTORS").is_some(),
    );
}

#[tokio::test]
async fn work_row_vectors_match_real_handler() {
    use prefrontal_core_module::agent_details::WORK_ROW_OP;
    use prefrontal_core_store::agent_details_fixtures;
    use prefrontal_core_store::runner_session_release::reason;
    use subc_protocol::scope::{ScopeKind, ScopeStamp};

    const HEAD_SCOPE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    let operations = served_operations();
    let advertised: Vec<_> = operations
        .iter()
        .filter(|op| op.name == WORK_ROW_OP)
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(advertised[0].kind, ManagementOperationKind::Query);

    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| manager.set_work_view_clock_for_tests(1_700_000_100_000),
    )
    .await;
    let state = handler.state().unwrap();
    agent_details_fixtures::seed(&state.store).unwrap();
    agent_details_fixtures::seed_executions(&state.store).unwrap();
    agent_details_fixtures::seed_failed(&state.store).unwrap();
    state
        .store
        .work_status_test_insert_head_scope(HEAD_SCOPE, 1, "head-a", "head-a")
        .unwrap();
    state.store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE manager_task SET task_state='completed',status_snapshot='completed',completed_at=210 WHERE background_task_id='bg_native'", [])?;
        conn.execute("UPDATE work_items SET status='done',completed_at=210 WHERE id='wi_bg_native'", [])?;
        // A campaign slice whose launcher differs from its campaign owner: the
        // consult is called from head-b while the slice worker is launched
        // from head-a, so the row must name the campaign's owner.
        conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES('ct_slice_demo','spec','primary','head-b','/fixture',?1,'{}','dispatch',0,-1,210,210,'/fixture','project_fixture',0)", rusqlite::params![serde_json::json!({"prompt":"draft: /fixture/slice-demo.md"}).to_string()])?;
        conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,campaign_id,campaign_role) VALUES('wi_slice_demo','task','Demo slice','Demo slice','open','head-b',210,210,'ct_slice_demo','s1')", [])?;
        conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at) VALUES('bg_slice_demo','head-a','session-bg_slice_demo','bg_slice_demo','opencode','running','running',210,210,210)", [])?;
        conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_slice_demo','wi_slice_demo','bg_slice_demo',210,'/fixture')", [])?;
        Ok(())
    }).unwrap();
    let module_placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
        "thalamus-harness",
        Some("opencode"),
    );
    // A module's sidekick has no delegating agent; the row omits ownerAgentId.
    state
        .store
        .record_module_sidekick_request(
            "sk_module_row",
            prefrontal_core_store::agent_details::ModuleSidekickCaller {
                module_id: "fixture-module",
                session: "module-session",
                placement: &module_placement,
                project_id: None,
            },
            "Module request",
            None,
            "[]",
            220,
        )
        .unwrap();

    const SIDEKICK_ID: &str = "sk_release_demo";
    const ROOT: &str = "/fixture/repo";
    let task_text = "Map the execution history from the app request to the store query. Follow the stored task positions through lane creation and retries, noting which runner session fields remain stable as a request moves through its work items. Then trace the session release pass and show where it records accepted releases, including any branch that keeps a session while a run is still active.";
    state
        .store
        .record_agent_sidekick_request(
            SIDEKICK_ID,
            "agent_aaaaaaaa",
            "Trace delegated execution history.",
            Some("Execution history and release"),
            &json!([
                {"map":task_text},
                {"explore":"Find tests for the paged work list."},
                {"review":"staged"}
            ])
            .to_string(),
            525,
        )
        .unwrap();
    for (task, session, model_json, resume_model) in [
        (
            1,
            "sidekick-map-first",
            r#"{"routeKey":"fixture/mapper/high","route":{"provider":"fixture","model":"mapper","variant":"high"}}"#,
            Value::Null,
        ),
        (
            1,
            "sidekick-map-retry",
            r#"{"routeKey":"retry-provider/team/mapper/low"}"#,
            json!({"provider":"retry-provider","model":"team/mapper","variant":"low"}),
        ),
        (
            2,
            "sidekick-explore-list",
            r#"{"routeKey":"fixture/namespace/explorer"}"#,
            Value::Null,
        ),
        (
            3,
            "sidekick-review-staged",
            r#"{"routeKey":"fixture/reviewer","route":{"provider":"fixture","model":"reviewer"}}"#,
            Value::Null,
        ),
    ] {
        state
            .store
            .bind_agent_sidekick_task_session(SIDEKICK_ID, task, session, model_json)
            .unwrap();
        state
            .store
            .save_sidekick_lane_journal(
                SIDEKICK_ID,
                session,
                &json!({"root":ROOT,"route":{"model":resume_model}}).to_string(),
                false,
            )
            .unwrap();
        state
            .store
            .record_agent_work_session(&format!("alfonso:{session}"), 525)
            .unwrap();
        state
            .store
            .record_runner_session_release(ROOT, session, reason::REQUEST_FINISHED, 700)
            .unwrap();
    }
    state
        .store
        .finish_agent_sidekick_work(SIDEKICK_ID, "answered", 700)
        .unwrap();
    assert!(state
        .store
        .finish_runner_session_release(ROOT, "sidekick-map-first", "deleted", 800)
        .unwrap());

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            940,
            "ckdesk",
            "ckios-details",
        ))
        .await;
    let phone = bind(
        &mut module,
        941,
        "fed-phone:details",
        subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        },
    )
    .await;
    let other = bind(
        &mut module,
        942,
        "opencode",
        subc_protocol::Principal::Unverified,
    )
    .await;
    let head = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(943, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("opencode", "head-a"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_scope(ScopeStamp::new(
                subc_protocol::Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                HEAD_SCOPE.to_owned(),
                1,
                ScopeKind::Head,
            )),
        )
        .await;
    let refused = request_op(&mut module, head, WORK_ROW_OP, json!({"id":"wi_bg_native"})).await;
    assert_eq!(refused["code"], "carrier_op_not_permitted");
    let page = request(
        &mut module,
        desktop,
        json!({"agentId":"agent_aaaaaaaa","limit":1}),
    )
    .await;
    assert!(page["result"]["workCursor"].is_string());
    for section in ["work", "running", "paused", "parents"] {
        assert!(page["result"][section]
            .as_array()
            .into_iter()
            .flatten()
            .all(|row| row["id"] != "wi_bg_native"));
    }
    let full = request(&mut module, desktop, json!({"agentId":"agent_aaaaaaaa"})).await;
    let rows = full["result"]["work"].as_array().unwrap();
    let listed = |id: &str| rows.iter().find(|row| row["id"] == id).unwrap();
    assert_eq!(
        listed("wi_bg_native")["executions"][0]["rawSession"],
        "session-bg_native"
    );
    assert_eq!(
        listed("wi_bg_native")["executions"][0]["executionId"],
        "bg_native"
    );
    let earlier_attempt = request_op(
        &mut module,
        desktop,
        WORK_ROW_OP,
        json!({"id":"bg_broca_first"}),
    )
    .await;
    let mut expected_broca = listed("wi_bg_broca").clone();
    expected_broca["ownerAgentId"] = earlier_attempt["result"]["ownerAgentId"].clone();
    assert_eq!(earlier_attempt["result"], expected_broca);
    assert_eq!(earlier_attempt["result"]["ownerAgentId"], "agent_aaaaaaaa");

    let mut vectors = BTreeMap::new();
    for (name, id, row_id, handle, principal, harness) in [
        (
            "worker-by-item",
            "wi_bg_native",
            Some("wi_bg_native"),
            desktop,
            "direct",
            "ckdesk",
        ),
        (
            "worker-by-execution",
            "bg_native",
            Some("wi_bg_native"),
            desktop,
            "direct",
            "ckdesk",
        ),
        (
            "sidekick-by-request",
            "sk_research",
            Some("sk_research"),
            desktop,
            "direct",
            "ckdesk",
        ),
        (
            "sidekick-task-retries",
            SIDEKICK_ID,
            Some(SIDEKICK_ID),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        (
            "athena-consult",
            "ct_athena",
            Some("ct_athena"),
            phone,
            "reserved:callosum",
            "fed-phone:details",
        ),
        ("not-found", "wi_missing", None, desktop, "direct", "ckdesk"),
        (
            "refused-non-operator",
            "wi_bg_native",
            None,
            other,
            "unverified",
            "opencode",
        ),
    ] {
        let params = json!({"id":id});
        let reply = request_op(&mut module, handle, WORK_ROW_OP, params.clone()).await;
        if let Some(row_id) = row_id {
            // The listed page rows stay as they are; only work.row carries the
            // delegating agent, so expect exactly that one extra field.
            let mut expected = listed(row_id).clone();
            expected["ownerAgentId"] = reply["result"]["ownerAgentId"].clone();
            assert_eq!(reply["result"], expected, "{name}");
            assert_eq!(reply["result"]["ownerAgentId"], "agent_aaaaaaaa", "{name}");
        } else {
            assert_eq!(
                reply["code"],
                if name == "not-found" {
                    "not_found"
                } else {
                    "operator_carrier_required"
                },
                "{name}"
            );
        }
        if id == SIDEKICK_ID {
            let executions = reply["result"]["executions"].as_array().unwrap();
            assert_eq!(
                executions
                    .iter()
                    .map(|execution| &execution["route"])
                    .collect::<Vec<_>>(),
                vec![
                    &json!({"provider":"fixture","model":"mapper","variant":"high"}),
                    &json!({"provider":"retry-provider","model":"team/mapper","variant":"low"}),
                    &json!({"provider":"fixture","model":"namespace/explorer"}),
                    &json!({"provider":"fixture","model":"reviewer"}),
                ]
            );
            assert_eq!(
                executions
                    .iter()
                    .map(|e| e["task"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                [1, 1, 2, 3]
            );
            assert_eq!(executions[0]["released"], true);
            assert!(executions[1].get("released").is_none());
            let label = executions[0]["label"].as_str().unwrap();
            assert_eq!(label.chars().count(), 300);
            assert!(label.ends_with('…'));
            assert_eq!(executions[1]["label"], label);
        }
        vectors.insert(format!("{name}.json"), json!({"request":{"method":WORK_ROW_OP,"params":params},"route":{"principal":principal,"harness":harness},"reply":reply}));
    }
    for (name, id, says_why) in [
        ("worker-failed", "wi_bg_f_refused", true),
        ("worker-failed-no-detail", "wi_bg_f_silent", true),
        ("worker-delivered", "wi_bg_f_delivered", false),
    ] {
        let params = json!({"id":id});
        let reply = request_op(&mut module, desktop, WORK_ROW_OP, params.clone()).await;
        assert_eq!(reply["result"]["failure"].is_string(), says_why, "{name}");
        vectors.insert(format!("{name}.json"), json!({"request":{"method":WORK_ROW_OP,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply}));
    }
    vectors.insert(
        "worker-failed-effort-unavailable.json".into(),
        runner_failure::capture(&state.manager, &state.store, &mut module, desktop).await,
    );
    // Routing chose no model because of the project's own list of providers.
    for (name, recorded) in [
        (
            "worker-failed-project-provider-not-allowed",
            include_str!("../../../test-vectors/route-project-providers-v1/select-blocked.json"),
        ),
        (
            "worker-failed-project-provider-rule-unusable",
            include_str!("../../../test-vectors/route-project-providers-v1/select-unusable.json"),
        ),
    ] {
        let recorded: Value = serde_json::from_str(recorded).unwrap();
        let refusal = serde_json::from_value(recorded["refusal"].clone()).unwrap();
        let error = prefrontal_core_module::routing_cooldown::v1_select_refusal_error(&refusal);
        state.store.with_board_write_for_test(|conn| {
            conn.execute("UPDATE manager_task SET terminal_reason='routing_launch_refused',last_error=?1 WHERE background_task_id='bg_f_refused'", [&error])?;
            Ok(())
        }).unwrap();
        let params = json!({"id":"wi_bg_f_refused"});
        let reply = request_op(&mut module, desktop, WORK_ROW_OP, params.clone()).await;
        let causes = reply["result"]["causes"].as_array().unwrap();
        assert_eq!(causes[0]["code"], "no_model_available");
        assert_eq!(
            causes[1]["code"],
            recorded["refusal"]["detail"]["causes"][0]["code"]
        );
        assert_eq!(causes[1]["module"], "striatum");
        vectors.insert(format!("{name}.json"), json!({"request":{"method":WORK_ROW_OP,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply}));
    }
    // A campaign slice names its campaign's owner, not the slice's launcher.
    let params = json!({"id":"wi_slice_demo"});
    let reply = request_op(&mut module, desktop, WORK_ROW_OP, params.clone()).await;
    assert_eq!(reply["result"]["id"], "wi_slice_demo");
    assert_eq!(reply["result"]["kind"], "mason");
    assert_eq!(reply["result"]["ownerAgentId"], "agent_bbbbbbbb");
    vectors.insert("campaign-slice-by-item.json".into(), json!({"request":{"method":WORK_ROW_OP,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply}));
    // A module's sidekick has no delegating agent; the field is omitted.
    let params = json!({"id":"sk_module_row"});
    let reply = request_op(&mut module, desktop, WORK_ROW_OP, params.clone()).await;
    assert_eq!(reply["result"]["id"], "sk_module_row");
    assert!(reply["result"].get("ownerAgentId").is_none());
    vectors.insert("module-sidekick-no-agent.json".into(), json!({"request":{"method":WORK_ROW_OP,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply}));
    for (name, card) in [
        ("spend-limit-with-card", true),
        ("spend-limit-no-card", false),
    ] {
        let detail = seed_spend_limit_status(&state.manager, &state.store, card);
        let params = json!({"id":"wi_bg_broca"});
        let reply = request_op(&mut module, desktop, WORK_ROW_OP, params.clone()).await;
        assert_eq!(reply["result"]["runState"]["state"], "paused");
        assert_eq!(reply["result"]["spendLimit"], detail);
        vectors.insert(format!("{name}.json"), json!({"request":{"method":WORK_ROW_OP,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply}));
    }
    module.shutdown().await;
    pin_vectors(
        "work-row-v1",
        vectors,
        std::env::var_os("UPDATE_WORK_ROW_VECTORS").is_some(),
    );
}

#[tokio::test]
async fn work_row_serves_paired_phones_and_refuses_unattested_phone_claims() {
    use prefrontal_core_module::agent_details::{OP, WORK_ROW_OP};

    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let callosum = || subc_protocol::Principal::Reserved {
        module_id: "callosum".into(),
    };
    let phone = bind(&mut module, 960, "fed-phone:details", callosum()).await;
    let paired_desktop = bind(&mut module, 961, "fed-app:details", callosum()).await;
    let local_desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            962,
            "ckdesk",
            "ckios-details",
        ))
        .await;

    let phone_details = request(&mut module, phone, json!({"agentId":"agent_aaaaaaaa"})).await;
    let omitted_details = request(
        &mut module,
        phone,
        json!({"agentId":"agent_aaaaaaaa","omit":["prompt"]}),
    )
    .await;
    assert!(omitted_details["result"]["work"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("prompt").is_none()));
    for id in ["wi_bg_native", "sk_research"] {
        let params = json!({"id":id});
        let phone_reply = request_op(&mut module, phone, WORK_ROW_OP, params.clone()).await;
        let paired_desktop_reply =
            request_op(&mut module, paired_desktop, WORK_ROW_OP, params.clone()).await;
        let local_desktop_reply =
            request_op(&mut module, local_desktop, WORK_ROW_OP, params.clone()).await;
        assert_eq!(phone_reply, paired_desktop_reply, "{id}");
        assert_eq!(phone_reply, local_desktop_reply, "{id}");
        assert!(
            phone_reply["result"]["prompt"].is_string(),
            "{id}: {phone_reply}"
        );

        // The phone already receives this prompt from agent.details without omit.
        let listed = phone_details["result"]["work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .unwrap();
        assert_eq!(phone_reply["result"]["prompt"], listed["prompt"], "{id}");
    }

    for (serial, harness, principal) in [
        (963, "fed-phone:spoof", subc_protocol::Principal::Direct),
        (964, "fed-phone:", callosum()),
        (
            965,
            "fed-phone:other",
            subc_protocol::Principal::Reserved {
                module_id: "plexus".into(),
            },
        ),
        (
            966,
            "fed-phone:unverified",
            subc_protocol::Principal::Unverified,
        ),
        (967, "fed-sim:phone", callosum()),
    ] {
        let route = bind(&mut module, serial, harness, principal).await;
        for method in [WORK_ROW_OP, OP] {
            let params = if method == WORK_ROW_OP {
                json!({"id":"wi_bg_native"})
            } else {
                json!({"agentId":"agent_aaaaaaaa"})
            };
            let reply = request_op(&mut module, route, method, params).await;
            assert_eq!(
                reply["code"], "operator_carrier_required",
                "{method} {harness}: {reply}"
            );
        }
    }
    module.shutdown().await;
}

fn seed_spend_limit_status(
    manager: &ManagerRuntime,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    card: bool,
) -> Value {
    use prefrontal_core::manager::ManagerTaskStore;
    let task_id = "bg_broca";
    prefrontal_core_store::agent_details_fixtures::seed_run_state(store, task_id, "running", 750)
        .unwrap();
    let task = store.get_task(task_id).unwrap().unwrap();
    let sample: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    let mut status = sample["status"].clone();
    if !card {
        status["spend_limit"]
            .as_object_mut()
            .unwrap()
            .remove("card_id");
    }
    status["run_id"] = json!("activity-live");
    let detail = status["spend_limit"].clone();
    let snapshot = prefrontal_base::llm_runner_consumer::status_snapshot_from_envelope(
        serde_json::from_value(status).unwrap(),
    );
    manager.remember_broca_status(&task, &snapshot, 750);
    detail
}

/// The desktop shows the word for a spec campaign, not a renamed one: a
/// running and a paused spec campaign row both read `spec_campaign` in
/// `agent.details`, and a campaign slice's `parent.kind` does too in
/// `work.row`. The paused rename used to report the paused row (and its
/// counts) as `campaign` while every pinned sample said `spec_campaign`.
#[tokio::test]
async fn agent_details_and_work_row_send_spec_campaign_wording() {
    use prefrontal_core_module::agent_details::WORK_ROW_OP;

    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| {
            manager.set_work_view_clock_for_tests(1_700_000_100_000);
        },
    )
    .await;
    let state = handler.state().unwrap();
    prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
    prefrontal_core_store::agent_details_fixtures::seed_executions(&state.store).unwrap();
    // A campaign slice whose parent is the spec campaign, mirroring the
    // pinned `work.row` sample: the slice reads as mason with a
    // `spec_campaign` parent.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES('ct_slice_demo','spec','primary','head-b','/fixture',?1,'{}','dispatch',0,-1,210,210,'/fixture','project_fixture',0)", rusqlite::params![serde_json::json!({"prompt":"draft: /fixture/slice-demo.md"}).to_string()])?;
            conn.execute("INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,campaign_id,campaign_role) VALUES('wi_slice_demo','task','Demo slice','Demo slice','open','head-b',210,210,'ct_slice_demo','s1')", [])?;
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at) VALUES('bg_slice_demo','head-a','session-bg_slice_demo','bg_slice_demo','opencode','running','running',210,210,210)", [])?;
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES('x_slice_demo','wi_slice_demo','bg_slice_demo',210,'/fixture')", [])?;
            Ok(())
        })
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(
        &mut module,
        950,
        "fed-phone:details",
        subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        },
    )
    .await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            951,
            "ckdesk",
            "ckios-details",
        ))
        .await;
    // The running spec campaign reads the sample word.
    let reply = request(&mut module, phone, json!({"agentId":"agent_aaaaaaaa"})).await;
    let running = reply["result"]["running"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "ct_spec")
        .unwrap();
    assert_eq!(running["kind"], "spec_campaign");
    // Pausing keeps the word in the row, the history, and the counts.
    assert!(state
        .store
        .record_consult_pause(
            "ct_spec",
            "pause-ct_spec",
            "head-a",
            "Waiting for the routing fix",
            700
        )
        .unwrap());
    let reply = request(&mut module, phone, json!({"agentId":"agent_aaaaaaaa"})).await;
    let paused = reply["result"]["paused"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "ct_spec")
        .unwrap();
    assert_eq!(paused["kind"], "spec_campaign");
    assert_eq!(paused["status"], "paused");
    assert_eq!(reply["result"]["pausedCounts"], json!({"spec_campaign": 1}));
    let history = reply["result"]["work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "ct_spec")
        .unwrap();
    assert_eq!(history["kind"], "spec_campaign");
    // The slice's parent names the spec campaign with the same word.
    let reply = request_op(
        &mut module,
        desktop,
        WORK_ROW_OP,
        json!({"id":"wi_slice_demo"}),
    )
    .await;
    assert_eq!(reply["result"]["kind"], "mason");
    assert_eq!(reply["result"]["parent"]["kind"], "spec_campaign");
    module.shutdown().await;
}

fn seed_runner_harness_head(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &str,
    runner: &str,
    harness: &str,
) {
    let machine = store.ensure_local_machine_binding().unwrap();
    let session = format!("ses_{agent}");
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                 VALUES(?1,?1,'runner-harness','head',?1,?2,?3,?4,0,'live',1,1)",
                rusqlite::params![agent, machine.machine_id, harness, json!({"session":session}).to_string()],
            )
        })
        .unwrap();
    store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: agent.into(),
                runner_module: runner.into(),
                harness: harness.into(),
                native_session: session,
                project_root: "/fixture".into(),
                model: json!({"provider":"anthropic","model":"claude-opus-5-5"}),
                plan: json!({}),
                plan_identity: "runner-harness-plan".into(),
                host_started_at_ms: Some(1),
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    store
        .mark_runner_head_adopted(agent, "runner-harness-plan", 2)
        .unwrap();
}

#[tokio::test]
async fn agent_details_runner_harness_vectors_match_real_handler() {
    use sha2::{Digest, Sha256};

    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| manager.set_work_view_clock_for_tests(1_000),
    )
    .await;
    let store = &handler.state().unwrap().store;
    seed_runner_harness_head(store, "agent_11111111", "broca", "broca");
    seed_runner_harness_head(store, "agent_22222222", "thalamus-harness", "opencode2");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-details-runner-harness-v1");
    let catalog_bytes = std::fs::read(root.join("catalog-entry-roles.json")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&catalog_bytes)),
        "94a11a0167ffa370e32537473123f6a0760e1be78542c968ff72831b0ac83056"
    );
    let thalamus: Value = serde_json::from_slice(&catalog_bytes).unwrap();
    let catalog = json!({"modules":[
        thalamus,
        {"module_id":"broca","role_declarations":{"routing/v1":{"runner":{
            "starts_sessions":true
        }}}}
    ]});
    let connection_file = &handler.inner.connection_file_path;
    let (server, catalog_reads) =
        runner_harness_catalog_daemon(connection_file, vec![Ok(catalog)]).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(
        &mut module,
        940,
        "fed-phone:details",
        subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        },
    )
    .await;
    let mut vectors = BTreeMap::new();
    for (name, agent, runner, harness) in [
        ("broca-head", "agent_11111111", "broca", None),
        (
            "opencode2-head",
            "agent_22222222",
            "thalamus-harness",
            Some("opencode2"),
        ),
    ] {
        let params = json!({"agentId":agent});
        let reply = request(&mut module, phone, params.clone()).await;
        assert_eq!(reply["result"]["runnerModule"], runner);
        assert_eq!(
            reply["result"].get("runnerHarness").and_then(Value::as_str),
            harness
        );
        assert_eq!(
            reply["result"]["runnerHeadModel"]["model"],
            "claude-opus-5-5"
        );
        vectors.insert(
            format!("{name}.json"),
            json!({
                "request":{"method":"agent.details","params":params},
                "route":{"principal":"reserved:callosum","harness":"fed-phone:details"},
                "reply":without_persona(reply)
            }),
        );
    }
    assert_eq!(catalog_reads.load(std::sync::atomic::Ordering::Relaxed), 1);
    server.await.unwrap();
    std::fs::remove_file(connection_file).unwrap();
    handler
        .state()
        .unwrap()
        .manager
        .set_work_view_clock_for_tests(601_001);
    let unavailable = request(&mut module, phone, json!({"agentId":"agent_22222222"})).await;
    let mut expected = vectors["opencode2-head.json"]["reply"].clone();
    expected["result"]
        .as_object_mut()
        .unwrap()
        .remove("runnerHarness");
    assert_eq!(without_persona(unavailable), expected);
    module.shutdown().await;

    let mut files: BTreeMap<String, Vec<u8>> = vectors
        .into_iter()
        .map(|(name, value)| {
            (
                name,
                format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes(),
            )
        })
        .collect();
    files.insert("catalog-entry-roles.json".into(), catalog_bytes);
    let update = std::env::var_os("UPDATE_AGENT_DETAILS_RUNNER_HARNESS_VECTORS").is_some();
    let mut sums = String::new();
    for (name, bytes) in files {
        if update && std::fs::read(root.join(&name)).ok().as_deref() != Some(bytes.as_slice()) {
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

pub(super) async fn runner_harness_catalog_daemon(
    connection_file: &Path,
    replies: Vec<Result<Value, Value>>,
) -> (
    tokio::task::JoinHandle<()>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use subc_transport::{authenticate_server, read_frame, write_frame};

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    std::fs::write(connection_file, serde_json::to_vec(&json!({
        "schema":1,
        "endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
        "key":vec![7u8; 32], "daemon_id":vec![0u8; 16], "pid":std::process::id(), "daemon_ver":"0.46.0"
    })).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(connection_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let catalog_reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&catalog_reads);
    let server = tokio::spawn(async move {
        let mut replies = replies.into_iter();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut stream,
                &[7; 32],
                &[0; 16],
                "test",
                Duration::from_secs(2),
            )
            .await
            .unwrap();
            while let Some(request) = read_frame(&mut stream).await.unwrap() {
                let operation = serde_json::from_slice::<Value>(&request.body).unwrap();
                if operation["op"] == "server.describe" {
                    let refusal = subc_protocol::Frame::build_with_version(
                        request.header.ver,
                        subc_protocol::FrameType::Error,
                        request.header.flags,
                        0,
                        0,
                        request.header.corr,
                        br#"{"code":"unknown_op","message":"unknown operation: server.describe"}"#
                            .to_vec(),
                    )
                    .unwrap();
                    write_frame(&mut stream, &refusal).await.unwrap();
                    continue;
                }
                assert_eq!(operation["op"], "catalog.list");
                counted.fetch_add(1, Ordering::Relaxed);
                let (kind, body) = match replies.next().expect("unexpected catalog read") {
                    Ok(mut body) => {
                        body["op"] = json!("catalog.list");
                        body["generation"] = json!(1);
                        body["subc_ops"] = json!(["catalog.list"]);
                        // Complete catalog sample projections into valid daemon wire entries.
                        for module in body["modules"].as_array_mut().unwrap() {
                            module
                                .as_object_mut()
                                .unwrap()
                                .entry("roles")
                                .or_insert_with(|| json!([]));
                            module
                                .as_object_mut()
                                .unwrap()
                                .entry("control_ops")
                                .or_insert_with(|| json!([]));
                        }
                        (subc_protocol::FrameType::Response, body)
                    }
                    Err(body) => (subc_protocol::FrameType::Error, body),
                };
                let response = subc_protocol::Frame::build(
                    kind,
                    subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false),
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    serde_json::to_vec(&body).unwrap(),
                )
                .unwrap();
                write_frame(&mut stream, &response).await.unwrap();
                if replies.len() == 0 {
                    return;
                }
            }
        }
    });
    (server, catalog_reads)
}

#[tokio::test]
async fn agent_details_runner_harness_catalog_cache_refreshes_and_bounds_stale_fallback() {
    use std::sync::atomic::Ordering;

    let (handler, _) = super::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| manager.set_work_view_clock_for_tests(1_000),
    )
    .await;
    let state = handler.state().unwrap();
    seed_runner_harness_head(
        &state.store,
        "agent_22222222",
        "thalamus-harness",
        "opencode2",
    );
    let thalamus: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/agent-details-runner-harness-v1/catalog-entry-roles.json"
    ))
    .unwrap();
    let catalog = json!({"modules":[thalamus]});
    let error = json!({"code":"catalog_unavailable","message":"daemon catalog unavailable"});
    let (server, catalog_reads) = runner_harness_catalog_daemon(
        &handler.inner.connection_file_path,
        vec![
            Ok(catalog.clone()),
            Ok(catalog),
            Err(error.clone()),
            Err(error),
        ],
    )
    .await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(
        &mut module,
        941,
        "fed-phone:details",
        subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        },
    )
    .await;
    for (now, harness, reads) in [
        (1_000, Some("opencode2"), 1),
        (60_999, Some("opencode2"), 1),
        (61_000, Some("opencode2"), 2),
        (121_000, Some("opencode2"), 3),
        (661_001, None, 4),
    ] {
        state.manager.set_work_view_clock_for_tests(now);
        let reply = request(&mut module, phone, json!({"agentId":"agent_22222222"})).await;
        assert_eq!(
            reply["result"].get("runnerHarness").and_then(Value::as_str),
            harness,
            "at {now} ms: {reply}"
        );
        assert_eq!(reply["result"]["runnerModule"], "thalamus-harness");
        assert_eq!(catalog_reads.load(Ordering::Relaxed), reads, "at {now} ms");
    }
    server.await.unwrap();
    module.shutdown().await;
}
