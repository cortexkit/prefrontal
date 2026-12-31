use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};

use super::*;

async fn fetch(
    rig: &mut Rig,
    channel: u16,
    binding: &RunnerHeadBinding,
    agent: &str,
    arguments: &Value,
) -> (RouteHandle, FrameType, Value) {
    let row = rig
        .state
        .store
        .session_scope_for_agent(AGENT)
        .unwrap()
        .unwrap();
    let stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: PREFRONTAL_MODULE_ID.into(),
        },
        row.scope_ref,
        row.scope_epoch,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())))
    .with_owner_authorized(true)
    .with_workdir(Some(binding.project_root.clone()));
    let route = rig
        .module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ToolProvider {
                    module_id: PREFRONTAL_MODULE_ID.into(),
                },
                BindIdentity::new(
                    prefrontal_core_module::llm_runner_consumer::tool_route_harness(
                        &binding.harness,
                    ),
                    &binding.native_session,
                ),
            )
            .with_principal(Principal::Reserved {
                module_id: binding.runner_module.clone(),
            })
            .with_scope(stamp),
        )
        .await;
    let corr = rig
        .module
        .send_request(
            route,
            serde_json::to_vec(&json!({"name":"tool.catalog", "arguments":arguments})).unwrap(),
        )
        .await;
    let reply = tokio::time::timeout(LIMIT, rig.module.read_reply(route, corr))
        .await
        .expect("runner_head catalog did not reply");
    (
        route,
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}

#[tokio::test]
async fn staged_broca_can_fetch_runner_head_catalog_and_system_text_before_cutover() {
    use prefrontal_base::{
        fetch_plan::head_tool_groups::HIRE, persona::catalog::loader::DEFAULT_HEAD_PERSONA,
    };
    use prefrontal_core_module::persona_selection_test_support::package_pin;

    let mut rig = Rig::with_persona("opencode2", false, |root| {
        package_pin(root, json!({
            "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "version":"1.0.0",
            "kind":"persona", "summary":"Fixture persona", "license":"MIT",
            "source":"https://example.test/personas", "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"PROMPT.md","skills":[],"flows":[],
                "capabilities":[{"capability":HIRE,"need":"mandatory"}]}
        }), None, "Fixture persona.", true)
    }).await;
    let release_check = rig.owners.hold_next_check();
    let id = rig.drive_legacy_copy(BROCA);
    rig.wait("destination was not staged before move.check", || {
        rig.owners
            .calls()
            .iter()
            .any(|call| call.method == "move.check")
    })
    .await;
    let row = rig.row(&id);
    let source = row.source;
    let destination = row.destination.unwrap();
    assert!(destination.plan_identity.is_empty());
    assert_eq!(
        rig.state.store.runner_head_binding(AGENT).unwrap(),
        Some(source.clone())
    );

    let catalog = json!({"preset":"runner_head", "params":{}});
    let (_, kind, reply) = fetch(&mut rig, 198, &destination, AGENT, &catalog).await;
    assert_eq!(kind, FrameType::Response, "destination compose: {reply}");
    assert!(
        reply["tools"]
            .as_array()
            .is_some_and(|tools| !tools.is_empty()),
        "{reply}"
    );

    release_check.send(()).unwrap();
    rig.wait("first send did not reach source release", || {
        rig.owners
            .switch_calls()
            .iter()
            .any(|call| call.owner == THALAMUS && call.method == "session.release")
    })
    .await;
    assert!(rig.held());
    let destination = rig.row(&id).destination.unwrap();
    let plan = &destination.plan;
    let core_item = |list: &str| {
        plan[list]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == PREFRONTAL_MODULE_ID)
            .unwrap()
    };
    let tools = core_item("tool_items");
    let text = core_item("system_text_items");
    assert_eq!(tools["preset"], "runner_head");
    let request = json!({
        "preset":tools["preset"], "params":tools["params"],
        "system_text":{"preset":text["preset"], "params":text["params"]},
        "composition": plan["composition"],
    });
    let (handle, kind, reply) = fetch(&mut rig, 199, &destination, AGENT, &request).await;
    assert_eq!(
        kind,
        FrameType::Response,
        "destination first-send plan: {reply}"
    );
    assert!(
        reply["system_text"]["text"]
            .as_str()
            .is_some_and(|text| !text.is_empty()),
        "{reply}"
    );

    let route = rig.state.dispatch_route(&handle).1.unwrap();
    assert_eq!(
        crate::runner_head_admission::route_runner_head(&rig.state, &route).unwrap(),
        Some((&destination).into()),
        "a different runner's staged destination is routed before the switch commits"
    );
    let operation = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == PREFRONTAL_MODULE_ID)
        .unwrap()["tools"][0]["name"]
        .as_str()
        .expect("the destination plan includes a core tool");
    let grant = |operation| {
        crate::runner_head_admission::check_runner_head_grant(&rig.state, &route, operation)
            .unwrap()
            .unwrap()
    };
    assert!(
        grant(operation).is_ok(),
        "the staged plan grants {operation}"
    );
    assert!(grant("not_in_the_plan").is_err());

    let mut unrelated_runner = destination.clone();
    unrelated_runner.runner_module = "aft".into();
    for (channel, binding, agent) in [
        (200, &destination, "agent_other"),
        (201, &unrelated_runner, AGENT),
    ] {
        let (_, kind, reply) = fetch(&mut rig, channel, binding, agent, &catalog).await;
        assert_eq!(kind, FrameType::Error, "{reply}");
    }
    let (_, kind, reply) = fetch(&mut rig, 202, &source, AGENT, &catalog).await;
    assert_eq!(kind, FrameType::Response, "source before commit: {reply}");

    rig.owners.settle_release.notify_one();
    rig.done(&id).await;
    let (_, kind, reply) = fetch(&mut rig, 203, &destination, AGENT, &request).await;
    assert_eq!(
        kind,
        FrameType::Response,
        "destination after commit: {reply}"
    );
    let (_, kind, reply) = fetch(&mut rig, 204, &source, AGENT, &catalog).await;
    assert_eq!(kind, FrameType::Error, "source after commit: {reply}");
    rig.close().await;
}

#[tokio::test]
async fn same_runner_keeps_its_stored_binding_and_plan_before_cutover() {
    let mut rig = Rig::new("opencode2", false).await;
    let operation = "source_tool";
    let source_plan = json!({"composition":{"providers":[{
        "provider": PREFRONTAL_MODULE_ID,
        "tools": [{"name": operation}],
    }]}});
    rig.state
        .store
        .with_board_write_for_test(|connection| {
            connection.execute(
                "UPDATE runner_head_binding SET plan_json=?1 WHERE agent_id=?2",
                rusqlite::params![source_plan.to_string(), AGENT],
            )
        })
        .unwrap();
    let release_check = rig.owners.hold_next_check();
    let id = rig.drive_legacy_copy("claude-code");
    rig.wait("same-runner destination was not staged", || {
        rig.row(&id).scope_staged
    })
    .await;
    let row = rig.row(&id);
    assert_eq!(
        row.destination.unwrap().runner_module,
        row.source.runner_module
    );

    let catalog = json!({"preset":"runner_head", "params":{}});
    let (handle, kind, reply) = fetch(&mut rig, 198, &row.source, AGENT, &catalog).await;
    assert_eq!(
        kind,
        FrameType::Response,
        "source during same-runner switch: {reply}"
    );
    let route = rig.state.dispatch_route(&handle).1.unwrap();
    assert_eq!(
        crate::runner_head_admission::route_runner_head_binding(&rig.state, &route).unwrap(),
        Some(row.source.clone()),
    );
    assert_eq!(
        crate::runner_head_admission::route_runner_head(&rig.state, &route).unwrap(),
        Some((&row.source).into()),
    );
    assert!(matches!(
        crate::runner_head_admission::check_runner_head_grant(&rig.state, &route, operation),
        Ok(Some(Ok(()))),
    ));

    release_check.send(()).unwrap();
    rig.done(&id).await;
    rig.close().await;
}
