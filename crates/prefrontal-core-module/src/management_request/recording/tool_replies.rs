use super::*;

#[tokio::test]
async fn every_core_tool_operation_reply() {
    let (handler, worker, _) = bind_identity_tests::worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let (_, head) = state.dispatch_route(&RouteHandle::detached(91, 1));
    let head = head.expect("registered parent route of the fixture worker");
    let root = head.route_origin_path.to_str().unwrap();
    let settings = state.manager.core_config_files();
    settings.publish(fixtures::view(Some(json!({})), None));
    settings.bind_project(&head.route_origin_path, "pj-caller");

    // Include the operations used by the work and Athena tools, from both
    // routes, even when a tool normally supplies more than an empty body.
    let mut recording = String::new();
    for method in [
        "ask.get_active_for_task",
        "ask.persist_answer",
        "ask.prompt_campaign",
        "athena.cancel",
        "athena.cancel_view",
        "athena.consult",
        "athena.get_consult",
        "athena.pause",
        "athena.render_view",
        "athena.resume",
        "gather.cancel",
        "gather.wait_status",
        "manager.adopt_operator_launch",
        "manager.cancel",
        "manager.discard",
        "manager.get_task",
        "manager.launch",
        "manager.list_tasks_for_parent",
        "manager.pause",
        "manager.prompt",
        "manager.resume",
        "manager.retry_queued_launch",
        "work.campaign_view",
        "work.cancel_campaign_item",
        "work.create",
        "work.executions",
        "work.get",
        "work.integrate",
        "work.list_scoped",
        "work.rearm_slice",
        "work.render_prompt",
        "work.render_scoped_list",
        "work.render_show",
        "work.render_value",
        "work.render_wait",
        "work.rescore",
        "work.resolve_alias",
        "work.restamp",
        "work.set_status",
        "work.settle",
        "work.show_composite",
        "work.stamp_merged",
        "work.unblock",
        prefrontal_core_module::work_score_report::OP,
    ] {
        for (role, route) in [("head", &head), ("worker", &worker)] {
            let op = Op::from_name(method).expect("recorded core tool operation has a row");
            let reply = match core_op(&state, route, op, json!({})).await {
                Ok(value) => json!({"result": value}),
                Err(error) => json!({"code": error.code, "message": error.message}),
            };
            let reply = reply.to_string().replace(root, "<project>");
            writeln!(recording, "{method}\t{role}\t{reply}").unwrap();
        }
    }
    if let Some(path) = std::env::var_os("PREFRONTAL_RECORD_CORE_TOOL_REPLIES") {
        std::fs::write(path, &recording).unwrap();
    } else {
        let expected = include_str!("../../../tests/fixtures/management/core_tool_replies.tsv");
        for (index, (actual, expected)) in recording.lines().zip(expected.lines()).enumerate() {
            assert_eq!(actual, expected, "core tool recording line {}", index + 1);
        }
        assert_eq!(recording, expected);
    }
}
