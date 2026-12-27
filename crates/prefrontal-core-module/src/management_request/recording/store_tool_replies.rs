#![cfg(test)]

use super::*;

#[tokio::test]
async fn harness_capabilities_installs_the_worker_display_projection() {
    let (handler, _, _) = bind_identity_tests::worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let session = "ses_old_parent";
    assert!(state.manager.harness_display_projection(session).is_none());
    let report = crate::management_request::manager::serve(
        &state.manager,
        None,
        Op::HarnessCapabilities,
        json!({"session_id": session}),
    )
    .await
    .expect("manager handles harness.capabilities")
    .unwrap();
    assert_eq!(report["session_id"], session);
    assert!(state.manager.harness_display_projection(session).is_some());
}

#[tokio::test]
async fn every_store_tool_operation_reply() {
    let (handler, worker, _) = bind_identity_tests::worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let (_, head) = state.dispatch_route(&RouteHandle::detached(91, 1));
    let head = head.unwrap();
    let root = head.route_origin_path.to_str().unwrap();
    let settings = state.manager.core_config_files();
    settings.publish(fixtures::view(Some(json!({})), None));
    settings.bind_project(&head.route_origin_path, "pj-caller");
    let mut harness = ModuleHarness::start(
        |handle| {
            assert!(handler.inner.confirm_handle.set(handle).is_ok());
            handler.clone()
        },
        std::iter::repeat_with(|| OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        })
        .take(64),
    )
    .await;
    let app = harness
        .bind_route(RouteBindRequest::new(
            RouteHandle::detached(200, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("ck-desktop", "fixture-session"),
        ))
        .await;
    let (_, app_snapshot) = callers(head.clone(), worker.clone(), Path::new(root))
        .into_iter()
        .find(|(role, _)| *role == "desktop")
        .unwrap();
    state
        .route_contexts
        .lock()
        .unwrap()
        .records
        .insert(app, app_snapshot.unwrap());

    let mut recording = String::new();
    for (method, shape) in cases() {
        for (case, input) in [("empty", json!({})), ("valid", shape)] {
            for (role, route) in [("head", &head), ("worker", &worker)] {
                let mut params = input.clone();
                if case != "empty" {
                    stamp_route(&mut params, route);
                }
                let reply = stable_reply(method, tool_reply(&state, route, method, params).await);
                writeln!(
                    recording,
                    "{method}\t{case}\t{role}\t{}",
                    reply.to_string().replace(root, "<project>")
                )
                .unwrap();
            }
            let reply = ask_wire(&mut harness, app, method, input).await;
            let reply = answer(&reply, root);
            writeln!(recording, "{method}\t{case}\tapp\t{reply}").unwrap();
        }
    }
    for (case, mut params) in [
        ("wrong-field-type", json!({"roomId": 10})),
        (
            "additional-field",
            json!({"roomId": "rm_missing", "extra": true}),
        ),
        ("retired-field", json!({"title": "A room", "memberCap": 10})),
    ] {
        let method = if case == "retired-field" {
            "rooms.create"
        } else {
            "rooms.read"
        };
        params["harness"] = Value::Null;
        params["sessionId"] = Value::Null;
        params["callerDirectory"] = Value::Null;
        for (role, route) in [("head", &head), ("worker", &worker)] {
            let mut input = params.clone();
            stamp_route(&mut input, route);
            let reply = tool_reply(&state, route, method, input).await;
            writeln!(
                recording,
                "{method}\t{case}\t{role}\t{}",
                reply.to_string().replace(root, "<project>")
            )
            .unwrap();
        }
        let reply = ask_wire(&mut harness, app, method, params).await;
        writeln!(recording, "{method}\t{case}\tapp\t{}", answer(&reply, root)).unwrap();
    }
    harness.shutdown().await;

    if let Some(path) = std::env::var_os("PREFRONTAL_RECORD_STORE_TOOL_REPLIES") {
        std::fs::write(path, &recording).unwrap();
    } else {
        let expected = include_str!("../../../tests/fixtures/management/store_tool_replies.tsv");
        for (index, (actual, expected)) in recording.lines().zip(expected.lines()).enumerate() {
            assert_eq!(actual, expected, "store tool recording line {}", index + 1);
        }
        assert_eq!(recording, expected);
    }
}

fn stable_reply(method: &str, mut reply: Value) -> Value {
    if method == "work.create" {
        if let Some(item) = reply.get_mut("result").and_then(Value::as_object_mut) {
            for (key, marker) in [
                ("createdAt", "<time>"),
                ("updatedAt", "<time>"),
                ("id", "<item>"),
            ] {
                if let Some(value) = item.get_mut(key) {
                    *value = json!(marker);
                }
            }
        }
    }
    reply
}

async fn tool_reply(state: &CoreState, route: &RouteContext, method: &str, params: Value) -> Value {
    let result = if method.starts_with("rooms.") {
        crate::runner_head_tool_runtime::room_op(
            state,
            route,
            Op::from_name(method).unwrap(),
            params,
        )
    } else {
        crate::codemode_head_runtime::op(state, route, Op::from_name(method).unwrap(), params).await
    };
    match result {
        Ok(value) => json!({"result": value}),
        Err(error) => json!({"code": error.code, "message": error.message}),
    }
}

fn stamp_route(params: &mut Value, route: &RouteContext) {
    let fields = params.as_object_mut().unwrap();
    for (key, source) in [
        ("callerDirectory", route.route_origin_path.to_str().unwrap()),
        ("callerHarness", &route.harness),
        ("harness", &route.harness),
        ("callerSession", &route.session),
        ("sessionId", &route.session),
        ("toSessionID", &route.session),
        ("fromSessionID", &route.session),
        ("fromHarness", &route.harness),
    ] {
        if fields.get(key).is_some_and(Value::is_null) {
            fields.insert(key.into(), json!(source));
        }
    }
}

fn cases() -> Vec<(&'static str, Value)> {
    let mut cases = vec![
        (
            "ask.get",
            json!({"requestID":"ask_missing", "callerSession":null}),
        ),
        ("ask.get_active_for_task", json!({"taskId":"task_missing"})),
        (
            "ask.persist_answer",
            json!({"requestID":"ask_missing", "answer":"Yes"}),
        ),
        (
            "ask.prompt_campaign",
            json!({"taskId":"task_missing", "answer":"Yes"}),
        ),
        (
            "ask.render",
            json!({"operation":"tool_error", "kind":"ask_id_required", "action":"read"}),
        ),
        (
            "ask.append_context",
            json!({"requestID":"ask_missing", "callerSession":null, "message":"More information"}),
        ),
        (
            "ask.update_user_ask",
            json!({"requestID":"ask_missing", "callerSession":null, "question":"Continue?"}),
        ),
        (
            "ask.resolve_user_ask",
            json!({"requestID":"ask_missing", "callerSession":null, "reason":"No longer needed"}),
        ),
        (
            "board.render",
            json!({"harness":null,"session":"ses_caller","callerDirectory":null,"args":{"verb":"show"},"nowMs":100}),
        ),
        ("peer.list_peers", json!({"scope":"workspace"})),
        (
            "peer.render",
            json!({"operation":"peer_list","scope":"workspace","peers":[]}),
        ),
        (
            "peer.enqueue_message",
            json!({"fromSessionID":null,"fromHarness":null,"target":{"agent":"missing"},"message":"Hello","sendId":"fixture-send"}),
        ),
        (
            "peer.list_inbox",
            json!({"toSessionID":null,"state":"unread"}),
        ),
        (
            "peer.count_inbox",
            json!({"toSessionID":null,"state":"unread"}),
        ),
        (
            "peer.get_inbox_message",
            json!({"toSessionID":null,"id":"pmid_missing"}),
        ),
        (
            "peer.mark_read",
            json!({"toSessionID":null,"id":"pmid_missing","readAt":100}),
        ),
        (
            "peer.discard_message",
            json!({"toSessionID":null,"id":"pmid_missing","discardedAt":100}),
        ),
        ("work.campaign_view", json!({"campaign":"missing"})),
        ("work.cancel_campaign_item", json!({"id":"missing"})),
        (
            "work.create",
            json!({"type":"task","title":"Check the fixture","status":"todo"}),
        ),
        ("work.executions", json!({"id":"missing"})),
        ("work.get", json!({"id":"missing"})),
        ("work.rearm_slice", json!({"id":"missing"})),
        (
            "work.render_prompt",
            json!({"task_id":"missing","outcome":{"status":"queued"}}),
        ),
        (
            "work.render_wait",
            json!({"task_ids":[],"visible":[],"offset":0,"timeout_ms":0,"wait_started_at_ms":100,"now_ms":100}),
        ),
        ("work.set_status", json!({"id":"missing","status":"done"})),
        (
            "work.stamp_merged",
            json!({"id":"missing","sha":"0".repeat(40)}),
        ),
    ];
    cases.extend([
        ("rooms.tool", json!({"tool":"room","input":{"action":"list"},"nowMs":100,"logicalCallId":"fixture-list"})),
        ("rooms.wait_step", json!({"roomId":"rm_missing","tool":"room","nowMs":100,"waitStartedAtMs":100})),
        ("rooms.ack", json!({"roomId":"rm_missing","ackSeq":1})),
        ("rooms.enter", json!({"roomId":"rm_missing","sendId":"fixture-enter"})),
        ("rooms.rsvp", json!({"roomId":"rm_missing","rsvp":"accepted","sendId":"fixture-rsvp"})),
        ("rooms.poll_open", json!({"roomId":"rm_missing","question":"Proceed?","options":["Yes","No"],"pollId":"fixture-poll"})),
        ("rooms.poll_vote", json!({"roomId":"rm_missing","pollId":"fixture-poll","option":"Yes","sendId":"fixture-vote"})),
        ("rooms.poll_close", json!({"roomId":"rm_missing","pollId":"fixture-poll"})),
        ("rooms.grant_stage", json!({"roomId":"rm_missing","member":{"harness":"pi","sessionId":"ses_caller"},"sendId":"fixture-grant"})),
        ("rooms.release_stage", json!({"roomId":"rm_missing","reason":"fixture"})),
        ("rooms.agenda_advance", json!({"roomId":"rm_missing","item":"Next","sendId":"fixture-advance"})),
    ].into_iter().map(|(method, mut params)| {
        params["harness"] = Value::Null;
        params["sessionId"] = Value::Null;
        params["callerDirectory"] = Value::Null;
        (method, params)
    }));
    cases
}
