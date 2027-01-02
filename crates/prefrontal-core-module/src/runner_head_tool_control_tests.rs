use super::*;
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments},
    stop_session::{StopSessionArguments, StopSessionReply},
};
use serde::{de::DeserializeOwned, Serialize};

#[tokio::test(start_paused = true)]
async fn an_unresponsive_relay_yield_hands_back_before_the_contract_deadline() {
    let started = tokio::time::Instant::now();
    let reply = session_tool_control::bounded_relay_yield(std::future::pending()).await;
    let HandlerOutcome::Response(bytes) = reply else {
        panic!("a yield timeout must be a contract answer, not a route error");
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    let answer: YieldAnswer = serde_json::from_value(value.clone()).unwrap();
    assert!(matches!(answer, YieldAnswer::NotYieldable { .. }));
    assert_eq!(serde_json::to_value(answer).unwrap(), value);
    assert!(
        started.elapsed()
            < std::time::Duration::from_millis(
                cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS
            )
    );
}

#[tokio::test]
async fn concurrent_sessions_can_reuse_call_keys_without_interfering() {
    let f = Fixture::new(&[]).await;
    let mut first_route = f.head.clone();
    first_route.carrier = Some(Principal::Reserved {
        module_id: RUNNER.into(),
    });
    first_route.call_yield_v1 = true;
    let mut second_route = first_route.clone();
    second_route.session = "other-session".into();
    let controls = session_tool_control::Controls::default();
    let call = ToolCallEnvelope {
        name: "room_wait".into(),
        call_key: Some("same-key".into()),
        ..Default::default()
    };
    let first = controls.begin(&first_route, &call).unwrap();
    let mut second = controls.begin(&second_route, &call).unwrap();
    let (answer, ()) = tokio::join!(controls.yield_call(&second_route, "same-key"), async {
        session_tool_control::signal(&mut second.rx, session_tool_control::Signal::Yield).await;
        drop(second);
    });
    assert_eq!(answer, json!({"answer":"accepted"}));
    assert!(*first.rx.borrow() == session_tool_control::Signal::Running);
    drop(first);
    let relay = ToolCallEnvelope {
        name: "browser_use".into(),
        ..call
    };
    let _first = controls.begin(&first_route, &relay).unwrap();
    let _second = controls.begin(&second_route, &relay).unwrap();
    assert_eq!(
        controls.relay_target(&second_route, "same-key").as_deref(),
        Some("browser_use")
    );
}

#[tokio::test]
async fn catalog_tags_only_the_three_waiting_tools_and_never_athena() {
    let f = Fixture::new(&["sidekick", "work", "room_wait", "athena", "meeting_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 969, true).await;
    let catalog = catalog(
        &f,
        &route_context(&f, route),
        json!({"preset":"runner_head","params":{}}),
    )
    .unwrap();
    let mut tagged: Vec<_> = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| {
            tool["capabilities"].as_array().is_some_and(|caps| {
                caps.iter()
                    .any(|cap| cap == cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG)
            })
        })
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    tagged.sort_unstable();
    assert_eq!(tagged, ["room_wait", "sidekick", "work"]);
    let mut context = f.head.clone();
    context.carrier = Some(Principal::Reserved {
        module_id: RUNNER.into(),
    });
    context.call_yield_v1 = true;
    for name in ["athena", "meeting_wait"] {
        let envelope = ToolCallEnvelope {
            name: name.into(),
            call_key: Some(name.into()),
            ..Default::default()
        };
        let _open = f.state.tool_control.begin(&context, &envelope).unwrap();
        let answer = f.state.tool_control.yield_call(&context, name).await;
        assert_eq!(answer["answer"], "not_yieldable");
    }
    module.shutdown().await;
}

async fn bind(
    f: &Fixture,
    module: &mut ModuleHarness,
    carrier: &str,
    id: u16,
    yields: bool,
) -> RouteHandle {
    bind_principal(
        f,
        module,
        Principal::Reserved {
            module_id: carrier.into(),
        },
        id,
        yields,
    )
    .await
}

async fn bind_principal(
    f: &Fixture,
    module: &mut ModuleHarness,
    principal: Principal,
    id: u16,
    yields: bool,
) -> RouteHandle {
    bind_named(f, module, principal, "opencode", id, yields).await
}

async fn bind_named(
    f: &Fixture,
    module: &mut ModuleHarness,
    principal: Principal,
    harness: &str,
    id: u16,
    yields: bool,
) -> RouteHandle {
    let mut request = RouteBindRequest::new(
        RouteHandle::detached(id, 1),
        RouteTarget::ToolProvider {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, "ses_caller"),
    )
    .with_principal(principal)
    .with_scope(f.head.scope.clone().unwrap());
    if yields {
        request.consumer_capabilities = Some(vec![
            "tool-result/v1".into(),
            "held-reply/v1".into(),
            "call-yield/v1".into(),
        ]);
    }
    module.bind_route(request).await
}

async fn control(
    module: &mut ModuleHarness,
    route: RouteHandle,
    request: impl Serialize,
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

fn strict<T: DeserializeOwned + Serialize>(reply: (FrameType, Value)) -> T {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    let typed: T = serde_json::from_value(reply.1.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(&typed).unwrap(),
        reply.1,
        "unknown reply fields"
    );
    typed
}

async fn yielding(module: &mut ModuleHarness, route: RouteHandle, key: &str) -> YieldAnswer {
    strict(
        control(
            module,
            route,
            YieldArguments::new(key, "person_message").into_request(),
        )
        .await,
    )
}

async fn stop(module: &mut ModuleHarness, route: RouteHandle, id: &str) -> StopSessionReply {
    let reply: StopSessionReply =
        strict(control(module, route, StopSessionArguments::new(id).into_request()).await);
    reply.validate().unwrap();
    reply
}

#[tokio::test]
async fn yield_work_wait_returns_interim_keeps_the_work_and_rejects_repeats() {
    let f = Fixture::new(&["work"]).await;
    let now = now_ms() as i64;
    let request = "sk_55555555555555555555555555555555";
    seed_sidekick_item(&f.state.store, request, "ses_caller", now);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 970, true).await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "work",
        json!({"action":"wait","id":format!("wi_{request}"),"timeout_ms":100_000}),
    )
    .await;
    assert_eq!(
        yielding(&mut module, route, "held-wait").await,
        YieldAnswer::Accepted
    );
    let reply = module.read_reply(route, corr).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["isError"], false);
    assert!(reply_text(&body).starts_with("This wait ended because the user sent a message."));
    assert_eq!(
        owned_sidekick_item(&f.state.store, request, "ses_caller").state,
        ItemState::Open
    );
    assert_eq!(
        yielding(&mut module, route, "held-wait").await,
        YieldAnswer::UnknownCall
    );
    f.state.manager.finish_detached_sidekick(
        request,
        &prefrontal_core_module::sidekick::inflight::InflightSidekick {
            caller_session: "ses_caller".into(),
            caller_harness: Some("opencode".into()),
            detached: true,
            call_key: None,
            stopped: false,
            request_json: None,
            caller_directory: Some(f.head.route_origin_path.to_string_lossy().into_owned()),
        },
        prefrontal_core_module::manager_runtime::sidekick_detach::DetachedResult::WorkerAnswered(
            "later completion",
        ),
    );
    let pending = f.state.store.awaited_work_pending_admissions().unwrap();
    assert_eq!(pending.len(), 1);
    let result = f
        .state
        .store
        .hand_off_awaited_work_notice(&pending[0], None, now + 1)
        .unwrap()
        .unwrap();
    assert_eq!(result.key, request);
    assert_eq!(result.text.as_deref(), Some("later completion"));
    assert!(ok_text(
        "later read",
        &call(
            &mut module,
            route,
            "work",
            json!({"action":"wait","id":format!("wi_{request}"),"timeout_ms":0})
        )
        .await
    )
    .contains("later completion"));
    module.shutdown().await;
}

/// A call can be held behind an earlier one of the same message. A hand-back that came
/// then was answered `unknown_call`, and the call waited out its whole time afterwards.
#[tokio::test]
async fn a_wait_that_is_still_held_behind_another_is_handed_back_or_stopped() {
    let f = Fixture::new(&["work"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 971, true).await;
    for (round, stopping) in [false, true].into_iter().enumerate() {
        let request = format!("sk_{round}5555555555555555555555555555555");
        seed_sidekick_item(&f.state.store, &request, "ses_caller", now_ms() as i64);
        let mut waits = Vec::new();
        for index in 0..2_u32 {
            let earlier: Vec<u32> = (0..index).collect();
            let body = json!({"name":"work", "call_key":format!("wait-{round}-{index}"),
                "arguments":{"action":"wait","id":format!("wi_{request}"),"timeout_ms":100_000},
                "step":{"message_id":format!("message-{round}"),"index":index,"earlier":earlier,"done":[]}});
            let body = serde_json::to_vec(&body).unwrap();
            waits.push(module.send_request(route, body).await);
        }
        let (held, first) = (waits.pop().unwrap(), waits.pop().unwrap());
        if stopping {
            stop(&mut module, route, "stop-both").await;
        } else {
            // The held one first, while the other still waits.
            for index in [1, 0] {
                let key = format!("wait-{round}-{index}");
                assert_eq!(
                    yielding(&mut module, route, &key).await,
                    YieldAnswer::Accepted
                );
            }
        }
        for (corr, handed_back, stopped) in [
            (held, "the user sent a message", "before this call began"),
            (
                first,
                "the user sent a message",
                "stopped this agent's work",
            ),
        ] {
            let reply = module.read_reply(route, corr).await;
            let text = String::from_utf8(reply.body.to_vec()).unwrap();
            let expected = if stopping { stopped } else { handed_back };
            assert!(text.contains(expected), "{text}");
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn yield_room_wait_keeps_membership_and_a_later_post_is_available() {
    let f = Fixture::new(&["room", "room_wait"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 971, true).await;
    let (room, _) = quiet_room(&f, &mut module, route, "yield-room").await;
    crate::room_hub_test_support::keep_fixture_local(
        &f.head.route_origin_path.join("store.sqlite"),
        &room,
    );
    f.state
        .store
        .register_inbox_test_head("yield-room-guest", "opencode", "guest")
        .unwrap();
    ok_text(
        "invite poster",
        &call(
            &mut module,
            route,
            "room",
            json!({"action":"invite","room_id":room,"invitees":[{"agent_id":"yield-room-guest"}]}),
        )
        .await,
    );
    f.state
        .store
        .enter(
            &room,
            &RoomIdentity::new("opencode", "guest"),
            &prefrontal_core::rooms::EnterRoomInput {
                last_route: None,
                send_id: None,
                now: None,
            },
        )
        .unwrap();
    ok_text(
        "read joins",
        &call(
            &mut module,
            route,
            "room_wait",
            json!({"room_id":room,"budget_ms":0}),
        )
        .await,
    );
    let ack = head_member(&f, &room).unwrap().served_seq;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "room_wait",
        json!({"room_id":room,"ack_through":ack,"budget_ms":100_000}),
    )
    .await;
    assert_eq!(
        yielding(&mut module, route, "held-wait").await,
        YieldAnswer::Accepted
    );
    let reply = module.read_reply(route, corr).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["isError"], false);
    assert!(head_member(&f, &room).is_some());
    let posted = f
        .state
        .store
        .post_with_events_with_urgent(
            &room,
            &RoomIdentity::new("opencode", "guest"),
            &prefrontal_core::rooms::RoomPostInput {
                text: "@all later post survives yield".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: None,
            },
            true,
        )
        .unwrap();
    f.state
        .manager
        .process_room_delivery(None, room.clone(), posted.snapshot, posted.events)
        .await
        .unwrap();
    {
        use prefrontal_core_module::inbox::{family_a::CoreTemplates, render};
        use prefrontal_core_store::inbox::*;
        let target = InboxTarget::Head(f.agent_id.clone());
        let item = f
            .state
            .store
            .inbox_pending_items(&target)
            .unwrap()
            .into_iter()
            .find(|item| item.family == "room_post")
            .expect("later post must still enqueue its usual notice");
        let claim = f
            .state
            .store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: vec![item.item_id],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "yield-test".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: i64::MAX / 2,
            })
            .unwrap();
        let ClaimReply::Claimed(claimed) = claim else {
            panic!("the post notice must remain claimable after yield");
        };
        let notice = render::render_item(
            &claimed.items[0],
            Some(&claimed.folds[0]),
            render::RenderMode::Idle,
            &CoreTemplates::without_store(),
        )
        .unwrap();
        assert!(notice.contains("later post survives yield"), "{notice}");
    }
    let later = call(
        &mut module,
        route,
        "room_wait",
        json!({"room_id":room,"budget_ms":0}),
    )
    .await;
    assert!(ok_text("later room read", &later).contains("later post survives yield"));
    module.shutdown().await;
}

#[tokio::test]
async fn yield_unknown_noncarrier_and_unnegotiated_call_follow_the_contract() {
    let f = Fixture::new(&["work"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 972, false).await;
    let other = bind(&f, &mut module, "other-runner", 973, true).await;
    assert_eq!(
        yielding(&mut module, route, "missing").await,
        YieldAnswer::UnknownCall
    );
    let context = route_context(&f, route);
    let call = ToolCallEnvelope {
        name: "work".into(),
        arguments: json!({"action":"wait"}),
        call_key: Some("open".into()),
        ..Default::default()
    };
    let open = f.state.tool_control.begin(&context, &call).unwrap();
    assert_eq!(
        yielding(&mut module, other, "open").await,
        YieldAnswer::UnknownCall
    );
    assert!(matches!(
        yielding(&mut module, route, "open").await,
        YieldAnswer::NotYieldable { .. }
    ));
    drop(open);
    assert_eq!(
        yielding(&mut module, route, "open").await,
        YieldAnswer::UnknownCall
    );
    module.shutdown().await;
}

struct HeldEngine {
    hooks: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Receiver<()>,
            tokio::sync::oneshot::Sender<tokio::sync::watch::Receiver<bool>>,
        )>,
    >,
}

#[async_trait::async_trait]
impl prefrontal_core_module::manager_runtime::sidekick_tool::SidekickEngine for HeldEngine {
    async fn run(
        &self,
        call: prefrontal_core_module::manager_runtime::sidekick_tool::SidekickCall,
    ) -> prefrontal_core_module::sidekick::lanes::LeadOutcome {
        let (finish, started) = self.hooks.lock().unwrap().take().unwrap();
        let _ = started.send(call.cancellation.clone());
        let _ = finish.await;
        prefrontal_core_module::sidekick::lanes::LeadOutcome::Completed {
            text: "later research answer".into(),
            report: prefrontal_core_module::sidekick::lanes::LaneReport {
                full_map_answer: None,
                lanes: vec![
                    prefrontal_core_module::sidekick::lanes::TaskResult::answered(
                        "later research answer",
                    ),
                ],
            },
        }
    }
}

fn research_caller(
    f: &Fixture,
) -> prefrontal_core_module::manager_runtime::sidekick_tool::SidekickToolCaller {
    use prefrontal_core_module::manager_runtime::sidekick_tool::*;
    SidekickToolCaller {
        attribution_project_id: None,
        kind: SidekickCallerKind::Head,
        session: "ses_caller".into(),
        harness: "opencode".into(),
        directory: f.head.route_origin_path.clone(),
        checkout: None,
        call_key: Some("research-call".into()),
        worker_call: None,
    }
}

#[tokio::test]
async fn yield_sidekick_hands_back_its_request_id_and_keeps_the_late_result() {
    use prefrontal_core_module::manager_runtime::sidekick_tool::SidekickToolReply;
    let f = Fixture::new(&["sidekick"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 974, true).await;
    let context = route_context(&f, route);
    let caller = research_caller(&f);
    let (finish, finished) = tokio::sync::oneshot::channel();
    let (started, started_rx) = tokio::sync::oneshot::channel();
    let engine = Arc::new(HeldEngine {
        hooks: std::sync::Mutex::new(Some((finished, started))),
    });
    let serving = tokio::spawn({
        let state = f.state.clone();
        async move {
            let request = ToolCallEnvelope {
                name: "sidekick".into(),
                arguments: json!({}),
                call_key: Some("research-call".into()),
                ..Default::default()
            };
            let open = state.tool_control.begin(&context, &request).unwrap();
            let mut yielding = open.rx.clone();
            state
                .manager
                .serve_sidekick_tool_with_yield(
                    engine,
                    std::time::Duration::from_secs(60),
                    json!({"tasks":[{"explore":"how is this implemented?"}]}),
                    caller,
                    std::future::pending(),
                    session_tool_control::signal(
                        &mut yielding,
                        session_tool_control::Signal::Yield,
                    ),
                )
                .await
        }
    });
    let cancelled = started_rx.await.unwrap();
    assert_eq!(
        yielding(&mut module, route, "research-call").await,
        YieldAnswer::Accepted
    );
    let SidekickToolReply::Pending { handle, text } = serving.await.unwrap() else {
        panic!("yield did not return a request id");
    };
    let id = handle["requestId"].as_str().unwrap();
    assert!(text.contains(id));
    assert!(!*cancelled.borrow());
    finish.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let row = owned_sidekick_item(&f.state.store, id, "ses_caller");
            if row.state == ItemState::Done {
                assert!(row
                    .summary
                    .as_deref()
                    .unwrap()
                    .contains("later research answer"));
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    module.shutdown().await;
}

/// An update of this program came while a sidekick answered its caller directly. The
/// request held the update up for 30 seconds, and then the call, the runs and what they
/// had read were lost.
#[tokio::test]
async fn a_sidekick_and_a_wait_are_handed_back_when_the_program_is_about_to_stop() {
    use prefrontal_core_module::manager_runtime::sidekick_tool::SidekickToolReply;
    let f = Fixture::new(&["sidekick", "work"]).await;
    let waited_for = "sk_66666666666666666666666666666666";
    seed_sidekick_item(&f.state.store, waited_for, "ses_caller", now_ms() as i64);
    let (_finish, finished) = tokio::sync::oneshot::channel();
    let (started, started_rx) = tokio::sync::oneshot::channel();
    let engine = Arc::new(HeldEngine {
        hooks: std::sync::Mutex::new(Some((finished, started))),
    });
    let caller = research_caller(&f);
    let state = f.state.clone();
    let serving = tokio::spawn(async move {
        state
            .manager
            .serve_sidekick_tool_with(
                engine,
                std::time::Duration::from_secs(60),
                json!({"tasks":[{"explore":"how is this implemented?"}]}),
                caller,
                std::future::pending(),
            )
            .await
    });
    let cancelled = started_rx.await.unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 977, true).await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "work",
        json!({"action":"wait","id":format!("wi_{waited_for}"),"timeout_ms":100_000}),
    )
    .await;

    f.handler
        .on_draining(
            subc_client_rs::RouteCloseReason::Restart,
            SystemTime::now() + std::time::Duration::from_secs(5),
        )
        .await;

    let reply = module.read_reply(route, corr).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["isError"], false);
    assert!(
        reply_text(&body).starts_with("This wait ended because Agent Coordination is restarting"),
        "{body}"
    );
    let SidekickToolReply::Pending { handle, .. } = serving.await.unwrap() else {
        panic!("the sidekick call must hand back its request id");
    };
    let id = handle["requestId"].as_str().unwrap();
    // The run goes on, and the next start finds the request.
    assert!(!*cancelled.borrow());
    assert_eq!(
        owned_sidekick_item(&f.state.store, id, "ses_caller").state,
        ItemState::Open
    );
    module.shutdown().await;
}

#[tokio::test]
async fn stop_session_cancels_background_sidekick_and_ends_its_own_wait_not_another_sessions() {
    use prefrontal_core_module::manager_runtime::sidekick_tool::SidekickToolReply;
    let f = Fixture::new(&["work"]).await;
    let (finish, finished) = tokio::sync::oneshot::channel();
    let (started, started_rx) = tokio::sync::oneshot::channel();
    let engine = Arc::new(HeldEngine {
        hooks: std::sync::Mutex::new(Some((finished, started))),
    });
    let reply = f
        .state
        .manager
        .serve_sidekick_tool_with(
            engine,
            std::time::Duration::from_secs(60),
            json!({"background":true,"tasks":[{"explore":"how is this implemented?"}]}),
            research_caller(&f),
            std::future::pending(),
        )
        .await;
    let SidekickToolReply::Pending { handle, .. } = reply else {
        panic!("background call must hand back");
    };
    let cancelled = started_rx.await.unwrap();
    let id = handle["requestId"].as_str().unwrap();
    let now = now_ms() as i64;
    f.state
        .store
        .register_inbox_test_head("agent_other_stop", "opencode", "other-session")
        .unwrap();
    f.state
        .store
        .register_head_session_scope("agent_other_stop", now)
        .unwrap();
    seed_sidekick_item(
        &f.state.store,
        "other-session-request",
        "other-session",
        now,
    );
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 975, true).await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "work",
        json!({"action":"wait","id":format!("wi_{id}"),"timeout_ms":100_000}),
    )
    .await;
    let reply = stop(&mut module, route, "stop-research").await;
    assert!(reply.items.iter().any(|item| item.kind == "sidekick"
        && item.id.as_deref() == Some(id)
        && item.outcome == "stopped"));
    assert!(*cancelled.borrow());
    let ended = module.read_reply(route, corr).await;
    let body: Value = serde_json::from_slice(&ended.body).unwrap();
    assert_eq!(body["isError"], false);
    assert_eq!(
        reply_text(&body),
        "This wait ended because the user stopped this agent's work."
    );
    assert_eq!(
        owned_sidekick_item(&f.state.store, id, "ses_caller").state,
        ItemState::Cancelled
    );
    assert_eq!(
        owned_sidekick_item(&f.state.store, "other-session-request", "other-session").state,
        ItemState::Open
    );
    drop(finish);
    module.shutdown().await;
}

#[tokio::test]
async fn stop_session_refuses_every_principal_except_the_binding_runner() {
    let f = Fixture::new(&[]).await;
    let now = now_ms() as i64;
    seed_sidekick_item(&f.state.store, "must-not-stop", "ses_caller", now);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let principals = [
        "occipital",
        "broca",
        prefrontal_core::MODULE_ID,
        "unrelated",
    ]
    .into_iter()
    .map(|module_id| Principal::Reserved {
        module_id: module_id.into(),
    })
    .chain([Principal::Direct, Principal::Unverified]);
    for (index, principal) in principals.enumerate() {
        let route = bind_principal(&f, &mut module, principal, 980 + index as u16, true).await;
        let (ty, body) = control(
            &mut module,
            route,
            StopSessionArguments::new("not-authorized").into_request(),
        )
        .await;
        assert_eq!(ty, FrameType::Error, "{body}");
        let error: subc_protocol::ErrorBody = serde_json::from_value(body).unwrap();
        assert_eq!(error.code, "stop_session_not_permitted");
        assert_eq!(
            owned_sidekick_item(&f.state.store, "must-not-stop", "ses_caller").state,
            ItemState::Open
        );
    }
    let route = bind(&f, &mut module, RUNNER, 989, true).await;
    assert!(stop(&mut module, route, "authorized")
        .await
        .items
        .iter()
        .any(|item| item.outcome == "stopped"));
    module.shutdown().await;
}

/// Model Runner opens every tool route as `runner`, while the binding says `broca`. Its stop was
/// refused for that, so the Fonso stopped and its workers went on.
#[tokio::test]
async fn stop_session_from_model_runner_reaches_the_workers_and_research() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use prefrontal_core_module::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS;
    let f = Fixture::new(&[]).await;
    f.state.manager.work.confirm_worker_safe_stop_for_test();
    f.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE runner_head_binding SET runner_module='broca',harness='broca' WHERE agent_id=?1",
                [&f.agent_id],
            )
        })
        .unwrap();
    let now = now_ms() as i64;
    f.state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_model_runner".into(),
                parent_session_id: Some("ses_caller".into()),
                parent_directory: Some(f.head.route_origin_path.to_string_lossy().into_owned()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some("substrate:broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    f.state
        .store
        .set_task_substrate_run_json(
            "bg_model_runner",
            Some(r#"{"active_run_id":"run-before-stop","latest_run_id":"run-before-stop"}"#),
            now,
        )
        .unwrap();
    seed_sidekick_item(&f.state.store, "sk_model_runner", "ses_caller", now);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let runner = |module_id: &str| Principal::Reserved {
        module_id: module_id.into(),
    };

    // The same name from another module proves nothing.
    let other = bind_named(
        &f,
        &mut module,
        runner(RUNNER),
        BROCA_TOOL_ROUTE_HARNESS,
        991,
        true,
    );
    let other = other.await;
    let request = StopSessionArguments::new("not-the-host").into_request();
    let (ty, body) = control(&mut module, other, request).await;
    assert_eq!(ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], "stop_session_not_permitted");

    let route = bind_named(
        &f,
        &mut module,
        runner("broca"),
        BROCA_TOOL_ROUTE_HARNESS,
        992,
        true,
    );
    let route = route.await;
    let reply = stop(&mut module, route, "stop-model-runner").await;
    for (id, outcome) in [
        ("bg_model_runner", "paused"),
        ("sk_model_runner", "stopped"),
    ] {
        assert!(
            reply
                .items
                .iter()
                .any(|item| item.id.as_deref() == Some(id) && item.outcome == outcome),
            "{id}: {reply:?}"
        );
    }
    assert!(f
        .state
        .store
        .get_task_pause("bg_model_runner")
        .unwrap()
        .is_some());
    module.shutdown().await;
}

/// More workers than can be paused at once, and a runner that confirms nothing: the answer
/// still goes out in time, and the workers that hadn't had their turn are paused afterwards.
#[tokio::test]
async fn a_stop_reaches_every_worker_also_after_its_answer_has_gone_out() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    let f = Fixture::new(&[]).await;
    let stop_probe = Arc::new(prefrontal_base::test_support::worker_pause::SafeStopProbe {
        person_stopped: Default::default(),
        entered: Default::default(),
        release: Default::default(),
        block: true,
        unknown: false,
    });
    *f.state.manager.work.pause_safe_stop_probe.lock().unwrap() = Some(stop_probe.clone());
    let workers: Vec<String> = (0..20).map(|n| format!("bg_many_{n:02}")).collect();
    let now = now_ms() as i64;
    for id in &workers {
        let task = RecordTaskInput {
            background_task_id: id.clone(),
            parent_session_id: Some("ses_caller".into()),
            parent_directory: Some(f.head.route_origin_path.to_string_lossy().into_owned()),
            agent: Some("mason".into()),
            substrate: Some("broca".into()),
            owner_provider_id: Some("substrate:broca".into()),
            task_state: Some("running".into()),
            status_snapshot: "running".into(),
            ..Default::default()
        };
        f.state.store.record_task(&task, now).unwrap();
        let run = r#"{"active_run_id":"run-before-stop","latest_run_id":"run-before-stop"}"#;
        f.state
            .store
            .set_task_substrate_run_json(id, Some(run), now)
            .unwrap();
    }
    let paused = || {
        workers
            .iter()
            .filter(|id| f.state.store.get_task_pause(id).unwrap().is_some())
            .count()
    };
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 993, true).await;
    let asked = std::time::Instant::now();
    let reply = stop(&mut module, route, "stop-many").await;
    assert!(asked.elapsed() < std::time::Duration::from_secs(12));
    let named = reply.items.iter().filter(|item| item.kind == "worker");
    assert!(named.clone().all(|item| item.outcome == "could_not_stop"));
    assert_eq!(named.count(), workers.len());
    assert!(paused() < workers.len());

    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while paused() < workers.len() {
            stop_probe.release.notify_waiters();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("every worker is asked to stop");
    module.shutdown().await;
}

/// A stop that waited for another one is judged by who hosts the session when
/// its turn comes, not by who hosted it when it arrived.
#[tokio::test]
async fn stop_session_refuses_a_runner_that_lost_the_session_while_waiting_its_turn() {
    let f = Fixture::new(&[]).await;
    seed_sidekick_item(
        &f.state.store,
        "must-not-stop",
        "ses_caller",
        now_ms() as i64,
    );
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let handle = bind(&f, &mut module, RUNNER, 990, true).await;
    let route = route_context(&f, handle);
    let call: ToolCallEnvelope = serde_json::from_value(
        serde_json::to_value(StopSessionArguments::new("late-stop").into_request()).unwrap(),
    )
    .unwrap();

    let other_stop = f.state.tool_control.stops.lock().await;
    let stop = session_tool_control::serve(&f.state, &route, &call);
    tokio::pin!(stop);
    assert!(futures_util::poll!(&mut stop).is_pending());
    f.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE runner_head_binding SET runner_module='broca' WHERE agent_id=?1",
                [&f.agent_id],
            )
        })
        .unwrap();
    drop(other_stop);

    let HandlerOutcome::Error { code, .. } = stop.await else {
        panic!("the former runner's stop must be refused");
    };
    assert_eq!(code, "stop_session_not_permitted");
    assert_eq!(
        owned_sidekick_item(&f.state.store, "must-not-stop", "ses_caller").state,
        ItemState::Open
    );
    module.shutdown().await;
}

fn restarted(f: Fixture) -> Fixture {
    let root = f.head.route_origin_path.clone();
    let head = f.head.clone();
    let agent_id = f.agent_id.clone();
    let projects_consumer = f.state.projects_consumer.clone();
    let bus_health = f.state.bus_health.clone();
    let handler = CoreHandler::new(
        f.handler.inner.module_id.clone(),
        f.handler.inner.connection_file_path.clone(),
        f.handler.inner.requests.clone(),
        f.handler.inner.projects_registry.clone(),
    );
    drop(f);
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "route-bind-scope-test",
            root.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        root.join("subc.json"),
        root.join("store.sqlite"),
        root,
    ));
    let state = Arc::new(CoreState {
        tool_control: Default::default(),
        store,
        manager,
        catalog: None,
        harness_switch_drivers: Default::default(),
        breaker: Default::default(),
        _background_tasks: Default::default(),
        bus_health,
        projects_consumer,
        route_contexts: Default::default(),
    });
    assert!(handler.inner.state.set(state.clone()).is_ok());
    Fixture {
        handler,
        state,
        head,
        agent_id,
    }
}

#[tokio::test]
async fn stop_session_pauses_worker_records_all_outcomes_and_replays_after_restart() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    let f = Fixture::new(&["room", "room_wait"]).await;
    f.state.manager.work.confirm_worker_safe_stop_for_test();
    for (id, parent, status) in [
        ("bg_pause", "ses_caller", "running"),
        // `error` is one of the terminal task states the live-worker listing skips.
        ("bg_finished", "ses_caller", "error"),
        ("bg_other", "another-session", "running"),
    ] {
        f.state
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some(parent.into()),
                    parent_directory: Some(f.head.route_origin_path.to_string_lossy().into_owned()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some("substrate:broca".into()),
                    task_state: Some(status.into()),
                    status_snapshot: status.into(),
                    ..Default::default()
                },
                now_ms() as i64,
            )
            .unwrap();
        f.state
            .store
            .set_task_substrate_run_json(
                id,
                Some(
                    &json!({"active_run_id":"run-before-stop","latest_run_id":"run-before-stop"})
                        .to_string(),
                ),
                now_ms() as i64,
            )
            .unwrap();
    }
    let now = now_ms() as i64;
    seed_sidekick_item(&f.state.store, "sk_stopped", "ses_caller", now);
    let conn = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    for (id, kind, caller) in [
        ("ct_consult", "verdict", "ses_caller"),
        ("ct_campaign", "spec", "ses_caller"),
        ("ct_other", "verdict", "another-session"),
    ] {
        conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_harness,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES(?1,?2,'primary',?3,'opencode','/fixture','{}','{}','classify',0,-1,90,90,'/fixture','pj-caller',0)", rusqlite::params![id,kind,caller]).unwrap();
    }
    drop(conn);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 986, true).await;
    let (room, ack) = quiet_room(&f, &mut module, route, "stop-room").await;
    let corr = start_held_wait(
        &f,
        &mut module,
        route,
        "room_wait",
        json!({"room_id":room,"ack_through":ack,"budget_ms":100_000}),
    )
    .await;
    let request = StopSessionArguments::new("sample-repeat").into_request();
    let raw = control(&mut module, route, &request).await;
    let reply: StopSessionReply = strict(raw.clone());
    reply.validate().unwrap();
    for (id, outcome) in [
        ("bg_pause", "paused"),
        ("sk_stopped", "stopped"),
        ("ct_consult", "paused"),
        ("ct_campaign", "paused"),
    ] {
        assert!(
            reply
                .items
                .iter()
                .any(|item| item.id.as_deref() == Some(id) && item.outcome == outcome),
            "{id}: {reply:?}"
        );
    }
    assert!(f.state.store.get_task_pause("bg_pause").unwrap().is_some());
    assert!(f.state.store.get_task_pause("bg_other").unwrap().is_none());
    for id in ["ct_consult", "ct_campaign"] {
        assert!(f.state.store.is_consult_paused(id).unwrap());
    }
    // Another session's consult and a worker that already finished are not
    // listed: a stop reports only work that may still be running.
    for absent in ["ct_other", "bg_finished"] {
        assert!(
            !reply
                .items
                .iter()
                .any(|item| item.id.as_deref() == Some(absent)),
            "{absent}: {reply:?}"
        );
    }
    let ended = module.read_reply(route, corr).await;
    let body: Value = serde_json::from_slice(&ended.body).unwrap();
    assert_eq!(body["isError"], false);
    assert_eq!(
        reply_text(&body),
        "This wait ended because the user stopped this agent's work."
    );
    module.shutdown().await;
    let restarted = restarted(f);
    let mut module = ModuleHarness::start(|_| restarted.handler.clone(), std::iter::empty()).await;
    let route = bind(&restarted, &mut module, RUNNER, 987, true).await;
    // Work admitted after the first reply must not be included in a retry.
    seed_sidekick_item(&restarted.state.store, "later-request", "ses_caller", now);
    let repeated = control(&mut module, route, &request).await;
    let repeated_typed: StopSessionReply = strict(repeated.clone());
    repeated_typed.validate().unwrap();
    assert_eq!(raw.1, repeated.1);
    assert_eq!(
        owned_sidekick_item(&restarted.state.store, "later-request", "ses_caller").state,
        ItemState::Open
    );
    stop_samples(&request, &raw.1, &repeated.1);
    module.shutdown().await;
}

/// A stop that was cut off can be asked again after the session went on. It then finishes
/// what it began and leaves the newer work alone.
#[tokio::test]
async fn a_stop_asked_again_without_a_receipt_leaves_newer_work_alone() {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    let f = Fixture::new(&[]).await;
    f.state.manager.work.confirm_worker_safe_stop_for_test();
    let conn = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    let start = |name: &str| {
        let now = now_ms() as i64;
        let worker = format!("bg_{name}");
        f.state
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: worker.clone(),
                    parent_session_id: Some("ses_caller".into()),
                    parent_directory: Some(f.head.route_origin_path.to_string_lossy().into_owned()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some("substrate:broca".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        f.state
            .store
            .set_task_substrate_run_json(
                &worker,
                Some(r#"{"active_run_id":"run-before-stop","latest_run_id":"run-before-stop"}"#),
                now,
            )
            .unwrap();
        seed_sidekick_item(&f.state.store, &format!("sk_{name}"), "ses_caller", now);
        conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_harness,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES(?1,'verdict','primary','ses_caller','opencode','/fixture','{}','{}','classify',0,-1,90,90,'/fixture','pj-caller',0)", [format!("ct_{name}")]).unwrap();
    };
    start("first");
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = bind(&f, &mut module, RUNNER, 988, true).await;
    conn.execute_batch(
        "CREATE TRIGGER cut_off BEFORE INSERT ON tool_stop_session_receipt
         WHEN NEW.request_id='cut-off' BEGIN SELECT RAISE(ABORT,'cut off'); END;",
    )
    .unwrap();
    let request = StopSessionArguments::new("cut-off").into_request();
    let (ty, body) = control(&mut module, route, &request).await;
    assert_eq!(ty, FrameType::Error, "{body}");
    assert!(f.state.store.is_task_paused("bg_first").unwrap());
    conn.execute_batch("DROP TRIGGER cut_off").unwrap();

    start("later");
    let later_wait = f
        .state
        .tool_control
        .begin(
            &route_context(&f, route),
            &ToolCallEnvelope {
                name: "room_wait".into(),
                call_key: Some("later-wait".into()),
                ..Default::default()
            },
        )
        .unwrap();
    let mut items: Vec<_> = stop(&mut module, route, "cut-off")
        .await
        .items
        .into_iter()
        .map(|item| (item.id.unwrap(), item.outcome))
        .collect();
    items.sort();
    assert_eq!(
        items,
        [
            ("bg_first", "paused"),
            ("ct_first", "paused"),
            ("sk_first", "already_finished"),
        ]
        .map(|(id, outcome)| (id.to_owned(), outcome.to_owned()))
    );
    assert!(!f.state.store.is_task_paused("bg_later").unwrap());
    assert!(!f.state.store.is_consult_paused("ct_later").unwrap());
    assert_eq!(
        owned_sidekick_item(&f.state.store, "sk_later", "ses_caller").state,
        ItemState::Open
    );
    assert!(*later_wait.rx.borrow() == session_tool_control::Signal::Running);
    drop(later_wait);
    module.shutdown().await;
}

fn stop_samples(request: &impl Serialize, first: &Value, repeated: &Value) {
    use sha2::{Digest, Sha256};
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/core-stop-session-v1");
    let mut sums = String::new();
    for (name, value) in [
        ("request.json", serde_json::to_value(request).unwrap()),
        ("reply.json", first.clone()),
        ("repeat.json", repeated.clone()),
    ] {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        if std::env::var_os("CK_RECORD_CORE_STOP_SESSION").is_some() {
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(name), bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(directory.join(name)).unwrap(),
                bytes
            );
        }
    }
    if std::env::var_os("CK_RECORD_CORE_STOP_SESSION").is_some() {
        std::fs::write(directory.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

use prefrontal_core_module::sidekick_test_fixtures::{owned_sidekick_item, seed_sidekick_item};
use prefrontal_core_store::awaited_work::sidekick::ItemState;
