fn held_route() -> RouteContext {
    use subc_protocol::{
        scope::{ScopeKind, ScopeStamp},
        Principal,
    };
    RouteContext {
        held_reply_v1: true,
        daemon_stamped_desktop: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
        call_yield_v1: false,
        carrier: Some(Principal::Reserved {
            module_id: "broca".into(),
        }),
        principal: Some("reserved:broca".into()),
        scope: Some(ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "0123456789abcdef0123456789abcdef",
            1,
            ScopeKind::Worker,
        )),
        ..route(SESSION)
    }
}

fn response_bytes(outcome: HandlerOutcome) -> Vec<u8> {
    let HandlerOutcome::Response(body) = outcome else {
        panic!("expected response")
    };
    body
}

#[tokio::test]
async fn core_worker_ask_errors_match_provider_contract() {
    let state = state_with_running_broca_task();
    for (session, arguments, code) in [
        ("not-a-managed-task", json!({"question": "Can I continue?"}), "ask_managed_task_required"),
        (SESSION, json!({"action": "append", "request_id": "missing", "text": "more context"}), "ask_not_owner"),
    ] {
        let bytes = response_bytes(handle_ask_tool_call_for_test(
            Arc::clone(&state), route(session),
            ToolCallEnvelope { name: "ask".into(), arguments, ..Default::default() },
            "contract-ask".into(), std::time::Duration::ZERO,
        ).await);
        let result: cortexkit_role_tool_provider::result::ToolResult = serde_json::from_slice(&bytes).unwrap();
        cortexkit_role_tool_provider::result::validate(&result).unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(reply["isError"], true, "{reply}");
        assert_eq!(reply["errorCode"], code, "{reply}");
    }
}

async fn negotiated_ask(
    state: &Arc<CoreState>,
    route: RouteContext,
    key: &str,
    tool_id: &str,
) -> HandlerOutcome {
    handle_ask_tool_call_for_test(
        Arc::clone(state),
        route,
        ToolCallEnvelope {
            name: "ask".into(),
            arguments: json!({"question":"Pick?"}),
            call_key: Some(key.into()),
            tool_call_id: Some(tool_id.into()),
            ..Default::default()
        },
        "unused".into(),
        std::time::Duration::ZERO,
    )
    .await
}

fn held_control(
    state: &CoreState,
    route: &RouteContext,
    name: &str,
    arguments: Value,
) -> HandlerOutcome {
    held_worker_asks::serve(
        state,
        route,
        &ToolCallEnvelope {
            name: name.into(),
            arguments,
            ..Default::default()
        },
    )
}

fn state_with_held_head_work() -> Arc<CoreState> {
    state_with_held_head_work_item("wi_held_answer")
}

fn state_with_held_head_work_item(item: &str) -> Arc<CoreState> {
    use prefrontal_core::work_graph::store::WorkGraphStore;
    let (state, path) = state_with_running_broca_task_with_database();
    let directory = route("ses_parent")
        .caller_project_from_stamp_or_unstamped_route()
        .folder
        .expect("the test route binds a folder")
        .to_path_buf();
    rusqlite::Connection::open(path).unwrap().execute(
        "UPDATE manager_task SET parent_directory=?2 WHERE background_task_id=?1",
        rusqlite::params![TASK_ID, directory.to_string_lossy().as_ref()],
    ).unwrap();
    state.store.create_item(&serde_json::from_value(json!({
        "id":item,"type":"task","title":"Held worker answer","createdBy":"ses_parent"
    })).unwrap()).unwrap();
    state.store.link_execution(item, TASK_ID).unwrap();
    state
}

fn mark_held_ask_seen(state: &Arc<CoreState>, key: &str) -> i64 {
    use prefrontal_core::effects::EffectStore;
    let id = deterministic_tool_ask_request_id("reserved:broca", key);
    let ask = state.store.get(&id).unwrap().unwrap();
    let at = ask.asked_at + 1;
    let effect = format!("seen-{key}");
    state.store.record_intent(&prefrontal_core::effects::RecordIntentInput {
        effect_id: effect.clone(), task_id: ask.task_id.clone(), effect_type: "renudge_parent".into(),
        target_session: ask.parent_session_id.clone(), owner_provider: "head".into(), intent_epoch: 0,
        transport: Some("pi_plugin".into()),
        payload_json: json!({"ask_reminder":{"asks":[{"ask_id":id,
            "framing_key":prefrontal_core_store::ask_reminder_framing_key(&ask, 1)}]}}).to_string(),
        reconcile_deadline: None,
    }, at).unwrap();
    state.store.settle_intent(&effect, 0, &prefrontal_core::effects::IntentOutcome::Completed {
        result_json: json!({"terminal_outcome":"injected"}).to_string(),
    }, at + 1).unwrap();
    (now_ms() as i64).max(at + 2)
}

async fn head_answers_held_ask(state: &Arc<CoreState>, key: &str) -> String {
    let at = mark_held_ask_seen(state, key);
    let id = deterministic_tool_ask_request_id("reserved:broca", key);
    prompt_held_head_work(state, &id, "project route", &format!("answer-{key}"), at).await.0
}

async fn prompt_held_head_work(
    state: &Arc<CoreState>, target: &str, prompt: &str, key: &str, at: i64,
) -> (String, Vec<Value>) {
    let steers = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&steers);
    let reply = crate::work_tool_runtime::execute_with_call_stub(
        state, &route("ses_parent"),
        &json!({"action":"prompt","id":target,"prompt":prompt}), key, at,
        Box::new(move |method, params| {
            if method != "manager.prompt" {
                return None;
            }
            captured.lock().unwrap().push(params);
            Some(Ok(json!({"ok":true,"action":"steered","state":"running",
                "delivery":"accepted_into_run","runId":"run-current"})))
        }),
    ).await.unwrap().text;
    let steers = steers.lock().unwrap().clone();
    (reply, steers)
}

#[tokio::test]
async fn held_worker_ask_head_work_prompt_publishes_on_next_pull() {
    let state = state_with_held_head_work();
    let route = held_route();
    let before: Value = serde_json::from_slice(&response_bytes(held_control(
        &state, &route, "late_results", json!({"since":null})
    ))).unwrap();
    negotiated_ask(&state, route.clone(), "head-answer", "tool").await;
    let reply = head_answers_held_ask(&state, "head-answer").await;
    assert!(reply.starts_with("Answered parked ask"), "{reply}");
    let result: Value = serde_json::from_slice(&response_bytes(held_control(
        &state, &route, "late_results", json!({"since":before["cursor"]})
    ))).unwrap();
    assert_eq!(result["entries"].as_array().unwrap().len(), 1);
    assert_eq!(result["entries"][0]["call_key"], "head-answer");
    assert_eq!(result["entries"][0]["result"]["content"][0]["text"], "project route");
    let id = deterministic_tool_ask_request_id("reserved:broca", "head-answer");
    assert!(state.store.inbox_core_item_by_source("parent_answer_to_worker", "key", &id).unwrap().is_none());
}

#[tokio::test]
async fn held_worker_ask_withdraw_contract_refuses_an_earlier_or_different_scope() {
    use subc_protocol::Principal;

    let state = state_with_running_broca_task();
    let mut route = held_route();
    route.scope.as_mut().unwrap().scope_epoch = 2;
    negotiated_ask(&state, route.clone(), "scope-check", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "scope-check");
    let before = state.store.get(&id).unwrap().unwrap();
    let mut earlier = route.scope.clone().unwrap();
    earlier.scope_epoch = 1;
    let mut other_ref = route.scope.clone().unwrap();
    other_ref.scope_ref = "fedcba9876543210fedcba9876543210".into();
    let mut other_owner = route.scope.clone().unwrap();
    other_owner.owner = Principal::Reserved {
        module_id: "other".into(),
    };
    for scope in [None, Some(earlier), Some(other_ref), Some(other_owner)] {
        route.scope = scope;
        assert!(matches!(held_control(
            &state, &route, "tool.withdraw", json!({"call_key":"scope-check"})
        ), HandlerOutcome::Error { .. } | HandlerOutcome::ErrorWithDetail { .. }));
        assert_eq!(state.store.get(&id).unwrap().unwrap(), before);
        assert!(state.store.task_has_held_worker_ask(TASK_ID).unwrap());
    }
}

#[tokio::test]
async fn held_worker_ask_withdraw_contract_accepts_a_later_epoch_of_the_same_scope() {
    let state = state_with_running_broca_task();
    let mut route = held_route();
    negotiated_ask(&state, route.clone(), "scope-check", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "scope-check");

    route.scope.as_mut().unwrap().scope_epoch += 1;
    let answer = response_bytes(held_control(
        &state,
        &route,
        "tool.withdraw",
        json!({"call_key":"scope-check"}),
    ));
    assert_eq!(answer, br#"{"answer":"withdrawn"}"#);
    assert!(state.store.get(&id).unwrap().unwrap().canceled_at.is_some());
}

#[tokio::test]
async fn held_worker_ask_stale_incarnation_ack_cannot_delete_results() {
    let state = state_with_held_head_work();
    let route = held_route();
    negotiated_ask(&state, route.clone(), "restart-ack", "tool").await;
    head_answers_held_ask(&state, "restart-ack").await;
    let result: Value = serde_json::from_slice(&response_bytes(held_control(
        &state, &route, "late_results", json!({"since":null})
    ))).unwrap();
    let mut old_cursor = result["cursor"].clone();
    old_cursor["provider_incarnation"] = json!("previous-core-process");
    for (name, arguments) in [
        ("late_results", json!({"since":old_cursor})),
        ("late_results.ack", json!({"through":old_cursor})),
    ] {
        assert!(matches!(held_control(&state, &route, name, arguments),
            HandlerOutcome::Error { .. } | HandlerOutcome::ErrorWithDetail { .. }));
    }
    let replay: Value = serde_json::from_slice(&response_bytes(held_control(
        &state, &route, "late_results", json!({"since":null})
    ))).unwrap();
    assert_eq!(replay["entries"], result["entries"]);
    assert!(state.store.task_has_held_worker_ask(TASK_ID).unwrap());
}

async fn state_with_ended_held_head_ask(ended: &str) -> Arc<CoreState> {
    let state = state_with_held_head_work();
    negotiated_ask(&state, held_route(), "ended-answer", "tool").await;
    if ended != "withdrawn" {
        let task = state.store.get_task(TASK_ID).unwrap().unwrap();
        state.store.update_task_state(TASK_ID, &prefrontal_core::manager::TaskStateUpdate {
            task_state: Some(if ended == "terminal" { "cancelled" } else { "running" }.into()),
            started_at: (ended == "restarted").then(|| now_ms() as i64 + 1),
            ..Default::default()
        }, task.row_version, now_ms() as i64).unwrap();
    } else {
        held_control(&state, &held_route(), "tool.withdraw", json!({"call_key":"ended-answer"}));
    }
    state
}

#[tokio::test]
async fn held_worker_ask_head_answer_reports_withdrawn_or_ended_call() {
    for ended in ["withdrawn", "restarted"] {
        let state = state_with_ended_held_head_ask(ended).await;
        let reply = head_answers_held_ask(&state, "ended-answer").await;
        assert!(reply.ends_with("The worker's earlier question ended unanswered: its call is gone. This text was sent as a new message that names the question it answers."), "{ended}: {reply}");
        let id = deterministic_tool_ask_request_id("reserved:broca", "ended-answer");
        assert!(state.store.get(&id).unwrap().unwrap().answered_at.is_none());
    }
}

/// Text to the question's own id names the question it answers. Text to the
/// worker or its item is an ordinary message, whatever the worker once asked.
async fn assert_ended_held_ask_prompt_steers(ended: &str, seen: bool) {
    let ask_id = deterministic_tool_ask_request_id("reserved:broca", "ended-answer");
    for target in [ask_id.as_str(), TASK_ID, "wi_held_answer"] {
        let state = state_with_ended_held_head_ask(ended).await;
        assert_eq!(state.store.get_task(TASK_ID).unwrap().unwrap().task_state.as_deref(), Some("running"));
        assert!(state.store.task_has_ended_held_worker_ask(TASK_ID).unwrap());
        assert_eq!(state.store.get_active_for_task(TASK_ID).unwrap().is_some(), ended == "restarted");
        let at = if seen { mark_held_ask_seen(&state, "ended-answer") } else { now_ms() as i64 };
        let (reply, steers) = prompt_held_head_work(
            &state, target, "Continue with the safer route", "ended-ask-steer", at,
        ).await;
        assert!(reply.starts_with(&format!("{TASK_ID} prompt: accepted into run")), "{target}: {reply}");
        assert_eq!(steers.len(), 1, "{target}: {steers:?}");
        assert_eq!(steers[0]["backgroundTaskId"], TASK_ID);
        if target == ask_id {
            assert!(reply.ends_with("The worker's earlier question ended unanswered: its call is gone. This text was sent as a new message that names the question it answers."), "{target}: {reply}");
            assert_eq!(steers[0]["prompt"], "Your head's answer to your question \"Pick?\". That question's call ended before the answer came, so it arrives as this message:\n\nContinue with the safer route");
        } else {
            assert!(!reply.contains("question"), "{target}: {reply}");
            assert_eq!(steers[0]["prompt"], "Continue with the safer route");
        }
        assert_eq!(steers[0]["parentSessionId"], "ses_parent");
        assert_eq!(steers[0]["steerOnly"], true);
        let id = deterministic_tool_ask_request_id("reserved:broca", "ended-answer");
        assert!(state.store.get(&id).unwrap().unwrap().answered_at.is_none());
    }
}

#[tokio::test]
async fn held_worker_ask_running_withdrawn_prompt_is_a_steer() {
    assert_ended_held_ask_prompt_steers("withdrawn", true).await;
}

#[tokio::test]
async fn held_worker_ask_closed_answer_does_not_match_another_question_by_text() {
    let state = state_with_held_head_work();
    let route = held_route();
    negotiated_ask(&state, route.clone(), "already-answered", "tool").await;
    head_answers_held_ask(&state, "already-answered").await;
    let old = deterministic_tool_ask_request_id("reserved:broca", "already-answered");
    assert!(state.store.get(&old).unwrap().unwrap().answered_at.is_some());

    negotiated_ask(&state, route.clone(), "withdrawn-later", "tool").await;
    let latest = deterministic_tool_ask_request_id("reserved:broca", "withdrawn-later");
    assert_eq!(state.store.get(&old).unwrap().unwrap().question, state.store.get(&latest).unwrap().unwrap().question);
    held_control(&state, &route, "tool.withdraw", json!({"call_key":"withdrawn-later"}));

    let at = now_ms() as i64;
    let (reply, steers) = prompt_held_head_work(&state, &old, "Go ahead", "old-reply", at).await;
    assert!(reply.contains(&format!("question {old} is closed")), "{reply}");
    assert!(steers.is_empty(), "{steers:?}");

    let (_, steers) = prompt_held_head_work(&state, &latest, "Go ahead", "latest-reply", at).await;
    assert_eq!(steers.len(), 1, "{steers:?}");
    assert!(steers[0]["prompt"].as_str().unwrap().contains("your question \"Pick?\""));
}

#[tokio::test]
async fn held_worker_ask_cut_by_pause_is_named_in_the_next_head_prompt() {
    use prefrontal_core::effects::dispatch::DispatchOutcome;
    let state = state_with_held_head_work();
    let key = "pause-cut-ask";
    negotiated_ask(&state, held_route(), key, "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", key);
    let at = mark_held_ask_seen(&state, key);

    // Broca withdraws the held call when stopping the paused run.
    assert!(state.store.record_task_pause(
        TASK_ID, "ses_parent", "waiting for go-ahead", None, at,
    ).unwrap());
    let withdraw: Value = serde_json::from_slice(&response_bytes(held_control(
        &state, &held_route(), "tool.withdraw", json!({"call_key":key}),
    ))).unwrap();
    assert_eq!(withdraw["answer"], "withdrawn", "{withdraw}");
    assert!(state.store.get_active_for_task(TASK_ID).unwrap().is_none());

    *state.manager.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    let resumed = crate::work_tool_runtime::execute(
        &state, &route("ses_parent"), &json!({"action":"resume","id":TASK_ID}), "resume", at,
    ).await.unwrap().text;
    assert!(resumed.contains("resumed"), "{resumed}");
    assert!(!state.store.is_task_paused(TASK_ID).unwrap());

    let (_, steers) = prompt_held_head_work(&state, &id, "go ahead", "after-resume", at).await;
    assert_eq!(steers.len(), 1, "{steers:?}");
    assert_eq!(
        steers[0]["prompt"],
        "Your head's answer to your question \"Pick?\". That question's call ended before the answer came, so it arrives as this message:\n\ngo ahead",
    );
    assert_eq!(steers[0]["steerOnly"], true);
    assert!(state.store.get(&id).unwrap().unwrap().answered_at.is_none());
}

#[tokio::test]
async fn held_worker_ask_answered_during_pause_is_in_the_first_resume_input() {
    use prefrontal_base::test_support::worker_pause::SafeStopProbe;
    use prefrontal_core::effects::{dispatch::DispatchOutcome, EffectStore};
    use prefrontal_core_module::llm_runner_consumer::{
        decode_run_status_reply_for_test, message_marks_tests::send_worker_payload_for_test,
    };

    let item = "wi:ct_fa4e0000-0000-4000-8000-000000000031:0:s5";
    let state = state_with_held_head_work_item(item);
    state.store.set_task_substrate_run_json(TASK_ID, Some(&json!({
        "active_run_id":"run-current", "latest_run_id":"run-current",
        "plan":{"identity":"fixture","composition_digest":"fixture","send_id":"initial","baseline":{"state":"loaded"}},
    }).to_string()), now_ms() as i64).unwrap();
    *state.manager.work.llm_runner_status_override.lock().unwrap() = Some(
        decode_run_status_reply_for_test(json!({"state":"active","run_id":"run-current"})),
    );
    let stop = Arc::new(SafeStopProbe {
        person_stopped: Default::default(),
        entered: Default::default(), release: Default::default(), block: false, unknown: false,
    });
    *state.manager.work.pause_safe_stop_probe.lock().unwrap() = Some(Arc::clone(&stop));
    let key = "pause-then-answer";
    let held = response_bytes(negotiated_ask(&state, held_route(), key, "tool").await);
    let result: cortexkit_role_tool_provider::result::ToolResult =
        serde_json::from_slice(&held).unwrap();
    assert_eq!(result.held().unwrap().reason, "running");
    let at = mark_held_ask_seen(&state, key);
    let head = route("ses_parent");
    let paused = crate::work_tool_runtime::execute(
        &state, &head, &json!({"action":"pause","id":item}), "pause", at,
    ).await.unwrap().text;
    assert!(state.store.is_task_paused(TASK_ID).unwrap(), "{paused}");
    // The stop probe represents the runner ending its local wait without a withdrawal reaching core.
    tokio::time::timeout(std::time::Duration::from_secs(1), stop.entered.notified()).await.unwrap();
    let ask_id = deterministic_tool_ask_request_id("reserved:broca", key);
    let active = state.store.get_active_for_task(TASK_ID).unwrap().unwrap();
    assert_eq!(active.request_id, ask_id);

    let answer = "Build 519 released the simulator. The next turn is yours.";
    let receipt = crate::work_tool_runtime::execute(
        &state, &head, &json!({"action":"prompt","id":ask_id,"prompt":answer}), "answer", at,
    ).await.unwrap().text;
    assert!(
        receipt.starts_with(&format!("Answered parked ask {ask_id}:")),
        "{receipt}"
    );
    assert!(state.store.is_task_paused(TASK_ID).unwrap());

    *state.manager.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    let resumed = crate::work_tool_runtime::execute(
        &state, &head, &json!({"action":"resume","id":item}), "resume", at,
    ).await.unwrap().text;
    assert!(resumed.contains("resumed"), "{resumed}");
    assert!(!state.store.is_task_paused(TASK_ID).unwrap());
    let pause = state.store.get_task_pause(TASK_ID).unwrap().unwrap();
    let intent = state.store
        .get_intent(pause.resume_send_id.as_deref().unwrap())
        .unwrap().unwrap();
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    assert_eq!(payload["target_session_id"], SESSION);
    let wire = send_worker_payload_for_test(payload, true).await;
    let input = wire["prompt"].as_str().unwrap();
    assert_eq!(input.matches(answer).count(), 1, "first resume input: {input}");
    let framed = format!("Answer to your earlier question {ask_id} (\"Pick?\"):\n{answer}");
    assert!(input.contains(&framed), "first resume input: {input}");

    let result: Value = serde_json::from_slice(&response_bytes(held_control(
        &state, &held_route(), "late_results", json!({"since":null}),
    ))).unwrap();
    assert_eq!(result["entries"], json!([]), "the stopped call gets no second copy");
    let ask = state.store.get(&ask_id).unwrap().unwrap();
    assert!(ask.consumed_at.is_some());
    assert!(ask.canceled_at.is_none());
}

#[tokio::test]
async fn held_worker_ask_restarted_prompt_is_a_steer() {
    assert_ended_held_ask_prompt_steers("restarted", true).await;
}

#[tokio::test]
async fn held_worker_ask_unseen_restarted_prompt_is_a_steer() {
    assert_ended_held_ask_prompt_steers("restarted", false).await;
}

/// A worker can't read a message while its question's call is open, and the
/// message doesn't answer the question.
#[tokio::test]
async fn held_worker_ask_prompt_to_the_worker_leaves_the_question_open() {
    for target in [TASK_ID, "wi_held_answer"] {
        let state = state_with_held_head_work();
        negotiated_ask(&state, held_route(), "open", "tool").await;
        let id = deterministic_tool_ask_request_id("reserved:broca", "open");
        let at = mark_held_ask_seen(&state, "open");
        let (reply, steers) =
            prompt_held_head_work(&state, target, "Main moved, rebase later", "note", at).await;
        assert!(reply.starts_with(&format!("Sent to the worker as a message; it reads it when its question is answered. The question is still open: \"Pick?\". If this was the answer, send it with work(action=\"prompt\", id=\"{id}\", prompt=\"<your answer>\").\n{TASK_ID} prompt: accepted into run")), "{target}: {reply}");
        assert_eq!(steers.len(), 1, "{steers:?}");
        assert_eq!(steers[0]["prompt"], "Main moved, rebase later");
        assert!(state.store.get(&id).unwrap().unwrap().answered_at.is_none());
        assert!(head_answers_held_ask(&state, "open").await.starts_with("Answered parked ask"));
        let (again, steers) =
            prompt_held_head_work(&state, &id, "another answer", "again", at + 1).await;
        assert!(again.starts_with(&format!("Error: question {id} is closed, so nothing was sent.")), "{again}");
        assert_eq!(steers, Vec::<Value>::new());
    }
}

#[tokio::test]
async fn held_worker_ask_answered_prompt_stays_plain() {
    let state = state_with_held_head_work();
    let key = "already-answered";
    negotiated_ask(&state, held_route(), key, "tool").await;
    assert!(head_answers_held_ask(&state, key).await.starts_with("Answered parked ask"));

    let (reply, steers) = prompt_held_head_work(
        &state, TASK_ID, "Report the result", "plain-steer", now_ms() as i64,
    ).await;
    assert_eq!(steers.len(), 1, "{steers:?}");
    assert_eq!(steers[0]["prompt"], "Report the result");
    assert!(!reply.contains("earlier question ended unanswered"), "{reply}");
}

#[tokio::test]
async fn held_worker_ask_delivered_prompt_routes_to_follow_up_and_closes_ask() {
    use prefrontal_core::manager::{store::TaskCasOutcome, task_record::FinalizationIntentSpec};
    for target in [TASK_ID, "wi_held_answer"] {
        for ended in ["terminal", "withdrawn", "restarted"] {
            let state = state_with_ended_held_head_ask(ended).await;
            let task = state.store.get_task(TASK_ID).unwrap().unwrap();
            state.store.update_task_state(TASK_ID, &prefrontal_core::manager::TaskStateUpdate {
                task_state: Some("completed".into()), ..Default::default()
            }, task.row_version, now_ms() as i64).unwrap();
            let store = Arc::clone(&state.store);
            let reply = crate::work_tool_runtime::execute_with_call_stub(
                &state, &route("ses_parent"),
                &json!({"action":"prompt","id":target,"prompt":"Revise the delivered work"}),
                "delivered-follow-up", now_ms() as i64,
                Box::new(move |method, params| {
                    if method != "manager.prompt" { return None; }
                    assert_eq!(params["backgroundTaskId"], TASK_ID);
                    assert_eq!(params["prompt"], "Revise the delivered work");
                    assert_eq!(params["steerOnly"], true);
                    let task = store.get_task(TASK_ID).unwrap().unwrap();
                    let intent = FinalizationIntentSpec {
                        effect_id: "delivered-follow-up".into(), effect_type: "prompt_session".into(),
                        target_session: task.session_id.clone(), owner_provider: "broca".into(),
                        intent_epoch: 0, transport: None, payload_json: "{}".into(),
                        next_reconcile_at: now_ms() as i64, reconcile_deadline: None,
                    };
                    assert!(matches!(store.claim_follow_up(TASK_ID, task.row_version, &intent, now_ms() as i64).unwrap(), TaskCasOutcome::Applied { .. }));
                    Some(Ok(json!({"ok":true,"action":"follow_up","state":"running"})))
                }),
            ).await.unwrap().text;
            assert!(reply.starts_with(&format!("{TASK_ID} prompt: delivery is not confirmed yet; don't resend.")), "{target} {ended}: {reply}");
            let id = deterministic_tool_ask_request_id("reserved:broca", "ended-answer");
            let ask = state.store.get(&id).unwrap().unwrap();
            assert!(ask.answered_at.is_none());
            assert!(ask.canceled_at.is_some());
            assert!(state.store.get_active_for_task(TASK_ID).unwrap().is_none());
            assert!(!state.store.task_has_ended_held_worker_ask(TASK_ID).unwrap());
        }
    }
}

#[tokio::test]
async fn held_worker_ask_cancelled_prompt_with_ended_call_keeps_follow_up_refusal() {
    for (ended, seen) in [("terminal", true), ("withdrawn", true), ("restarted", true), ("restarted", false)] {
        let state = state_with_ended_held_head_ask(ended).await;
        let task = state.store.get_task(TASK_ID).unwrap().unwrap();
        state.store.update_task_state(TASK_ID, &prefrontal_core::manager::TaskStateUpdate {
            task_state: Some("cancelled".into()),
            ..Default::default()
        }, task.row_version, now_ms() as i64).unwrap();
        let at = if seen { mark_held_ask_seen(&state, "ended-answer") } else { now_ms() as i64 };
        let id = deterministic_tool_ask_request_id("reserved:broca", "ended-answer");
        let before = state.store.get(&id).unwrap().unwrap();
        let reply = crate::work_tool_runtime::execute(&state, &route("ses_parent"),
            &json!({"action":"prompt","id":id,"prompt":"project route"}),
            "terminal-steer", at).await.unwrap().text;
        assert_eq!(reply, "Not delivered: the call that asked this has ended, so the worker can't receive this answer. If it still needs it, include the answer when you steer or retry the worker.", "{ended}");
        assert_eq!(state.store.get(&id).unwrap().unwrap(), before);
    }
}

#[tokio::test]
async fn held_worker_ask_route_closure_is_not_a_withdraw() {
    let state = state_with_running_broca_task();
    let outcome = handle_ask_tool_call_until_cancelled(
        Arc::clone(&state),
        held_route(),
        ToolCallEnvelope {
            name: "ask".into(),
            arguments: json!({"question":"Pick?"}),
            call_key: Some("lineage:close".into()),
            ..Default::default()
        },
        "unused".into(),
        std::time::Duration::ZERO,
        None,
        std::future::ready(()),
    )
    .await;
    let reply: Value = serde_json::from_slice(&response_bytes(outcome)).unwrap();
    assert_eq!(reply["held"]["reason"], "running");
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:close");
    assert!(state.store.get(&id).unwrap().unwrap().canceled_at.is_none());
}

/// Broca freezes core's declaration from the route it fetches the plan on, which
/// does not negotiate held-reply/v1. If only negotiated routes saw
/// `late_results`, no worker plan would declare it and no ask could carry a
/// call_key. Advertise the held-ask capability on every Broca route.
#[test]
fn every_broca_route_sees_held_asks_declared_and_only_broca() {
    let mut fetch = held_route();
    fetch.held_reply_v1 = false;
    fetch.scope = None;
    assert!(held_worker_asks::advertised(&fetch));
    assert!(!held_worker_asks::negotiated(&fetch));
    let mut other = held_route();
    other.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: "thalamus-harness".into(),
    });
    assert!(!held_worker_asks::advertised(&other));
}

#[test]
fn held_worker_ask_catalog_advertises_shared_result_and_feed() {
    let catalog =
        json!({"generation":4,"catalog_digest":"old","tools":[{"name":"ask"},{"name":"read"}]});
    let full =
        prefrontal_core_module::forwarding_provider::held_worker_catalog(catalog.clone(), false);
    assert_eq!(full["capabilities"]["late_results"], true);
    assert_eq!(full["tools"][0]["result_format"], "tool-result/v1");
    assert!(full["tools"][1].get("result_format").is_none());
    let digest = prefrontal_core_module::forwarding_provider::held_worker_catalog(catalog, true);
    assert_eq!(
        digest,
        json!({"generation":4,"catalog_digest":full["catalog_digest"]})
    );
}

#[tokio::test]
async fn held_worker_ask_repeat_waits_for_durable_admission() {
    let state = state_with_running_broca_task();
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:repeat");
    let gate = state.manager.inbox.try_lock_broca_ask_delivery(&id).unwrap();
    let repeated_state = Arc::clone(&state);
    let repeat = tokio::spawn(async move {
        negotiated_ask(&repeated_state, held_route(), "lineage:repeat", "tool").await
    });
    tokio::task::yield_now().await;
    assert!(
        !repeat.is_finished(),
        "a held reply requires a durable admission"
    );
    assert!(!state.store.is_held_worker_ask(&id).unwrap());
    drop(gate);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), repeat)
        .await
        .unwrap()
        .unwrap();
    let reply: Value = serde_json::from_slice(&response_bytes(outcome)).unwrap();
    assert_eq!(reply["held"]["reason"], "running");
    assert!(state.store.is_held_worker_ask(&id).unwrap());
}

#[tokio::test]
async fn held_worker_ask_inline_files_belong_to_its_head_without_granting_artifact_access() {
    use prefrontal_core_module::artifacts_v2;
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let state = state_with_running_broca_task();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let head = state.store.create_agent_row(&CreateAgentRow {
        name: "Task head".into(), tag: "test".into(), role: AgentRole::Assistant,
        project_id: None, workspace_id: None, persona_ref: None,
        residence: AgentResidence { machine_id: machine.machine_id, harness: ResidenceHarness::OpenCode,
            address_json: r#"{"server":"local","session":"ses_parent","version":1}"#.into(),
            epoch: 0, state: ResidenceState::Live },
        created_at_ms: 1,
    }).unwrap();
    let call = |key: &'static str, arguments: Value| {
        let state = Arc::clone(&state);
        async move {
            let envelope = ToolCallEnvelope { name: "ask".into(), call_key: Some(key.into()),
                tool_call_id: Some(key.into()), arguments, ..Default::default() };
            serde_json::from_slice::<Value>(&response_bytes(handle_ask_tool_call_for_test(
                state, held_route(), envelope, "unused".into(), std::time::Duration::ZERO,
            ).await)).unwrap()
        }
    };
    let existing = artifacts_v2::create_artifact(json!({"kind": "file", "title": "existing.txt", "mime": "text/plain", "bytes_b64": "b2s=", "size": 2}),
        &state.store, &artifacts_v2::ArtifactCaller { agent_id: head.agent_id.clone(), project_id: None },
    ).unwrap();
    let refused = call("existing", json!({"question": "Read?", "artifact_ids": [existing["artifact_id"]]})).await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert!(pending_ids(&state).is_empty());
    let parsed = ParsedToolAttachments { staged: vec![dispatch::StagedAskAttachment {
        attachment_id: "att_existing".into(), title: "existing.txt".into(), mime: "text/plain".into(),
    }], ..Default::default() };
    assert!(plan_tool_artifacts(&state, &held_route(), parsed).is_err());

    let reply = call("inline-file", json!({"question": "Read these notes?", "attachments": [
        {"title": "notes.txt", "mime": "text/plain", "contentB64": "aGVsbG8="}
    ]})).await;
    assert_eq!(reply["held"]["reason"], "running", "{reply}");
    let id = deterministic_tool_ask_request_id("reserved:broca", "inline-file");
    assert!(state.store.is_held_worker_ask(&id).unwrap());
    assert_eq!(state.store.ask_attachment_count(&id).unwrap(), 0);
    let pointers = state.store.ask_artifact_pointers(&id).unwrap();
    assert_eq!(pointers.len(), 1);
    let artifact = state.store.artifact(&pointers[0].artifact_id).unwrap().unwrap();
    assert_eq!(artifact.owner_agent_id, head.agent_id);
    assert!(artifact.sealed);
    assert_eq!(artifact.kind, prefrontal_core_store::ArtifactKind::File);
    assert_eq!(artifact.title, "notes.txt");
    assert_eq!(artifact.mime, "text/plain");
    assert_eq!(artifacts_v2::read_core_file(&state.store, &artifact.artifact_id).unwrap(), b"hello");
    let reply = call("inline-append", json!({"action": "append", "request_id": id, "text": "More notes.",
        "attachments": [{"title": "more.txt", "mime": "text/plain", "contentB64": "bW9yZQ=="}]
    })).await;
    assert_eq!(reply["isError"], false, "{reply}");
    let pointers = state.store.ask_artifact_pointers(&id).unwrap();
    assert_eq!(pointers.len(), 2);
    assert_eq!(state.store.ask_attachment_count(&id).unwrap(), 0);
    let appended = state.store.artifact(&pointers[1].artifact_id).unwrap().unwrap();
    assert_eq!(appended.owner_agent_id, head.agent_id);
    assert_eq!(artifacts_v2::read_core_file(&state.store, &appended.artifact_id).unwrap(), b"more");
}

#[tokio::test]
async fn held_worker_ask_inline_file_without_an_owning_head_is_refused() {
    let state = state_with_running_broca_task();
    let call = ToolCallEnvelope { name: "ask".into(), call_key: Some("ownerless-file".into()),
        arguments: json!({"question": "Read?", "attachments": [
            {"title": "notes.txt", "mime": "text/plain", "contentB64": "aGVsbG8="}
        ]}), ..Default::default()
    };
    let reply: Value = serde_json::from_slice(&response_bytes(handle_ask_tool_call_for_test(
        Arc::clone(&state), held_route(), call, "unused".into(), std::time::Duration::ZERO,
    ).await)).unwrap();
    assert_eq!(reply["isError"], true, "{reply}");
    assert!(pending_ids(&state).is_empty(), "an ownerless file must never be silently omitted");
}

#[tokio::test]
async fn held_worker_ask_negotiates_and_legacy_reply_is_byte_identical() {
    let state = state_with_running_broca_task();
    let mut legacy = held_route();
    legacy.held_reply_v1 = false;
    let bytes = response_bytes(negotiated_ask(&state, legacy, "lineage:42", "legacy").await);
    let id = deterministic_tool_ask_request_id(SESSION, "legacy");
    let expected = format!("{{\"content\":[{{\"text\":\"Still waiting for the answer to {id}. The held call's wait window has ended, and your ask stays open. Do not ask again. End your turn now; the answer arrives as your next message and starts a new turn.\",\"type\":\"text\"}}],\"isError\":false,\"structuredContent\":{{\"parked\":true,\"request_id\":\"{id}\",\"status\":\"still_waiting\"}}}}");
    assert_eq!(bytes, expected.as_bytes());
    assert!(!state.store.is_held_worker_ask(&id).unwrap());

    let state = state_with_running_broca_task();
    let bytes = response_bytes(
        negotiated_ask(&state, held_route(), "lineage:42", "unrelated-tool-id").await,
    );
    let result: cortexkit_role_tool_provider::result::ToolResult =
        serde_json::from_slice(&bytes).unwrap();
    cortexkit_role_tool_provider::result::validate(&result).unwrap();
    assert_eq!(result.held().unwrap().reason, "running");
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:42");
    assert!(state.store.is_held_worker_ask(&id).unwrap());
    // Replays use the carrier's call key, even if the transport tool id changes.
    assert_eq!(
        response_bytes(negotiated_ask(&state, held_route(), "lineage:42", "different").await),
        bytes
    );
    assert_eq!(pending_ids(&state), vec![id]);
}

/// A held result is kept under the call's scope and call_key, so an ask whose
/// route has no scope stamp, or whose call has no call_key, takes the ordinary
/// waiting path instead of being refused. A Broca worker can legitimately send
/// either shape, and refusing it would leave the worker unable to ask.
#[tokio::test]
async fn held_worker_ask_without_scope_or_call_key_takes_the_ordinary_path() {
    let state = state_with_running_broca_task();
    let mut no_scope = held_route();
    no_scope.scope = None;
    let text =
        String::from_utf8(response_bytes(negotiated_ask(&state, no_scope, "lineage:1", "tool").await))
            .unwrap();
    assert!(text.contains("\"still_waiting\""), "{text}");
    assert!(!text.contains("\"held\""), "{text}");
    let unscoped = pending_ids(&state);
    assert_eq!(unscoped.len(), 1, "the unscoped ask is recorded on the ordinary path");
    assert!(!state.store.is_held_worker_ask(&unscoped[0]).unwrap());
    let state = state_with_running_broca_task();
    let outcome = handle_ask_tool_call_for_test(
        Arc::clone(&state),
        held_route(),
        ToolCallEnvelope {
            name: "ask".into(),
            arguments: json!({"question":"Pick?"}),
            ..Default::default()
        },
        "unused".into(),
        std::time::Duration::ZERO,
    )
    .await;
    let bytes = response_bytes(outcome);
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.contains("\"still_waiting\""), "{text}");
    assert!(!text.contains("\"held\""), "{text}");
    let pending = pending_ids(&state);
    assert_eq!(pending.len(), 1, "the ask is recorded on the ordinary path");
    assert!(!state.store.is_held_worker_ask(&pending[0]).unwrap());
}

#[tokio::test]
async fn held_worker_ask_parent_answer_feed_ack_and_withdraw() {
    let state = state_with_running_broca_task();
    let route = held_route();
    negotiated_ask(&state, route.clone(), "lineage:9", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:9");
    state
        .store
        .persist_answer(&id, "project route", 100)
        .unwrap();
    let reply: Value = serde_json::from_slice(&response_bytes(held_control(
        &state,
        &route,
        "late_results",
        json!({"since":null}),
    )))
    .unwrap();
    let entries = reply["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["custodian"], "reserved:broca");
    assert_eq!(entries[0]["call_key"], "lineage:9");
    assert_eq!(entries[0]["owner"], prefrontal_core::module_name!("reserved:", ""));
    assert_eq!(entries[0]["ref"], route.scope.as_ref().unwrap().scope_ref);
    assert_eq!(entries[0]["result"]["content"][0]["text"], "project route");
    assert!(state.store.task_has_held_worker_ask(TASK_ID).unwrap());
    assert_eq!(
        response_bytes(held_control(
            &state,
            &route,
            "late_results.ack",
            json!({"through":reply["cursor"]})
        )),
        b"{}"
    );
    assert!(!state.store.task_has_held_worker_ask(TASK_ID).unwrap());
    let empty: Value = serde_json::from_slice(&response_bytes(held_control(
        &state,
        &route,
        "late_results",
        json!({"since":null}),
    )))
    .unwrap();
    assert_eq!(empty["entries"], json!([]));

    negotiated_ask(&state, route.clone(), "lineage:10", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:10");
    let withdrawn = response_bytes(held_control(
        &state,
        &route,
        "tool.withdraw",
        json!({"call_key":"lineage:10"}),
    ));
    assert_eq!(withdrawn, br#"{"answer":"withdrawn"}"#);
    assert!(state.store.get(&id).unwrap().unwrap().canceled_at.is_some());
    assert!(matches!(
        state.store.persist_answer(&id, "too late", 200).unwrap(),
        prefrontal_core::ask::types::PersistAnswerResult::Canceled(_)
    ));
    let empty: Value = serde_json::from_slice(&response_bytes(held_control(
        &state,
        &route,
        "late_results",
        json!({"since":null}),
    )))
    .unwrap();
    assert_eq!(empty["entries"], json!([]));
}

#[tokio::test]
async fn held_worker_ask_withdraw_after_parent_answer_returns_feed_result() {
    let state = state_with_running_broca_task();
    let route = held_route();
    negotiated_ask(&state, route.clone(), "lineage:11", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:11");
    state.store.persist_answer(&id, "project route", 100).unwrap();
    let answer: Value = serde_json::from_slice(&response_bytes(held_control(
        &state,
        &route,
        "tool.withdraw",
        json!({"call_key":"lineage:11"}),
    )))
    .unwrap();
    let feed: Value = serde_json::from_slice(&response_bytes(held_control(
        &state,
        &route,
        "late_results",
        json!({"since":null}),
    )))
    .unwrap();
    assert_eq!(feed["entries"][0]["call_key"], "lineage:11");
    assert_eq!(feed["entries"][0]["result"]["content"][0]["text"], "project route");
    assert_eq!(answer["answer"], "completed", "{answer}");
    assert_eq!(answer["result_retained"], true);
    assert_eq!(answer["result"], feed["entries"][0]["result"]);
}

#[tokio::test]
async fn held_worker_ask_repeated_withdraw_tracks_result_retention() {
    let state = state_with_running_broca_task();
    let route = held_route();
    negotiated_ask(&state, route.clone(), "lineage:repeat", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:repeat");
    state.store.persist_answer(&id, "project route", 100).unwrap();
    let withdraw = || {
        response_bytes(held_control(
            &state,
            &route,
            "tool.withdraw",
            json!({"call_key":"lineage:repeat"}),
        ))
    };
    let retained = withdraw();
    let answer: Value = serde_json::from_slice(&retained).unwrap();
    assert_eq!(answer["answer"], "completed", "{answer}");
    assert_eq!(answer["result_retained"], true);
    assert_eq!(withdraw(), retained);

    let feed: Value = serde_json::from_slice(&response_bytes(held_control(
        &state,
        &route,
        "late_results",
        json!({"since":null}),
    )))
    .unwrap();
    assert_eq!(
        response_bytes(held_control(
            &state,
            &route,
            "late_results.ack",
            json!({"through":feed["cursor"]}),
        )),
        b"{}"
    );
    let outcome_only = withdraw();
    assert_eq!(
        serde_json::from_slice::<Value>(&outcome_only).unwrap(),
        json!({"answer":"completed", "result_retained":false, "outcome":"ok"}),
    );
    assert_eq!(withdraw(), outcome_only);
}

#[tokio::test]
async fn held_worker_ask_feed_and_ack_require_attested_broca() {
    let state = state_with_running_broca_task();
    negotiated_ask(&state, held_route(), "lineage:protected", "tool").await;
    let id = deterministic_tool_ask_request_id("reserved:broca", "lineage:protected");
    for principal in [
        None,
        Some(subc_protocol::Principal::Direct),
        Some(subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        }),
        Some(subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        }),
    ] {
        let mut route = held_route();
        route.carrier = principal.clone();
        // Any other caller polling late results gets core's own empty feed
        // (core declares call-yield on head routes, which requires one), never
        // Broca's held asks.
        let feed: Value = serde_json::from_slice(&response_bytes(held_control(
            &state,
            &route,
            "late_results",
            json!({"since":null}),
        )))
        .unwrap();
        assert_eq!(feed["entries"], json!([]), "{principal:?}");
        let HandlerOutcome::Error { code, message } = held_control(
            &state,
            &route,
            "tool.withdraw",
            json!({"carrier":"reserved:broca"}),
        ) else {
            panic!("must refuse")
        };
        assert_eq!(code, "broca_required");
        assert!(message.contains("reserved:broca"));
        assert!(state.store.get(&id).unwrap().unwrap().canceled_at.is_none());
        assert!(state.store.is_held_worker_ask(&id).unwrap());
    }
}

/// Exercise the production ask writer without a transport keepalive sender.
async fn handle_ask_tool_call_for_test(
    state: Arc<CoreState>,
    route: RouteContext,
    call: ToolCallEnvelope,
    fallback_tool_call_id: String,
    wait_limit: std::time::Duration,
) -> HandlerOutcome {
    handle_ask_tool_call_with_fallback_id(
        state,
        route,
        call,
        fallback_tool_call_id,
        wait_limit,
        None,
    )
    .await
}
