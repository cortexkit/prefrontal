use prefrontal_base::test_support::runner::ScriptedBroca;
use prefrontal_campaign::consult::seat_prompt::{seat_surface, PreviousSeatSession, SeatPrompt};
use prefrontal_core::consult::ConsultCasOutcome;

use super::*;

#[tokio::test]
async fn catalog_panelist_sends_its_granted_tools_in_the_fonso_scope() {
    let rt = runtime();
    rt.campaign.consult.use_manual_drives_for_test();
    let member = member();
    let id = "ct_catalog_panelist_scope";
    let before = start_consult(&rt, id, &member);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let owner = crate::entorhinal_sessions::initiating_agent(&rt.store, "parent").unwrap();
    let mut wire = Wire::default();
    let mut role = wire.role("@cortexkit/role-panel-a", TEMPLATE);
    role.root = true;
    let wire = Arc::new(wire);
    let root = ScratchDir::new("catalog-panelist-scope");
    let consumer = attach(&rt, &root, wire.clone());
    let wake = Arc::new(Refresh::default());
    let follower = start_follower(&consumer, &wake);
    publish(&consumer, &wire, &wake, "install-a", &[role]).await;

    let mut provider = provider(json!({"type":"object", "properties":{"path":{"type":"string"}}}));
    provider.preset = Some("reader".into());
    let _providers = Providers::set(vec![provider.clone()]);
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "session.send" => json!({"state":"active", "run_id":request["params"]["send_id"]}),
                "session.baseline" => json!({"state":"not_yet"}),
                "run.status" => json!({"state":"completed", "run_id":request["params"]["run_id"]}),
                other => panic!("unexpected runner request {other}"),
            })
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1","ops":["session.send","session.baseline","run.status"]}],
        "capabilities":["plans","structured_output"],
    });
    let open = |rt: &ManagerRuntime| {
        *rt.campaign.consult_probe_script.lock().unwrap() = None;
        rt.work
            .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    };
    let prepare = |rt: &Arc<ManagerRuntime>,
                   snapshot: &ConsultSnapshot,
                   slot,
                   material: PanelistMaterial,
                   previous,
                   text: String| {
        rt.campaign
            .prepare_panel_seat_attempt(
                rt.owned_campaign_ports(),
                snapshot,
                &format!("slot{slot}:mock/member"),
                1,
                &member,
                SeatPrompt {
                    text,
                    layout: json!({"mode":"append_only"}),
                },
                material,
                100_000,
                previous,
                |layout| Some(json!({"prompt_layout":layout}).to_string()),
                Some(true),
            )
            .unwrap()
    };
    open(&rt);
    let first = prepare(
        &rt,
        &before,
        0,
        resolve(&rt, &before.consult, true, &provider).await,
        Err("first_round"),
        "First round".into(),
    );
    send(&rt, &first).await;
    let (plan, stamp) = scoped_send(&rt, &runner, &first, &owner);
    assert_surface(&rt, &first, &plan, &stamp);

    let another = prepare(
        &rt,
        &before,
        1,
        resolve(&rt, &before.consult, true, &provider).await,
        Err("first_round"),
        "Another seat".into(),
    );
    send(&rt, &another).await;
    let (other_plan, _) = scoped_send(&rt, &runner, &another, &owner);
    let order = |plan: &Value| {
        plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["provider"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(order(&plan), order(&other_plan));
    assert_eq!(plan["composition"], other_plan["composition"]);

    let now = crate::clock::now_ms();
    rt.store
        .record_member_verdict(&first.attempt_id, &first.subject_key, "{}", "{}", now)
        .unwrap();
    assert_eq!(row(&rt, &first).state, LlmAttemptState::Replied);
    let ConsultCasOutcome::Applied { phase_epoch } = rt
        .store
        .transition_consult(
            id,
            ConsultPhase::Fanout,
            before.consult.phase_epoch,
            ConsultPhase::Merge,
            0,
            now,
        )
        .unwrap()
    else {
        panic!("expected the first round to enter merge")
    };
    let next = PanelRoundInput {
        consult_id: id.into(),
        round: 1,
        panel_json: json!([member]).to_string(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "round-two".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    assert!(matches!(
        rt.store
            .enter_fanout(ConsultPhase::Merge, phase_epoch, &next, now)
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
    let rt = restart(&rt);
    let consumer = attach(&rt, &root, wire);
    consumer.read_install_target().await.unwrap();
    open(&rt);
    let after = snapshot(&rt, id);
    let inline: Value = serde_json::from_str(&first.send_payload_json).unwrap();
    let previous = PreviousSeatSession {
        attempt_id: first.attempt_id.clone(),
        session_id: first.session_id.clone(),
        send_id: first.send_id.clone(),
        model: inline["model"].clone(),
        conversation_key: inline["conversation_key"].as_str().unwrap().into(),
        surface: seat_surface(&inline).unwrap(),
        reply_tokens: Some(0),
    };
    let next = prepare(
        &rt,
        &after,
        0,
        resolve(&rt, &after.consult, true, &provider).await,
        Ok(&previous),
        "First round\n\nSecond round".into(),
    );
    assert_eq!(next.session_id, first.session_id);
    send(&rt, &next).await;
    let (continued, renewed) = scoped_send(&rt, &runner, &next, &owner);
    assert!(
        continued.is_null(),
        "the runner keeps the session's applied plan"
    );
    assert_eq!(renewed.scope_ref, stamp.scope_ref);
    assert_surface(&rt, &first, &plan, &renewed);
}

async fn send(rt: &Arc<ManagerRuntime>, attempt: &LlmAttemptRecord) {
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), attempt, crate::clock::now_ms())
        .await;
    let sent = row(rt, attempt);
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
}

fn scoped_send(
    rt: &ManagerRuntime,
    runner: &ScriptedBroca,
    attempt: &LlmAttemptRecord,
    owner: &str,
) -> (Value, subc_protocol::scope::ScopeStamp) {
    let calls = runner.scoped_calls.lock().unwrap();
    let (_, request, recorded) = calls
        .iter()
        .find(|(_, request, _)| {
            request["method"] == "session.send" && request["params"]["send_id"] == attempt.send_id
        })
        .expect("panelist send must use the Fonso's scope");
    let row = rt
        .store
        .session_scope_for_ref(&recorded.scope_ref)
        .unwrap()
        .unwrap();
    let head = rt.store.session_scope_for_agent(owner).unwrap().unwrap();
    let parent = row.parent.as_ref().unwrap();
    assert_eq!(parent.scope_ref, head.scope_ref);
    assert_eq!(parent.scope_epoch, head.scope_epoch);
    assert_eq!(row.scope_epoch, recorded.scope_epoch);
    let mut stamp = crate::outbound_scope::test_stamp(None);
    stamp.scope_ref = recorded.scope_ref.clone();
    stamp.scope_epoch = recorded.scope_epoch;
    assert!(request["params"].get("tools").is_none());
    assert!(request["params"].get("system").is_none());
    assert_eq!(
        request["params"]["structured_output"]["mode"],
        "submit_tool"
    );
    (request["params"]["plan"].clone(), stamp)
}

fn assert_surface(
    rt: &ManagerRuntime,
    first: &LlmAttemptRecord,
    plan: &Value,
    stamp: &subc_protocol::scope::ScopeStamp,
) {
    let inline: Value = serde_json::from_str(&first.send_payload_json).unwrap();
    let items = plan["tool_items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let core = items
        .iter()
        .find(|item| item["provider"] == prefrontal_core::MODULE_ID)
        .unwrap();
    let foreign = items
        .iter()
        .find(|item| item["provider"] == "fixture-provider")
        .unwrap();
    assert_eq!(foreign["preset"], "reader");
    assert_eq!(
        foreign["params"]["exclude"],
        json!(["submit_result", "unlisted"])
    );
    let composition = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == "fixture-provider")
        .unwrap();
    assert!(composition["tools"]
        .as_array()
        .unwrap()
        .contains(&json!({"name":"panel_read", "capabilities":["code.read/v1"]})));
    let fetch = |request| {
        rt.repository_session_catalog(&first.session_id, Some(stamp), &request)
            .unwrap()
            .unwrap()
    };
    let local_tools = fetch(json!({"preset":"reader", "params":core["params"]}));
    let provider_tools =
        crate::test_runtime::panels::fixture_provider_catalog("fixture-provider", foreign).unwrap();
    let by_name = |declarations: Vec<&Value>| {
        declarations
            .into_iter()
            .map(|tool| {
                (
                    tool["name"].as_str().unwrap().to_owned(),
                    (tool["description"].clone(), tool["input_schema"].clone()),
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        by_name(
            local_tools["tools"]
                .as_array()
                .unwrap()
                .iter()
                .chain(provider_tools["tools"].as_array().unwrap())
                .collect()
        ),
        by_name(inline["tools"].as_array().unwrap().iter().collect())
    );
    let text = &plan["system_text_items"][0];
    assert_eq!(text["provider"], prefrontal_core::MODULE_ID);
    let text = fetch(
        json!({"params":{}, "system_text":{"preset":text["preset"], "params":text["params"]}}),
    );
    assert_eq!(text["system_text"]["text"], inline["system"]);
}
