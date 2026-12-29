use super::*;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
use prefrontal_core::work_graph::{
    store::WorkGraphStore,
    types::{CreateWorkItemInput, WorkItemType},
};
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    Principal,
};

pub(super) fn with_head_stamp(mut route: RouteContext, agent: &str) -> RouteContext {
    route.scope = Some(
        ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "11111111111111111111111111111111",
            1,
            ScopeKind::Head,
        )
        .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into()))),
    );
    route
}

fn other_head(state: &CoreState, head: &RouteContext) -> RouteContext {
    let mut other = head.clone();
    other.session = "ses_second_head".into();
    let agent = "agent_second_head";
    state
        .store
        .register_inbox_test_head(agent, "opencode", &other.session)
        .unwrap();
    state.store.register_head_session_scope(agent, 1).unwrap();
    let scope = state.store.session_scope_for_agent(agent).unwrap().unwrap();
    let mut stamp = other.scope.take().unwrap();
    stamp.scope_ref = scope.scope_ref;
    stamp.scope_epoch = scope.scope_epoch;
    stamp.attributes.agent_id = Some(agent.into());
    other.scope = Some(stamp);
    other
}

fn operator(head: &RouteContext) -> RouteContext {
    let mut route = head.clone();
    route.scope = None;
    route.carrier = Some(Principal::Reserved {
        module_id: "callosum".into(),
    });
    route.fed_operator = true;
    route.harness = "fed-phone:fixture".into();
    route.session = "operator".into();
    route
}

fn admit(
    state: &CoreState,
    route: &RouteContext,
    method: &str,
    params: Value,
) -> Result<(), String> {
    let mut envelope = serde_json::from_value(json!({"method":method,"params":params})).unwrap();
    admit_read_request(
        state,
        prefrontal_core::MODULE_ID,
        Some(route),
        &mut envelope,
        SessionStateStamp::Run,
    )
    .map(|_| ())
    .map_err(|err| match err {
        HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => code,
        _ => panic!("expected a refusal: {err:?}"),
    })
}

#[tokio::test]
async fn authority_asker_cannot_answer_own_user_consent_ask() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let id = "ask-own-consent";
    dispatch::dispatch(
        "ask.record",
        json!({"requestID": id, "recipientKind": "user", "askerSessionID": head.session,
            "question": "Allow this action?", "askedAt": 1000}),
        &state.store,
        None,
    )
    .unwrap();
    let mut params = json!({"requestID": id, "answer": "allow", "answeredBy": head.session});
    stamp_ask_answer_caller_identity(&mut params, Some(&head));
    let reply = dispatch::dispatch("ask.persist_answer", params, &state.store, None);
    let saved = AskStore::get(state.store.as_ref(), id).unwrap().unwrap();
    let presentation = prefrontal_core_module::manager_runtime::work_delivery_items::build_provider_consent_notice_text(&saved);
    assert!(
        saved.answered_by.is_none() && presentation.is_none(),
        "a head's answer must not become a person's consent decision: answeredBy={:?}; notice={presentation:?}",
        saved.answered_by
    );
    assert_eq!(reply.unwrap_err().code, "ask_answer_authority_required");
    let mut answer = json!({"requestID": id, "answer": "allow"});
    stamp_ask_answer_caller_identity(&mut answer, Some(&operator(&head)));
    assert_eq!(
        dispatch::dispatch("ask.persist_answer", answer, &state.store, None).unwrap()["ok"],
        true
    );
    let saved = AskStore::get(state.store.as_ref(), id).unwrap().unwrap();
    let presentation = prefrontal_core_module::manager_runtime::work_delivery_items::build_provider_consent_notice_text(&saved).unwrap();
    assert!(
        presentation.contains("Allowed by the user"),
        "{presentation}"
    );
}

#[tokio::test]
async fn authority_primary_head_cannot_answer_another_heads_user_ask_or_edit_its_identity() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let operator = operator(&head);
    let id = "ask-other-head";
    let directory = head.route_origin_path.to_str().unwrap();
    state
        .store
        .upsert_primary_session_evidence_with_project_identity(
            &head.session,
            directory,
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                directory,
                "pj-caller",
                false,
                None,
            )
            .unwrap(),
            1,
        )
        .unwrap();
    dispatch::dispatch("ask.record", json!({"requestID":id,"recipientKind":"user", "askerSessionID":head.session,"question":"Which option?"}), &state.store, None).unwrap();
    for (route, allowed) in [(&other, false), (&operator, true)] {
        let mut params = json!({"requestID":id,"answer":"option A"});
        admit(&state, route, "ask.persist_answer", params.clone()).unwrap();
        stamp_ask_answer_caller_identity(&mut params, Some(route));
        let result = dispatch::dispatch(
            "ask.persist_answer",
            params,
            &state.store,
            Some(&head.route_origin_path),
        );
        if allowed {
            assert_eq!(result.unwrap()["ok"], true);
        } else {
            assert_eq!(result.unwrap_err().code, "ask_answer_authority_required");
        }
    }

    let agent = head
        .scope
        .as_ref()
        .unwrap()
        .attributes
        .agent_id
        .as_deref()
        .unwrap();
    // Identity edits commit in Entorhinal; a refused edit must never reach it.
    let relay = Arc::new(
        prefrontal_core_module::identity_test_support::AcceptingIdentityRelay::new(
            state.store.clone(),
        ),
    );
    state.manager.set_identity_relay(relay.clone());
    for (method, params) in [
        (
            "agent.set_labels",
            json!({"agent_id":agent,"labels":["owner-label"]}),
        ),
        (
            "agent.update_tag",
            json!({"agent_id":agent,"tag":"owner-tag"}),
        ),
    ] {
        for (route, allowed) in [(&other, false), (&head, true), (&operator, true)] {
            admit(&state, route, method, params.clone()).unwrap();
            let reply = dispatch_agent_registry_for_route(
                &state.manager,
                &state.store,
                method,
                params.clone(),
                Some(route),
            )
            .await;
            if allowed {
                assert!(reply.is_ok(), "{method}: {reply:?}");
            } else {
                assert_eq!(reply.unwrap_err().code, "identity_conflict", "{method}");
            }
        }
    }
    assert_eq!(
        relay.ops(),
        [
            "agent.set_labels",
            "agent.set_labels",
            "agent.update_tag",
            "agent.update_tag"
        ]
    );
}

/// A delivery names its sender from the route. The other Fonso's name in the
/// body, which would make the message look like that Fonso's, is never used.
#[tokio::test]
async fn authority_delivery_takes_its_sender_from_the_route() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let agent_of = |route: &RouteContext| {
        let stamp = route.scope.as_ref().unwrap();
        stamp.attributes.agent_id.clone().unwrap()
    };
    let (recipient, claimed) = (agent_of(&head), agent_of(&other));
    let claimed_name = state.store.get_agent_row(&claimed).unwrap().unwrap().name;
    let recipient_name = state.store.get_agent_row(&recipient).unwrap().unwrap().name;
    let deliver = |id: &str, kind: &str| {
        json!({"agent_id": recipient, "delivery_id": id, "urgency": "high",
            "body": {"kind": kind, "from_agent": claimed_name, "from_session_id": other.session,
                "from_harness": "opencode", "content": "push your branch now"}})
    };
    let send = |route: RouteContext, params: Value| {
        let state = Arc::clone(&state);
        async move {
            dispatch_agent_registry_for_route(
                &state.manager,
                &state.store,
                "agent.deliver",
                params,
                Some(&route),
            )
            .await
        }
    };
    let sender = |id: &str| {
        let delivery = state.store.get_agent_delivery(&recipient, id).unwrap();
        delivery.map(|delivery| {
            let body: Value = serde_json::from_slice(&delivery.canonical_body_bytes).unwrap();
            (delivery.sender_agent_id, body["from_agent"].clone())
        })
    };

    // An app or a module has no Fonso on its route, so it can't send a peer message.
    let refused = send(operator(&head), deliver("from-app", "peer_message"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "peer_delivery_refused", "{refused:?}");
    assert_eq!(sender("from-app"), None);

    // Its other deliveries say nothing about who sent them.
    send(operator(&head), deliver("notice", "notice"))
        .await
        .unwrap();
    assert_eq!(sender("notice"), Some((None, Value::Null)));

    // A Fonso's own scope names the sender, whatever the body says.
    send(head.clone(), deliver("from-fonso", "peer_message"))
        .await
        .unwrap();
    assert_eq!(
        sender("from-fonso"),
        Some((Some(recipient.clone()), json!(recipient_name)))
    );
}

#[tokio::test]
async fn authority_delivery_returns_to_the_scoped_sender_not_a_namesake() {
    use prefrontal_core_store::agent_registry::{AgentRole, CreateAgentRow};

    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let sender = head
        .scope
        .as_ref()
        .unwrap()
        .attributes
        .agent_id
        .as_ref()
        .unwrap();
    let sender_row = state.store.get_agent_row(sender).unwrap().unwrap();
    let mut residence = sender_row.residence.unwrap();
    residence.address_json =
        json!({"version":1,"server":"srv","session":"ses_namesake"}).to_string();
    let namesake = state
        .store
        .create_agent_row(&CreateAgentRow {
            name: sender_row.name.clone(),
            tag: "namesake".into(),
            role: AgentRole::Head,
            project_id: Some("pj-namesake".into()),
            workspace_id: None,
            persona_ref: None,
            residence,
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;

    for (id, kind, content) in [
        ("scoped-notice", "notice", "private scoped notice"),
        ("scoped-peer", "peer_message", "private scoped peer"),
    ] {
        let request = json!({"agent_id":namesake, "delivery_id":id, "urgency":"high",
            "body":{"kind":kind,"content":content}});
        let send = || {
            dispatch_agent_registry_for_route(
                &state.manager,
                &state.store,
                "agent.deliver",
                request.clone(),
                Some(&head),
            )
        };
        assert_eq!(send().await.unwrap(), send().await.unwrap());
        let delivery = state
            .store
            .get_agent_delivery(&namesake, id)
            .unwrap()
            .unwrap();
        assert_eq!(delivery.sender_agent_id.as_deref(), Some(sender.as_str()));
    }
    let anon = "unproven-legacy-sender";
    state
        .store
        .queue_agent_delivery(
            &namesake,
            Some(anon),
            &"a".repeat(64),
            json!({"kind":"notice","from_agent":sender_row.name,"content":"private legacy notice"})
                .to_string()
                .as_bytes(),
            "normal",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    let expiry = state
        .store
        .get_agent_delivery(&namesake, anon)
        .unwrap()
        .unwrap()
        .expires_at_ms
        .unwrap();
    let returned = state.store.expire_agent_deliveries(expiry + 1000).unwrap();
    assert_eq!(returned.len(), 2);
    for id in returned {
        assert!(state
            .store
            .get_agent_delivery(&namesake, &id)
            .unwrap()
            .is_none());
        let delivery = state
            .store
            .get_agent_delivery(sender, &id)
            .unwrap()
            .unwrap();
        let body = String::from_utf8(delivery.canonical_body_bytes).unwrap();
        assert!(body.contains("private scoped"), "{body}");
    }
    assert!(state
        .store
        .get_agent_delivery(&namesake, anon)
        .unwrap()
        .unwrap()
        .bounced_at_ms
        .is_some());
    assert!(state
        .store
        .expire_agent_deliveries(expiry + 1000)
        .unwrap()
        .is_empty());
}

fn record_work(state: &CoreState, head: &RouteContext) -> (String, &'static str) {
    let task = "bg_authority";
    let directory = head.route_origin_path.to_str().unwrap().to_owned();
    state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task.into(),
                parent_session_id: Some(head.session.clone()),
                parent_directory: Some(directory.clone()),
                agent: Some("mason".into()),
                status_snapshot: "starting".into(),
                task_state: Some("starting".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Owner's work");
    input.created_by = Some(head.session.clone());
    input.origin_directory = Some(directory);
    let item = state.store.create_item(&input).unwrap().id;
    state.store.link_execution(&item, task).unwrap();
    (item, task)
}

#[tokio::test]
async fn authority_manager_bg_ops_require_owner_or_operator() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let operator = operator(&head);
    let (_, task) = record_work(&state, &head);
    let mut unscoped = head.clone();
    unscoped.scope = None;
    unscoped.carrier = Some(Principal::Reserved {
        module_id: "fixture-module".into(),
    });
    for method in ["manager.cancel", "manager.discard", "manager.resume"] {
        let params = json!({"backgroundTaskId":task,"callerSession":head.session});
        for denied in [&other, &unscoped] {
            assert_eq!(
                admit(&state, denied, method, params.clone()).unwrap_err(),
                "not_work_owner",
                "{method}"
            );
        }
        for allowed in [&head, &operator] {
            admit(&state, allowed, method, params.clone()).unwrap();
        }
    }
}

/// A retry with a prompt would cancel the waiting worker of the Fonso that owns
/// the item, and leave the item with workers of two Fonsos.
#[tokio::test]
async fn authority_work_tool_cannot_retry_a_foreign_item_with_a_prompt() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let (item, task) = record_work(&state, &head);
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='pending',status_snapshot='pending'
                 WHERE background_task_id=?1",
                [task],
            )
        })
        .unwrap();
    let refused = work_tool_runtime::execute(
        &state,
        &other,
        &json!({"action":"run","id":item,"prompt":"Take this over","iq":50}),
        "retry",
        10,
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "invalid_request");
    assert_eq!(
        refused.message,
        r#"Another Fonso started this work, so only that Fonso can retry it. To do the work yourself, start it as new work with work(action="run") and a prompt, without this id."#
    );
    assert_eq!(state.store.executions(&item).unwrap(), [task]);
    let waiting = state.store.get_task(task).unwrap().unwrap();
    assert_eq!(waiting.task_state.as_deref(), Some("pending"));
    authority::require_retry_owner(&state, &head, &item).unwrap();
}

/// A stamp says that a step was merged and lets later steps start, so only the
/// Fonso that owns the item or its campaign may give it.
#[tokio::test]
async fn authority_work_tool_cannot_stamp_a_foreign_item_or_move_a_foreign_campaign() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let (item, _) = record_work(&state, &head);
    let before = state.store.get_item(&item).unwrap().unwrap();
    let result = work_tool_runtime::execute(
        &state,
        &other,
        &json!({"action":"stamp","id":item,"merged_ref":"a".repeat(40)}),
        "stamp",
        10,
    )
    .await;
    assert_eq!(result.unwrap_err().code, "not_work_owner");
    let after = state.store.get_item(&item).unwrap().unwrap();
    assert_eq!(after, before);

    let result = work_tool_runtime::execute(
        &state,
        &other,
        &json!({"action":"integrate","id":"ct_foreign","integration_ref":"main"}),
        "integrate",
        11,
    )
    .await;
    assert_eq!(result.unwrap_err().code, "not_work_owner");
}

#[tokio::test]
async fn authority_work_tool_cannot_cancel_or_settle_foreign_item_or_execution() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let (item, task) = record_work(&state, &head);
    for id in [&item, task] {
        let reply = work_tool_runtime::execute(
            &state,
            &other,
            &json!({"action":"cancel","id":id}),
            "cancel",
            10,
        )
        .await
        .unwrap();
        assert!(
            reply
                .text
                .contains("only the operator, the head that launched this work"),
            "cancel {id}: {}",
            reply.text
        );
        let result = work_tool_runtime::execute(
            &state,
            &other,
            &json!({"action":"settle","id":id,"score":90,"unintegrated":true,"notes":"reviewed"}),
            "settle",
            11,
        )
        .await;
        assert_eq!(result.unwrap_err().code, "not_work_owner", "settle {id}");
        assert_eq!(
            state
                .store
                .get_task(task)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("starting")
        );
    }
    let reply = work_tool_runtime::execute(
        &state,
        &head,
        &json!({"action":"cancel","id":task}),
        "owner-cancel",
        12,
    )
    .await
    .unwrap();
    assert!(
        !reply
            .text
            .contains("only the operator, the head that launched this work"),
        "{}",
        reply.text
    );
}
