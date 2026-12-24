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
async fn authority_flip_checks_stamped_agent_before_attempting_the_transition() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let other = other_head(&state, &head);
    let operator = operator(&head);
    let agent = head
        .scope
        .as_ref()
        .unwrap()
        .attributes
        .agent_id
        .as_deref()
        .unwrap();
    let residence = state
        .store
        .get_agent_row(agent)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let params = json!({"agent_id":agent,"expected_residence_epoch":residence.epoch,
        "destination":{"machine_id":residence.machine_id,"harness":"opencode","address_json":{"version":1,"server":"fixture","session":"destination"}},
        "mode":"forced","flip_id":"flip-other-head"});
    for (route, allowed) in [(&other, false), (&head, true), (&operator, true)] {
        admit(&state, route, "agent.flip_residence", params.clone()).unwrap();
        let reply = dispatch_agent_registry_for_route(
            &state.manager,
            &state.store,
            "agent.flip_residence",
            params.clone(),
            Some(route),
        )
        .await;
        if allowed {
            assert!(
                reply
                    .as_ref()
                    .err()
                    .is_none_or(|error| error.code != "identity_conflict"),
                "{reply:?}"
            );
        } else {
            assert_eq!(reply.unwrap_err().code, "identity_conflict");
        }
    }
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
    for method in [
        "manager.cancel",
        "manager.discard",
        "manager.finalize",
        "manager.prompt",
        "manager.pause",
        "manager.resume",
        "manager.get_task",
        "manager.get_result",
    ] {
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

    let task = "bg_already_paused";
    state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task.into(),
                parent_session_id: Some(head.session.clone()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    assert!(state
        .store
        .record_task_pause(task, &head.session, "review hold", None, 2)
        .unwrap());
    let method = "manager.prompt";
    let params = json!({"backgroundTaskId":task,"prompt":"Continue after review"});
    let mut envelope = serde_json::from_value(json!({"method":method,"params":params})).unwrap();
    let actor = admit_read_request(
        &state,
        prefrontal_core::MODULE_ID,
        Some(&operator),
        &mut envelope,
        SessionStateStamp::Run,
    )
    .unwrap();
    let reply =
        authority::dispatch_manager(&state, Some(&operator), method, envelope.params, actor)
            .await
            .unwrap();
    assert_eq!(reply["action"], "queued");
    assert_eq!(
        state.store.get_task_pause(task).unwrap().unwrap().paused_by,
        head.session
    );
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
