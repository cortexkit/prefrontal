// Recorder code for the hire app samples; built only for tests.
#![cfg(test)]

use super::hire_cases::{hiree, params, Hired, PairedDesktopHire};
use super::*;
use crate::runner_head_tool_runtime::hire_tool::{
    hire_question, localized_hire_context, HireComputer, RETIRE_CONTEXT,
};
use prefrontal_base::agent_registry_ops::ApprovedHire;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::hire_request::{HireAskWords, HireDecisionAction};

pub(super) async fn capture(
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    name: &'static str,
    method: &str,
    params: Value,
) -> Value {
    let request = request(method, params);
    let corr = module
        .send_request(route, serde_json::to_vec(&request).unwrap())
        .await;
    let reply: Value = serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap();
    record(samples, name, request, reply.clone());
    reply
}

pub(super) async fn collect(f: &Fixture, hired: Hired, samples: &mut Samples) {
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "hire-app-desktop",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(13, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:sample", "hire-app-phone"),
            )
            .with_principal(callosum()),
        )
        .await;

    let choice = capture(
        &mut module,
        desktop,
        samples,
        "persona-choices-before-hire",
        "agent.persona_choices",
        json!({}),
    )
    .await;
    let choices = choice["result"]["choices"].as_array().unwrap();
    assert_eq!(
        choices
            .iter()
            .map(|r| r["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [DEFAULT_HEAD_PERSONA]
    );
    for row in choices {
        assert_eq!(row["source"]["kind"], "catalog");
        assert_eq!(row["selectable"], true);
        assert!(row.get("current").is_none());
    }

    let set = capture(
        &mut module,
        phone,
        samples,
        "set-purpose",
        "agent.set_purpose",
        json!({"agent_id":hired.workspace_head, "purpose":" Triage new GitHub issues for this project. "}),
    )
    .await;
    assert_eq!(set["result"]["purpose"], PURPOSE);
    for (name, id, supervisor) in [
        (
            "details-supervised-alfonso",
            &hired.hiree,
            json!(hired.head),
        ),
        ("details-workspace-head", &hired.workspace_head, Value::Null),
    ] {
        let details = capture(
            &mut module,
            desktop,
            samples,
            name,
            "agent.details",
            json!({"agentId":id}),
        )
        .await;
        assert_eq!(details["result"]["purpose"], PURPOSE);
        assert_eq!(details["result"]["supervisorAgentId"], supervisor);
        if id == &hired.workspace_head {
            assert_eq!(details["result"]["seat"], "workspace_head");
            assert_eq!(
                details["result"]["workspace"],
                json!({"id":WORKSPACE, "name":WORKSPACE_NAME})
            );
        } else {
            assert!(details["result"].get("seat").is_none());
            assert_eq!(
                details["result"]["start_folder"],
                json!(f.root.join("project"))
            );
        }
    }
    f.manager().fleet_view().refresh_now().await;
    let fleet = capture(
        &mut module,
        phone,
        samples,
        "fleet-hired-agents",
        "fleet.status",
        json!({}),
    )
    .await;
    let rows = fleet["result"]["agents"].as_array().unwrap();
    for (id, supervisor, seat) in [
        (&hired.hiree, json!(hired.head), Value::Null),
        (&hired.workspace_head, Value::Null, json!("workspace_head")),
    ] {
        let row = rows.iter().find(|r| r["agentId"] == id.as_str()).unwrap();
        assert!(row.get("purpose").is_none());
        assert_eq!(row["supervisorAgentId"], supervisor);
        assert_eq!(row["seat"], seat);
        if id == &hired.workspace_head {
            assert_eq!(
                row["workspace"],
                json!({"id":WORKSPACE, "name":WORKSPACE_NAME})
            );
        }
    }
    let clear = capture(
        &mut module,
        desktop,
        samples,
        "clear-purpose",
        "agent.set_purpose",
        json!({"agent_id":hired.workspace_head, "purpose":null}),
    )
    .await;
    assert_eq!(
        clear["result"],
        json!({"agent_id":hired.workspace_head,"purpose":null})
    );
    let cleared = capture(
        &mut module,
        desktop,
        samples,
        "details-purpose-cleared",
        "agent.details",
        json!({"agentId":hired.workspace_head}),
    )
    .await;
    assert!(cleared["result"].is_object());
    assert!(cleared["result"].get("purpose").is_none());

    collect_asks(f, &mut module, desktop, phone, samples, &hired).await;
    module.shutdown().await;
}

fn record_ask(f: &Fixture, id: &str, head: &str, session: &str, action: &HireDecisionAction) {
    let (question, question_words) = hire_question(f.store(), action);
    let (context, context_words) = match action {
        HireDecisionAction::Hire { params } => localized_hire_context(
            params,
            "Workspace coordinator",
            Some(&HireComputer {
                id: Some("computer-a".into()),
                name: "Studio".into(),
            }),
        )
        .unwrap(),
        HireDecisionAction::Retire { .. } => (
            RETIRE_CONTEXT.into(),
            prefrontal_core::causes::phrases::retire_means(),
        ),
    };
    f.store().record_hire_decision_with_artifact(head, &serde_json::from_value(json!({
        "requestID":id, "recipientKind":"user", "askerSessionID":session, "question":question,
        "context":context,"whyItMatters":WHY,"options":[{"label":"Approve"},{"label":"Decline"}], "askedAt":AT
    })).unwrap(), action, None, None, Some(HireAskWords { question: question_words, context: Some(context_words), why_it_matters: None })).unwrap().unwrap();
}

async fn collect_asks(
    f: &Fixture,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    phone: RouteHandle,
    samples: &mut Samples,
    hired: &Hired,
) {
    let session = f
        .store()
        .runner_head_binding(&hired.head)
        .unwrap()
        .unwrap()
        .native_session;
    let mut proposed = params("proposed-alfonso", hiree());
    proposed.as_object_mut().unwrap().remove("request_key");
    proposed["start_folder"] = json!(f.root.join("project"));
    let action = HireDecisionAction::Hire {
        params: proposed.clone(),
    };
    let retire = HireDecisionAction::Retire {
        agent_id: hired.hiree.clone(),
    };

    let watch = request("ask.watch_pending_for_user", json!({}));
    let corr = module
        .send_request(phone, serde_json::to_vec(&watch).unwrap())
        .await;
    let first = watch_frame(module, phone, corr).await;
    assert_eq!(first["kind"], "resync");
    record_ask(f, "ask-hire-started", &hired.head, &session, &action);
    let notice = watch_frame(module, phone, corr).await;
    assert_eq!(notice["kind"], "changes");
    assert_eq!(
        notice["changed"][0]["row"]["hireDecision"]["action"],
        "hire"
    );
    assert_eq!(
        notice["changed"][0]["row"]["words"]["question"]["code"],
        "hire_fonso"
    );
    record(samples, "ask-watch-hire-proposal", watch, notice);
    module.cancel_request(phone, corr).await;

    record_ask(f, "ask-retire", &hired.head, &session, &retire);
    let open = capture(
        module,
        phone,
        samples,
        "ask-list-open-proposals",
        "ask.list_pending_for_user",
        json!({}),
    )
    .await;
    let open = open["result"].as_array().unwrap();
    assert_eq!(open.len(), 2);
    assert!(open
        .iter()
        .all(|row| row["words"].is_object() && row["words"].get("why_it_matters").is_none()));
    let hire_card = open
        .iter()
        .find(|row| row["requestID"] == "ask-hire-started")
        .unwrap()["hireDecision"]
        .clone();
    let retire_card = open
        .iter()
        .find(|row| row["requestID"] == "ask-retire")
        .unwrap()["hireDecision"]
        .clone();
    proposed["action"] = json!("hire");
    assert_eq!(hire_card, proposed);
    assert_eq!(
        retire_card,
        json!({"action":"retire","agentId":hired.hiree,"name":"hiree"})
    );

    let mut cleared_request = proposed;
    cleared_request.as_object_mut().unwrap().remove("action");
    cleared_request["name"] = json!("partial-alfonso");
    cleared_request["tag"] = json!("partial-alfonso");
    record_ask(
        f,
        "ask-hire-partial",
        &hired.head,
        &session,
        &HireDecisionAction::Hire {
            params: cleared_request,
        },
    );
    record_ask(
        f,
        "ask-retire-merged",
        &hired.head,
        &session,
        &HireDecisionAction::Retire {
            agent_id: f
                .store()
                .hire_request("start-failed")
                .unwrap()
                .unwrap()
                .agent_id
                .unwrap(),
        },
    );

    for (name, ask, resolution, runner) in [
        (
            "ask-answered-hire-started",
            "ask-hire-started",
            "started",
            Some(RunnerReply::Accept),
        ),
        (
            "ask-answered-hire-partial",
            "ask-hire-partial",
            "runner_unsupported",
            Some(RunnerReply::WithoutHostStart),
        ),
        ("ask-answered-retire", "ask-retire", "retired", None),
        (
            "ask-answered-retire-merged",
            "ask-retire-merged",
            "retire_target_merged",
            None,
        ),
    ] {
        approve_and_read(f, module, desktop, samples, name, ask, resolution, runner).await;
    }

    let details = request("agent.details", json!({"agentId":hired.head}));
    let corr = module
        .send_request(desktop, serde_json::to_vec(&details).unwrap())
        .await;
    let reply: Value =
        serde_json::from_slice(&module.read_reply(desktop, corr).await.body).unwrap();
    let closed = reply["result"]["closedAsks"].as_array().unwrap();
    let hire = closed
        .iter()
        .find(|row| row["askId"] == "ask-hire-started")
        .unwrap();
    assert_eq!(hire["words"]["question"]["code"], "hire_fonso");

    let ordinary = f
        .store()
        .record(
            &serde_json::from_value(json!({
                "requestID":"ask-ordinary", "recipientKind":"user", "askerSessionID":session,
                "question":"Ship the release today?", "askedAt":AT
            }))
            .unwrap(),
        )
        .unwrap();
    let get = capture(
        module,
        desktop,
        samples,
        "ask-ordinary-no-proposal",
        "ask.get",
        json!({"requestID":ordinary.request_id}),
    )
    .await;
    assert!(get["result"].is_object());
    assert!(get["result"].get("hireDecision").is_none());
    assert!(get["result"].get("words").is_none());

    collect_declines(f, module, desktop, samples, &hired.head, &session, &action).await;

    let mut workspace_params = match action {
        HireDecisionAction::Hire { params } => params,
        _ => unreachable!(),
    };
    workspace_params["placement"] = json!({"role":"workspace_head", "workspace_id":WORKSPACE, "reports_to":hired.workspace_head});
    let workspace_session = f
        .store()
        .runner_head_binding(&hired.workspace_head)
        .unwrap()
        .unwrap()
        .native_session;
    record_ask(
        f,
        "ask-hire-workspace-head",
        &hired.workspace_head,
        &workspace_session,
        &HireDecisionAction::Hire {
            params: workspace_params,
        },
    );
    let workspace_ask = capture(
        module,
        desktop,
        samples,
        "ask-hire-workspace-head",
        "ask.get",
        json!({"requestID":"ask-hire-workspace-head"}),
    )
    .await;
    assert_eq!(
        workspace_ask["result"]["words"]["question"]["code"],
        "hire_workspace_head"
    );
}

async fn collect_declines(
    f: &Fixture,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    samples: &mut Samples,
    head: &str,
    session: &str,
    action: &HireDecisionAction,
) {
    let ask = "ask-hire-declined-with-reply";
    record_ask(f, ask, head, session, action);
    let refused = capture(
        module,
        desktop,
        samples,
        "ask-approve-with-reply-refused",
        "ask.persist_answer",
        json!({"requestID":ask,"answer":"Approve","reply":"Not yet: wait until the workspace head has settled in.","answeredAt":AT + 1}),
    )
    .await;
    assert_eq!(
        refused,
        json!({"code":"invalid_request","message":prefrontal_core_store::DECLINE_REPLY_REFUSAL})
    );

    let with_reply = capture(
        module,
        desktop,
        samples,
        "ask-decline-with-reply",
        "ask.persist_answer",
        json!({"requestID":ask,"answer":"Decline","reply":"  Not yet: wait until the workspace head has settled in.  ","answeredAt":AT + 1}),
    )
    .await;
    assert_eq!(with_reply["result"]["ok"], true, "{with_reply}");
    assert_eq!(
        with_reply["result"]["request"]["hireDecision"]["reply"],
        "Not yet: wait until the workspace head has settled in."
    );

    let ask = "ask-hire-declined-without-reply";
    record_ask(f, ask, head, session, action);
    let without_reply = capture(
        module,
        desktop,
        samples,
        "ask-decline-without-reply",
        "ask.persist_answer",
        json!({"requestID":ask,"answer":"Decline","answeredAt":AT + 1}),
    )
    .await;
    assert_eq!(without_reply["result"]["ok"], true, "{without_reply}");
    assert!(without_reply["result"]["request"]["hireDecision"]
        .get("reply")
        .is_none());
}

async fn approve_and_read(
    f: &Fixture,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    samples: &mut Samples,
    name: &'static str,
    ask: &str,
    resolution: &str,
    runner: Option<RunnerReply>,
) {
    let corr = module
        .send_request(
            desktop,
            serde_json::to_vec(&request(
                "ask.persist_answer",
                json!({"requestID":ask,"answer":"Approve","answeredAt":AT + 1}),
            ))
            .unwrap(),
        )
        .await;
    let reply: Value =
        serde_json::from_slice(&module.read_reply(desktop, corr).await.body).unwrap();
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    let decision = f
        .store()
        .due_hire_decisions(i64::MAX)
        .unwrap()
        .into_iter()
        .find(|row| row.ask_id == ask)
        .unwrap();
    if let Some(runner) = runner {
        let checks = f.checks(name);
        let approval = ApprovedHire::from_recorded_approval(f.store(), ask)
            .unwrap()
            .unwrap();
        approval::drive_hire_for_sample(f.store(), &decision, AT + 2, || async {
            prefrontal_base::agent_hire::run_approved(
                f.store(),
                f.relay.as_ref(),
                &checks,
                &approval,
                |request| {
                    sample_runner::finish(
                        f.manager(),
                        request,
                        &checks,
                        Some(&decision.proposer),
                        runner,
                    )
                },
            )
            .await
        })
        .await;
    } else {
        let HireDecisionAction::Retire { agent_id } = &decision.action else {
            panic!("expected a retire proposal");
        };
        f.relay
            .terminal(agent_id, resolution == "retire_target_merged");
        approval::drive(
            f.store(),
            f.manager(),
            &decision,
            &tokio::sync::Notify::new(),
        )
        .await
        .unwrap();
    }
    let get = capture(
        module,
        desktop,
        samples,
        name,
        "ask.get",
        json!({"requestID":ask}),
    )
    .await;
    let row = &get["result"];
    assert_eq!(row["purpose"], "hire_decision");
    assert_eq!(row["answer"], "Approve");
    assert_eq!(row["resolution"], resolution, "{row}");
    assert!(row["resolutionAtMs"].is_number());
    if runner.is_some() {
        let hire = f
            .store()
            .hire_request(&decision.request_key())
            .unwrap()
            .unwrap();
        assert_eq!(row["hireDecision"]["resultAgentId"], hire.agent_id.unwrap());
    } else {
        assert_eq!(row["hireDecision"]["action"], "retire");
        assert!(row["hireDecision"]["agentId"].is_string());
        assert!(row["hireDecision"]["name"].is_string());
        assert!(row["hireDecision"].get("resultAgentId").is_none());
    }
}

pub(super) async fn watch_frame(
    module: &mut ModuleHarness,
    route: RouteHandle,
    corr: u64,
) -> Value {
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), module.next_frame())
        .await
        .expect("watch notice timed out")
        .expect("watch connection closed");
    assert_eq!(frame.header.corr, corr);
    assert_eq!(frame.header.channel, route.channel);
    assert_eq!(frame.header.ty, subc_protocol::FrameType::StreamData);
    serde_json::from_slice(&frame.body).unwrap()
}

/// Reads served to a paired desktop from the serving computer while the
/// desktop's own computer holds no project: persona choices, a persona preview
/// for a new hire, and the Change-first proposal's resulting state. The bind
/// carries the paired desktop's federated App scope with no remote claim; the
/// route the handlers see is the stripped, unscoped operator route.
pub(super) async fn collect_paired_desktop(
    f: &Fixture,
    paired: &PairedDesktopHire,
    samples: &mut Samples,
) {
    use subc_protocol::scope::{
        FederatedAttributes, FederatedPeerClass, ScopeAttributes, ScopeKind, ScopeStamp,
    };

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(14, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-app:sample", "hire-app-paired-desktop"),
            )
            .with_principal(callosum())
            .with_scope(
                ScopeStamp::new(callosum(), "fed-app", 1, ScopeKind::Federated).with_attributes(
                    ScopeAttributes::default().with_federated(Some(FederatedAttributes::new(
                        FederatedPeerClass::App,
                        "b".repeat(32),
                        "hire-app-pairing".into(),
                        "Paired desktop".into(),
                    ))),
                ),
            ),
        )
        .await;

    let choices = capture(
        &mut module,
        desktop,
        samples,
        "persona-choices-paired-desktop",
        "agent.persona_choices",
        json!({}),
    )
    .await;
    let choices = choices["result"]["choices"].as_array().unwrap();
    assert_eq!(
        choices
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [DEFAULT_HEAD_PERSONA]
    );
    for row in choices {
        assert_eq!(row["source"]["kind"], "catalog");
        assert_eq!(row["selectable"], true);
        assert!(row.get("current").is_none());
    }

    let preview = capture(
        &mut module,
        desktop,
        samples,
        "configuration-preview-paired-desktop",
        "agent.configuration",
        json!({"personaId": DEFAULT_HEAD_PERSONA}),
    )
    .await;
    assert_eq!(preview["result"]["persona"]["id"], DEFAULT_HEAD_PERSONA);

    let resolved = capture(
        &mut module,
        desktop,
        samples,
        "ask-change-first-resolved-paired-desktop",
        "ask.get",
        json!({"requestID": paired.proposal.as_str()}),
    )
    .await;
    assert_eq!(resolved["result"]["answer"], "approved_with_changes");
    assert_eq!(resolved["result"]["resolution"], "started");
    assert_eq!(
        resolved["result"]["hireDecision"]["resultAgentId"],
        paired.hiree
    );

    use super::catalog::generation::{attach_configuration_previews, PREVIEW_PERSONA};
    use prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture;

    let _tools = use_configuration_fixture(true);
    attach_configuration_previews(f, "@cortexkit/flow-memory-keeper-list").await;
    let catalog_preview = capture(
        &mut module,
        desktop,
        samples,
        "configuration-preview-catalog-persona-paired-desktop",
        "agent.configuration",
        json!({"personaId": PREVIEW_PERSONA}),
    )
    .await;
    assert_eq!(catalog_preview["result"]["persona"]["id"], PREVIEW_PERSONA);
    let new_persona = capture(
        &mut module,
        desktop,
        samples,
        "configuration-new-persona-paired-desktop",
        "agent.configuration",
        json!({"newPersona": true}),
    )
    .await;
    let listed = &new_persona["result"];
    for field in ["capabilities", "flows", "skills", "options"] {
        assert_eq!(listed[field], json!([]), "{field}");
    }
    let tools = listed["other"]["capabilities"].as_array().unwrap();
    assert!(
        tools.iter().any(|row| row["tag"] == "code.read/v1"),
        "{listed}"
    );
    // On a base, what comes from it is listed apart from what may be added.
    let on_base = capture(
        &mut module,
        desktop,
        samples,
        "configuration-new-persona-on-base-paired-desktop",
        "agent.configuration",
        json!({"newPersona": true, "extends": PREVIEW_PERSONA}),
    )
    .await;
    let has = |lists: &Value, tag: &str| {
        let rows = lists["capabilities"].as_array().unwrap();
        rows.iter().any(|row| row["tag"] == tag)
    };
    let lists = &on_base["result"];
    assert!(has(lists, "code.read/v1"), "{lists}");
    assert!(!has(&lists["other"], "code.read/v1"), "{lists}");
    assert!(has(&lists["other"], "code.search/v1"), "{lists}");
    module.shutdown().await;
}
