use super::super::{hire_cases, request, Fixture, Samples, AT, PROJECT};
use super::{
    assert_titled_configuration, assert_untitled_configuration, bind_desktop_and_phone,
    bind_second_phone, card_from_list, feature_params, four_changes, proposal_args, proposer_route,
    read_app, three_changes, untitled_params, CAPABILITY_ID, CAPABILITY_TITLE, CLIENT_FEATURE,
    FLOW_ID, FLOW_TITLE, WORKSPACE_SKILL_ID, WORKSPACE_SKILL_TITLE,
};
use crate::RouteContext;
use prefrontal_base::agent_hire::run_approved;
use prefrontal_base::agent_registry_ops::ApprovedHire;
use prefrontal_core_module::agent_configuration::{
    test_support::use_configuration_fixture, ReadRequest,
};
use prefrontal_core_module::sample_runner::{self, RunnerReply};
use prefrontal_core_store::hire_request::HireReply;
use serde_json::{json, Value};
use subc_client_rs::test_support::ModuleHarness;

fn has_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(map) => map.contains_key(key) || map.values().any(|v| has_key(v, key)),
        Value::Array(items) => items.iter().any(|v| has_key(v, key)),
        _ => false,
    }
}

fn config_title(reply: &Value, field: &str, key: &str, id: &str) -> String {
    [&reply[field], &reply["other"][field]]
        .into_iter()
        .filter_map(Value::as_array)
        .flatten()
        .find(|row| row[key].as_str() == Some(id))
        .and_then(|row| row["title"].as_str())
        .unwrap_or_else(|| panic!("agent.configuration has no title for {id}"))
        .to_owned()
}

async fn propose(f: &Fixture, route: &RouteContext, args: &Value) -> Value {
    crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        route,
        args,
        AT,
    )
    .await
    .expect("proposal accepted")
    .structured
    .unwrap()
}

async fn make_head(f: &Fixture, key: &str) -> String {
    let reply = hire_cases::capture(
        f,
        &mut Samples::new(),
        "title-proposer",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params(key, json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(reply["state"], "started", "{reply}");
    reply["agent_id"].as_str().unwrap().to_owned()
}

fn relay_counts(f: &Fixture) -> (usize, usize, usize) {
    (
        f.relay.create_calls.lock().unwrap().len(),
        f.relay
            .workspace_calls
            .lock()
            .unwrap()
            .values()
            .sum::<usize>(),
        f.relay.supervisor_calls.lock().unwrap().len(),
    )
}

struct WatchPump {
    module: ModuleHarness,
    buffered: Vec<(u64, Value)>,
}

impl WatchPump {
    async fn next(&mut self, corr: u64, route: crate::RouteHandle) -> Value {
        if let Some(index) = self.buffered.iter().position(|(c, _)| *c == corr) {
            return self.buffered.remove(index).1;
        }
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let frame = self
                    .module
                    .next_frame()
                    .await
                    .expect("watch connection closed");
                assert_eq!(frame.header.ty, subc_protocol::FrameType::StreamData);
                let value: Value = serde_json::from_slice(&frame.body).unwrap();
                if frame.header.corr == corr {
                    assert_eq!(frame.header.channel, route.channel);
                    return value;
                }
                self.buffered.push((frame.header.corr, value));
            }
        })
        .await
        .expect("watch frame timed out")
    }

    async fn card(
        &mut self,
        corr: u64,
        route: crate::RouteHandle,
        ask_id: &str,
        mut accept: impl FnMut(&Value) -> bool,
    ) -> Value {
        for _ in 0..12 {
            let value = self.next(corr, route).await;
            if value["kind"] != "changes" {
                continue;
            }
            if let Some(entry) = value["changed"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|entry| entry["row"]["requestID"] == ask_id && accept(&entry["row"]))
            {
                return entry["row"].clone();
            }
        }
        panic!("watch {corr} did not deliver expected row for {ask_id}");
    }
}

#[tokio::test]
async fn proposal_titles_require_client_feature_and_match_agent_configuration() {
    let f = Fixture::new();
    let _inventory = use_configuration_fixture(true);
    let project_root = f.root.join("project");
    super::write_workspace_skill(&project_root);
    f.publish_default_persona().await;
    let head = make_head(&f, "title-card-head").await;
    let route = proposer_route(&f, &head);

    // The tool description, schema and model-supplied arguments stay unchanged.
    assert_eq!(
        prefrontal_base::runner_head_tools::description("hire"),
        "Propose hiring a full Fonso for a special purpose, list the Fonsos you proposed or supervise, or propose retiring one you supervise. A project hire works in its project and reports to you; a workspace head may also propose another workspace head that reports to it. A hire has its own chat, board, inbox and memory. Every proposal files an ask the person approves or declines, nothing happens before that, and the outcome reaches you as a notice. Propose a hire only for work that keeps coming back, such as a stream of GitHub issues or one recurring kind of fix; one-off jobs go to work."
    );
    let schema = prefrontal_base::runner_head_tools::input_schema("hire").unwrap();
    let item_schema = &schema["properties"]["configuration"]["items"];
    assert_eq!(item_schema["additionalProperties"], false);
    assert!(item_schema["properties"].get("title").is_none());
    assert_eq!(
        item_schema["properties"]["kind"]["enum"],
        json!(["capability", "skill", "flow"])
    );
    let mut forged = proposal_args(four_changes(), &project_root);
    forged["configuration"][0]["title"] = json!("Model supplied title");
    let forged_refusal = crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        &route,
        &forged,
        AT,
    )
    .await
    .unwrap_err();
    assert_eq!(forged_refusal.code, "invalid_params");

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (desktop, phone) = bind_desktop_and_phone(&mut module).await;

    // Watches run on their own module connection with a buffering pump, so unary
    // read_reply calls never consume their frames.
    let mut pump = WatchPump {
        module: ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await,
        buffered: Vec::new(),
    };
    let (_, phone_a) = bind_desktop_and_phone(&mut pump.module).await;
    let phone_b = bind_second_phone(&mut pump.module).await;

    // Open an untitled watch and a titled watch and read each resync first.
    let watch_a = request("ask.watch_pending_for_user", json!({}));
    let corr_a = pump
        .module
        .send_request(phone_a, serde_json::to_vec(&watch_a).unwrap())
        .await;
    let resync_a = pump.next(corr_a, phone_a).await;
    assert_eq!(resync_a["kind"], "resync");

    let watch_b = request(
        "ask.watch_pending_for_user",
        json!({"clientFeatures":[CLIENT_FEATURE]}),
    );
    let corr_b = pump
        .module
        .send_request(phone_b, serde_json::to_vec(&watch_b).unwrap())
        .await;
    let resync_b = pump.next(corr_b, phone_b).await;
    assert_eq!(resync_b["kind"], "resync");

    let args = proposal_args(four_changes(), &project_root);
    let proposal = propose(&f, &route, &args).await;
    let ask_id = proposal["requestID"].as_str().unwrap().to_owned();

    assert!(proposal["request"].get("hireDecision").is_none());
    assert!(!has_key(&proposal, "title"), "{proposal}");
    assert!(!proposal.to_string().contains(WORKSPACE_SKILL_TITLE));
    let context = proposal["request"]["context"].as_str().unwrap();
    assert!(!context.contains("\"title\""), "{context}");

    // Stored decision params carry no titles; titles live beside params.
    let stored_params = f.store().open_edited_hire_params(&ask_id).unwrap().unwrap();
    assert_eq!(stored_params["configuration"], args["configuration"]);
    let action_json: String = f
        .store()
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT action_json FROM hire_decisions WHERE ask_id=?1",
                [&ask_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    let action_json: Value = serde_json::from_str(&action_json).unwrap();
    assert_eq!(
        action_json["params"]["configuration"],
        args["configuration"]
    );
    assert!(!has_key(&action_json["params"], "title"));
    assert!(action_json.get("configuration_titles").is_some());
    assert!(f
        .store()
        .hire_request(&format!("hire-ask:{ask_id}"))
        .unwrap()
        .is_none());

    // Expected titles come from agent.configuration itself, not a copy of its rules.
    let config_before = f
        .manager()
        .read_agent_configuration(ReadRequest {
            agent_id: head.clone(),
        })
        .await
        .unwrap();
    let agent_titles = [
        config_title(&config_before, "capabilities", "tag", CAPABILITY_ID),
        config_title(&config_before, "flows", "package", FLOW_ID),
        config_title(&config_before, "skills", "id", WORKSPACE_SKILL_ID),
    ];
    assert_eq!(
        agent_titles,
        [CAPABILITY_TITLE, FLOW_TITLE, WORKSPACE_SKILL_TITLE]
    );
    assert!(config_before["skillInventory"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["title"] == WORKSPACE_SKILL_TITLE));
    let expected: [Option<&str>; 4] = [
        Some(agent_titles[0].as_str()),
        Some(agent_titles[1].as_str()),
        Some(agent_titles[2].as_str()),
        None,
    ];

    // A twin proposal stored in the pre-change shape (no configuration_titles in
    // action_json) defines the exact pre-change card bytes for these params.
    let twin_id = "ask-legacy-byte-twin";
    f.store()
        .record_hire_decision(
            &head,
            &serde_json::from_value(json!({
                "requestID":twin_id, "recipientKind":"user", "askerSessionID":route.session,
                "question":"Hire a twin card?", "context":"Twin card", "whyItMatters":"Byte pin",
                "options":[{"label":"Approve"},{"label":"Decline"}], "askedAt":AT
            }))
            .unwrap(),
            &prefrontal_core_store::hire_request::HireDecisionAction::Hire {
                params: stored_params.clone(),
            },
        )
        .unwrap()
        .unwrap();
    let twin_action_json: String = f
        .store()
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT action_json FROM hire_decisions WHERE ask_id=?1",
                [twin_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&twin_action_json).unwrap(),
        json!({"action":"hire", "params":stored_params})
    );
    let twin_get = read_app(&mut module, desktop, "ask.get", feature_params(twin_id)).await;
    assert_untitled_configuration(&twin_get["result"]["hireDecision"], &args["configuration"]);

    // Live changes rows in each mode.
    let watched_untitled = pump
        .card(corr_a, phone_a, &ask_id, |row| row["answer"].is_null())
        .await;
    let watched_titled = pump
        .card(corr_b, phone_b, &ask_id, |row| row["answer"].is_null())
        .await;
    assert_untitled_configuration(&watched_untitled["hireDecision"], &args["configuration"]);
    assert_titled_configuration(
        &watched_titled["hireDecision"],
        &args["configuration"],
        &expected,
    );

    // Without the feature (or with other clientFeatures values), ask.get bytes
    // are byte-identical to the pre-change twin's bytes, on both apps.
    let get_none = read_app(&mut module, desktop, "ask.get", untitled_params(&ask_id)).await;
    assert_untitled_configuration(&get_none["result"]["hireDecision"], &args["configuration"]);
    let untitled_hd_bytes = serde_json::to_vec(&get_none["result"]["hireDecision"]).unwrap();
    assert_eq!(
        untitled_hd_bytes,
        serde_json::to_vec(&twin_get["result"]["hireDecision"]).unwrap()
    );
    assert_eq!(
        untitled_hd_bytes,
        serde_json::to_vec(&watched_untitled["hireDecision"]).unwrap()
    );
    for variant in [
        json!({"requestID":ask_id, "clientFeatures":[]}),
        json!({"requestID":ask_id, "clientFeatures":["some-other-feature"]}),
        json!({"requestID":ask_id, "clientFeatures":"not-a-list"}),
    ] {
        for app in [desktop, phone] {
            let get = read_app(&mut module, app, "ask.get", variant.clone()).await;
            assert_eq!(
                serde_json::to_vec(&get["result"]["hireDecision"]).unwrap(),
                untitled_hd_bytes
            );
        }
    }
    let phone_none = read_app(&mut module, phone, "ask.get", untitled_params(&ask_id)).await;
    assert_eq!(
        serde_json::to_vec(&phone_none["result"]["hireDecision"]).unwrap(),
        untitled_hd_bytes
    );

    let titled_get = read_app(&mut module, phone, "ask.get", feature_params(&ask_id)).await;
    assert_titled_configuration(
        &titled_get["result"]["hireDecision"],
        &args["configuration"],
        &expected,
    );

    // Pending list reads on desktop and phone follow the same gate and bytes.
    let reads_before = relay_counts(&f);
    for app in [desktop, phone] {
        for params in [json!({}), json!({"clientFeatures":[CLIENT_FEATURE]})] {
            let list = read_app(
                &mut module,
                app,
                "ask.list_pending_for_user",
                params.clone(),
            )
            .await;
            let hd = &card_from_list(&list, &ask_id)["hireDecision"];
            if params.get("clientFeatures").is_some() {
                assert_titled_configuration(hd, &args["configuration"], &expected);
                assert_eq!(
                    serde_json::to_vec(hd).unwrap(),
                    serde_json::to_vec(&titled_get["result"]["hireDecision"]).unwrap()
                );
            } else {
                assert_untitled_configuration(hd, &args["configuration"]);
                assert_eq!(serde_json::to_vec(hd).unwrap(), untitled_hd_bytes);
            }
        }
    }
    assert_eq!(relay_counts(&f), reads_before);

    // Titles were frozen at proposal: renaming the skill on disk changes what
    // agent.configuration shows now, but not what the proposal card shows.
    let skill_md = project_root
        .join(".agents/skills")
        .join(WORKSPACE_SKILL_ID)
        .join("SKILL.md");
    std::fs::write(
        &skill_md,
        format!(
            "---\nname: {WORKSPACE_SKILL_ID}\ntitle: Renamed after proposal\ndescription: Notes for triaging review threads.\n---\nReview the diff.\n"
        ),
    )
    .unwrap();
    let config_after = f
        .manager()
        .read_agent_configuration(ReadRequest {
            agent_id: head.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        config_title(&config_after, "skills", "id", WORKSPACE_SKILL_ID),
        "Renamed after proposal"
    );
    let phone_get = read_app(&mut module, phone, "ask.get", feature_params(&ask_id)).await;
    assert_titled_configuration(
        &phone_get["result"]["hireDecision"],
        &args["configuration"],
        &expected,
    );

    let listed = crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        &route,
        &json!({"action":"list"}),
        AT,
    )
    .await
    .unwrap();
    assert!(!has_key(&listed.structured.unwrap(), "title"));

    // Answer on the phone: even an answer reply that carries clientFeatures
    // keeps the untitled card, and answered reads follow the feature gate.
    let answered_reply = read_app(
        &mut module,
        phone,
        "ask.persist_answer",
        json!({"requestID":ask_id, "answer":"Decline", "answeredAt":AT + 1, "clientFeatures":[CLIENT_FEATURE]}),
    )
    .await;
    assert_eq!(answered_reply["result"]["ok"], true, "{answered_reply}");
    assert_untitled_configuration(
        &answered_reply["result"]["request"]["hireDecision"],
        &args["configuration"],
    );

    // Both open watches emit the departed (answered) card in their own form.
    let departed_a = pump
        .card(corr_a, phone_a, &ask_id, |row| row["answer"] == "Decline")
        .await;
    let departed_b = pump
        .card(corr_b, phone_b, &ask_id, |row| row["answer"] == "Decline")
        .await;
    assert_untitled_configuration(&departed_a["hireDecision"], &args["configuration"]);
    assert_eq!(
        serde_json::to_vec(&departed_a["hireDecision"]).unwrap(),
        untitled_hd_bytes
    );
    assert_titled_configuration(
        &departed_b["hireDecision"],
        &args["configuration"],
        &expected,
    );

    for app in [desktop, phone] {
        let untitled = read_app(&mut module, app, "ask.get", untitled_params(&ask_id)).await;
        assert_eq!(untitled["result"]["answer"], "Decline");
        assert_untitled_configuration(&untitled["result"]["hireDecision"], &args["configuration"]);
        assert_eq!(
            serde_json::to_vec(&untitled["result"]["hireDecision"]).unwrap(),
            untitled_hd_bytes,
            "answered bytes without feature stay untitled"
        );

        let titled = read_app(&mut module, app, "ask.get", feature_params(&ask_id)).await;
        assert_titled_configuration(
            &titled["result"]["hireDecision"],
            &args["configuration"],
            &expected,
        );

        let pending_after = read_app(
            &mut module,
            app,
            "ask.list_pending_for_user",
            json!({"clientFeatures":[CLIENT_FEATURE]}),
        )
        .await;
        assert!(pending_after["result"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["requestID"] != ask_id));
    }
    pump.module.cancel_request(phone_a, corr_a).await;
    pump.module.cancel_request(phone_b, corr_b).await;
    assert_eq!(relay_counts(&f), reads_before);
    pump.module.shutdown().await;
    module.shutdown().await;
}

#[tokio::test]
async fn approved_and_change_first_hires_ignore_card_titles() {
    let f = Fixture::new();
    let _inventory = use_configuration_fixture(true);
    let project_root = f.root.join("project");
    super::write_workspace_skill(&project_root);
    f.publish_default_persona().await;
    let head = make_head(&f, "title-approve-head").await;
    let route = proposer_route(&f, &head);
    let clean = three_changes();
    let titled_expected: [Option<&str>; 3] = [
        Some(CAPABILITY_TITLE),
        Some(FLOW_TITLE),
        Some(WORKSPACE_SKILL_TITLE),
    ];

    // Approving "Hire" executes and stores the clean parameters, and the answered
    // card keeps its titles for readers with the feature and not without.
    let mut approve_args = proposal_args(clean.clone(), &project_root);
    approve_args["name"] = json!("title-approve");
    approve_args["tag"] = json!("title-approve");
    let proposal = propose(&f, &route, &approve_args).await;
    let ask_id = proposal["requestID"].as_str().unwrap().to_owned();

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (desktop, phone) = bind_desktop_and_phone(&mut module).await;
    for app in [desktop, phone] {
        let get = read_app(&mut module, app, "ask.get", feature_params(&ask_id)).await;
        assert_titled_configuration(&get["result"]["hireDecision"], &clean, &titled_expected);
        let untitled = read_app(&mut module, app, "ask.get", untitled_params(&ask_id)).await;
        assert_untitled_configuration(&untitled["result"]["hireDecision"], &clean);
    }
    module.shutdown().await;

    f.store()
        .persist_answer_by(&ask_id, "Approve", AT + 1, Some("person"))
        .unwrap();
    let authority = ApprovedHire::from_recorded_approval(f.store(), &ask_id)
        .unwrap()
        .unwrap();
    let checks = f.checks("title-approved");
    let reply = run_approved(
        f.store(),
        f.relay.as_ref(),
        &checks,
        &authority,
        |request| {
            assert!(!has_key(&request.params["configuration"], "title"));
            sample_runner::finish(
                f.manager(),
                request,
                &checks,
                Some(head.as_str()),
                RunnerReply::Accept,
            )
        },
    )
    .await;
    let HireReply::Started {
        agent_id: hired_agent,
    } = reply
    else {
        panic!("expected approved hire to start: {reply:?}");
    };
    let hire_request_key = format!("hire-ask:{ask_id}");
    let hire_request = f.store().hire_request(&hire_request_key).unwrap().unwrap();
    assert_eq!(hire_request.params["configuration"], clean);
    assert!(!has_key(&hire_request.params["configuration"], "title"));

    let saved = f
        .store()
        .agent_configuration(&hired_agent)
        .unwrap()
        .unwrap();
    assert!(saved
        .items
        .iter()
        .any(|item| item.item_id == CAPABILITY_ID && !item.checked));
    assert!(saved
        .items
        .iter()
        .any(|item| item.item_id == WORKSPACE_SKILL_ID));
    assert!(saved.items.iter().any(|item| item.item_id == FLOW_ID));

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (desktop, phone) = bind_desktop_and_phone(&mut module).await;
    for app in [desktop, phone] {
        let get = read_app(&mut module, app, "ask.get", feature_params(&ask_id)).await;
        assert_eq!(get["result"]["answer"], "Approve");
        assert_titled_configuration(&get["result"]["hireDecision"], &clean, &titled_expected);
        let untitled = read_app(&mut module, app, "ask.get", untitled_params(&ask_id)).await;
        assert_eq!(untitled["result"]["answer"], "Approve");
        assert_untitled_configuration(&untitled["result"]["hireDecision"], &clean);
    }
    module.shutdown().await;

    // Change-first: the app copies the card's configuration (with titles) into
    // agent.hire. It must not be refused, and the titles must not be stored or
    // count as a difference on a retry under the same request_key.
    let mut edit_args = proposal_args(clean.clone(), &project_root);
    edit_args["name"] = json!("title-edit-proposal");
    edit_args["tag"] = json!("title-edit-proposal");
    let edit_proposal = propose(&f, &route, &edit_args).await;
    let edit_ask = edit_proposal["requestID"].as_str().unwrap().to_owned();

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (desktop, _) = bind_desktop_and_phone(&mut module).await;
    let card = read_app(&mut module, desktop, "ask.get", feature_params(&edit_ask)).await;
    module.shutdown().await;
    let card_changes = card["result"]["hireDecision"]["configuration"].clone();
    assert!(has_key(&card_changes, "title"));

    let mut input = hire_cases::params("title-change-first", hire_cases::hiree());
    input["proposal"] = json!(edit_ask);
    input["name"] = json!("title-edit-hire");
    input["tag"] = json!("title-edit-hire");
    input["start_folder"] = json!(project_root);
    input["configuration"] = card_changes.clone();
    let desktop_route = hire_cases::route("ck-desktop", true, false);
    let hired = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "change-first-with-titles",
        &desktop_route,
        input.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(hired["state"], "started", "{hired}");
    assert!(!has_key(&hired, "title"));

    let stored_first = f
        .store()
        .hire_request("title-change-first")
        .unwrap()
        .unwrap()
        .params;
    assert_eq!(stored_first["configuration"], clean);
    assert!(!has_key(&stored_first["configuration"], "title"));

    let mut clean_retry = input.clone();
    clean_retry["configuration"] = clean.clone();
    let clean_reply = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "change-first-clean-retry",
        &desktop_route,
        clean_retry,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(clean_reply, hired, "{clean_reply}");

    let mut renamed_title_retry = input;
    renamed_title_retry["configuration"][0]["title"] = json!("A different display title");
    let renamed_reply = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "change-first-renamed-title-retry",
        &desktop_route,
        renamed_title_retry,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(renamed_reply, hired, "{renamed_reply}");

    // The original card keeps the proposal's own titles after approved_with_changes.
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (desktop, phone) = bind_desktop_and_phone(&mut module).await;
    for app in [desktop, phone] {
        let get = read_app(&mut module, app, "ask.get", feature_params(&edit_ask)).await;
        assert_eq!(get["result"]["answer"], "approved_with_changes");
        assert_titled_configuration(&get["result"]["hireDecision"], &clean, &titled_expected);
        let untitled = read_app(&mut module, app, "ask.get", untitled_params(&edit_ask)).await;
        assert_untitled_configuration(&untitled["result"]["hireDecision"], &clean);
    }
    module.shutdown().await;
}
