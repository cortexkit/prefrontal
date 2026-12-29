use prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture;
use prefrontal_core_module::persona_authoring::SAVE_FOR_AGENT;
use prefrontal_core_module::persona_selection_test_support::{
    catalog_fixture, default_persona_pin, package_pin,
};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

use super::*;
use crate::dispatch::persona_authoring::REQUEST_STATUS;

const ORIGINAL: &str = "@example/persona-coach";
const PAGE: &str = "agent.configuration";
const FONSO: &str = "agent_sample_coach";
const WITH_CHAT: &str = "agent_sample_chat";
const WORKER: &str = "agent_sample_worker";

/// Give the Fonso a chat that a runner adopted. No runner answers here.
fn adopt_chat(store: &prefrontal_core_store::AlfonsoCoreStore, root: &std::path::Path) {
    let binding = RunnerHeadBinding {
        agent_id: WITH_CHAT.into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: "ses_sample_chat".into(),
        project_root: root.to_string_lossy().into_owned(),
        model: json!({"provider":"example","model":"small"}),
        plan: json!({"items":[]}),
        plan_identity: "initial".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    assert!(store
        .mark_runner_head_adopted(WITH_CHAT, &binding.plan_identity, 1)
        .unwrap());
}

/// The items of a page with everything that the person can choose about them.
fn ticks(page: &Value) -> Vec<Value> {
    let page = &page["result"];
    ["capabilities", "skills", "flows"]
        .iter()
        .flat_map(|kind| [&page[*kind], &page["other"][*kind]])
        .cloned()
        .collect()
}

#[tokio::test]
async fn persona_save_for_agent_samples_match_real_handlers() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    for (agent, session, role) in [
        (FONSO, "ses_sample_coach", AgentRole::Head),
        (WITH_CHAT, "ses_sample_chat", AgentRole::Head),
        (WORKER, "ses_sample_worker", AgentRole::Assistant),
    ] {
        store
            .seed_board_boot_agent_for_tests(agent, session, role)
            .unwrap();
    }
    let _tools = use_configuration_fixture(true);
    let original = package_pin(
        &root,
        json!({"schema":"ck-package/v1", "kind":"persona", "name":ORIGINAL, "version":"1.0.0",
            "title":"Coach", "summary":"Helps to plan the day.", "license":"MIT",
            "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"PROMPT.md", "skills":[], "flows":[], "options":[],
                "capabilities":[{"capability":"code.read/v1","need":"recommended","delivery":"direct"}]}}),
        None,
        "Help to plan the day.\n",
        true,
    );
    catalog_fixture(&state.manager, &root)
        .publish(3, &[default_persona_pin(&root), original])
        .await;
    let (mut capture, unstamped) = capture_routes(&handler).await;
    for agent in [FONSO, WITH_CHAT] {
        let given = capture
            .try_call(
                "agent.set_persona",
                json!({"agent_id":agent, "persona":ORIGINAL}),
            )
            .await;
        assert_eq!(given["result"]["persona"], ORIGINAL, "{given}");
    }
    adopt_chat(store, &root);
    // One ability that the persona names, and one that the person added.
    let chosen = capture
        .try_call(
            "agent.configure",
            json!({"agentId":FONSO, "expectedRevision":1, "requestKey":"choose", "changes":[
                {"kind":"capability", "id":"code.read/v1", "unticked_tools":["outline"]},
                {"kind":"capability", "id":"web.search/v1", "checked":true,
                    "served_by":"fixture-web"},
            ]}),
        )
        .await;
    assert_eq!(chosen["result"]["revision"], 2, "{chosen}");

    let page = json!({"agentId":FONSO});
    let before = capture.call("page-before", PAGE, page.clone()).await;
    let read = capture
        .try_call(READ, json!({"name":ORIGINAL, "version":"1.0.0"}))
        .await["result"]
        .clone();
    let copy = |key: &str, agent: &str, slug: &str| {
        json!({"request_key":key, "agent_id":agent, "apply":"now", "slug":slug,
            "from":{"name":ORIGINAL,"version":"1.0.0"}, "title":"My coach",
            "summary":read["summary"], "prompt":"Help to plan the day, and be brief.\n",
            "body":read["body"], "requires":read["requires"]})
    };
    let request = copy("copy", FONSO, "my-coach");
    error(
        &capture
            .on(
                unstamped,
                "unstamped-caller",
                SAVE_FOR_AGENT,
                request.clone(),
            )
            .await,
        "caller_not_admitted",
    );
    let copied = capture
        .call("copy-catalog-persona", SAVE_FOR_AGENT, request.clone())
        .await;
    assert_eq!(copied["result"]["version"], 1, "{copied}");
    assert!(copied["result"].get("chat").is_none(), "{copied}");
    let after = capture.call("page-after", PAGE, page.clone()).await;
    assert_eq!(after["result"]["persona"]["id"], copied["result"]["name"]);
    assert_eq!(ticks(&after), ticks(&before));

    let repeated = capture
        .call("repeat", SAVE_FOR_AGENT, request.clone())
        .await;
    assert_eq!(repeated, copied);
    let status = capture
        .call(
            "request-status",
            REQUEST_STATUS,
            json!({"operation":SAVE_FOR_AGENT, "params":request}),
        )
        .await;
    assert_eq!(
        status["result"],
        json!({"state":"done", "reply":copied["result"]})
    );

    let mut change = edit("edit", &read, "Help to plan the week.\n");
    change["digest"] = copied["result"]["digest"].clone();
    change["agent_id"] = json!(FONSO);
    let edited = capture
        .on(
            capture.phone,
            "edit-private-persona",
            SAVE_FOR_AGENT,
            change,
        )
        .await;
    assert_eq!(edited["result"]["version"], 2, "{edited}");
    let after_edit = capture.try_call(PAGE, page).await;
    assert_eq!(ticks(&after_edit), ticks(&before));

    let refused = capture
        .call(
            "refused-assignment",
            SAVE_FOR_AGENT,
            copy("refused", WORKER, "not-saved"),
        )
        .await;
    error(&refused, "agent_not_head");
    let list = capture.call("list-after-refusal", LIST, json!({})).await;
    let names: Vec<_> = list["result"]["personas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["local:persona-my-coach"; 2]);

    let unreached = capture
        .call(
            "chat-not-reached",
            SAVE_FOR_AGENT,
            copy("chat", WITH_CHAT, "chat-coach"),
        )
        .await;
    assert_eq!(unreached["result"]["agent"]["plan_sent"], false);
    assert!(
        unreached["result"]["chat"]["code"].is_string(),
        "{unreached}"
    );
    assert!(store.agent_has_local_persona(WITH_CHAT).unwrap());

    for name in ["page-before", "page-after"] {
        // Its revision covers the folders of this run, and a persona doesn't change it.
        let page = capture.samples.get_mut(name).unwrap();
        let result = page["reply"]["result"].as_object_mut().unwrap();
        assert!(result.remove("skillInventory").is_some());
    }
    let actual = json!({"schema":"persona-authoring-v1", "samples":capture.samples});
    if let Some(path) = std::env::var_os("PERSONA_SAVE_FOR_AGENT_VECTORS_OUTPUT") {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
        )
        .unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/persona-authoring-v1/save-for-agent.json");
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(actual, expected);
    }
}
