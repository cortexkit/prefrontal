use super::*;
use crate::dispatch::persona_authoring::PREVIEW;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

fn sample_context() -> Value {
    json!({
        "model":{"provider":"openai","id":"gpt-5","variant":"default"},
        "harness":{"id":"broca","capabilities":{"steer_native":false,"enqueue_native":true}},
        "config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":false},
                  "status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},
        "tools":{"web_search":true}, "mcp":{"linear-team":true}
    })
}

fn draft(prompt: &str) -> Value {
    let mut params = create("", "preview", prompt);
    params.as_object_mut().unwrap().remove("request_key");
    params["context"] = sample_context();
    params
}

async fn preview(capture: &mut Capture, case: &'static str, params: Value) -> Value {
    let reply = capture.call(case, PREVIEW, params).await;
    assert!(reply["result"].is_object(), "{case}: {reply}");
    reply["result"].clone()
}

#[tokio::test]
async fn persona_preview_samples_match_real_handlers() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let (mut capture, unstamped) = capture_routes(&handler).await;

    let mut default_request =
        draft("{{ model.provider }}/{{ model.id }}/{{ model.variant }}:{{ harness.id }}");
    default_request.as_object_mut().unwrap().remove("context");
    let default = preview(&mut capture, "default-context", default_request.clone()).await;
    assert_eq!(default["context_source"], json!({"kind":"default"}));
    assert_eq!(
        default["instructions"],
        "anthropic/claude-opus-5-5/default:broca"
    );
    assert_eq!(
        default["context"]["model"],
        json!({"provider":"anthropic","id":"claude-opus-5-5","variant":"default"})
    );
    assert_eq!(default["context"]["agent"]["role"], "head");
    assert_eq!(
        default["context"]["harness"],
        json!({"id":"broca","capabilities":{"steer_native":false,"enqueue_native":false}})
    );
    assert_eq!(default["context"]["tools"], json!({}));
    assert_eq!(default["context"]["mcp"], json!({}));
    assert_eq!(default["context"]["modules"], json!({}));
    assert!(default["context"].get("options").is_none());

    default_request["target"] = json!("quick_session");
    default_request["prompt"] = json!("{{ model.id }}");
    let default_quick = preview(&mut capture, "default-session", default_request).await;
    assert_eq!(default_quick["context_source"], json!({"kind":"default"}));
    assert_eq!(
        default_quick["context"],
        json!({"model":{"id":"claude-opus-5-5"}})
    );
    assert_eq!(default_quick["instructions"], "claude-opus-5-5");

    let mut options =
        draft("{% if options.length == 'detailed' %}Detailed{% else %}Short{% endif %}");
    options["options"] = json!([
        {"id":"length","title":"Length","default":"short","values":[{"id":"short","title":"Short"},{"id":"detailed","title":"Detailed"}]},
        {"id":"unused","title":"Unused","default":"on","values":[{"id":"on","title":"On"},{"id":"off","title":"Off"}]}
    ]);
    let concise = preview(&mut capture, "default-option", options.clone()).await;
    assert_eq!(concise["instructions"], "Short");
    assert_eq!(concise["referenced"], json!(["length"]));
    assert_eq!(concise["unreferenced"], json!(["unused"]));
    assert_eq!(
        concise["options"],
        json!([
            {"id":"length", "title":"Length", "default":"short", "values":[
                {"id":"short","title":"Short"}, {"id":"detailed","title":"Detailed"}
            ], "declared_by":"local:persona-preview", "default_from":"local:persona-preview", "local":true},
            {"id":"unused", "title":"Unused", "default":"on", "values":[
                {"id":"on","title":"On"}, {"id":"off","title":"Off"}
            ], "declared_by":"local:persona-preview", "default_from":"local:persona-preview", "local":true}
        ])
    );
    options["option_values"] = json!({"length":"detailed"});
    let detailed = capture
        .on(capture.phone, "selected-option", PREVIEW, options.clone())
        .await;
    assert_eq!(detailed["result"]["instructions"], "Detailed", "{detailed}");

    let facts_prompt = "{% if model.provider == 'openai' and model.id == 'gpt-5' and tools.web_search %}Search available. {% endif %}{% if mcp[\"linear-team\"] and not tools.absent %}Linear available.{% endif %}";
    let facts = preview(&mut capture, "sample-context", draft(facts_prompt)).await;
    assert_eq!(facts["instructions"], "Search available. Linear available.");
    assert_eq!(
        facts["context_keys"]["tools"],
        json!({"web_search":"boolean"})
    );
    assert_eq!(
        facts["context_keys"]["mcp"],
        json!({"linear-team":"boolean"})
    );
    assert_eq!(facts["context_keys"]["modules"], json!({}));
    assert_eq!(facts["context_keys"]["config"]["substrates"], "map");
    assert_eq!(facts["context_source"], json!({"kind":"sample"}));
    assert_eq!(facts["context"]["model"]["id"], "gpt-5");
    assert_eq!(facts["context"]["tools"], json!({"web_search":true}));
    assert!(facts["context"].get("options").is_none());

    let mut quick = draft(
        "{{ model.id }}:{% if agent is defined %}{{ agent.role }}{% else %}no agent{% endif %}",
    );
    let head = preview(&mut capture, "head-target", quick.clone()).await;
    assert_eq!(head["instructions"], "gpt-5:head");
    quick["target"] = json!("quick_session");
    let session = preview(&mut capture, "session-target", quick.clone()).await;
    assert_eq!(session["instructions"], "gpt-5:no agent");
    assert_eq!(session["context"], json!({"model":{"id":"gpt-5"}}));
    assert_eq!(session["context_keys"]["config"], json!({}));
    assert_ne!(session["vocabulary"], head["vocabulary"]);
    quick.as_object_mut().unwrap().remove("context");
    quick["agent_id"] = json!("preview-agent");
    error(
        &capture.call("quick-with-agent", PREVIEW, quick).await,
        "invalid_params",
    );

    collect_diagnostics(&mut capture, options).await;
    collect_live_agent(&mut capture, unstamped, &state.store).await;
    collect_preview_catalog(&mut capture, &state.manager, &state.store, &root).await;
    assert!(state.store.quick_session_personas().unwrap().is_none());

    // Live agent previews report the host's OS and time zone; the published example
    // depicts Linux in GMT.
    let host_os = match std::env::consts::OS {
        "macos" => "darwin",
        os => os,
    };
    for case in ["named-agent", "named-agent-model-changed"] {
        let env = &mut capture.samples.get_mut(case).unwrap()["reply"]["result"]["context"]["env"];
        assert_eq!(env["os"], host_os, "{case}");
        env["os"] = json!("linux");
        assert!(env["timezone"]
            .as_str()
            .is_some_and(|zone| !zone.is_empty()));
        env["timezone"] = json!("GMT");
    }

    let mut vocabularies = BTreeMap::new();
    for sample in capture.samples.values_mut() {
        if sample["request"]["method"] != PREVIEW {
            continue;
        }
        if let Some(Value::Object(fields)) = sample["reply"].get_mut("result") {
            let target = fields["target"].as_str().unwrap().to_owned();
            let vocabulary = fields
                .insert(
                    "vocabulary".into(),
                    json!({"$ref":format!("#/vocabularies/{target}")}),
                )
                .unwrap();
            if let Some(previous) = vocabularies.insert(target, vocabulary.clone()) {
                assert_eq!(previous, vocabulary);
            }
        }
    }
    let actual = json!({"schema":"persona-authoring-v1", "samples":capture.samples, "vocabularies":vocabularies});
    if let Some(path) = std::env::var_os("UPDATE_PERSONA_PREVIEW_VECTORS")
        .or_else(|| std::env::var_os("PERSONA_PREVIEW_VECTORS_OUTPUT"))
    {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
        )
        .unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/persona-authoring-v1/preview.json");
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(actual, expected);
    }
}

async fn collect_diagnostics(capture: &mut Capture, mut options: Value) {
    let response = preview(capture, "reference-errors", draft(
        "{% if false %}{{ options.ghost }} {{ options[\"missing\"] }}{% else %}\né {{ options[\"missing\"] }} {{ model.typo }}{% endif %}",
    )).await;
    assert_eq!(response["instructions"], Value::Null);
    assert_eq!(response["referenced"], json!(["ghost", "missing"]));
    let errors = response["errors"].as_array().unwrap();
    let locations: Vec<_> = errors
        .iter()
        .map(|error| json!([error["kind"], error["line"], error["column"]]))
        .collect();
    assert_eq!(
        locations,
        vec![
            json!(["undeclared_option", 1, 18]),
            json!(["undeclared_option", 1, 38]),
            json!(["undeclared_option", 2, 6]),
            json!(["unknown_reference", 2, 31])
        ]
    );

    let syntax = preview(capture, "syntax-error", draft("é {{ ) }}")).await;
    assert_eq!(syntax["errors"].as_array().unwrap().len(), 1);
    assert_eq!(syntax["errors"][0]["kind"], "syntax");
    assert_eq!(syntax["errors"][0]["line"], 1);
    assert_eq!(syntax["errors"][0]["column"], 6);
    assert_eq!(syntax["instructions"], Value::Null);
    assert_eq!(syntax["referenced"], Value::Null);
    assert_eq!(syntax["unreferenced"], Value::Null);

    let render = preview(capture, "render-error", draft("{{ project.root }}")).await;
    assert_eq!(render["errors"].as_array().unwrap().len(), 1);
    assert_eq!(render["errors"][0]["kind"], "render");
    assert_eq!(render["errors"][0]["line"], Value::Null);
    assert_eq!(render["errors"][0]["column"], Value::Null);
    assert_eq!(render["instructions"], Value::Null);
    assert_eq!(render["referenced"], json!([]));
    assert_eq!(render["unreferenced"], json!([]));

    options["option_values"]["length"] = json!("missing");
    options["context"] = json!(false);
    options["prompt"] = json!("{{ ) }}");
    let error_reply = capture
        .call("option-before-context", PREVIEW, options)
        .await;
    error(&error_reply, "invalid_params");
    assert_eq!(
        error_reply["detail"]["message"],
        "Option `length` has no value with that name."
    );
    let mut invalid_context = draft("{{ ) }}");
    invalid_context["context"]
        .as_object_mut()
        .unwrap()
        .remove("model");
    let error_reply = capture
        .call("context-before-template", PREVIEW, invalid_context)
        .await;
    error(&error_reply, "invalid_params");
    assert!(error_reply["detail"]["message"]
        .as_str()
        .unwrap()
        .contains("model"));
    let mut tools = draft("No render");
    tools["context"]["tools"] = json!([]);
    let error_reply = capture.call("incorrect-tool-type", PREVIEW, tools).await;
    error(&error_reply, "invalid_params");
    assert!(error_reply["detail"]["message"]
        .as_str()
        .unwrap()
        .contains("tools"));

    let mut message_tool = draft("No render");
    message_tool["options"] = json!([{"id":"reply","title":"Reply","default":"say", "values":[
        {"id":"say","title":"Say","message_tool":"say"}]}]);
    error(
        &capture
            .call("message-tool-option", PREVIEW, message_tool)
            .await,
        "persona_message_tool_option",
    );
}

async fn collect_live_agent(
    capture: &mut Capture,
    unstamped: RouteHandle,
    store: &prefrontal_core_store::AlfonsoCoreStore,
) {
    let agent = "preview-agent";
    let binding = RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "broca".into(),
        harness: "broca".into(),
        native_session: "preview-session".into(),
        project_root: "/preview".into(),
        model: json!({"provider":"openai","model":"fallback"}),
        plan: json!({"model":{"provider":"openai","model":"accepted"},
        "composition":{"providers":[{"provider":"web","tools":[{"name":"websearch_web_search_exa"}]}]},
        "system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{"head_selection":{
            "version":1,"capabilities":{"web.search/v1":{"delivery":"direct","tools":["websearch_web_search_exa"]}}
        }}}]}),
        plan_identity: "preview-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store
        .register_inbox_test_head(agent, "broca", &binding.native_session)
        .unwrap();
    store.record_runner_head_plan(&binding, 1).unwrap();
    let row = store.get_agent_row(agent).unwrap().unwrap();
    let before = store
        .active_persona_revision(&format!("agent:{agent}"))
        .unwrap();

    let prompt = "{{ agent.agent_id }} ({{ agent.name }}): {{ model.id }}/{{ harness.id }}{% if tools.websearch_web_search_exa %} + {{ capabilities['web.search/v1'].state }} web{% endif %}";
    let mut request = draft(prompt);
    request.as_object_mut().unwrap().remove("context");
    request["agent_id"] = json!(agent);
    let answer = preview(capture, "named-agent", request.clone()).await;
    assert_eq!(
        answer["instructions"],
        format!("{agent} ({}): accepted/broca + served web", row.name)
    );
    assert_eq!(
        answer["context_source"],
        json!({"kind":"agent","agent_id":agent})
    );
    assert_eq!(answer["context"]["agent"]["agent_id"], agent);
    assert_eq!(answer["context"]["model"]["id"], "accepted");
    assert!(answer["context"].get("options").is_none());
    assert_eq!(
        answer["context_keys"]["capabilities"],
        json!({"web.search/v1":"map"})
    );
    assert_eq!(
        store
            .active_persona_revision(&format!("agent:{agent}"))
            .unwrap(),
        before
    );
    assert_eq!(store.runner_head_binding(agent).unwrap().unwrap(), binding);
    store
        .record_head_model_change(
            agent,
            r#"{"provider":"openai","id":"accepted"}"#,
            &prefrontal_core_store::session_scope::HeadModel {
                provider: "openai".into(),
                model_id: "reported".into(),
                variant: None,
            },
            2,
        )
        .unwrap();
    let updated = preview(capture, "named-agent-model-changed", request.clone()).await;
    assert_eq!(
        updated["instructions"],
        format!("{agent} ({}): reported/broca + served web", row.name)
    );
    let refused = capture
        .on(unstamped, "unauthorized-agent-context", PREVIEW, request)
        .await;
    error(&refused, "caller_not_admitted");
    assert!(refused.get("result").is_none());

    let refused = capture
        .call(
            "agent-before-draft",
            PREVIEW,
            json!({"agent_id":"unknown","digest":"unknown"}),
        )
        .await;
    error(&refused, "agent_not_head");
    assert!(refused.get("result").is_none());
}

async fn collect_stored(capture: &mut Capture, store: &prefrontal_core_store::AlfonsoCoreStore) {
    use prefrontal_core_store::local_persona::LocalPersonaBytes;

    let mut built_in = create("preview-setup", "old-closure", "Local prompt.");
    built_in["extends"] = json!("base");
    built_in["options"] = json!([
        {"id":"stored_local","title":"Stored local","default":"yes","values":[
            {"id":"yes","title":"Yes"},{"id":"no","title":"No"}
        ]}
    ]);
    let reply = capture.call("setup-old-closure", SAVE, built_in).await;
    let stored = store
        .private_persona(reply["result"]["digest"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let mut old = stored.bytes.checked_package().unwrap();
    old.body["extends"] = json!("base");
    old.closure["requires"] = json!({});
    old.closure["templates"]["sources"]["_composed"] =
        json!("Old embedded base.\n{% include '_local_prompt' %}");
    let options = old.closure["source"]["manifest"]["options"]
        .as_array_mut()
        .unwrap();
    options.retain(|option| option["id"] == "stored_local");
    options.push(json!({
        "id":"retired_base_option", "title":"Retired base option", "default":"on",
        "values":[{"id":"on","title":"On"},{"id":"off","title":"Off"}]
    }));
    // A multi-base stored manifest does not retain which base declared each
    // inherited option. Its provenance must not come from the current base.
    old.closure["source"]["layers"]
        .as_array_mut()
        .unwrap()
        .insert(
            1,
            json!({
                "tier":"global", "logical_path":"@fixture/persona-retired",
                "sha256":"00".repeat(64), "source_kind":"catalog"
            }),
        );
    let original = LocalPersonaBytes::from_package(&old).unwrap();
    store
        .import_local_persona_pin_for_test("preview-agent", &original)
        .unwrap();

    let request = json!({"digest":original.digest, "context":sample_context()});
    let same = preview(capture, "stored-closure", request.clone()).await;
    assert_eq!(same["instructions"], "Old embedded base.\nLocal prompt.");
    let stored_options = same["options"].as_array().unwrap();
    let stored_local = stored_options
        .iter()
        .find(|option| option["id"] == "stored_local")
        .unwrap();
    assert_eq!(
        stored_local,
        &json!({
            "id":"stored_local", "title":"Stored local", "default":"yes", "values":[
                {"id":"yes","title":"Yes"}, {"id":"no","title":"No"}
            ], "declared_by":null,
            "default_from":"local:persona-old-closure", "local":true
        })
    );
    let retired = stored_options
        .iter()
        .find(|option| option["id"] == "retired_base_option")
        .unwrap();
    assert_eq!(retired["declared_by"], Value::Null);
    assert_eq!(retired["default_from"], Value::Null);
    assert_eq!(retired["local"], false);
    let mut identical = request.clone();
    identical["title"] = json!(old.title);
    identical["summary"] = json!(old.summary);
    identical["body"] = old.body;
    identical["prompt"] = json!(old.prompt);
    identical["requires"] = json!({"packages":{}});
    assert_eq!(preview(capture, "identical-edits", identical).await, same);

    let mut changed = request.clone();
    changed["prompt"] = json!("Changed prompt.");
    let changed = preview(capture, "recompiled-edit", changed).await;
    assert!(changed["instructions"]
        .as_str()
        .unwrap()
        .ends_with("Changed prompt."));
    assert!(!changed["instructions"]
        .as_str()
        .unwrap()
        .contains("Old embedded base."));
    let changed_options = changed["options"].as_array().unwrap();
    let current_reply = changed_options
        .iter()
        .find(|option| option["id"] == "reply_style")
        .unwrap();
    assert_eq!(current_reply["declared_by"], "@cortexkit/persona-base");
    assert_eq!(current_reply["default_from"], "@cortexkit/persona-base");
    assert!(changed_options
        .iter()
        .all(|option| option["id"] != "retired_base_option"));
    assert_eq!(store.private_personas().unwrap().len(), 2);
    assert_eq!(
        store
            .agent_local_persona("preview-agent")
            .unwrap()
            .unwrap()
            .digest,
        original.digest
    );

    let mut unsupported = request.clone();
    unsupported["body"] = identical_body(store, &original.digest);
    unsupported["body"]["delegates_to"] = json!({});
    let reply = capture.call("unsupported-base", PREVIEW, unsupported).await;
    error(&reply, "persona_base_unsupported");

    let saved = capture
        .call(
            "setup-successor",
            SAVE,
            json!({
                "request_key":"preview-setup-successor", "digest":original.digest,
                "title":"Triage", "summary":"Triage requests.", "prompt":"Saved successor.",
                "body":identical_body(store, &original.digest), "requires":{"packages":{}}
            }),
        )
        .await;
    assert_eq!(saved["result"]["version"], 3, "{saved}");
    let mut stale = request;
    stale["prompt"] = json!("A change to the old draft.");
    let answer = preview(capture, "stale-edit", stale).await;
    assert!(answer["instructions"]
        .as_str()
        .unwrap()
        .ends_with("A change to the old draft."));
    assert_eq!(store.private_personas().unwrap().len(), 3);
    assert_eq!(
        store
            .agent_local_persona("preview-agent")
            .unwrap()
            .unwrap()
            .digest,
        saved["result"]["digest"].as_str().unwrap()
    );

    let located = preview(capture, "already-taken-slug", {
        let mut params = draft("Still previews.");
        params["slug"] = json!("old-closure");
        params
    })
    .await;
    assert_eq!(located["instructions"], "Still previews.");

    let reply = capture
        .call(
            "missing-digest",
            PREVIEW,
            json!({"digest":"absent","context":false,"option_values":false}),
        )
        .await;
    error(&reply, "private_persona_missing");
    assert_eq!(reply["detail"], json!({"digest":"absent"}));
}

fn identical_body(store: &prefrontal_core_store::AlfonsoCoreStore, digest: &str) -> Value {
    store
        .private_persona(digest)
        .unwrap()
        .unwrap()
        .bytes
        .checked_package()
        .unwrap()
        .body
}

async fn collect_preview_catalog(
    capture: &mut Capture,
    manager: &prefrontal_core_module::manager_runtime::ManagerRuntime,
    store: &prefrontal_core_store::AlfonsoCoreStore,
    root: &std::path::Path,
) {
    use prefrontal_core_module::persona_selection_test_support::{catalog_fixture, package_pin};

    let catalog = catalog_fixture(manager, root);
    let names = [
        "@cortexkit/persona-base",
        "@fixture/persona-first",
        "@fixture/persona-second",
        "@fixture/persona-third",
    ];
    let ports = json!([
        {"id":"reply_style","title":"Reply","default":"interactive","values":[
            {"id":"interactive","title":"Interactive","message_tool":"say"},
            {"id":"end_of_turn","title":"End of turn","message_tool":"notify"}]},
        {"id":"inherited","title":"Inherited","default":"on","values":[{"id":"on","title":"On"},{"id":"off","title":"Off"}]}
    ]);
    let pins: Vec<_> = names.into_iter().enumerate().map(|(index, name)| {
        let parent = index.checked_sub(1).map(|p| names[p]);
        let mut body = json!({"prompt":"PROMPT.md","capabilities":[],"skills":[],"flows":[],"options":[]});
        if index == 0 { body["options"] = ports.clone(); }
        let prompt = if index == 0 { "Parent: {{ options.inherited }}.\n" } else { "Other layer.\n" };
        package_pin(root, json!({
            "schema":"ck-package/v1", "kind":"persona", "name":name, "version":"1.0.0",
            "summary":"Preview fixture", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[], "packages":parent.map(|parent| BTreeMap::from([(parent,"=1.0.0")])).unwrap_or_default()},
            "body":body,
        }), parent, prompt, index == names.len()-1)
    }).collect();
    catalog.publish(3, &pins).await;
    let mut child = draft("Child: {{ options.reply_style }}.");
    child["extends"] = json!(names[0]);
    child["option_values"] = json!({"reply_style":"end_of_turn"});
    let reply = preview(capture, "inherited-option", child.clone()).await;
    assert_eq!(reply["instructions"], "Parent: on.\nChild: end_of_turn.");
    assert_eq!(reply["referenced"], json!(["reply_style"]));
    assert_eq!(reply["unreferenced"], json!([]));
    assert_eq!(
        reply["options"],
        json!([
            {"id":"inherited", "title":"Inherited", "default":"on", "values":[
                {"id":"on","title":"On"}, {"id":"off","title":"Off"}
            ], "declared_by":names[0], "default_from":names[0], "local":false},
            {"id":"reply_style", "title":"Reply", "default":"interactive", "values":[
                {"id":"interactive","title":"Interactive","message_tool":"say"},
                {"id":"end_of_turn","title":"End of turn","message_tool":"notify"}
            ], "declared_by":names[0], "default_from":names[0], "local":false}
        ])
    );

    let mut overridden = child.clone();
    overridden["options"] = json!([
        {"id":"inherited","title":"Inherited","default":"off","values":[
            {"id":"on","title":"On"},{"id":"off","title":"Off"}
        ]}
    ]);
    let reply = preview(capture, "inherited-default-override", overridden).await;
    assert_eq!(reply["instructions"], "Parent: off.\nChild: end_of_turn.");
    assert_eq!(
        reply["options"][0],
        json!({
            "id":"inherited", "title":"Inherited", "default":"off", "values":[
                {"id":"on","title":"On"}, {"id":"off","title":"Off"}
            ], "declared_by":names[0], "default_from":"local:persona-preview", "local":true
        })
    );
    assert_eq!(reply["options"][1]["local"], false);

    let mut redeclare = child.clone();
    redeclare["options"] = json!([{"id":"inherited","title":"Changed","default":"on","values":[{"id":"on","title":"On"},{"id":"off","title":"Off"}]}]);
    let reply = capture.call("option-changed", PREVIEW, redeclare).await;
    error(&reply, "persona_option_changed");
    assert_eq!(reply["detail"], json!({"option":"inherited"}));

    let mut deep = child.clone();
    deep["extends"] = json!(names[3]);
    let reply = capture.call("chain-too-deep", PREVIEW, deep).await;
    error(&reply, "persona_chain_too_deep");
    assert_eq!(reply["detail"]["depth"], 4);

    collect_stored(capture, store).await;
    catalog.publish(4, &[]).await;
    child["context"] = json!(false);
    let reply = capture
        .call("dependency-before-option", PREVIEW, child)
        .await;
    error(&reply, "persona_dependency_missing");
    assert_eq!(reply["detail"]["package"], names[0]);
}
