fn evidence_asker(store: &SharedStore) -> prefrontal_core_module::artifacts_v2::ArtifactCaller {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Evidence asker".into(),
            tag: "test".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"local","session":"{FORM_ASKER}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    prefrontal_core_module::artifacts_v2::ArtifactCaller {
        agent_id: agent.agent_id,
        project_id: None,
    }
}

fn evidence_repo(origin: &str) -> ScratchPath {
    let root = temp_path("evidence-repo");
    std::fs::create_dir_all(&root).unwrap();
    for args in [
        vec!["init", "--quiet"],
        vec!["remote", "add", "origin", origin],
    ] {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(root.as_path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    root
}

fn evidence_dispatch(
    op: &str,
    store: &SharedStore,
    root: Option<&Path>,
    mut fields: Value,
) -> Value {
    fields["askerSessionID"] = json!(FORM_ASKER);
    if op == "record" {
        fields["recipientKind"] = json!("user");
    }
    let reply = dispatch_with_artifact_route(
        op,
        fields,
        store,
        root,
        Some(ArtifactRoute {
            source_path: None,
            principal: Some(FORM_ASKER),
            project_id: None,
        }),
    )
    .unwrap();
    assert!(reply["request"]["requestID"].as_str().is_some(), "{reply}");
    reply
}

#[test]
fn ask_evidence_inline_files_become_artifacts_on_create_and_update() {
    use base64::Engine;

    let env = form_env("ask-evidence-inline-files");
    evidence_asker(&env.store);
    let assert_artifact = |reply: &Value, expected: &[u8]| {
        let ask = reply["request"]["requestID"].as_str().unwrap();
        let pointers = env.store.ask_artifact_pointers(ask).unwrap();
        assert_eq!(pointers.len(), 1, "inline files need an artifact link");
        assert_eq!(env.store.ask_attachment_count(ask).unwrap(), 0);
        let attachment = &reply["request"]["attachments"][0];
        assert_eq!(attachment["artifactId"], pointers[0].artifact_id);
        assert_eq!(attachment["kind"], "file");
        assert_eq!(attachment["title"], "design.md");
        assert_eq!(attachment["mime"], "text/markdown");
        assert_eq!(
            prefrontal_core_module::artifacts_v2::read_core_file(
                &env.store,
                &pointers[0].artifact_id
            )
            .unwrap(),
            expected
        );
        pointers[0].artifact_id.clone()
    };
    let attachment = |bytes: &[u8]| {
        json!({"title": "design.md", "mime": "text/markdown",
        "contentB64": base64::engine::general_purpose::STANDARD.encode(bytes)})
    };
    let first = evidence_dispatch(
        "record",
        &env.store,
        None,
        json!({
            "requestID": "ask_inline_file", "question": "Ready?",
            "attachments": [attachment(b"# First design\n")],
        }),
    );
    let first_id = assert_artifact(&first, b"# First design\n");
    let updated = evidence_dispatch(
        "update_user_ask",
        &env.store,
        None,
        json!({
            "requestID": "ask_inline_file", "attachments": [attachment(b"# Revised design\n")],
        }),
    );
    assert_ne!(assert_artifact(&updated, b"# Revised design\n"), first_id);
}

#[test]
fn ask_evidence_provider_consent_files_become_artifacts() {
    let env = form_env("ask-evidence-consent-file");
    evidence_asker(&env.store);
    let reply = evidence_dispatch(
        "record",
        &env.store,
        None,
        json!({
            "requestID": "ask_consent_file", "purpose": "provider_consent",
            "question": "Allow the provider to read the design?",
            "attachments": [{"title": "design.txt", "mime": "text/plain", "contentB64": "ZGVzaWdu"}],
        }),
    );
    let pointers = env.store.ask_artifact_pointers("ask_consent_file").unwrap();
    assert_eq!(pointers.len(), 1);
    assert_eq!(
        reply["request"]["attachments"][0]["artifactId"],
        pointers[0].artifact_id
    );
    assert_eq!(
        env.store.ask_attachment_count("ask_consent_file").unwrap(),
        0
    );
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&env.store, &pointers[0].artifact_id)
            .unwrap(),
        b"design"
    );
}

#[test]
fn ask_evidence_inline_clarification_files_become_artifacts() {
    use base64::Engine;

    let env = form_env("ask-evidence-inline-clarification");
    evidence_asker(&env.store);
    evidence_dispatch(
        "record",
        &env.store,
        None,
        json!({
            "requestID": "ask_inline_context", "question": "Ready?",
        }),
    );
    env.store
        .request_ask_clarification("ask_inline_context", "Show the notes.", 1)
        .unwrap();
    let reply = dispatch_with_artifact_route("append_context", json!({
        "requestID": "ask_inline_context", "callerSession": FORM_ASKER, "text": "Here are the notes.",
        "attachments": [{"title": "notes.txt", "mime": "text/plain",
            "contentB64": base64::engine::general_purpose::STANDARD.encode(b"Original notes\n")}],
    }), &env.store, None, Some(ArtifactRoute { source_path: None, principal: Some(FORM_ASKER), project_id: None })).unwrap();
    let pointers = env
        .store
        .ask_artifact_pointers("ask_inline_context")
        .unwrap();
    assert_eq!(pointers.len(), 1);
    assert_eq!(
        env.store
            .ask_attachment_count("ask_inline_context")
            .unwrap(),
        0
    );
    assert_eq!(
        reply["thread"][1]["artifactIds"][0],
        pointers[0].artifact_id
    );
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&env.store, &pointers[0].artifact_id)
            .unwrap(),
        b"Original notes\n"
    );
}

#[test]
fn ask_evidence_explicit_reference_links_without_using_origin() {
    let env = form_env("ask-evidence-context");
    evidence_asker(&env.store);
    let root = evidence_repo("git@github.com:cortexkit/striatum.git");
    let reply = evidence_dispatch(
        "record",
        &env.store,
        Some(root.as_path()),
        json!({
            "requestID": "ask_evidence", "question": "How should account switching work?",
            "context": "cortexkit/claustrum#91",
            "callerDirectory": "/untrusted/not-the-project",
        }),
    );
    assert_eq!(
        reply["request"]["attachments"][0]["url"],
        "https://github.com/cortexkit/claustrum/issues/91"
    );
    assert_eq!(reply["request"]["attachments"].as_array().unwrap().len(), 1);
    assert_eq!(reply["request"]["attachments"][0]["title"], "GitHub issue 91");
    assert_eq!(reply["request"]["attachments"][0]["kind"], "link");
}

#[test]
fn ask_evidence_never_guesses_bare_hashes_or_non_github_origins() {
    let env = form_env("ask-evidence-no-guess");
    evidence_asker(&env.store);
    for (index, origin, context) in [
        (
            0,
            "https://github.com/cortexkit/magic-context.git",
            "See #788",
        ),
        (
            1,
            "https://gitlab.com/cortexkit/magic-context.git",
            "GitHub issue 788",
        ),
    ] {
        let root = evidence_repo(origin);
        let reply = evidence_dispatch(
            "record",
            &env.store,
            Some(root.as_path()),
            json!({
                "requestID": format!("ask_no_guess_{index}"), "question": "Choose?", "context": context,
            }),
        );
        assert!(reply["request"]["attachments"]
            .as_array()
            .is_none_or(Vec::is_empty));
    }
}

#[test]
fn ask_evidence_deduplicates_caller_links_and_preserves_evidence_on_update() {
    let env = form_env("ask-evidence-dedup");
    let owner = evidence_asker(&env.store);
    let explicit = prefrontal_core_module::artifacts_v2::dispatch(
        prefrontal_core_module::artifacts_v2::OP_CREATE,
        json!({"kind":"link", "title":"Existing issue", "mime":"text/uri-list", "url":"https://github.com/cortexkit/magic-context/issues/788"}),
        env.store.as_ref(), &owner,
    ).unwrap();
    let recorded = evidence_dispatch(
        "record",
        &env.store,
        None,
        json!({
            "requestID": "ask_dedup", "question": "Choose?", "context": "issue://cortexkit/magic-context/788 https://github.com/cortexkit/magic-context/issues/788",
            "artifact_ids": [explicit["artifact_id"]],
        }),
    );
    assert_eq!(
        recorded["request"]["attachments"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        recorded["request"]["attachments"][0]["title"],
        "Existing issue"
    );
    let updated = evidence_dispatch(
        "update_user_ask",
        &env.store,
        None,
        json!({
            "requestID": "ask_dedup", "context": "Choose using PR cortexkit/magic-context#123 and issue #788", "at": 2,
        }),
    );
    assert_eq!(updated["status"], "updated");
    assert_eq!(
        updated["request"]["attachments"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        updated["request"]["attachments"][1]["url"],
        "https://github.com/cortexkit/magic-context/pull/123"
    );
    let repeated = evidence_dispatch(
        "update_user_ask",
        &env.store,
        None,
        json!({
            "requestID": "ask_dedup", "scope": "issue://cortexkit/magic-context/788", "at": 3,
        }),
    );
    assert_eq!(
        repeated["request"]["attachments"].as_array().unwrap().len(),
        2
    );
    let replaced = evidence_dispatch(
        "update_user_ask",
        &env.store,
        None,
        json!({
            "requestID": "ask_dedup", "context": "Only https://example.com/decision", "scope": "", "artifact_ids": [], "at": 4,
        }),
    );
    assert_eq!(
        replaced["request"]["attachments"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        replaced["request"]["attachments"][0]["url"],
        "https://example.com/decision"
    );
}

#[test]
fn ask_evidence_caps_only_auto_added_links_and_scans_form_updates() {
    let env = form_env("ask-evidence-form");
    evidence_asker(&env.store);
    let reply = evidence_dispatch(
        "record",
        &env.store,
        None,
        json!({
            "requestID": "ask_link_form", "title": "Choose for cortexkit/magic-context#1",
            "context": (2..12).map(|n| format!("https://example.com/{n}")).collect::<Vec<_>>().join(" "),
            "questions": [{"id":"choice", "kind":"single", "title":"cortexkit/magic-context#12", "subtitle":"PR cortexkit/magic-context#13",
                "options":[{"id":"a", "label":"cortexkit/magic-context#14", "detail":"cortexkit/magic-context#15"}, {"id":"b", "label":"Wait"}], "recommended":"a"}],
        }),
    );
    assert_eq!(reply["request"]["attachments"].as_array().unwrap().len(), 8);
    let updated = evidence_dispatch(
        "update_user_ask",
        &env.store,
        None,
        json!({
            "requestID": "ask_link_form", "context": "", "artifact_ids": [],
            "questions": [{"id":"choice", "kind":"single", "title":"cortexkit/magic-context#12", "subtitle":"PR cortexkit/magic-context#13",
                "options":[{"id":"a", "label":"cortexkit/magic-context#14", "detail":"cortexkit/magic-context#15"}, {"id":"b", "label":"Wait"}], "recommended":"a"}],
        }),
    );
    let urls = updated["request"]["attachments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["url"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        urls,
        [
            "https://github.com/cortexkit/magic-context/issues/1",
            "https://github.com/cortexkit/magic-context/issues/12",
            "https://github.com/cortexkit/magic-context/pull/13",
            "https://github.com/cortexkit/magic-context/issues/14",
            "https://github.com/cortexkit/magic-context/issues/15",
        ]
    );
}

#[test]
fn ask_evidence_auto_link_failures_and_unregistered_askers_do_not_fail_asks() {
    let env = form_env("ask-evidence-best-effort");
    let root = evidence_repo("https://github.com/cortexkit/magic-context.git");
    let unregistered = evidence_dispatch(
        "record",
        &env.store,
        Some(root.as_path()),
        json!({
            "requestID": "ask_unregistered", "question": "Choose?", "context": "https://example.com/unregistered",
        }),
    );
    assert!(unregistered["request"]["attachments"]
        .as_array()
        .is_none_or(Vec::is_empty));
    evidence_asker(&env.store);
    env.store
        .save_module_config(
            "artifacts",
            &json!({"artifacts":{"max_bytes":0}}).to_string(),
            1,
        )
        .unwrap();
    let refused = evidence_dispatch(
        "record",
        &env.store,
        Some(root.as_path()),
        json!({
            "requestID": "ask_artifact_refused", "question": "Choose?", "context": "https://example.com/refused",
        }),
    );
    assert!(refused["request"]["attachments"]
        .as_array()
        .is_none_or(Vec::is_empty));
    env.store
        .save_module_config(
            "artifacts",
            &json!({"artifacts":{"max_bytes":1_048_576}}).to_string(),
            2,
        )
        .unwrap();
    let missing = temp_path("missing-project");
    let unreadable = evidence_dispatch(
        "record",
        &env.store,
        Some(missing.as_path()),
        json!({
            "requestID": "ask_origin_unreadable", "question": "Choose?", "context":"https://example.com/decision",
        }),
    );
    assert_eq!(
        unreadable["request"]["attachments"][0]["url"],
        "https://example.com/decision"
    );
}

#[test]
fn ask_evidence_does_not_card_a_bare_issue_from_the_askers_repository() {
    let env = form_env("ask-evidence-striatum");
    evidence_asker(&env.store);
    let root = evidence_repo("https://github.com/cortexkit/striatum.git");
    for (index, context) in [
        "the vault (issue #91)",
        "issue #788",
        "PR 123",
        "#788 issue",
        "issue://788",
    ]
    .into_iter()
    .enumerate()
    {
        let reply = evidence_dispatch(
            "record",
            &env.store,
            Some(root.as_path()),
            json!({
                "requestID": format!("ask_no_origin_guess_{index}"),
                "question": "Choose?",
                "context": context,
            }),
        );
        assert!(
            reply["request"]["attachments"]
                .as_array()
                .is_none_or(Vec::is_empty),
            "{context} from cortexkit/striatum yielded {}",
            reply["request"]["attachments"]
        );
    }
}

#[test]
fn ask_append_repeat_answers_with_the_existing_entry_in_the_fresh_reply_shape() {
    let env = form_env("ask-append-repeat");
    evidence_asker(&env.store);
    evidence_dispatch(
        "record",
        &env.store,
        None,
        json!({ "requestID": "ask_repeat", "question": "Ready?" }),
    );
    let append = |at_ms: i64| {
        dispatch_with_artifact_route(
            "append_context",
            json!({
                "requestID": "ask_repeat", "callerSession": FORM_ASKER,
                "text": "Only production restarts.", "atMs": at_ms,
            }),
            &env.store,
            None,
            Some(ArtifactRoute {
                source_path: None,
                principal: Some(FORM_ASKER),
                project_id: None,
            }),
        )
        .unwrap()
    };
    let first = append(1_000_000);
    let repeat = append(1_000_000 + 60_000);
    assert_eq!(first.get("duplicate_of_recent"), None, "{first}");
    assert_eq!(repeat["duplicate_of_recent"], json!(true), "{repeat}");
    let mut unmarked = repeat.clone();
    unmarked.as_object_mut().unwrap().remove("duplicate_of_recent");
    assert_eq!(unmarked, first);
    assert_eq!(repeat["thread"].as_array().unwrap().len(), 1, "{repeat}");
}
