use super::*;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};

thread_local! {
    pub(super) static BOARD_HISTORY_SPAWNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[tokio::test]
async fn live_upgrade_replayed_finish_hello_starts_board_history_only_once() {
    use subc_client_rs::test_support::ModuleHarness;

    async fn connect(handler: &CoreHandler) -> (ModuleHarness, ModuleHandle) {
        let mut handle = None;
        let daemon = ModuleHarness::start(
            |opened| {
                handle = Some(opened);
                handler.clone()
            },
            std::iter::empty(),
        )
        .await;
        (daemon, handle.unwrap())
    }

    let scratch = prefrontal_test_support::ScratchDir::new("live-upgrade-board-history");
    let handler = CoreHandler::new(
        PREFRONTAL_MODULE_ID.to_owned(),
        scratch.path().join("connection.json"),
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    let path = scratch.path().join("store.sqlite");
    let descriptor = prefrontal_core_store::production_descriptor(path.to_string_lossy());
    let (mut daemon, handle) = connect(&handler).await;
    let mut ack = handler.inner.startup_ack.get().unwrap().clone();
    ack.storage = Some(serde_json::to_value(descriptor).unwrap());
    let (attempt, prepared) = handler.prepare_hello(&ack).unwrap();
    let retry = prepared.clone();
    let before = BOARD_HISTORY_SPAWNS.with(std::cell::Cell::get);
    handler
        .finish_hello(attempt, prepared, &handle, None, false)
        .await
        .unwrap();
    let serving = handler.state().unwrap();
    assert_eq!(BOARD_HISTORY_SPAWNS.with(std::cell::Cell::get), before + 1);

    let (mut replacement, replacement_handle) = connect(&handler).await;
    let attempt = BootAttempt::begin(retry.boot_ledger_path(), now_ms());
    handler
        .finish_hello(attempt, retry, &replacement_handle, None, false)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&serving, &handler.state().unwrap()));
    assert_eq!(BOARD_HISTORY_SPAWNS.with(std::cell::Cell::get), before + 1);
    replacement.shutdown().await;
    daemon.shutdown().await;
}

#[tokio::test]
async fn project_config_state_refusal_logs_the_project_without_an_approved_view() {
    let handler = CoreHandler::new(
        PREFRONTAL_MODULE_ID.to_owned(),
        PathBuf::new(),
        Arc::new(RequestLedger::default()),
        ProjectsRegistryConfig::default(),
    );
    let logs = prefrontal_base::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    handler
        .on_project_config_state(
            "project-b".into(),
            ConfigState::ConfigGated {
                view: subc_client_rs::config::ConfigAvailability::NoApprovedConfig,
                refusal: subc_protocol::ErrorBody::new("config_gated", "no approved settings"),
            },
        )
        .await;
    assert!(logs.entries().iter().any(|(_, fields)| {
        fields.contains("project_id=\"project-b\"") && fields.contains("status=\"config_gated\"")
    }));
}

#[tokio::test]
async fn managed_config_wire_declaration_requires_gate_in_hello_ack() {
    for gate in [false, true] {
        let scratch = prefrontal_test_support::ScratchDir::new("managed-config-hello-ack");
        let connection_file = scratch.path().join("connection.json");
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let key = [0x41; 32];
        let id = [0x42; 16];
        let file = json!({
            "schema": 1, "endpoints": [{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":key,"daemon_id":id,"pid":std::process::id(),"daemon_ver":"0.50.32",
        });
        prefrontal_base::private_state::write_private_file(
            &connection_file,
            file.to_string().as_bytes(),
        )
        .unwrap();
        let daemon = tokio::spawn(async move {
            let (mut wire, _) = listener.accept().await.unwrap();
            authenticate_server(&mut wire, &key, &id, "test", Duration::from_secs(3))
                .await
                .unwrap();
            let hello = read_frame(&mut wire).await.unwrap().unwrap();
            assert_eq!(hello.header.ty, FrameType::Hello);
            let version = hello.header.ver;
            let caps = if gate {
                vec![CONFIG_GATE_CAPABILITY]
            } else {
                vec![applied::PROJECT_SETTINGS]
            };
            let ack = Frame::build_with_version(
                version,
                FrameType::HelloAck,
                Flags::new(false, Priority::Interactive, false),
                0,
                0,
                hello.header.corr,
                json!({"negotiated_ver":version,"subc_ops":[],"subc_capabilities":caps})
                    .to_string()
                    .into_bytes(),
            )
            .unwrap();
            write_frame(&mut wire, &ack).await.unwrap();
            if gate {
                let frame = tokio::time::timeout(Duration::from_secs(3), read_frame(&mut wire))
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                assert_eq!(body["op"], "config.declare");
                assert_eq!(body["schema"], *schema::core_config_schema());
            } else {
                assert!(
                    tokio::time::timeout(Duration::from_millis(150), read_frame(&mut wire))
                        .await
                        .is_err(),
                    "a settings capability without config.gate must not send a declaration"
                );
            }
        });
        let registry = ProjectsRegistryConfig::default();
        let handler = CoreHandler::new(
            PREFRONTAL_MODULE_ID.to_owned(),
            connection_file.clone(),
            Arc::new(RequestLedger::default()),
            registry,
        );
        let module_manifest = ModuleManifest::builder(PREFRONTAL_MODULE_ID, "1").build();
        let (_, server) =
            subc_client_rs::serve_with_handle(&connection_file, module_manifest, handler)
                .await
                .unwrap();
        let task = tokio::spawn(server);
        tokio::time::timeout(Duration::from_secs(5), daemon)
            .await
            .unwrap()
            .unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap();
    }
}

#[test]
fn managed_config_declaration_carries_dependency_hints() {
    let admitted = subc_client_rs::config::Schema::new(declaration().schema)
        .expect("settings declaration passes subc-config validation");
    let settings = &admitted.normalized()["properties"];
    assert!(settings.get("harness").is_none());
    let knowhow = &settings["knowhow"]["properties"];
    for field in ["endpoint", "model", "api_key", "max_input_tokens"] {
        assert_eq!(
            knowhow[field]["x-ck-shown-when"],
            json!({"setting": "/knowhow/provider", "equals": "openai-compatible"}),
            "knowhow.{field}"
        );
    }
    assert!(knowhow.get("rerank_endpoint").is_none());
    assert!(knowhow.get("rerank_model").is_none());

    let provider = &knowhow["provider"];
    assert!(provider.get("x-ck-requires").is_none());
    assert_eq!(provider["default"], "synapse");
    let choices = provider["oneOf"].as_array().unwrap();
    assert_eq!(choices.len(), 3);
    for (choice, name) in choices.iter().zip(["synapse", "openai-compatible", "off"]) {
        assert_eq!(choice["const"], name);
        if name == "synapse" {
            assert_eq!(choice["x-ck-requires"], json!(["local-embed-rerank/v1"]));
        } else {
            assert!(choice.get("x-ck-requires").is_none(), "{name}");
        }
    }
    assert!(settings.get("websearch").is_none());
}

#[test]
fn config_check_accepts_a_legacy_file_that_startup_converts() {
    let path = std::path::Path::new("/tmp/prefrontal.jsonc");
    let legacy = r#"{
  "disabled_tools": ["board"],
  "agents": { "mason": {} },
  "substrates": { "mason": "broca" },
  "background_task": { "maxDepth": 4 },
}"#;
    // The schema refuses the file as written; startup converts it first.
    assert!(prefrontal_core_module::core_config::parse_config_text(legacy).is_err());
    let changed = check_core_config_text(path, legacy).expect("the converted file is valid");
    for key in ["agents", "substrates", "background_task", "disabled_tools"] {
        assert!(
            changed.iter().any(|change| change.contains(key)),
            "{key}: {changed:?}"
        );
    }
    let bad = r#"{ "disabled_tools": [1], "plans": { "apply_at_next_view": 1 } }"#;
    let refusal = check_core_config_text(path, bad).unwrap_err();
    assert!(refusal.contains("can't be converted"), "{refusal}");
}

#[test]
fn config_check_requires_max_input_tokens_only_for_openai_compatible() {
    let path = std::path::Path::new("prefrontal.jsonc");
    let remote = r#"{"knowhow": {
        "provider": "openai-compatible",
        "endpoint": "https://example.invalid/embeddings",
        "model": "embed",
        "api_key": {"vault_ref": "apikey:ranker"}
    }}"#;
    let refusal = check_core_config_text(path, remote).unwrap_err();
    assert!(refusal.contains("max_input_tokens"));
    let synapse = remote.replace("openai-compatible", "synapse");
    check_core_config_text(path, &synapse).expect("an inactive endpoint needs no limit");
}

fn route_for(origin: &Path, project_id: &str) -> RouteContext {
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: origin.to_path_buf(),
        classified_project_id: Some(project_id.to_string()),
        provisional: false,
        provisional_since: None,
        generation: None,
        active_identity_aware: true,
        harness: "opencode".into(),
        session: "ses_head".into(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: Some("direct".into()),
        carrier: Some(subc_protocol::Principal::Direct),
        scope: None,
    }
}

#[tokio::test]
async fn a_project_whose_config_never_applied_is_served_on_the_user_view() {
    let scratch = prefrontal_test_support::ScratchDir::new("project-config-gate");
    use prefrontal_core_module::core_config::applied::fixtures::view;
    let root_a = scratch.path().join("a");
    let root_b = scratch.path().join("b");
    let sqlite_path = scratch.path().join("store.sqlite");
    let store: SharedStore = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "project-config-gate",
            sqlite_path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let manager = ManagerRuntime::new_for_tests(
        store,
        scratch.path().join("conn.json"),
        sqlite_path,
        scratch.path().to_path_buf(),
    );
    let settings = manager.core_config_files();
    settings.publish(view(Some(json!({})), None));
    settings.bind_project(&root_a, "pa");
    settings.bind_project(&root_b, "pb");
    settings.publish(view(None, Some(("pa", json!({})))));
    let mutation = "work.create";
    assert!(!breaker_allows_method(mutation));

    // Project B has no applied view: the daemon refused its file or hasn't
    // delivered it. Neither mutations nor tool calls are refused over it.
    for route in [route_for(&root_a, "pa"), route_for(&root_b, "pb")] {
        for method in [Some(mutation), None] {
            assert!(
                project_config_refusal(&manager, Some(&route), method)
                    .await
                    .is_none(),
                "{method:?}"
            );
        }
    }
    let effective = settings.latest(Some(&root_b)).unwrap();
    assert_eq!(effective["remote_exec"]["enabled"], false);
}
