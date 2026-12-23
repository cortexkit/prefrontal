pub(super) fn probe_fixture() -> (crate::manager_runtime::ManagerRuntime, Backend, Value, prefrontal_test_support::ScratchDir) {
    let (runtime,backend,mut params,dir) = fixture(ResidenceHarness::OpenCode2);
    let agent = params["agent_id"].as_str().unwrap();
    // A head takes its workspace from its project's placement, as in production.
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute("INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id=?1 ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id",[agent]).unwrap();
    params["probe"] = json!(true);
    (runtime,backend,params,dir)
}

#[tokio::test(start_paused = true)]
async fn scenario_probe_reset_surfaces_a_late_provider_without_sending_a_plan() {
    for session in [None, Some("ses_reset_adopt")] {
        let (runtime, mut backend, params, _dir) = probe_fixture();
        let agent = params["agent_id"].as_str().unwrap();
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        backend.calls.lock().unwrap().clear();
        backend.context_catalog_late = Some((usize::MAX, false));
        let mut reset = json!({"agent_id":agent});
        if let Some(session) = session {
            reset["session"] = json!(session);
        }
        let error = runtime.scenario_reset_using(reset, true, &backend).await.unwrap_err();
        assert_eq!(error.code, "runner_head_provider_late");
        assert_eq!(error.detail.unwrap()["provider"], "magic-context");
        assert!(backend.calls.lock().unwrap().is_empty());
    }
}

pub(super) fn seed_probe_persona(store: &prefrontal_core_store::AlfonsoCoreStore, agent: &str, root: &std::path::Path) {
    seed_probe_persona_template(store, agent, root, None);
}

pub(super) fn seed_probe_persona_template(store: &prefrontal_core_store::AlfonsoCoreStore, agent: &str, _root: &std::path::Path, template: Option<&str>) {
    use crate::persona::revision::{SourceLayerDigest, SourceLayerKind, SourceRevisionPayload, StoredTemplateBundle};
    use prefrontal_core_store::{PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite};
    let mut templates = crate::persona::TemplateBundle::new("probe");
    let template = template.unwrap_or("Fixture head for the probe.");
    templates.add_source("probe", template);
    let payload = SourceRevisionPayload {
        schema: crate::persona::PERSONA_SOURCE_REVISION_V1.into(),
        role: "swe-head".into(), layers: vec![SourceLayerDigest {
            tier: "registry".into(), logical_path: "probe".into(),
            sha256: prefrontal_base::catalog_blob::digest(template.as_bytes()),
            source_kind: Some(SourceLayerKind::Embedded),
        }], extends: vec![], skills: vec![], catalog_pin: None,
        manifest: json!({"version":1,"activation":{"target":"agent","contexts":[{"model_family":"any","harness":"any"}]},
            "options":[{"id":"reply_style","title":"Replies","default":"while_working","values":[
                {"id":"while_working","title":"While working","message_tool":"say"},
                {"id":"end_of_turn","title":"At the end","message_tool":"notify"}]}]}),
    };
    let hash = payload.source_revision_hash();
    store.commit_persona_activation(&PersonaActivationInput {
        actor_subject: "operator".into(), actor_id: "test".into(), selector: format!("agent:{agent}"),
        reason: "seed head persona".into(), created_at: 1,
        changes: vec![PersonaPointerWrite { target: format!("agent:{agent}"), role: "swe-head".into(), source_revision_hash: hash.clone() }],
        expected_active: None,
        revisions: vec![PersonaRevisionWrite { source_revision_hash: hash, role: "swe-head".into(), payload_json: payload.canonical_json(), template_bundle_json: serde_json::to_string(&StoredTemplateBundle::from(&templates)).unwrap(), created_at: 1 }],
        renders: vec![], fail_after_pointer_writes: None,
    }).unwrap();
}

pub(super) fn probe_system_text(runtime: &crate::manager_runtime::ManagerRuntime, store: &prefrontal_core_store::AlfonsoCoreStore, agent: &str, model: &Value) -> String {
    let row = store.session_scope_for_agent(agent).unwrap().unwrap();
    let model = crate::forwarding_provider::system_text::TextModel {
        provider: model["provider"].as_str().unwrap().into(),
        id: model["id"].as_str().unwrap().into(),
        variant: model["variant"].as_str().map(str::to_owned),
    };
    runtime.head_persona_system_text(agent, &row, &model, &[], None).unwrap().0
}

#[tokio::test]
async fn scenario_probe_threads_reset_renders_true_and_real_heads_render_false() {
    const TEMPLATE: &str = "{% if threads %}threads-on{% else %}threads-off{% endif %}";
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona_template(&backend.store, agent, dir.path(), Some(TEMPLATE));
    let model = model().plan_model().to_value();
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), "threads-off");
    let reset = runtime.scenario_reset_using(json!({"agent_id":agent,"threads":true}), true, &backend).await.unwrap();
    assert_eq!(reset["threads"], true);
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), "threads-on");
    let reset = runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap();
    assert_eq!(reset["threads"], false);
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), "threads-off");
    runtime.scenario_reset_using(json!({"agent_id":agent,"session":"ses_threads_adopted","threads":true}), true, &backend).await.unwrap();
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), "threads-on");
    let reset = runtime.scenario_reset_using(json!({"agent_id":agent,"threads":false}), true, &backend).await.unwrap();
    assert_eq!(reset["threads"], false);
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), "threads-off");
    for value in [json!(null), json!("true"), json!(1)] {
        assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"threads":value}), true, &backend).await.unwrap_err().code, "invalid_params");
    }

    let (runtime, backend, params, dir) = fixture(ResidenceHarness::OpenCode2);
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona_template(&backend.store, agent, dir.path(), Some(TEMPLATE));
    assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"threads":true}), true, &backend).await.unwrap_err().code, "scenario_not_probe");
    assert!(backend.store.set_runner_head_threads(agent, true).is_err());
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), "threads-off");
}

#[tokio::test]
async fn scenario_probe_project_root_renders_the_binding_folder_and_real_heads_omit_it() {
    const TEMPLATE: &str = "{% if project.root is defined %}{{ project.root }}{% else %}none{% endif %}";
    for probe in [true, false] {
        let (runtime, backend, mut params, dir) = if probe {
            probe_fixture()
        } else {
            fixture(ResidenceHarness::OpenCode2)
        };
        let root = dir.join("runner project 日本語");
        std::fs::create_dir_all(&root).unwrap();
        params["project_root"] = json!(root.to_str().unwrap());
        let agent = params["agent_id"].as_str().unwrap();
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        seed_probe_persona_template(&backend.store, agent, dir.path(), Some(TEMPLATE));
        let model = model().plan_model().to_value();
        let expected = if probe { root.to_str().unwrap() } else { "none" };
        assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), expected);
        if probe {
            runtime.scenario_reset_using(json!({"agent_id":agent,"threads":true}), true, &backend).await.unwrap();
            assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), expected);
            runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap();
            assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), expected);
        }
    }
}

#[tokio::test]
async fn probe_reset_switches_persona_thread_text_and_restores_the_original_render() {
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona_template(&backend.store, agent, dir.path(), Some(THREADS_TEST_TEMPLATE));
    let model = model().plan_model().to_value();
    let today = probe_system_text(&runtime, &backend.store, agent, &model);
    assert_eq!(today, "## Identity\n## Narration");
    runtime.scenario_reset_using(json!({"agent_id":agent,"threads":true}), true, &backend).await.unwrap();
    let threaded = probe_system_text(&runtime, &backend.store, agent, &model);
    assert_eq!(threaded, "## Identity\n## Threads\n<Thread id=\"N\">\n## The working log");
    runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap();
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), today);
}

pub(super) const THREADS_TEST_TEMPLATE: &str = "## Identity\n{% if threads %}## Threads\n<Thread id=\"N\">\n## The working log{% else %}## Narration{% endif %}";

/// The preflight digest names every input of the system text, so each
/// appendix must change the source it is computed from.
#[tokio::test]
async fn scenario_probe_system_append_changes_the_text_source() {
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona(&backend.store, agent, dir.path());
    let model = model().plan_model().to_value();
    let source = |runtime: &crate::manager_runtime::ManagerRuntime| {
        let row = backend.store.session_scope_for_agent(agent).unwrap().unwrap();
        let model = crate::forwarding_provider::system_text::TextModel {
            provider: model["provider"].as_str().unwrap().into(),
            id: model["id"].as_str().unwrap().into(),
            variant: model["variant"].as_str().map(str::to_owned),
        };
        runtime.head_persona_system_text(agent, &row, &model, &[], None).unwrap().1
    };
    let plain = source(&runtime);
    runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":"Rule A."}), true, &backend).await.unwrap();
    let rule_a = source(&runtime);
    runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":"Rule B."}), true, &backend).await.unwrap();
    let rule_b = source(&runtime);
    assert_ne!(plain, rule_a);
    assert_ne!(rule_a, rule_b);
    runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap();
    assert_eq!(source(&runtime), plain);
}

#[tokio::test]
async fn runner_head_system_text_serves_current_workspace_guidance_like_the_plugin() {
    use crate::persona::workspace_prompt::{
        apply_to_response, load_workspace_document, observe_project_workspace_root,
        workspace_prompt_path, WorkspaceAudience,
    };

    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    // Each fixture gets its own authority key because the root index is shared.
    let project_id = format!("workspace-project-{agent}");
    let connection = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    connection.execute(
        "UPDATE agent_placement SET project_id=?1 WHERE project_id='project-start'",
        [&project_id],
    ).unwrap();
    connection.execute(
        "UPDATE agent SET project_id=?1 WHERE agent_id=?2",
        rusqlite::params![project_id, agent],
    ).unwrap();
    runtime.shared_projects_consumer().store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority(project_id.clone(), Some(true)),
    ));
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona_template(&backend.store, agent, dir.path(), Some("Head persona."));
    runtime.scenario_reset_using(
        json!({"agent_id":agent,"system_append":"Head appendix."}), true, &backend,
    ).await.unwrap();
    let row = backend.store.session_scope_for_agent(agent).unwrap().unwrap();
    let model = crate::forwarding_provider::system_text::TextModel {
        provider: "anthropic".into(), id: "claude-sonnet-4".into(), variant: None,
    };
    let render = || runtime.head_persona_system_text(agent, &row, &model, &[], None).unwrap();
    let plain = render();
    assert_eq!(plain.0, "Head persona.\n\nHead appendix.");
    assert!(plain.1.get("workspace_prompt_sha256").is_none());
    observe_project_workspace_root(&project_id, None);
    assert_eq!(render(), plain);

    let root = dir.join("workspace");
    observe_project_workspace_root(&project_id, Some(root.to_str().unwrap()));
    assert_eq!(render(), plain);
    let path = workspace_prompt_path(&root);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "---\naudience: [mason]\n---\nOnly workers.\n").unwrap();
    assert_eq!(render(), plain);

    let first_bytes = "---\naudience: [head, mason]\n---\nWorkspace rule alpha.\n";
    std::fs::write(&path, first_bytes).unwrap();
    let first_modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    let document = load_workspace_document(&root).unwrap().unwrap();
    let mut plugin = json!({"bytes_utf8":"Head persona.","material_hash":"persona-hash"});
    apply_to_response(&mut plugin, Some(WorkspaceAudience::Head), Some(&document)).unwrap();
    let first = render();
    assert_eq!(first.0, format!("{}\n\nHead appendix.", plugin["bytes_utf8"].as_str().unwrap()));
    assert_eq!(first.1["workspace_prompt_sha256"], crate::persona::revision::sha256_hex_bytes(first_bytes.as_bytes()));
    assert_eq!(first.1["system_append_sha256"], plain.1["system_append_sha256"]);

    let changed_bytes = "---\naudience: [head]\n---\nWorkspace rule beta, edited.\n";
    assert_eq!(first_bytes.len(), changed_bytes.len());
    std::fs::write(&path, changed_bytes).unwrap();
    // Consecutive writes can have identical timestamps on Windows.
    prefrontal_core_store::set_fixture_modified(&path, first_modified).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), first_modified);
    let changed = render();
    assert_ne!(first.0, changed.0);
    assert_ne!(first.1, changed.1);
    assert!(changed.0.contains("Workspace rule beta, edited."));
    assert!(!changed.0.contains("Workspace rule alpha."));
    assert_eq!(changed.1["workspace_prompt_sha256"], crate::persona::revision::sha256_hex_bytes(changed_bytes.as_bytes()));

    std::fs::write(&path, "Refused: no front matter.").unwrap();
    assert_eq!(render(), plain);
    std::fs::remove_file(&path).unwrap();
    assert_eq!(render(), plain);
}

#[tokio::test]
async fn scenario_probe_system_append_survives_refresh_and_reset_clears_it() {
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    seed_probe_persona(&backend.store, agent, dir.path());
    let model = model().plan_model().to_value();
    let original = probe_system_text(&runtime, &backend.store, agent, &model);
    runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":"Run rule.\n日本語"}), true, &backend).await.unwrap();
    let expected = format!("{original}\n\nRun rule.\n日本語");
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), expected);
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let mut replacement = binding.plan.clone();
    replacement["revision"] = json!("refresh-after-appendix");
    struct RefreshPort;
    #[async_trait]
    impl RunnerHeadPort for RefreshPort {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.refresh");
            Ok(json!({"accepted_generation":params["generation"],"pending":{"generation":params["generation"],"policy":params["policy"]},"run_in_progress":false,"applies_from_next_run":true}))
        }
    }
    crate::runner_head_refresh::refresh(&backend.store, &binding, &RefreshPort, &replacement,
        Some(crate::runner_head_refresh::Policy::Immediately), false, 20).await.unwrap();
    assert_eq!(backend.store.runner_head_binding(agent).unwrap().unwrap().plan, replacement);
    assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), expected);
    for clear in [json!({"agent_id":agent}), json!({"agent_id":agent,"system_append":null})] {
        runtime.scenario_reset_using(clear, true, &backend).await.unwrap();
        assert_eq!(probe_system_text(&runtime, &backend.store, agent, &model), original);
        assert_eq!(backend.store.runner_head_system_append(agent).unwrap(), None);
        runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":"Replace me"}), true, &backend).await.unwrap();
    }
}

#[tokio::test]
async fn scenario_probe_system_append_validates_bytes_and_refuses_normal_heads() {
    let (runtime, backend, params, _dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    for appendix in ["é".repeat(4097), "no\0nul".into()] {
        assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":appendix}), true, &backend).await.unwrap_err().code, "invalid_params");
    }
    assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"model":{"provider":" ","model":"invalid"}}), true, &backend).await.unwrap_err().code, "invalid_params");
    runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":"é".repeat(4096)}), true, &backend).await.unwrap();
    let (runtime, backend, params, _normal_dir) = fixture(ResidenceHarness::OpenCode2);
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"system_append":"Not allowed"}), true, &backend).await.unwrap_err().code, "scenario_not_probe");
    assert!(backend.store.set_runner_head_system_append(agent, Some("Not allowed")).is_err());
    assert_eq!(backend.store.runner_head_system_append(agent).unwrap(), None);
}

#[tokio::test]
async fn scenario_probe_auth_validates_runner_shape_and_preserves_optional_values() {
    let (runtime, backend, params, _dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let auth = json!({"method":"apikey","account":" account ","pool":"pool","credential_id":"credential"});
    let reset = runtime.scenario_reset_using(json!({"agent_id":agent,"auth":auth}), true, &backend).await.unwrap();
    assert_eq!(reset["auth"], auth);
    assert_eq!(backend.store.runner_head_auth(agent).unwrap(), Some(auth.clone()));
    for invalid in [
        json!({}), json!({"method":""}), json!({"method":" \n\t"}),
        json!({"method":"apikey","unknown":true}), json!({"method":1}),
        json!({"method":"apikey","account":" "}), json!({"method":"apikey","pool":""}),
        json!({"method":"apikey","credential_id":"\t"}), json!({"method":"apikey","pool":3}),
    ] {
        assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"auth":invalid}), true, &backend).await.unwrap_err().code, "invalid_params", "{invalid}");
        assert_eq!(backend.store.runner_head_auth(agent).unwrap(), Some(auth.clone()));
    }
    assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent,"auth":auth,"unknown":true}), true, &backend).await.unwrap_err().code, "invalid_params");
}

#[tokio::test]
async fn scenario_probe_auth_is_not_sent_to_thalamus() {
    let (runtime, backend, params, _dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    runtime.scenario_reset_using(json!({"agent_id":agent,"auth":{"method":"apikey"}}), true, &backend).await.unwrap();
    assert_eq!(backend.store.runner_head_auth(agent).unwrap(), Some(json!({"method":"apikey"})));
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let target = backend.target(&AdoptRequest {agent_id:agent.into(),runner_module:binding.runner_module.clone(),project_root:binding.project_root.clone(),model:model()}).await.unwrap();
    for send_id in ["first", "later"] {
        runtime.runner_head_send_using(agent, json!({"send_id":send_id,"prompt":"Hello","auth":{"method":"apikey"}}), target.port.as_ref(), &target.describe).await.unwrap();
        assert!(backend.calls.lock().unwrap().last().unwrap().1.get("auth").is_none());
    }
}

struct RunModelBackend(Backend);

#[async_trait]
impl RunnerHeadStartBackend for RunModelBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.0.target(request).await?;
        target.describe = describe(&["plans", "adopt", "head_selection", "session_change"]);
        Ok(target)
    }
    async fn compose(&self, request: &AdoptRequest, target: &RunnerHeadPlanTarget, compaction: bool) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.compose_probe(request, target, compaction).await
    }
    async fn compose_probe(&self, request: &AdoptRequest, target: &RunnerHeadPlanTarget, compaction: bool) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        let mut plan = self.0.compose_probe(request, target, compaction).await?;
        plan.value["system_text_items"] = json!([{"provider":prefrontal_core::MODULE_ID,"preset":"head","params":{"model":request.model.plan_model().to_value()}}]);
        select_plan_model(&mut plan, &target.describe, &request.model)?;
        Ok(plan)
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody> { self.0.sync_binding().await }
    async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) { self.0.register(binding).await }
}

#[tokio::test]
async fn scenario_probe_reset_retries_runner_refusal_without_manual_start() {
    for session in [None, Some("ses_refused_adoption")] {
        for refused_op in [OP_HOST_START, OP_SESSION_ADOPT] {
            let (runtime, base, params, dir) = probe_fixture();
            let backend = RunModelBackend(base);
            let agent = params["agent_id"].as_str().unwrap();
            runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
            let original = runtime.scenario_probe(agent).unwrap();
            let selected = json!({"provider":"openai","model":"gpt-5.5","service_tier":"standard"});
            let auth = json!({"method":"apikey","account":"probe-account","pool":"probe-pool","credential_id":"probe-credential"});
            let mut reset = json!({"agent_id":agent,"session":session,"model":selected,
                "threads":true,"auth":auth,"system_append":"Probe-only appendix."});
            let mut refusal = ErrorBody::new("invalid_params", "stand-in provider set refused");
            refusal.detail = Some(json!({"field":"composition.providers"}));
            *backend.0.refusal_once.lock().unwrap() = Some((refused_op, subc_client_rs::CallError::Module(refusal)));
            let logs = crate::log_capture::LogCapture::default();
            let capture = tracing::subscriber::set_default(logs.clone());
            let error = runtime.scenario_reset_using(reset.clone(), true, &backend).await.unwrap_err();
            drop(capture);
            assert_eq!(error.code, "invalid_params");
            assert_eq!(error.message, "stand-in provider set refused");
            assert_eq!(error.detail, Some(json!({"field":"composition.providers"})));
            assert_eq!(logs.entries().iter().filter(|(_, line)| line.contains("Runner head start or adopt refused")).count(), 1);
            let retained = runtime.scenario_probe(agent).unwrap();
            assert_eq!(retained.runner_module, original.runner_module);
            assert_eq!(retained.harness, original.harness);
            assert_eq!(retained.project_root, original.project_root);
            assert_eq!(retained.model, selected);
            assert!(backend.0.store.runner_head_threads(agent).unwrap());
            assert_eq!(backend.0.store.runner_head_auth(agent).unwrap(), Some(auth.clone()));
            assert_eq!(backend.0.store.runner_head_system_append(agent).unwrap().as_deref(), Some("Probe-only appendix."));

            // Check the committed retry inputs separately, then retry on the runtime that received the refusal.
            let reopened = prefrontal_test_support::copy_store_for_restart(&dir.join("store.sqlite"), "runner-head-start");
            assert!(reopened.runner_head_is_probe(agent).unwrap());
            assert_eq!(reopened.runner_head_auth(agent).unwrap(), Some(auth.clone()));
            if refused_op == OP_HOST_START && session.is_none() {
                assert!(reopened.runner_head_binding(agent).unwrap().is_none());
                assert_eq!(reopened.runner_head_probe_retry_binding(agent).unwrap().unwrap().model, selected);
            }

            reset.as_object_mut().unwrap().remove("model");
            if session.is_some() {
                reset["session"] = json!("ses_retry_adoption");
            }
            let retried = runtime.scenario_reset_using(reset, true, &backend).await.unwrap();
            assert_eq!(retried["model"], selected);
            assert_eq!(retried["threads"], true);
            let binding = backend.0.store.runner_head_binding(agent).unwrap().unwrap();
            assert_eq!(binding.native_session, retried["session"].as_str().unwrap());
            assert!(binding.adopted_at_ms.is_some());
            assert_eq!(binding.model, selected);
            assert!(backend.0.store.runner_head_is_probe(agent).unwrap());
            assert!(backend.0.store.runner_head_threads(agent).unwrap());
            assert_eq!(backend.0.store.runner_head_auth(agent).unwrap(), Some(auth));
            assert_eq!(backend.0.store.runner_head_system_append(agent).unwrap().as_deref(), Some("Probe-only appendix."));
            assert!(backend.0.store.runner_head_probe_retry_binding(agent).unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn scenario_probe_refused_start_keeps_room_post_scope() {
    use prefrontal_core::rooms::{RoomIdentity, RoomPostInput, RoomStore, RoomStoreErrorCode};
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    *backend.refusal_once.lock().unwrap() = Some((OP_HOST_START, subc_client_rs::CallError::Module(ErrorBody::new("invalid_params", "refused probe plan"))));
    assert_eq!(runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap_err().code, "invalid_params");
    assert!(backend.store.runner_head_binding(agent).unwrap().is_none());
    let binding = runtime.scenario_probe(agent).unwrap();
    let chair = RoomIdentity::new(binding.harness, binding.native_session);
    let room = runtime.scenario_room(json!({"agent_id":agent,"title":"Retry scratch room","members":[]}), true).unwrap();
    let room_id = room["room_id"].as_str().unwrap();
    let mut post = RoomPostInput { text: "Scratch post".into(), reply_to_seq: None, lease_generation: None, send_id: Some("before-outsider".into()), now: None };
    backend.store.post(room_id, &chair, &post).unwrap();
    // Simulate a room that already had an outsider before invite admission checked scope.
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO room_members(room_id,harness,session_id,member_key,role,rsvp,created_at,updated_at)
         VALUES (?1,'opencode','anonymous-outsider',?2,'member','invited',1,1)",
        [room_id, &prefrontal_core::rooms::framed_room_effect_id("session", &["opencode", "anonymous-outsider"])],
    ).unwrap();
    post.send_id = Some("after-outsider".into());
    let error = backend.store.post(room_id, &chair, &post).unwrap_err();
    assert_eq!(error.code, RoomStoreErrorCode::Forbidden);
    assert_eq!(error.message, "A scenario probe can only post in rooms whose members are all in its scratch workspace.; your post was NOT recorded");
    assert_eq!(error.detail.unwrap()["probe_agent_id"], agent);
}

#[tokio::test]
async fn scenario_probe_reset_model_starts_new_and_adopted_sessions_on_selection() {
    let (runtime, base, params, _dir) = probe_fixture();
    let backend = RunModelBackend(base);
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    for session in [None, Some("ses_prepared_model")] {
        let mut selected = if session.is_none() { json!({"provider":"openai","model":"gpt-5.5"}) } else { json!(model()) };
        selected["service_tier"] = json!("standard");
        backend.0.calls.lock().unwrap().clear();
        let reset = runtime.scenario_reset_using(json!({"agent_id":agent,"session":session,"model":selected}), true, &backend).await.unwrap();
        let binding = backend.0.store.runner_head_binding(agent).unwrap().unwrap();
        assert_eq!(binding.model, selected);
        assert_eq!(binding.plan["model"]["provider"], selected["provider"]);
        assert_eq!(binding.native_session, reset["session"].as_str().unwrap());
        let calls = backend.0.calls.lock().unwrap();
        assert!(!calls.iter().any(|(method, _)| method == "session.refresh"));
        if session.is_none() {
            let start = calls.iter().find(|(method, _)| method == OP_HOST_START).unwrap();
            let mut host_model = selected.clone();
            host_model.as_object_mut().unwrap().remove("service_tier");
            assert_eq!(start.1["model"], host_model);
        } else {
            assert!(calls.iter().any(|(method, request)| method == OP_SESSION_ADOPT && request["plan"]["model"] == binding.plan["model"]));
        }
    }
    let kept = backend.0.store.runner_head_binding(agent).unwrap().unwrap().model;
    runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap();
    assert_eq!(backend.0.store.runner_head_binding(agent).unwrap().unwrap().model, kept);
}

fn placed_room_member(backend: &Backend, root: &std::path::Path, name: &str, workspace: &str) -> String {
    let machine = backend.store.ensure_local_machine_binding().unwrap();
    let row = backend.store.create_agent_row(&CreateAgentRow {
        name: name.into(), tag: name.into(), role: AgentRole::Head,
        project_id: Some(format!("project-{name}")), workspace_id: Some("misleading-row-workspace".into()),
        persona_ref: None,
        residence: AgentResidence { machine_id: machine.machine_id, harness: ResidenceHarness::OpenCode2,
            address_json: json!({"session":format!("ses_{name}")}).to_string(), epoch: 1, state: ResidenceState::Live },
        created_at_ms: 1,
    }).unwrap();
    rusqlite::Connection::open(root.join("store.sqlite")).unwrap().execute(
        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES (?1,?2,'[]')",
        rusqlite::params![row.project_id, workspace],
    ).unwrap();
    row.agent_id
}

#[tokio::test]
async fn scenario_probe_room_uses_project_placement_and_probe_can_post() {
    use prefrontal_core::rooms::{RoomIdentity, RoomKind, RoomPostInput, RoomStore};
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let member = placed_room_member(&backend, dir.path(), "Inside", "workspace-probe");
    let result = runtime.scenario_room(json!({"agent_id":agent,"title":"Scratch room","members":["Inside"]}), true).unwrap();
    let room_id = result["room_id"].as_str().unwrap();
    let room = backend.store.get_room(room_id).unwrap().unwrap();
    assert_eq!(room.room.mode, RoomKind::Channel);
    assert_eq!(room.members.len(), 2);
    assert!(room.members.iter().any(|row| row.agent_id.as_deref() == Some(member.as_str())));
    crate::scenario::check_room(&backend.store, agent, room_id).unwrap();
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let chair = RoomIdentity::new(binding.harness, binding.native_session);
    assert_eq!(room.room.created_by, chair);
    assert!(room.members.iter().any(|member| member.identity == chair && member.role == prefrontal_core::rooms::RoomMemberRole::Chair));
    backend.store.post(room_id, &chair, &RoomPostInput {
        text: "Real probe post".into(), reply_to_seq: None, lease_generation: None,
        send_id: Some("probe-room-post".into()), now: None,
    }).unwrap();
    assert!(backend.store.list_room_events(room_id).unwrap().iter().any(|event| event.kind == prefrontal_core::rooms::RoomEventKind::Post));
}

/// `scenario.room` invites its scratch peers; a scripted post from one must
/// still land, as a live peer would accept the invitation before posting.
#[tokio::test]
async fn scenario_room_delivery_posts_as_an_invited_scratch_peer() {
    use prefrontal_core::rooms::{RoomEventKind, RoomRsvp, RoomStore};
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let member = placed_room_member(&backend, dir.path(), "Inside", "workspace-probe");
    let room_id = runtime
        .scenario_room(json!({"agent_id":agent,"title":"Scratch room","members":["Inside"]}), true)
        .unwrap()["room_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let invited = |rsvp: RoomRsvp| {
        backend.store.get_room(&room_id).unwrap().unwrap().members.iter()
            .any(|row| row.agent_id.as_deref() == Some(member.as_str()) && row.rsvp == rsvp)
    };
    assert!(invited(RoomRsvp::Invited));
    let reply = runtime
        .scenario_deliver(json!({"agent_id":agent,"kind":"room","fields":{"room":room_id,"posts":[
            {"author":"Inside","text":"Scripted peer post","to_you":false}]}}), true)
        .await
        .unwrap();
    assert_eq!(reply["seqs"].as_array().unwrap().len(), 1);
    assert!(invited(RoomRsvp::Accepted));
    assert!(backend.store.list_room_events(&room_id).unwrap().iter()
        .any(|event| event.kind == RoomEventKind::Post));
}

#[tokio::test]
async fn scenario_probe_room_refuses_outside_member_and_non_operator() {
    let (runtime, backend, params, dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    placed_room_member(&backend, dir.path(), "Outside", "another-workspace");
    let request = json!({"agent_id":agent,"title":"Refused room","members":["Outside"]});
    assert_eq!(runtime.scenario_room(request.clone(), false).unwrap_err().code, "operator_required");
    assert_eq!(runtime.scenario_room(request, true).unwrap_err().code, "scenario_room_outside_workspace");
    let (runtime, _, params, _normal_dir) = fixture(ResidenceHarness::OpenCode2);
    assert_eq!(runtime.scenario_room(json!({"agent_id":params["agent_id"],"title":"No probe","members":[]}), true).unwrap_err().code, "scenario_not_probe");
}

#[tokio::test]
async fn scenario_probe_reset_retires_board_lanes_and_status_without_deleting_history() {
    use prefrontal_core::rooms::{BoardDetailInput, BoardUpdateInput, RoomIdentity};
    let (runtime, backend, params, _dir) = probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let owner = RoomIdentity::new(&binding.harness, &binding.native_session);
    let written = backend.store.board_owner_update(&owner, &BoardUpdateInput { ops: vec![
        json!({"op":"lane","lane":{"title":"Old trial","status":"queued","items":[{"text":"Old work","state":"pending"}]}}),
        json!({"op":"post","lane":"status","blockId":"status.main","kind":"status","props":{"text":"Old trial status"},"sendId":"old-status"}),
    ], now: None }).unwrap();
    assert_eq!(written.refused_count, 0, "{written:?}");
    let state = || backend.store.board_agent_state_with_change_seq(agent, crate::clock::now_ms()).unwrap().1;
    let before = state();
    assert_eq!(before.lane_blocks.len(), 1);
    let events = || backend.store.with_board_write_for_test(|conn| {
        let mut stmt = conn.prepare("SELECT seq, ordinal, subject_kind, subject_id FROM board_change_log WHERE agent=?1 ORDER BY seq, ordinal")?;
        let rows = stmt.query_map([agent], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    let events_before = events();
    runtime.scenario_reset_using(json!({"agent_id":agent}), true, &backend).await.unwrap();
    let new = backend.store.runner_head_binding(agent).unwrap().unwrap();
    assert_ne!(new.native_session, binding.native_session);
    assert!(!backend.store.board_caller_is_primary(&owner).unwrap());
    let after = state();
    assert!(after.lane_blocks.is_empty());
    assert!(after.blocks.is_empty());
    let events_after = events();
    assert!(events_after.len() > events_before.len());
    assert!(events_after.starts_with(&events_before));
    let detail = backend.store.board_agent_detail(agent, &BoardDetailInput { block_ids: vec!["status.main".into()] }).unwrap();
    assert!(detail.blocks[0].retired);
}

#[tokio::test]
async fn scenario_probe_start_persists_mode_across_plan_refresh_and_reset_forms() {
    let (runtime,backend,params,_dir) = probe_fixture();
    let started = runtime.runner_head_start_using(params.clone(),&backend).await.unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    assert!(backend.store.runner_head_is_probe(agent).unwrap());
    let mut binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    assert_eq!(binding.plan["tool_items"][0]["preset"],"reader");
    let compaction = binding.plan["compaction_item"].clone();
    binding.plan_identity = "probe-refreshed".into();
    backend.store.record_runner_head_plan(&binding,10).unwrap();
    assert!(backend.store.runner_head_is_probe(agent).unwrap());
    backend.store.mark_runner_head_adopted(agent,"probe-refreshed",11).unwrap();
    let fresh = runtime.scenario_reset_using(json!({"agent_id":agent}),true,&backend).await.unwrap();
    assert_ne!(fresh["session"],started["session"]);
    assert!(fresh["session"].as_str().unwrap().starts_with("ses_"));
    let copied = runtime.scenario_reset_using(json!({"agent_id":agent,"session":"ses_warm_copy"}),true,&backend).await.unwrap();
    assert_eq!(copied["session"],"ses_warm_copy");
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    assert!(backend.store.runner_head_is_probe(agent).unwrap());
    assert_eq!(binding.native_session,"ses_warm_copy");
    assert_eq!(binding.plan["tool_items"][0]["preset"],"reader");
    assert_eq!(binding.model,serde_json::to_value(model()).unwrap());
    assert_eq!(binding.plan["compaction_item"],compaction);
    assert!(binding.adopted_at_ms.is_some());
    assert!(backend.store.live_runner_head_subscription_bindings().unwrap().iter().all(|binding|binding.native_session == "ses_warm_copy"));
}

#[tokio::test]
async fn scenario_probe_head_takes_its_projects_placed_workspace() {
    // A real head's own row stores no workspace: the workspace comes from its
    // project's placement. The probe start must read the placement.
    let (runtime,backend,mut params,dir) = fixture(ResidenceHarness::OpenCode2);
    params["probe"] = json!(true);
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    let project = backend.store.get_agent_row(&agent).unwrap().unwrap().project_id.expect("fixture head has a project");
    let db = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    db.execute("UPDATE agent SET workspace_id=NULL WHERE agent_id=?1",[&agent]).unwrap();
    db.execute("DELETE FROM agent_placement WHERE project_id=?1",[&project]).unwrap();
    assert_eq!(runtime.runner_head_start_using(params.clone(),&backend).await.unwrap_err().code,"probe_workspace_required");
    db.execute("INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES(?1,'scratch-workspace','[]')",[&project]).unwrap();
    runtime.runner_head_start_using(params,&backend).await.unwrap();
    assert!(backend.store.runner_head_is_probe(&agent).unwrap());
}

#[tokio::test]
async fn scenario_probe_ops_refuse_non_operator_and_non_probe() {
    let (runtime,backend,params,_dir) = fixture(ResidenceHarness::OpenCode2);
    let agent = params["agent_id"].as_str().unwrap();
    let deliver = json!({"agent_id":agent,"kind":"person","fields":{"text":"Hello"}});
    assert_eq!(runtime.scenario_deliver(deliver.clone(),false).await.unwrap_err().code,"operator_required");
    assert_eq!(runtime.scenario_deliver(deliver,true).await.unwrap_err().code,"scenario_not_probe");
    for operator in [false,true] {
        let error = runtime.scenario_reset_using(json!({"agent_id":agent}),operator,&backend).await.unwrap_err();
        assert_eq!(error.code,if operator {"scenario_not_probe"} else {"operator_required"});
    }
    assert_eq!(runtime.scenario_calls(json!({"agent_id":agent}),false).unwrap_err().code,"operator_required");
    assert_eq!(runtime.scenario_calls(json!({"agent_id":agent}),true).unwrap_err().code,"scenario_not_probe");
    assert!(backend.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn scenario_probe_person_core_sender_is_not_attestable() {
    use crate::attestation::{TagReadPort,resolve_tag};
    use crate::attestation::{TagReadReply,TagReadRequest};
    struct Port { description:Value, plan:Value, answer:TagReadReply }
    #[async_trait]
    impl TagReadPort for Port {
        fn description(&self) -> &Value { &self.description }
        fn plan(&self) -> &Value { &self.plan }
        async fn read_tag(&self,_:TagReadRequest) -> Result<TagReadReply,ErrorBody> {
            Ok(TagReadReply::new(self.answer.entry.clone(),self.answer.part).with_host(false))
        }
    }
    let sample:Value = serde_json::from_str(cortexkit_role_llm_runner::vectors::file("tag-read.json").unwrap()).unwrap();
    let mut answer:TagReadReply = serde_json::from_value(sample["answer"].clone()).unwrap();
    answer.entry.sender = Some(prefrontal_core::MODULE_ID.into());
    answer.entry.role = Some("user".into());
    let port = Port { answer, description:json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]}),
        plan:json!({"senders":[{"module":prefrontal_core::MODULE_ID},{"module":"occipital","person":true}]}) };
    assert_eq!(resolve_tag(1,Some("scenario-call"),Some(&port)).await.unwrap_err().code,"attest_not_person_message");
}

#[tokio::test]
async fn scenario_probe_synthetic_requests_use_runner_send_and_reject_stale_session() {
    let (runtime,backend,params,_dir) = probe_fixture();
    runtime.runner_head_start_using(params.clone(),&backend).await.unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let target = backend.target(&AdoptRequest {agent_id:agent.into(),runner_module:binding.runner_module.clone(),project_root:binding.project_root.clone(),model:model()}).await.unwrap();
    for (kind,fields) in [
        ("person",json!({"text":"Hello"})),
        ("worker_result",json!({"title":"Check","outcome":"completed","summary":"Checked."})),
        ("worker_question",json!({"title":"Check","question":"Which?","options":["a","b"]})),
        ("reminder",json!({"text":"Remember."})),
        ("ask_answer",json!({"question":"Which?","answer":"a"})),
    ] {
        let request = crate::scenario::Deliver::decode(json!({"agent_id":agent,"kind":kind,"fields":fields,"mode":"steer"})).unwrap();
        let item = crate::scenario::item(&request,"scenario-render-test").unwrap();
        let mut send = crate::scenario::send(&request,&item,&format!("send-{kind}"),&binding.harness,&binding.model).unwrap();
        let mut expected = core_send_request(send.clone(),&target.describe);
        expected.as_object_mut().unwrap().remove(crate::message_marks::ALTERNATE);
        send["_core_scenario_session"] = json!(binding.native_session);
        runtime.runner_head_send_using(agent,send,target.port.as_ref(),&target.describe).await.unwrap();
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.last().unwrap().0,OP_SESSION_SEND);
        assert_eq!(calls.last().unwrap().1,expected,"{kind}");
    }
    let before = backend.calls.lock().unwrap().len();
    let error = runtime.runner_head_send_using(agent,json!({"send_id":"old-script-input","prompt":"Old","_core_scenario_session":"ses_previous_run"}),target.port.as_ref(),&target.describe).await.unwrap_err();
    assert_eq!(error.code,"scenario_old_session");
    assert_eq!(backend.calls.lock().unwrap().len(),before);
}

/// A probe send whose auth names no API-key pool has no routing decision to keep, so it
/// never waits on the probe decision lock. A reset can hold that lock across a start whose
/// first send would take it again, and every later reset and probe send would then hang.
#[tokio::test]
async fn scenario_probe_send_does_not_wait_on_the_decision_lock() {
    let (runtime,backend,params,_dir) = probe_fixture();
    runtime.runner_head_start_using(params.clone(),&backend).await.unwrap();
    let agent = params["agent_id"].as_str().unwrap();
    let binding = backend.store.runner_head_binding(agent).unwrap().unwrap();
    let target = backend.target(&AdoptRequest {agent_id:agent.into(),runner_module:binding.runner_module.clone(),project_root:binding.project_root.clone(),model:model()}).await.unwrap();
    let _held = crate::scenario_routing::ROUTING_LOCK.lock().await;
    let send = runtime.runner_head_send_using(agent,json!({"send_id":"while-locked","prompt":"Hello"}),target.port.as_ref(),&target.describe);
    tokio::time::timeout(std::time::Duration::from_secs(5), send)
        .await
        .expect("a probe send must not wait on the decision lock")
        .unwrap();
}
