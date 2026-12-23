use crate::agent_sync::OP_FOR_HOST_SESSION;
use prefrontal_core_store::agent_registry::ResidenceHarness;
use serde_json::json;
use std::sync::Arc;

fn runtime() -> (
    prefrontal_core_store::ScratchDir,
    Arc<crate::manager_runtime::ManagerRuntime>,
) {
    let scratch = prefrontal_core_store::ScratchDir::new("runner-agent-attribution");
    let root = scratch.path().to_path_buf();
    let path = root.join("core.sqlite");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "runner-agent-attribution",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        store,
        root.join("subc.json"),
        path,
        root,
    ));
    (scratch, runtime)
}

#[tokio::test]
async fn runner_agent_for_host_session_reads_registered_head_without_writing() {
    let (scratch, rt) = runtime();
    let _stream =
        crate::runtime_tests::others::inbox_runner_head_queue::CapturedSender::register_landing(
            &rt,
            "pi-session",
            scratch.path(),
        );
    let agent_id = rt
        .store
        .find_live_agent_id_by_residence_session("pi", "pi-session")
        .unwrap()
        .unwrap();
    let before = rt.store.get_agent_row(&agent_id).unwrap().unwrap();
    assert_eq!(
        rt.dispatch(
            OP_FOR_HOST_SESSION,
            json!({"harness":"pi","session":"pi-session"})
        )
        .await
        .unwrap(),
        json!({"agent_id":agent_id})
    );
    assert_eq!(
        rt.store.get_agent_row(&agent_id).unwrap().unwrap(),
        before,
        "attribution is read-only"
    );
    assert_eq!(
        rt.dispatch(
            OP_FOR_HOST_SESSION,
            json!({"harness":"opencode","session":"pi-session"})
        )
        .await
        .unwrap(),
        json!({"agent_id":null}),
        "the harness is part of the address"
    );
}

#[tokio::test]
async fn runner_agent_for_host_session_unattributed_is_null() {
    let (_scratch, rt) = runtime();
    for session in ["pi-session", "never-registered"] {
        assert_eq!(
            rt.dispatch(
                OP_FOR_HOST_SESSION,
                json!({"harness":"pi","session":session})
            )
            .await
            .unwrap(),
            json!({"agent_id":null})
        );
    }
}

#[tokio::test]
async fn agent_for_host_session_reads_opencode_history_and_broca_runner_residences() {
    let (scratch, rt) = runtime();
    let machine = rt.store.ensure_local_machine_binding().unwrap();
    for harness in ["opencode", "broca"] {
        let address = if harness == "broca" {
            json!({"version":1,"lineage":"host-session"})
        } else {
            json!({"version":1,"server":"local","session":"host-session"})
        };
        let agent = rt
            .store
            .create_agent_row(&prefrontal_core_store::agent_registry::CreateAgentRow {
                name: harness.into(),
                tag: harness.into(),
                role: prefrontal_core_store::agent_registry::AgentRole::Head,
                project_id: Some(format!("attribution-{harness}")),
                workspace_id: None,
                persona_ref: None,
                residence: prefrontal_core_store::agent_registry::AgentResidence {
                    machine_id: machine.machine_id.clone(),
                    harness: if harness == "broca" {
                        ResidenceHarness::Broca
                    } else {
                        ResidenceHarness::OpenCode
                    },
                    address_json: address.to_string(),
                    epoch: 1,
                    state: prefrontal_core_store::agent_registry::ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        if harness == "broca" {
            rt.store
                .record_runner_head_plan(
                    &prefrontal_core_store::runner_head::RunnerHeadBinding {
                        agent_id: agent.clone(),
                        runner_module: "broca".into(),
                        harness: "broca".into(),
                        native_session: "host-session".into(),
                        project_root: scratch.path().to_string_lossy().into_owned(),
                        model: json!({"provider":"test","model":"test"}),
                        plan: json!({"items":[]}),
                        plan_identity: "attribution-plan".into(),
                        host_started_at_ms: None,
                        adopted_at_ms: None,
                    },
                    1,
                )
                .unwrap();
            assert!(rt
                .store
                .mark_runner_head_adopted(&agent, "attribution-plan", 1)
                .unwrap());
        }
        assert_eq!(
            rt.dispatch(
                OP_FOR_HOST_SESSION,
                json!({"harness":harness,"session":"host-session"})
            )
            .await
            .unwrap(),
            json!({"agent_id":agent})
        );
    }
}
