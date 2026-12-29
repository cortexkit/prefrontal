use super::{fixture, Backend};
use crate::agent_identity_relay::{IdentityRelay, RelayFailure};
use crate::manager_runtime::ManagerRuntime;
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentitySnapshot, Placement, PlacementSnapshot,
};
use prefrontal_core_store::agent_registry::{AgentRegistryError, AgentRole, ResidenceHarness};
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const HEAD: &str = "agent_aaaaaaaa";
const HIREE: &str = "agent_bbbbbbbb";
const WORKSPACE_HEAD: &str = "agent_cccccccc";
const PROJECT: &str = "project-start";
const WORKSPACE: &str = "workspace-start";

mod recovery {
    include!("hire_start_recovery.rs");
}

fn identity(agent: &str, name: &str, role: AgentRole) -> IdentityAgent {
    IdentityAgent {
        agent_id: agent.into(),
        name: name.into(),
        name_version: 1,
        name_normalization_version: 1,
        tag: name.to_ascii_lowercase(),
        labels: vec![],
        role,
        project_id: (role != AgentRole::WorkspaceHead).then(|| PROJECT.into()),
        workspace_id: (role == AgentRole::WorkspaceHead).then(|| WORKSPACE.into()),
        avatar: None,
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: (role == AgentRole::Hiree).then(|| HEAD.into()),
        request_key: None,
        created_at_ms: 1,
        updated_at_ms: 1,
        terminal_at_ms: None,
        agent_generation: 1,
    }
}

fn replica_fixture() -> (ManagerRuntime, Backend, Value, ScratchDir) {
    let (rt, backend, params, dir) = fixture(ResidenceHarness::OpenCode);
    let store = &backend.store;
    let epoch = store.begin_agent_identity_sync("start-roles").unwrap();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
                agents: vec![
                    identity(HEAD, "Supervisor", AgentRole::Head),
                    identity(HIREE, "Hiree", AgentRole::Hiree),
                    identity(WORKSPACE_HEAD, "Workspace Head", AgentRole::WorkspaceHead),
                ],
                claims: vec![],
            },
            epoch,
            3,
        )
        .unwrap();
    store.activate_agent_identity_replica(4).unwrap();
    store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "test-start-roles".into(),
            last_success_ms: 4,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: PROJECT.into(),
                workspace_id: Some(WORKSPACE.into()),
                roots: vec![dir.path().to_str().unwrap().into()],
            }],
        })
        .unwrap();
    (rt, backend, params, dir)
}

fn hire_row(backend: &Backend, placement: &str, agent: Option<&str>, state: &str, root: &str) {
    backend.store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO hire_requests(request_key,params_json,placement,project_id,workspace_id,agent_id,state,bound_folder,created_at_ms,updated_at_ms)
         VALUES (?1,'{}',?1,?2,?3,?4,?5,?6,1,1)",
        rusqlite::params![placement, (placement != "workspace_head").then_some(PROJECT),
            (placement == "workspace_head").then_some(WORKSPACE), agent, state, root],
    )).unwrap();
}

#[test]
fn workspace_roster_reads_hire_supervisor_from_replica() {
    use prefrontal_core_store::workspace_read::{WorkspaceRead, WorkspaceSnapshot};

    let (_runtime, backend, _, _scratch) = replica_fixture();
    backend
        .store
        .set_agent_purpose(HIREE, Some("Review new issues"))
        .unwrap();
    let WorkspaceSnapshot::Local(reply) = backend
        .store
        .workspace_read(WORKSPACE_HEAD, WorkspaceRead::Agents, 5)
        .unwrap()
        .unwrap() else { panic!("the workspace roster is local") };
    let agents = reply["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 3);
    let hiree = agents.iter().find(|row| row["agent_id"] == HIREE).unwrap();
    assert_eq!(hiree["role"], "hiree");
    assert_eq!(hiree["supervisor_agent_id"], HEAD);
    assert_eq!(hiree["purpose"], "Review new issues");
}

#[tokio::test]
async fn rootless_project_fonsos_start_in_separate_private_workspaces() {
    let (runtime, backend, mut params, dir) = replica_fixture();
    let mut snapshot = backend.store.agent_placement_snapshot().unwrap().unwrap();
    snapshot.projects[0].roots.clear();
    backend.store.replace_agent_placement(&snapshot).unwrap();
    params["agent_id"] = json!(HEAD);
    params.as_object_mut().unwrap().remove("project_root");

    let workspace = dir.join("agents").join(HEAD).join("workspace");
    let error = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap_err();
    assert_eq!(error.code, "invalid_params", "a rooted project may have no local roots");
    assert!(!workspace.exists());

    snapshot.projects[0].rootless = true;
    backend.store.replace_agent_placement(&snapshot).unwrap();
    runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .expect("a rootless head can start without an explicit project root");
    let binding = backend.store.runner_head_binding(HEAD).unwrap().unwrap();
    assert_eq!(binding.project_root, workspace.to_str().unwrap());
    assert!(workspace.is_dir());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(workspace.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    }
    let agent = backend.store.get_agent_row(HEAD).unwrap().unwrap();
    assert_eq!(agent.project_id.as_deref(), Some(PROJECT));

    hire_row(&backend, "hiree", Some(HIREE), "started", "");
    params["agent_id"] = json!(HIREE);
    runtime
        .runner_head_start_using(params, &backend)
        .await
        .expect("a rootless hiree can restart without an explicit project root");
    let hiree_workspace = dir.join("agents").join(HIREE).join("workspace");
    assert!(hiree_workspace.is_dir());
    let binding = backend.store.runner_head_binding(HIREE).unwrap().unwrap();
    assert_eq!(binding.project_root, hiree_workspace.to_str().unwrap());
    assert_ne!(binding.project_root, workspace.to_str().unwrap());
}

#[tokio::test]
async fn standalone_start_refuses_raw_hire_roles_and_unlinked_head_claim() {
    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    for agent in [HIREE, WORKSPACE_HEAD] {
        params["agent_id"] = json!(agent);
        let error = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "hire_unfinished");
    }
    hire_row(&backend, "head", None, "pending", root);
    params["agent_id"] = json!(HEAD);
    let error = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "hire_unfinished");
    backend
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE hire_requests SET agent_id=?1 WHERE request_key='head'",
                [HEAD],
            )
        })
        .unwrap();
    let error = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "hire_unfinished");
    for agent in [HEAD, HIREE, WORKSPACE_HEAD] {
        assert!(backend
            .store
            .get_agent_row(agent)
            .unwrap()
            .unwrap()
            .residence
            .is_none());
    }
    assert!(backend.calls.lock().unwrap().is_empty());
    backend
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE hire_requests SET agent_id='another-agent' WHERE request_key='head'",
                [],
            )
        })
        .unwrap();
    assert!(runtime
        .runner_head_start_using(params, &backend)
        .await
        .is_ok());
}

struct WorkspaceRegistry(Mutex<Value>);

#[async_trait::async_trait]
impl IdentityRelay for WorkspaceRegistry {
    async fn call(&self, op: &str, params: Value) -> Result<Value, RelayFailure> {
        assert_eq!(op, "enumerate");
        assert_eq!(params, json!({"workspaceId": WORKSPACE}));
        Ok(self.0.lock().unwrap().clone())
    }
}

fn workspace(root: Option<&str>, approval: &str) -> Value {
    json!({"workspaces":[{"workspaceId":WORKSPACE, "root":root, "approval":{"state":approval}}]})
}

#[tokio::test]
async fn standalone_workspace_head_start_checks_the_scoped_workspace_root_before_runner_calls() {
    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    let missing_path = dir.join("missing");
    let missing = missing_path.to_str().unwrap();
    let moved_path = dir.join("moved");
    std::fs::create_dir(&moved_path).unwrap();
    let moved = moved_path.to_str().unwrap();
    let registry = Arc::new(WorkspaceRegistry(Mutex::new(Value::Null)));
    runtime.set_identity_relay(registry.clone());
    hire_row(&backend, "workspace_head", Some(WORKSPACE_HEAD), "started", root);
    params["agent_id"] = json!(WORKSPACE_HEAD);
    params.as_object_mut().unwrap().remove("project_root");

    for (reply, bound, code) in [
        (workspace(None, "approved"), root, "workspace_root_unset"),
        (
            workspace(Some(root), "unapproved"),
            root,
            "workspace_root_not_approved",
        ),
        (
            workspace(Some(missing), "approved"),
            missing,
            "workspace_root_not_on_this_computer",
        ),
        (
            workspace(Some(moved), "approved"),
            root,
            "placement_root_changed",
        ),
    ] {
        *registry.0.lock().unwrap() = reply;
        backend
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE hire_requests SET bound_folder=?1 WHERE agent_id=?2",
                    [bound, WORKSPACE_HEAD],
                )
            })
            .unwrap();
        let error = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, code);
    }
    params["project_root"] = json!(moved);
    let error = runtime
        .runner_head_start_using(params, &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "placement_root_changed");
    assert!(backend.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn hire_start_roles_hiree_refuses_pending_and_changed_project_root() {
    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    let moved_path = dir.join("moved");
    std::fs::create_dir(&moved_path).unwrap();
    hire_row(&backend, "hiree", Some(HIREE), "failed", root);
    params["agent_id"] = json!(HIREE);
    let error = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "hire_unfinished");
    backend
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE hire_requests SET state='started' WHERE agent_id=?1",
                [HIREE],
            )
        })
        .unwrap();
    let mut supplied = params.clone();
    supplied["project_root"] = json!(moved_path);
    let error = runtime
        .runner_head_start_using(supplied, &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "placement_root_changed");
    backend
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent_placement SET roots_json=?1 WHERE project_id=?2",
                [json!([moved_path]).to_string(), PROJECT.into()],
            )
        })
        .unwrap();
    let error = runtime
        .runner_head_start_using(params, &backend)
        .await
        .unwrap_err();
    assert_eq!(error.code, "placement_root_changed");
    assert!(backend.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runner_head_plan_controls_accept_started_hires_and_workspace_heads() {
    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    runtime.set_identity_relay(Arc::new(WorkspaceRegistry(Mutex::new(workspace(
        Some(root),
        "approved",
    )))));
    hire_row(&backend, "hiree", Some(HIREE), "started", root);
    hire_row(&backend, "workspace_head", Some(WORKSPACE_HEAD), "started", root);
    params.as_object_mut().unwrap().remove("project_root");
    for agent in [HIREE, WORKSPACE_HEAD] {
        params["agent_id"] = json!(agent);
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        assert!(backend.store.runner_head_binding(agent).unwrap().unwrap().adopted_at_ms.is_some());
    }
    let response = runtime
        .runner_head_flush_using(json!({"agent_ids":[HIREE, WORKSPACE_HEAD]}), true, &backend)
        .await
        .unwrap();
    let mut pending = Vec::new();
    for agent in [HIREE, WORKSPACE_HEAD] {
        pending.push(runtime.runner_head_pending_changes(json!({"agent_id":agent}), true).await);
    }
    let results = response["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|result| result["outcome"] == "unchanged") && pending.iter().all(Result::is_ok),
        "both adopted runner heads have no pending change: flush={response}; pending={pending:?}");

    let backend = super::selection::SelectionBackend::new(backend);
    for agent in [HIREE, WORKSPACE_HEAD] {
        let reply = runtime
            .runner_head_set_model_using(json!({"agent_id": agent, "model": params["model"]}), true, &backend)
            .await
            .unwrap();
        assert_eq!(reply["agent_id"], agent);
        assert_eq!(reply["changed"], false);
    }
}

#[tokio::test]
async fn started_roles_get_their_own_residence_scope_and_board_and_move_while_held() {
    use prefrontal_core::rooms::types::RoomIdentity;
    use prefrontal_core_store::inbox::{DndLayerKey, InboxTarget, RUNNER_HEAD_ADAPTER};

    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    runtime.set_identity_relay(Arc::new(WorkspaceRegistry(Mutex::new(workspace(
        Some(root),
        "approved",
    )))));
    hire_row(&backend, "hiree", Some(HIREE), "started", root);
    hire_row(&backend, "workspace_head", Some(WORKSPACE_HEAD), "started", root);
    params.as_object_mut().unwrap().remove("project_root");

    for agent in [HIREE, WORKSPACE_HEAD] {
        if agent == WORKSPACE_HEAD {
            // Project approval would refuse; this start checks workspace approval instead.
            runtime.shared_projects_consumer().store(Arc::new(
                crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority(
                    PROJECT.into(),
                    Some(false),
                ),
            ));
        }
        params["agent_id"] = json!(agent);
        let started = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        let session = started["session"].as_str().unwrap();
        let row = backend.store.get_agent_row(agent).unwrap().unwrap();
        assert_eq!(
            row.project_id.as_deref(),
            (agent == HIREE).then_some(PROJECT)
        );
        let residence = row.residence.unwrap();
        let address: Value = serde_json::from_str(&residence.address_json).unwrap();
        assert_eq!(address["session"], session);
        assert_eq!(address["project_root"], root);
        let target = InboxTarget::Head(agent.into());
        let inbox = backend
            .store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap();
        assert_eq!(inbox.epoch, residence.epoch);
        assert_eq!(inbox.harness, RUNNER_HEAD_ADAPTER);
        let owner = RoomIdentity::new(residence.harness.as_str(), session);
        assert!(backend.store.board_caller_is_primary(&owner).unwrap());
        let now = crate::clock::now_ms();
        let (_, board) = backend
            .store
            .board_agent_state_with_change_seq(agent, now)
            .unwrap();
        assert_eq!(board.agent_id, agent);

        let mut destination = residence.clone();
        destination.epoch += 1;
        destination.address_json = json!({"project_root":root, "session":"ses_move"}).to_string();
        let change = || {
            backend
                .store
                .set_held_runner_head_residence(agent, &residence, &destination, now)
        };
        assert_eq!(change(), Err(AgentRegistryError::MoveHoldMissing));
        assert!(backend
            .store
            .inbox_dnd_set(&DndLayerKey::MoveHold(agent.into()), now + 60_000, now)
            .unwrap()
            .is_ok());
        assert_eq!(change(), Ok(()));
        let moved = backend.store.get_agent_row(agent).unwrap().unwrap();
        assert_eq!(moved.residence, Some(destination.clone()));
        assert_eq!(moved.project_id, row.project_id);
    }
    let fleet = backend
        .store
        .read_fleet_status(&Default::default(), None)
        .unwrap();
    let row = fleet.agents.iter().find(|row| row.agent_id == WORKSPACE_HEAD).unwrap();
    assert_eq!(row.project_id, None);
    assert_eq!(row.working_root.as_deref(), Some(root));
    let boards = fleet.boards.unwrap();
    assert!(boards.contains_key(WORKSPACE_HEAD) && boards.contains_key(HIREE));
}

#[tokio::test]
async fn hire_start_roles_render_head_demand_and_core_owned_identity() {
    use crate::forwarding_provider::system_text::TextModel;
    use crate::manager_runtime::head_persona_identity::head_persona_context_inputs;
    use prefrontal_core_store::session_scope::ScopeHarness;

    const TEMPLATE: &str = "{{ agent.role }}|{{ agent.workspace_name|default('-') }}|{{ agent.purpose|default('-') }}|{{ agent.supervisor_name|default('-') }}|{{ demand.iq }}|{{ demand.eq }}{% if agent.reports is defined %}|{{ agent.reports|length }}|{{ agent.reports_to|length }}{% endif %}";
    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    runtime.set_identity_relay(Arc::new(WorkspaceRegistry(Mutex::new(workspace(
        Some(root),
        "approved",
    )))));
    backend
        .store
        .set_agent_purpose(HIREE, Some("Review APIs"))
        .unwrap();
    backend.store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO agent_placement_workspace(workspace_id,name) VALUES(?1,'Ocean Lab')", [WORKSPACE]
    )).unwrap();
    hire_row(&backend, "hiree", Some(HIREE), "started", root);
    hire_row(&backend, "workspace_head", Some(WORKSPACE_HEAD), "started", root);

    let target = format!("agent:{HIREE}");
    let applied = backend.store.active_persona_revision(&target).unwrap();
    let configured = || backend.store.agent_configuration(HIREE).unwrap().unwrap().persona_id;
    crate::persona_selection_test_support::publish_picker_catalog(&runtime, dir.path()).await;
    let chosen = runtime
        .agent_set_persona(
            json!({"agent_id":HIREE,"persona":"@example/persona"}),
            Some("operator"),
        )
        .await
        .expect("a finished hire can select a different persona");
    assert_eq!(chosen["persona"], "@example/persona");
    assert_eq!(chosen["plan_sent"], false);
    assert_eq!(configured(), "@example/persona");
    assert_eq!(backend.store.active_persona_revision(&target).unwrap(), applied);
    runtime
        .agent_set_persona(json!({"agent_id":HIREE,"persona":null}), Some("operator"))
        .await
        .unwrap();
    assert_eq!(configured(), prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA);
    assert_eq!(backend.store.active_persona_revision(&target).unwrap(), applied);

    let model = TextModel {
        provider: "anthropic".into(),
        id: "claude-sonnet-4".into(),
        variant: None,
    };
    let inputs = head_persona_context_inputs(
        "swe-head",
        &model,
        &[],
        Some(PROJECT),
        Some(WORKSPACE),
        ScopeHarness::OpenCode2,
    );
    assert_eq!(inputs.workload, "alfonso");
    for (agent, expected) in [
        (HEAD, "head|-|-|-|100|90"),
        (HIREE, "hiree|-|Review APIs|Supervisor|100|90"),
        (WORKSPACE_HEAD, "workspace_head|Ocean Lab|-|-|100|90|0|0"),
    ] {
        params["agent_id"] = json!(agent);
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        super::probe::seed_probe_persona_template(
            &backend.store,
            agent,
            dir.path(),
            Some(TEMPLATE),
        );
        let scope = backend
            .store
            .session_scope_for_agent(agent)
            .unwrap()
            .unwrap();
        let (render, _) = runtime
            .head_persona_system_text(agent, &scope, &model, &[], None)
            .unwrap();
        if agent == WORKSPACE_HEAD {
            let (persona, _) = render.split_once("\n\n## Your role\n").unwrap();
            assert_eq!(persona, expected);
        } else {
            assert_eq!(render, expected);
        }
    }

    backend.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=5 WHERE agent_id=?1", [HEAD]
    )).unwrap();
    let scope = backend.store.session_scope_for_agent(HIREE).unwrap().unwrap();
    let (render, _) = runtime
        .head_persona_system_text(HIREE, &scope, &model, &[], None)
        .unwrap();
    assert_eq!(render, "hiree|-|Review APIs|-|100|90", "a retired head answers nobody");
}

#[tokio::test]
async fn moved_fonso_gets_the_new_supervisor_name_on_ordinary_plan_refresh() {
    use crate::forwarding_provider::system_text::TextModel;
    use crate::runner_head::RunnerHeadPort;
    use crate::runner_head_refresh::{refresh, RefreshAction};
    use prefrontal_core_store::agent_identity_replica::{IdentityEntry, IdentityPage};
    use subc_protocol::ErrorBody;

    struct Runner<'a> {
        runtime: &'a ManagerRuntime,
        store: &'a prefrontal_core_store::AlfonsoCoreStore,
        sent: Mutex<Vec<Value>>,
    }

    #[async_trait::async_trait]
    impl RunnerHeadPort for Runner<'_> {
        fn declares_plan_notes(&self) -> bool {
            true
        }

        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.refresh");
            self.sent.lock().unwrap().push(params.clone());
            Ok(json!({
                "accepted_generation": params["generation"],
                "pending": {"generation": params["generation"], "policy": params["policy"]},
                "run_in_progress": false,
                "applies_from_next_run": false,
            }))
        }

        async fn fetch_system_text(
            &self,
            item: &Value,
            _: &Value,
            digest_only: bool,
        ) -> Result<Value, ErrorBody> {
            assert_eq!(item["provider"], prefrontal_core::MODULE_ID);
            let scope = self.store.session_scope_for_agent(HIREE).unwrap().unwrap();
            let model = TextModel {
                provider: "anthropic".into(),
                id: "claude-sonnet-4".into(),
                variant: None,
            };
            let (text, _) = self
                .runtime
                .head_persona_system_text(HIREE, &scope, &model, &[], None)
                .unwrap();
            let mut answer = json!({
                "catalog_digest": crate::persona::revision::sha256_hex_bytes(text.as_bytes()),
            });
            if !digest_only {
                answer["system_text"] = json!({"text": text});
            }
            Ok(answer)
        }
    }

    let (runtime, backend, mut params, dir) = replica_fixture();
    let root = dir.path().to_str().unwrap();
    runtime.set_identity_relay(Arc::new(WorkspaceRegistry(Mutex::new(workspace(
        Some(root),
        "approved",
    )))));
    hire_row(&backend, "hiree", Some(HIREE), "started", root);
    params["agent_id"] = json!(HIREE);
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    super::probe::seed_probe_persona_template(
        &backend.store,
        HIREE,
        dir.path(),
        Some("Your supervisor is {{ agent.supervisor_name }}."),
    );
    let runner = Runner {
        runtime: &runtime,
        store: &backend.store,
        sent: Mutex::default(),
    };
    let binding = backend.store.runner_head_binding(HIREE).unwrap().unwrap();
    let refresh_plan = |now| refresh(&backend.store, &binding, &runner, &binding.plan, None, false, now);
    assert_eq!(refresh_plan(10).await.unwrap().action, RefreshAction::Unchanged);
    assert!(runner.sent.lock().unwrap().is_empty());

    let epoch = backend.store.begin_agent_identity_sync("reconnect").unwrap();
    let entry = |seq, op: &str, row: IdentityAgent| IdentityEntry {
        seq,
        op: op.into(),
        agent_id: row.agent_id.clone(),
        agent_generation: row.agent_generation,
        row,
        claims: vec![],
        old_display_name: None,
        new_display_name: None,
        status: None,
        merged_into: None,
    };
    let retired = IdentityAgent {
        status: "retired".into(),
        terminal_at_ms: Some(11),
        updated_at_ms: 11,
        agent_generation: 2,
        ..identity(HEAD, "Supervisor", AgentRole::Head)
    };
    let moved = IdentityAgent {
        supervisor_agent_id: Some(WORKSPACE_HEAD.into()),
        updated_at_ms: 12,
        agent_generation: 2,
        ..identity(HIREE, "Hiree", AgentRole::Hiree)
    };
    backend.store.apply_agent_identity_page(&IdentityPage {
        incarnation: "0123456789abcdef".into(),
        generation: 3,
        cursor: 3,
        entries: vec![entry(2, "agent.dispose", retired), entry(3, "agent.set_supervisor", moved)],
    }, epoch, 12).unwrap();

    assert_eq!(refresh_plan(13).await.unwrap().action, RefreshAction::Sent);
    let calls = runner.sent.lock().unwrap();
    let [call] = calls.as_slice() else { panic!("expected one refresh: {calls:?}") };
    assert_eq!(call["plan"], binding.plan);
    assert_eq!(call["policy"], "notes_until_rebuild");
    assert!(call["system_note"].as_str().unwrap().contains("Your supervisor is Workspace Head."));
}
