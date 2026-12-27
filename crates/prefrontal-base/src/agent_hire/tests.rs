use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityClaim, IdentitySnapshot, Placement, PlacementSnapshot,
};
use prefrontal_core_store::agent_registry::{AgentRole, ResolveSessionAgent};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use subc_protocol::ErrorBody;
use tokio::sync::Semaphore;

use super::*;
use crate::agent_identity_relay::{self, RelayFailure};
use crate::agent_registry_ops::OP_CREATE;
use crate::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

const INCARNATION: &str = "0123456789abcdef";
const PROJECT: &str = "project-a";
const WORKSPACE: &str = "ws-a";
const SUPERVISOR: &str = "agent_000000aa";

struct Fixture {
    dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    root: String,
    snapshot: IdentitySnapshot,
}

impl Fixture {
    fn new(supervisor: bool) -> Self {
        let dir = ScratchDir::new("agent-hire");
        let root = dir.path().to_str().unwrap().to_owned();
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "agent-hire",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let mut snapshot = IdentitySnapshot {
            incarnation: INCARNATION.into(),
            generation: 1,
            agents: vec![],
            claims: vec![],
        };
        if supervisor {
            snapshot.agents.push(agent(
                SUPERVISOR,
                &json!({"name":"Supervisor","tag":"head","role":"head","project_id":PROJECT} ),
                AgentRole::Head,
            ));
            snapshot.claims.push(claim(1, SUPERVISOR, "Supervisor"));
        }
        apply(&store, &snapshot);
        store.activate_agent_identity_replica(3).unwrap();
        store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "test".into(),
                last_success_ms: 3,
                lag_ms: 0,
                projects: vec![Placement {
                    rootless: false,
                    project_id: PROJECT.into(),
                    workspace_id: Some(WORKSPACE.into()),
                    roots: vec![root.clone()],
                }],
            })
            .unwrap();
        Self {
            dir,
            store,
            root,
            snapshot,
        }
    }

    fn relay(&self, effect: Effect) -> TestRelay {
        TestRelay {
            store: self.store.clone(),
            effect,
            calls: Mutex::new(vec![]),
            identities: Mutex::new(BTreeMap::new()),
            entered: Semaphore::new(0),
            proceed: Semaphore::new(0),
            snapshot: Mutex::new(self.snapshot.clone()),
        }
    }

    fn checks(&self, _effect: PersonaEffect) -> TestChecks {
        let installed = Arc::new(crate::catalog_install::InstalledPackages::from_test_head_manifest(
            "---\nname: cortexkit.persona-swe-head\nversion: 1\ndisplay_name: Fixture\nlifecycle: both\nrouting: {iq: 0, eq: 0}\ntools: []\nidentity: {source: registry}\nactivation:\n  target: agent\n  contexts:\n    - {model_family: any, harness: any}\n---\nTest hire persona.\n",
        ));
        let pin = installed.persona_pin(DEFAULT_HEAD_PERSONA).unwrap();
        self.store
            .reconcile_catalog_selections(
                prefrontal_core_store::catalog_reconcile::Selections {
                    generation: 1,
                    locked: BTreeMap::from([(pin.name.clone(), pin.incarnation.clone().unwrap())]),
                    persona_versions: BTreeMap::from([(pin.name.clone(), pin.version.clone())]),
                    ..Default::default()
                },
                4,
            )
            .unwrap();
        TestChecks {
            installed,
            store: self.store.clone(),
            root: self.root.clone(),
            attempts: AtomicUsize::new(0),
            validation_reads: AtomicUsize::new(0),
            install_waits: Mutex::default(),
            unread_projects: Mutex::default(),
        }
    }
}

fn apply(store: &AlfonsoCoreStore, snapshot: &IdentitySnapshot) {
    let epoch = store.begin_agent_identity_sync("hire test").unwrap();
    store
        .replace_agent_identity_snapshot(snapshot, epoch, snapshot.generation + 1)
        .unwrap();
}

fn agent(id: &str, body: &Value, role: AgentRole) -> IdentityAgent {
    let text = |field: &str| body[field].as_str().map(str::to_owned);
    IdentityAgent {
        agent_id: id.into(),
        name: text("name").unwrap(),
        name_version: 1,
        name_normalization_version: 1,
        tag: text("tag").unwrap(),
        labels: vec![],
        role,
        project_id: text("project_id"),
        workspace_id: text("workspace_id"),
        avatar: None,
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: text("supervisor_agent_id"),
        request_key: text("request_key"),
        created_at_ms: 1,
        updated_at_ms: 1,
        terminal_at_ms: None,
        agent_generation: 1,
    }
}

fn claim(seq: i64, id: &str, name: &str) -> IdentityClaim {
    IdentityClaim {
        claim_id: seq,
        agent_id: id.into(),
        namespace_kind: "workspace".into(),
        namespace_key: WORKSPACE.into(),
        normalized_name: name.to_lowercase(),
        name_normalization_version: 1,
        display_name: name.into(),
        claimed_at_ms: 1,
        released_at_ms: None,
    }
}

#[derive(Clone, Copy)]
enum Effect {
    Commit,
    LoseReply,
    PauseBeforeCommit,
    PauseAfterCommit,
    DelayReplica,
    Refuse,
}

struct TestRelay {
    store: Arc<AlfonsoCoreStore>,
    effect: Effect,
    calls: Mutex<Vec<Value>>,
    identities: Mutex<BTreeMap<String, Value>>,
    snapshot: Mutex<IdentitySnapshot>,
    entered: Semaphore,
    proceed: Semaphore,
}

impl TestRelay {
    fn commit(&self, body: &Value) -> Value {
        let key = body["request_key"].as_str().unwrap();
        let mut identities = self.identities.lock().unwrap();
        if let Some(reply) = identities.get(key) {
            return reply.clone();
        }
        let mut snapshot = self.snapshot.lock().unwrap();
        let generation = snapshot.generation + 1;
        let id = format!("agent_{generation:08x}");
        let role = match body["role"].as_str().unwrap() {
            "head" => AgentRole::Head,
            "hiree" => AgentRole::Hiree,
            "workspace_head" => AgentRole::WorkspaceHead,
            role => panic!("unexpected role {role}"),
        };
        let row = agent(&id, body, role);
        let name_claim = claim(generation, &id, &row.name);
        let reply = json!({"agent": {"agent_id": id, "name": row.name, "name_version": 1,
            "tag": row.tag, "role": body["role"], "project_id": row.project_id,
            "workspace_id": row.workspace_id, "labels": [], "created_at": 1, "agent_generation": 1},
            "incarnation": INCARNATION, "generation": generation});
        // Keep the upstream snapshot separate from the local replica to model a
        // committed reply whose local receipt has not arrived yet.
        snapshot.generation = generation;
        snapshot.agents.push(row);
        snapshot.claims.push(name_claim);
        if !matches!(self.effect, Effect::DelayReplica) {
            apply(&self.store, &snapshot);
        }
        identities.insert(key.to_owned(), reply.clone());
        reply
    }

    fn apply_snapshot(&self) {
        apply(&self.store, &self.snapshot.lock().unwrap());
    }
}

#[async_trait::async_trait]
impl IdentityRelay for TestRelay {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        assert_eq!(op, OP_CREATE);
        let first = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(body.clone());
            calls.len() == 1
        };
        if first && matches!(self.effect, Effect::Refuse) {
            return Err(RelayFailure::Refused(ErrorBody::new(
                "name_taken",
                "name unavailable",
            )));
        }
        if first && matches!(self.effect, Effect::PauseBeforeCommit) {
            self.entered.add_permits(1);
            self.proceed.acquire().await.unwrap().forget();
        }
        let reply = self.commit(&body);
        if first {
            match self.effect {
                Effect::LoseReply => {
                    return Err(RelayFailure::OutcomeUnknown("injected lost reply".into()))
                }
                Effect::PauseAfterCommit => {
                    self.entered.add_permits(1);
                    self.proceed.acquire().await.unwrap().forget();
                }
                _ => {}
            }
        }
        Ok(reply)
    }
}

#[derive(Clone, Copy)]
enum PersonaEffect {
    Activate,
}

struct TestChecks {
    installed: Arc<crate::catalog_install::InstalledPackages>,
    store: Arc<AlfonsoCoreStore>,
    root: String,
    attempts: AtomicUsize,
    validation_reads: AtomicUsize,
    install_waits: Mutex<Vec<std::time::Duration>>,
    /// The projects that the next read finds.
    unread_projects:
        Mutex<Option<prefrontal_core_store::agent_identity_replica::PlacementSnapshot>>,
}

#[async_trait::async_trait]
impl HireChecks for TestChecks {
    async fn read_projects(&self) -> Result<(), HireCheckFailure> {
        if let Some(projects) = self.unread_projects.lock().unwrap().take() {
            self.store.replace_agent_placement(&projects).unwrap();
        }
        Ok(())
    }

    fn installed_packages(&self) -> Arc<crate::catalog_install::InstalledPackages> {
        self.installed.clone()
    }

    async fn model_offered(&self, _: HireHarness, model: &ModelRef) -> Result<bool, String> {
        self.validation_reads.fetch_add(1, Ordering::SeqCst);
        Ok(model.model == "test-model")
    }

    async fn require_project_folder_approval(
        &self,
        project: &str,
        root: &str,
    ) -> Result<(), HireCheckFailure> {
        assert_eq!(project, PROJECT);
        assert_eq!(root, self.root);
        Ok(())
    }

    async fn approved_workspace_root(&self, workspace: &str) -> Result<String, HireCheckFailure> {
        assert_eq!(workspace, WORKSPACE);
        Ok(self.root.clone())
    }

    async fn fresh_hire_install_read(
        &self,
        wait: std::time::Duration,
    ) -> Result<Arc<crate::catalog_install::InstallTarget>, ErrorBody> {
        self.install_waits.lock().unwrap().push(wait);
        Err(ErrorBody::new("catalog_read_pending", "still loading"))
    }

    async fn initial_catalog_configuration(
        &self,
        package: &str,
        version: &str,
        _launch: &HireLaunch,
        changes: &[ConfigurationChange],
    ) -> Result<InitialAgentConfiguration, &'static str> {
        use prefrontal_core_store::agent_configuration::{
            AgentConfigurationItem, ConfigurationItemChange,
        };
        Ok(InitialAgentConfiguration {
            persona_id: package.into(),
            persona_incarnation: None,
            persona_version: Some(version.into()),
            changes: changes
                .iter()
                .map(|change| {
                    ConfigurationItemChange::Set(AgentConfigurationItem {
                        kind: change.kind,
                        item_id: change.id.clone(),
                        incarnation: None,
                        checked: change.checked.unwrap_or(true),
                        delivery: change.delivery,
                        served_by: change.served_by.clone(),
                        unticked_tools: change.unticked_tools.clone(),
                        settings: change.settings.clone(),
                    })
                })
                .collect(),
        })
    }

    fn activate_persona(&self, id: &str, operator: Option<&str>) -> Result<(), ErrorBody> {
        assert_eq!(operator, Some("operator:test"));
        let row = self.store.get_agent_row(id).unwrap().unwrap();
        assert_eq!(row.persona_ref.as_deref(), Some(DEFAULT_HEAD_PERSONA));
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn params(key: &str, placement: Value, harness: &str) -> Value {
    json!({"request_key":key,"name":"Ada","tag":"engineering","placement":placement,
        "persona":"swe-head","purpose":"  Desk help  ","harness":harness,
        "model":{"provider":"anthropic","model":"test-model","variant":"high"}})
}

fn head(key: &str) -> Value {
    params(key, json!({"project_id":PROJECT}), "opencode2")
}

#[tokio::test]
async fn rootless_hire_freezes_no_folder_before_entorhinal_assigns_the_agent() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let mut snapshot = f.store.agent_placement_snapshot().unwrap().unwrap();
    snapshot.projects[0].roots.clear();
    f.store.replace_agent_placement(&snapshot).unwrap();
    assert_eq!(
        run(&f.store, &relay, &checks, head("remote-roots")).await,
        HireReply::Refused {
            code: "folder_not_on_this_computer".into(),
            detail: Some(format!(
                "Project {PROJECT} has no folder on this computer. Add one of its folders on this computer first, or choose a computer that has one as the hire's computer."
            )),
            dependency: None,
            private_persona: Default::default(),
            placement_holder: None,
        }
    );
    assert!(relay.calls.lock().unwrap().is_empty());

    snapshot.projects[0].rootless = true;
    f.store.replace_agent_placement(&snapshot).unwrap();
    let reply = run(&f.store, &relay, &checks, head("rootless")).await;
    let HireReply::Started { agent_id } = reply else {
        panic!("{reply:?}");
    };
    let agent = f.store.get_agent_row(&agent_id).unwrap().unwrap();
    assert!(agent.residence.is_none());
    assert_eq!(agent.persona_ref.as_deref(), Some(DEFAULT_HEAD_PERSONA));
    let request = f.store.hire_request("rootless").unwrap().unwrap();
    assert_eq!(request.launch.unwrap().bound_folder, "");
    let calls = relay.calls.lock().unwrap();
    assert_eq!(calls[0]["project_id"], PROJECT);
    assert!(calls[0].get("residence").is_none());
}

#[tokio::test]
async fn rootless_hiree_freezes_no_folder_and_is_created_without_residence() {
    let f = Fixture::new(true);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let mut snapshot = f.store.agent_placement_snapshot().unwrap().unwrap();
    snapshot.projects[0].roots.clear();
    snapshot.projects[0].rootless = true;
    f.store.replace_agent_placement(&snapshot).unwrap();

    let key = "rootless-hiree";
    let input = params(key, json!({"project_id":PROJECT,"hire":true}), "opencode2");
    let reply = run(&f.store, &relay, &checks, input).await;
    let HireReply::Started { agent_id } = reply else {
        panic!("{reply:?}");
    };
    let agent = f.store.get_agent_row(&agent_id).unwrap().unwrap();
    assert_eq!(agent.role, AgentRole::Hiree);
    assert!(agent.residence.is_none());
    let request = f.store.hire_request(key).unwrap().unwrap();
    assert_eq!(request.launch.unwrap().bound_folder, "");
    let calls = relay.calls.lock().unwrap();
    assert_eq!(calls[0]["role"], "hiree");
    assert_eq!(calls[0]["project_id"], PROJECT);
    assert_eq!(calls[0]["supervisor_agent_id"], SUPERVISOR);
    assert!(calls[0].get("residence").is_none());
}

#[tokio::test]
async fn a_hire_right_after_its_project_was_made_reads_the_projects_again() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let current = f.store.agent_placement_snapshot().unwrap().unwrap();
    let mut behind = current.clone();
    behind.projects.clear();
    f.store.replace_agent_placement(&behind).unwrap();

    let refused = run(&f.store, &relay, &checks, head("new-project")).await;
    assert!(
        matches!(&refused, HireReply::Refused { code, .. } if code == "project_unknown"),
        "{refused:?}"
    );
    assert!(
        f.store.hire_request("new-project").unwrap().is_none(),
        "the same key can be sent again"
    );

    *checks.unread_projects.lock().unwrap() = Some(current);
    let reply = run(&f.store, &relay, &checks, head("new-project")).await;
    assert!(matches!(reply, HireReply::Started { .. }), "{reply:?}");
}

#[test]
fn rooted_hire_rejects_an_empty_residence() {
    let params = json!({"role":"head", "name":"Ada", "tag":"engineering", "project_id":PROJECT,
        "residence":{"machine_id":"machine", "harness":"opencode2", "address_json":{}}});
    assert!(crate::agent_registry_ops::prepare_hire_create(params, false).is_err());
}

// Persist sample completion checkpoints without starting a chat or delivering a message.
async fn settle(store: &AlfonsoCoreStore, mut request: HireRequest) -> HireReply {
    assert_eq!(request.last_completed_step, Some(HireStep::C));
    let launch = request.launch.as_ref().unwrap();
    assert_eq!(
        launch.model,
        json!({"provider":"anthropic","model":"test-model","variant":"high"})
    );
    assert_eq!(
        launch.runner_module,
        if launch.harness == "broca" {
            "broca"
        } else {
            "thalamus-harness"
        }
    );
    let key = request.request_key.clone();
    let agent_id = request.agent_id.clone().unwrap();
    for step in [HireStep::D, HireStep::E, HireStep::F] {
        request = store
            .checkpoint_hire_step(&key, step, &agent_id, 5)
            .unwrap();
    }
    assert_eq!(request.last_completed_step, Some(HireStep::F));
    let reply = HireReply::Started { agent_id };
    store.record_hire_reply(&key, &reply, 6).unwrap();
    reply
}

async fn run(
    store: &AlfonsoCoreStore,
    relay: &TestRelay,
    checks: &TestChecks,
    raw: Value,
) -> HireReply {
    run_operator(store, relay, checks, Some("operator:test"), raw, |row| {
        settle(store, row)
    })
    .await
}

#[tokio::test]
async fn migrated_interrupted_cto_hire_can_resume_its_existing_identity() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let key = "interrupted-cto";
    let agent = "agent_interrupted_cto";
    let mut updated = params(
        key,
        json!({"role":"workspace_head","workspace_id":WORKSPACE}),
        "opencode2",
    );
    updated["persona"] = json!("alfonso-say");
    let launch = HireLaunch {
        runner_module: "thalamus-harness".into(),
        harness: "opencode2".into(),
        model: updated["model"].clone(),
        bound_folder: "/workspace".into(),
    };
    // The store migration rewrites both the placement column and the frozen request.
    f.store
        .register_hire_request(
            key,
            &updated,
            &HirePlacement::WorkspaceHead(WORKSPACE.into()),
            Ok(&launch),
            1,
        )
        .unwrap();
    for step in [HireStep::B, HireStep::C] {
        f.store.checkpoint_hire_step(key, step, agent, 2).unwrap();
    }
    let replayed = run_operator(
        &f.store,
        &relay,
        &checks,
        Some("operator:test"),
        updated,
        |row| async move {
            assert_eq!(row.last_completed_step, Some(HireStep::C));
            HireReply::Started {
                agent_id: row.agent_id.unwrap(),
            }
        },
    )
    .await;
    assert_eq!(
        replayed,
        HireReply::Started {
            agent_id: agent.into(),
        }
    );
    assert!(relay.calls.lock().unwrap().is_empty());
}

#[test]
fn hire_create_body_keeps_residence_placement_and_supervisor() {
    let raw = params("body-test", json!({"project_id": PROJECT}), "opencode2");
    let input = serde_json::from_value(raw.clone()).unwrap();
    let launch = HireLaunch {
        runner_module: "thalamus-harness".into(),
        harness: "opencode2".into(),
        model: raw["model"].clone(),
        bound_folder: "/workspace/project".into(),
    };
    let request = HireRequest {
        request_key: "body-test".into(),
        params: raw,
        avatar: None,
        placement: HirePlacement::Hiree(PROJECT.into()),
        supervisor_agent_id: Some(SUPERVISOR.into()),
        supervisor_linked: false,
        launch: Some(launch.clone()),
        agent_id: None,
        last_completed_step: None,
        reply: None,
        deferred_start_failed: false,
    };
    assert_eq!(
        create_body(&request, &input, &launch, "machine-a"),
        json!({
            "request_key": "hire:body-test",
            "role": "hiree",
            "name": "Ada",
            "tag": "engineering",
            "persona_ref": DEFAULT_HEAD_PERSONA,
            "residence": {
                "machine_id": "machine-a",
                "harness": "opencode2",
                "address_json": {"project_root": "/workspace/project"}
            },
            "project_id": PROJECT,
            "supervisor_agent_id": SUPERVISOR,
        })
    );
}

#[tokio::test]
async fn admission_prefix_and_lookup_precede_validation_and_replay() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let call = head("ordering");
    let reply = run(&f.store, &relay, &checks, call.clone()).await;
    assert!(matches!(reply, HireReply::Started { .. }), "{reply:?}");
    let never_continue = |_| async { panic!("a refusal must not continue the hire") };
    for raw in [call.clone(), head("unused"), head("hire-ask:approval")] {
        assert_eq!(
            run_operator(&f.store, &relay, &checks, None, raw, never_continue).await,
            HireReply::refused("caller_not_admitted")
        );
    }
    let saved = f.store.hire_request("ordering").unwrap().unwrap();
    let mut changed = call.clone();
    changed["placement"]["illegal"] = json!("would not validate");
    assert_eq!(
        run(&f.store, &relay, &checks, changed).await,
        HireReply::refused("request_key_conflict")
    );
    assert_eq!(run(&f.store, &relay, &checks, call).await, reply);
    let mut reserved = head("hire-ask:approval");
    reserved["persona"] = json!(42);
    assert_eq!(
        run(&f.store, &relay, &checks, reserved).await,
        HireReply::refused("request_key_reserved")
    );
    assert!(f.store.hire_request("hire-ask:approval").unwrap().is_none());
    let approved = head("hire-ask:recorded");
    let RegisterHireRequest::Present(approval_row) = f
        .store
        .register_hire_request(
            "hire-ask:recorded",
            &approved,
            &HirePlacement::Head(PROJECT.into()),
            Err("model_not_offered"),
            4,
        )
        .unwrap()
    else {
        panic!("expected a recorded approval fixture")
    };
    assert_eq!(
        run(&f.store, &relay, &checks, approved).await,
        HireReply::refused("request_key_reserved")
    );
    assert_eq!(
        f.store.hire_request("hire-ask:recorded").unwrap(),
        Some(approval_row)
    );
    assert!(f.store.hire_request("unused").unwrap().is_none());
    assert_eq!(f.store.hire_request("ordering").unwrap(), Some(saved));
    assert_eq!(checks.validation_reads.load(Ordering::SeqCst), 1);
    assert_eq!(relay.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn raw_relay_cannot_freeze_reserved_keys_or_root_only_residences() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let machine = f.store.ensure_local_machine_binding().unwrap().machine_id;
    for harness in ["opencode2", "claude-code", "broca"] {
        for (key, code) in [
            ("hire:test", "request_key_reserved"),
            ("hire-ask:test", "request_key_reserved"),
            ("public", "invalid_request"),
        ] {
            let error = agent_identity_relay::dispatch_completing_create_as(
                &f.store, &relay, OP_CREATE,
                json!({"request_key":key,"name":"Ada","tag":"head","role":"head","project_id":PROJECT,
                    "residence":{"machine_id":machine,"harness":harness,"address_json":{"project_root":f.root}}}),
                &Ok, None, &RegistryCaller::Operator,
            ).await.unwrap_err();
            assert_eq!(error.code, code);
            assert!(f.store.agent_identity_relay_intent(key).unwrap().is_none());
        }
    }
    assert!(relay.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn each_harness_binds_a_root_without_granting_session_authority() {
    use prefrontal_core_store::agent_registry::validate_residence_address;
    use prefrontal_core_store::session_scope::ScopeHarness;
    use prefrontal_core_store::{
        address_session_text, address_value_session, residence_session_for_display,
        residence_session_when_live,
    };
    for harness in ["opencode2", "claude-code", "broca"] {
        let f = Fixture::new(false);
        let relay = f.relay(Effect::Commit);
        let checks = f.checks(PersonaEffect::Activate);
        let reply = run(
            &f.store,
            &relay,
            &checks,
            params(harness, json!({"project_id":PROJECT}), harness),
        )
        .await;
        let HireReply::Started { agent_id } = reply else {
            panic!("{harness}: {reply:?}")
        };
        let row = f.store.get_agent_row(&agent_id).unwrap().unwrap();
        let residence = row.residence.as_ref().unwrap();
        let address = json!({"project_root":f.root});
        assert_eq!(residence.address_json, address.to_string());
        assert_eq!(residence.harness.as_str(), harness);
        for invalid in [
            json!({"project_root":"relative"}).to_string(),
            json!({"project_root":f.root,"extra":false}).to_string(),
            json!({"project_root":f.root,"session":null}).to_string(),
            format!(" {}", address),
        ] {
            assert!(
                validate_residence_address(residence.harness, &invalid).is_err(),
                "{harness}: {invalid}"
            );
        }
        assert_eq!(address_session_text(&residence.address_json), None);
        assert_eq!(address_value_session(&address), None);
        assert_eq!(residence_session_for_display(residence), None);
        assert_eq!(residence_session_when_live(residence), None);
        assert!(crate::agent_registry_ops::residence_owner(&row).is_none());
        assert!(crate::agent_registry_ops::residence_identity(residence).is_none());
        assert!(f
            .store
            .session_scope_for_agent(&agent_id)
            .unwrap()
            .is_none());
        let scope_harness = match harness {
            "opencode2" => ScopeHarness::OpenCode2,
            "claude-code" => ScopeHarness::ClaudeCode,
            "broca" => ScopeHarness::Broca,
            _ => unreachable!(),
        };
        // Even a stale scope with the old fallback address cannot be claimed as
        // a host session. Reconciliation removes that scope rather than reviving it.
        let sql = rusqlite::Connection::open(f.dir.join("store.db")).unwrap();
        sql.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
            VALUES('11111111111111111111111111111111','head',1,?1,?2,?1 || ':' || ?3,1,1)",
            rusqlite::params![harness, agent_id, residence.address_json]).unwrap();
        assert!(f
            .store
            .session_scope_for_host_session(scope_harness, &residence.address_json)
            .unwrap()
            .is_none());
        f.store.reconcile_session_scopes(20, 600).unwrap();
        assert!(f
            .store
            .session_scope_for_agent(&agent_id)
            .unwrap()
            .unwrap()
            .removed_at
            .is_some());
        assert!(f.store.board_agent_versions(&[&agent_id]).unwrap()[0].is_ok());
        for address in [f.root.as_str(), ""] {
            assert_eq!(
                f.store
                    .find_live_agent_id_by_residence_session(harness, address)
                    .unwrap(),
                None
            );
            assert_eq!(
                f.store
                    .agent_for_host_session(residence.harness, address)
                    .unwrap(),
                None
            );
            assert!(matches!(
                f.store
                    .resolve_live_agent_id_by_session_id(address)
                    .unwrap(),
                ResolveSessionAgent::NotFound
            ));
        }
        assert_eq!(
            f.store
                .agent_hire_metadata(&agent_id)
                .unwrap()
                .purpose
                .as_deref(),
            Some("Desk help")
        );
    }
}

#[tokio::test]
async fn step_a_refusals_never_claim_and_a_legacy_intent_is_not_replayed() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    for bad in [
        json!({"project_id":PROJECT,"hire":false}),
        json!({"project_id":PROJECT,"hire":null}),
        json!({"project_id":PROJECT,"workspace_id":WORKSPACE}),
        json!({"workspace_id":WORKSPACE,"role":"ceo"}),
        json!({"project_id":1}),
        json!({}),
    ] {
        let mut call = head("malformed");
        call["placement"] = bad;
        assert_eq!(
            run(&f.store, &relay, &checks, call).await,
            HireReply::refused("invalid_params")
        );
        assert!(f.store.hire_request("malformed").unwrap().is_none());
    }
    let mut non_head = head("persona-not-head");
    non_head["persona"] = json!("mason");
    assert!(matches!(run(&f.store, &relay, &checks, non_head).await,
        HireReply::Refused { code, .. } if code == "persona_not_head_persona"));
    assert!(f.store.hire_request("persona-not-head").unwrap().is_none());

    for (field, value, code) in [
        ("harness", json!("pi"), "harness_not_supported"),
        (
            "model",
            json!({"provider":"anthropic","model":"absent"}),
            "model_not_offered",
        ),
        ("purpose", json!("猫".repeat(501)), "purpose_too_long"),
        (
            "placement",
            json!({"project_id":PROJECT,"hire":true}),
            "project_has_no_head",
        ),
    ] {
        let mut call = head(code);
        call[field] = value;
        let refused = HireReply::refused(code);
        assert_eq!(run(&f.store, &relay, &checks, call).await, refused);
        assert_eq!(
            f.store
                .hire_request(code)
                .unwrap()
                .unwrap()
                .terminal_reply(),
            Some(&refused)
        );
    }
    let old = agent_identity_relay::new_intent(
        OP_CREATE,
        json!({"name":"Unrelated"}),
        Some("hire:old".into()),
    );
    f.store
        .freeze_agent_identity_relay(&old, None, None, None, 1)
        .unwrap();
    assert_eq!(
        run(&f.store, &relay, &checks, head("old")).await,
        HireReply::refused("request_key_conflict")
    );
    assert!(f.store.hire_request("old").unwrap().is_none());
    assert_eq!(
        f.store
            .agent_identity_relay_intent("hire:old")
            .unwrap()
            .unwrap()
            .body,
        old.body
    );
    assert!(relay.calls.lock().unwrap().is_empty());
    let sql = rusqlite::Connection::open(f.dir.join("store.db")).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_hire_claim BEFORE INSERT ON hire_requests
        BEGIN SELECT RAISE(FAIL, 'injected claim error'); END;",
    )
    .unwrap();
    assert_eq!(
        run(&f.store, &relay, &checks, head("fault-a")).await,
        HireReply::refused("store_error")
    );
    assert!(f.store.hire_request("fault-a").unwrap().is_none());
    sql.execute_batch("DROP TRIGGER reject_hire_claim;")
        .unwrap();
    assert!(matches!(
        run(&f.store, &relay, &checks, head("new")).await,
        HireReply::Started { .. }
    ));
}

fn place_unfinished(agent_id: Option<&str>) -> HireReply {
    serde_json::from_value(json!({
        "state":"refused", "code":"placement_taken",
        "detail":"The project already has a Fonso, Ada, whose hire didn't finish. Try that hire again, or retire Ada first.",
        "placement_holder":{"agent_id":agent_id, "name":"Ada", "unfinished":true},
    }))
    .unwrap()
}

#[tokio::test]
async fn a_taken_place_names_its_fonso_and_the_way_on() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let refused = async |key: &str| {
        let mut other = head(key);
        other["name"] = json!("Other");
        run(&f.store, &relay, &checks, other).await
    };
    let HireReply::Started { agent_id } = run(&f.store, &relay, &checks, head("first")).await
    else {
        panic!("the first hire didn't start");
    };
    let unfinished = place_unfinished(Some(&agent_id));
    let running: HireReply = serde_json::from_value(json!({
        "state":"refused", "code":"placement_taken",
        "detail":"The project already has its first Fonso, Ada. Hire this one as a Fonso that reports to Ada.",
        "placement_holder":{"agent_id":agent_id, "name":"Ada", "unfinished":false},
    }))
    .unwrap();
    assert_eq!(refused("while-it-runs").await, running);

    // The hire already answered `started`, but its chat waits for its persona.
    let sql = rusqlite::Connection::open(f.dir.join("store.db")).unwrap();
    sql.execute(
        "INSERT INTO catalog_hire_deferred_start(request_key,agent_id,package,state)
         VALUES('first',?1,'@example/persona','waiting')",
        [&agent_id],
    )
    .unwrap();
    assert_eq!(refused("while-it-waits").await, unfinished);
    sql.execute("UPDATE catalog_hire_deferred_start SET state='started'", [])
        .unwrap();
    assert_eq!(refused("after-its-start").await, running);
}

#[tokio::test]
async fn competing_project_head_claim_loses_while_the_winner_is_in_step_b() {
    let place = json!({"project_id":PROJECT});
    let f = Fixture::new(false);
    let relay = f.relay(Effect::PauseBeforeCommit);
    let checks = f.checks(PersonaEffect::Activate);
    let first = params("winner", place.clone(), "broca");
    let winner = run(&f.store, &relay, &checks, first);
    let loser = async {
        relay.entered.acquire().await.unwrap().forget();
        assert!(relay.identities.lock().unwrap().is_empty());
        let mut other = params("loser", place.clone(), "broca");
        other["name"] = json!("Other");
        let refused = run(&f.store, &relay, &checks, other).await;
        relay.proceed.add_permits(1);
        refused
    };
    let (winner, loser) = tokio::join!(winner, loser);
    assert_eq!(loser, place_unfinished(None));
    assert!(matches!(winner, HireReply::Started { .. }), "{winner:?}");
    assert_eq!(relay.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn cancellation_at_b_reuses_the_frozen_create_without_separate_activation() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::PauseAfterCommit);
    let checks = f.checks(PersonaEffect::Activate);
    let call = head("cancel-b");
    tokio::select! {
        _ = run(&f.store, &relay, &checks, call.clone()) => panic!("expected a lost call"),
        _ = relay.entered.acquire() => {}
    }
    let row = f.store.hire_request("cancel-b").unwrap().unwrap();
    assert_eq!(row.last_completed_step, Some(HireStep::A));
    assert!(row.agent_id.is_none());
    assert_eq!(relay.identities.lock().unwrap().len(), 1);
    assert_eq!(checks.attempts.load(Ordering::SeqCst), 0);
    assert!(matches!(
        run(&f.store, &relay, &checks, call).await,
        HireReply::Started { .. }
    ));
    let calls = relay.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
    assert_eq!(calls[0]["request_key"], "hire:cancel-b");
    assert_eq!(relay.identities.lock().unwrap().len(), 1);
    assert_eq!(checks.attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn hire_without_a_persona_refuses_before_creating_an_identity_when_default_is_missing() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let mut checks = f.checks(PersonaEffect::Activate);
    checks.installed = Arc::default();
    let mut args = head("no-default-persona");
    args.as_object_mut().unwrap().remove("persona");
    let result = run(&f.store, &relay, &checks, args).await;
    assert!(matches!(result, HireReply::Refused { code, .. } if code == "persona_not_ready"));
    assert!(relay.calls.lock().unwrap().is_empty());
    assert!(f
        .store
        .hire_request("no-default-persona")
        .unwrap()
        .is_none());
}

#[tokio::test(start_paused = true)]
async fn step_b_pending_keeps_the_claim_and_known_identity() {
    for (effect, known) in [(Effect::LoseReply, false), (Effect::DelayReplica, true)] {
        let f = Fixture::new(false);
        let relay = f.relay(effect);
        let checks = f.checks(PersonaEffect::Activate);
        let call = head("retry-b");
        let id = known.then(|| "agent_00000002".into());
        let failed = HireReply::failed(HireStep::B, "identity_pending", id.clone());
        assert_eq!(run(&f.store, &relay, &checks, call.clone()).await, failed);
        let row = f.store.hire_request("retry-b").unwrap().unwrap();
        assert_eq!(row.last_completed_step, Some(HireStep::A));
        assert_eq!(row.agent_id, id);
        assert_eq!(row.reply, Some(failed));
        assert_eq!(
            run(&f.store, &relay, &checks, head("racer")).await,
            // Its id is named only once this computer's list has the new Fonso.
            place_unfinished((!known).then_some("agent_00000002"))
        );
        if known {
            relay.apply_snapshot();
        }
        assert!(matches!(
            run(&f.store, &relay, &checks, call).await,
            HireReply::Started { .. }
        ));
        assert_eq!(relay.calls.lock().unwrap().len(), if known { 1 } else { 2 });
        assert_eq!(relay.identities.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn step_b_freeze_store_error_is_resumable_and_upstream_refusal_is_terminal() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Refuse);
    let checks = f.checks(PersonaEffect::Activate);
    let sql = rusqlite::Connection::open(f.dir.join("store.db")).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_hire_intent BEFORE INSERT ON agent_identity_relay
        BEGIN SELECT RAISE(FAIL, 'injected freeze error'); END;",
    )
    .unwrap();
    let call = head("store-error-b");
    assert_eq!(
        run(&f.store, &relay, &checks, call.clone()).await,
        HireReply::failed(HireStep::B, "identity_pending", None)
    );
    assert_eq!(
        run(&f.store, &relay, &checks, head("contender")).await,
        place_unfinished(None)
    );
    assert!(relay.calls.lock().unwrap().is_empty());
    sql.execute_batch("DROP TRIGGER reject_hire_intent;")
        .unwrap();
    let first = run(&f.store, &relay, &checks, call.clone()).await;
    assert_eq!(
        json!(first),
        json!({"state":"refused","code":"identity_refused","detail":"name_taken"})
    );
    assert_eq!(run(&f.store, &relay, &checks, call).await, first);
    assert_eq!(relay.calls.lock().unwrap().len(), 1);
    assert!(matches!(
        run(&f.store, &relay, &checks, head("now-free")).await,
        HireReply::Started { .. }
    ));
    let cross_op = RegistryOpError::new("request_key_reused_across_ops", "test");
    assert_eq!(
        terminal_create_refusal(&cross_op, false),
        Some(HireReply::refused("identity_key_conflict"))
    );
}

#[tokio::test]
async fn a_failed_persona_checkpoint_resumes_without_creating_again() {
    let f = Fixture::new(true);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let call = params(
        "retry-persona",
        json!({"project_id":PROJECT,"hire":true}),
        "claude-code",
    );
    let sql = rusqlite::Connection::open(f.dir.join("store.db")).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER reject_hire_configuration BEFORE INSERT ON agent_configuration
        BEGIN SELECT RAISE(FAIL, 'injected configuration error'); END;",
    )
    .unwrap();
    let first = run(&f.store, &relay, &checks, call.clone()).await;
    let row = f.store.hire_request("retry-persona").unwrap().unwrap();
    assert_eq!(row.last_completed_step, Some(HireStep::B));
    assert_eq!(row.supervisor_agent_id.as_deref(), Some(SUPERVISOR));
    let agent_id = row.agent_id.unwrap();
    assert_eq!(
        first,
        HireReply::failed(
            HireStep::C,
            "hire_catalog_activation_pending",
            Some(agent_id.clone())
        )
    );
    sql.execute_batch("DROP TRIGGER reject_hire_configuration")
        .unwrap();
    assert_eq!(
        run(&f.store, &relay, &checks, call).await,
        HireReply::Started {
            agent_id: agent_id.clone()
        }
    );
    let metadata = f.store.agent_hire_metadata(&agent_id).unwrap();
    assert_eq!(metadata.supervisor_agent_id.as_deref(), Some(SUPERVISOR));
    assert_eq!(metadata.purpose.as_deref(), Some("Desk help"));
    let calls = relay.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["supervisor_agent_id"], SUPERVISOR);
    assert_eq!(calls[0]["role"], "hiree");
}

#[tokio::test]
async fn configuration_titles_are_ignored_in_agent_hire_and_key_replay() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let clean = json!([{"kind":"capability","id":"shell.exec/v1","checked":false}]);

    let mut first = head("title-replay");
    first["configuration"] = clean.clone();
    let started = run(&f.store, &relay, &checks, first).await;
    assert!(matches!(started, HireReply::Started { .. }), "{started:?}");
    let stored = f
        .store
        .hire_request("title-replay")
        .unwrap()
        .unwrap()
        .params;
    assert_eq!(stored["configuration"], clean);
    let frozen = f
        .store
        .frozen_hire_configuration("title-replay")
        .unwrap()
        .unwrap();
    assert_eq!(frozen.changes.len(), 1);

    // A card read includes titles; sending it back under the same key must replay
    // the stored request whatever the titles say.
    for title in ["Shell commands", "Another name", ""] {
        let mut retry = head("title-replay");
        retry["configuration"] =
            json!([{"kind":"capability","id":"shell.exec/v1","checked":false,"title":title}]);
        assert_eq!(run(&f.store, &relay, &checks, retry).await, started);
    }
    assert_eq!(
        f.store
            .hire_request("title-replay")
            .unwrap()
            .unwrap()
            .params,
        stored
    );
    assert_eq!(relay.calls.lock().unwrap().len(), 1);

    // A real change to the configuration under the same key still conflicts.
    let mut different = head("title-replay");
    different["configuration"] =
        json!([{"kind":"capability","id":"shell.exec/v1","checked":true,"title":"Shell commands"}]);
    assert_eq!(
        run(&f.store, &relay, &checks, different).await,
        HireReply::refused("request_key_conflict")
    );

    // The app's locked path goes straight to run_hire_locked; on the stored key
    // it replays the original result without a second create.
    let lock = try_lock_hire_request("title-replay").unwrap();
    let mut locked_retry = head("title-replay");
    locked_retry["configuration"] = json!([{"kind":"capability","id":"shell.exec/v1","checked":false,"title":"Shell commands"}]);
    let locked_reply = lock
        .run_operator(
            &f.store,
            &relay,
            &checks,
            "operator:test",
            locked_retry,
            |row| settle(&f.store, row),
        )
        .await;
    assert_eq!(locked_reply, started);
    assert_eq!(relay.calls.lock().unwrap().len(), 1);

    // A first call that already carries titles is accepted, stores clean params
    // and applies the same initial configuration as an untitled call. Use fresh
    // projects because each project holds one first Fonso.
    for locked in [false, true] {
        let f2 = Fixture::new(false);
        let relay2 = f2.relay(Effect::Commit);
        let checks2 = f2.checks(PersonaEffect::Activate);
        let mut titled = head("title-first");
        titled["configuration"] = json!([{"kind":"capability","id":"shell.exec/v1","checked":false,"title":"Shell commands"}]);
        let second = if locked {
            let lock = try_lock_hire_request("title-first").unwrap();
            lock.run_operator(
                &f2.store,
                &relay2,
                &checks2,
                "operator:test",
                titled,
                |row| settle(&f2.store, row),
            )
            .await
        } else {
            run(&f2.store, &relay2, &checks2, titled).await
        };
        assert!(matches!(second, HireReply::Started { .. }), "{second:?}");
        let second_request = f2.store.hire_request("title-first").unwrap().unwrap();
        assert_eq!(second_request.params["configuration"], clean);
        let frozen_second = f2
            .store
            .frozen_hire_configuration("title-first")
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(&frozen_second.changes).unwrap(),
            serde_json::to_value(&frozen.changes).unwrap()
        );
        let agent_id = match second {
            HireReply::Started { agent_id } => agent_id,
            _ => unreachable!(),
        };
        let config = f2.store.agent_configuration(&agent_id).unwrap().unwrap();
        assert!(config
            .items
            .iter()
            .any(|item| item.item_id == "shell.exec/v1" && !item.checked));
    }
}

#[tokio::test]
async fn request_key_stays_locked_through_the_continuation() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let call = head("same-key");
    let entered = Semaphore::new(0);
    let proceed = Semaphore::new(0);
    let first = run_operator(
        &f.store,
        &relay,
        &checks,
        Some("operator:test"),
        call.clone(),
        |row| async {
            entered.add_permits(1);
            proceed.acquire().await.unwrap().forget();
            settle(&f.store, row).await
        },
    );
    let concurrent = async {
        entered.acquire().await.unwrap().forget();
        let same_call = run_operator(
            &f.store,
            &relay,
            &checks,
            Some("operator:test"),
            call,
            |_| async { panic!("same key must see the stored reply") },
        );
        tokio::pin!(same_call);
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                same_call.as_mut().poll(cx).is_pending()
            ))
            .await
        );
        proceed.add_permits(1);
        same_call.await
    };
    let (a, b) = tokio::join!(first, concurrent);
    assert_eq!(a, b);
    assert_eq!(relay.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_persons_hire_gives_a_running_installation_time_to_finish() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let mut hire = params(
        "first-hire",
        json!({"role":"workspace_head","workspace_id":WORKSPACE}),
        "opencode2",
    );
    hire["persona"] = json!({"package": DEFAULT_HEAD_PERSONA});
    let HireReply::Refused { code, .. } = run(&f.store, &relay, &checks, hire).await else {
        panic!("the install list is still loading");
    };
    assert_eq!(code, "catalog_read_pending");
    assert_eq!(
        *checks.install_waits.lock().unwrap(),
        [std::time::Duration::from_secs(30)]
    );
}

/// The approval runner takes up unfinished hires one after the other, and every
/// approval waits until it is done with them.
#[tokio::test]
async fn an_unfinished_hire_taken_up_again_waits_only_briefly_for_the_install_list() {
    let f = Fixture::new(false);
    let relay = f.relay(Effect::Commit);
    let checks = f.checks(PersonaEffect::Activate);
    let mut hire = params(
        "unfinished-hire",
        json!({"role":"workspace_head","workspace_id":WORKSPACE}),
        "opencode2",
    );
    hire["persona"] = json!({"package": DEFAULT_HEAD_PERSONA});
    let reply = try_lock_hire_request("unfinished-hire")
        .unwrap()
        .run_operator(&f.store, &relay, &checks, "system", hire, |row| {
            settle(&f.store, row)
        })
        .await;
    let HireReply::Refused { code, .. } = reply else {
        panic!("the install list is still loading");
    };
    // The same step as in the person's own call, with a shorter wait.
    assert_eq!(code, "catalog_read_pending");
    assert_eq!(
        *checks.install_waits.lock().unwrap(),
        [std::time::Duration::from_secs(4)]
    );
}

/// A hire that was cut off before its create request left no Fonso that the person could
/// retire to get the project's place back.
#[tokio::test]
async fn a_day_old_hire_that_never_asked_for_its_fonso_gives_its_place_back() {
    for asked in [false, true] {
        let f = Fixture::new(false);
        let relay = f.relay(if asked {
            Effect::LoseReply
        } else {
            Effect::Commit
        });
        let checks = f.checks(PersonaEffect::Activate);
        let sql = rusqlite::Connection::open(f.dir.join("store.db")).unwrap();
        if !asked {
            sql.execute_batch(
                "CREATE TRIGGER cut_before_create BEFORE INSERT ON agent_identity_relay
                 BEGIN SELECT RAISE(FAIL, 'injected cut'); END;",
            )
            .unwrap();
        }
        assert_eq!(
            run(&f.store, &relay, &checks, head("old")).await,
            HireReply::failed(HireStep::B, "identity_pending", None)
        );
        sql.execute_batch("DROP TRIGGER IF EXISTS cut_before_create;")
            .unwrap();
        let taken = place_unfinished(asked.then_some("agent_00000002"));
        assert_eq!(
            run(&f.store, &relay, &checks, head("same-day")).await,
            taken
        );

        sql.execute(
            "UPDATE hire_requests SET updated_at_ms=updated_at_ms-25*60*60*1000
             WHERE request_key='old'",
            [],
        )
        .unwrap();
        let next = run(&f.store, &relay, &checks, head("next-day")).await;
        if asked {
            assert_eq!(next, taken, "its Fonso may exist");
            continue;
        }
        assert!(matches!(next, HireReply::Started { .. }), "{next:?}");
        let given_up = HireReply::refused("hire_abandoned");
        let old = f.store.hire_request("old").unwrap().unwrap();
        assert_eq!(old.reply, Some(given_up.clone()));
        // The request that was on its way all the time creates nothing either.
        let late = agent_identity_relay::new_intent(
            OP_CREATE,
            json!({"name":"Ada"}),
            Some("hire:old".into()),
        );
        assert!(f
            .store
            .freeze_agent_identity_relay(&late, None, None, None, now_ms())
            .is_err());
        assert_eq!(run(&f.store, &relay, &checks, head("old")).await, given_up);
        assert_eq!(relay.identities.lock().unwrap().len(), 1);
    }
}
