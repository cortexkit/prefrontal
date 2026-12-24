use super::*;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;

struct Fixture {
    scratch: ScratchDir,
    store: AlfonsoCoreStore,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let scratch = ScratchDir::new(&format!("prefrontal-host-scope-{label}"));
        let store = open_migrated_for_tests(&dev_descriptor(
            "host-scope-test",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        Self { scratch, store }
    }

    fn head(&self, harness: ResidenceHarness, session: &str) -> String {
        let machine = self.store.ensure_local_machine_binding().unwrap();
        let address = match harness {
            ResidenceHarness::Pi => json!({
                "v":1, "route":"runner", "session":session,
                "registration_id":"runner:thalamus-harness:ses_head", "project_root":self.scratch.path(),
                "project_id":"pj-host-scope", "connection_epoch":1, "generation":0
            }),
            _ => json!({"version":1, "server":"local", "session":session}),
        };
        let agent = self
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Head".into(),
                tag: "head".into(),
                role: AgentRole::Head,
                project_id: Some("pj-host-scope".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness,
                    address_json: address.to_string(),
                    epoch: 91,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        agent.agent_id
    }

    fn adopt_pi_head(&self, session: &str) {
        let agent = self
            .store
            .find_live_agent_id_by_residence_session("pi", session)
            .unwrap()
            .unwrap();
        self.store.register_head_session_scope(&agent, 11).unwrap();
        let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: agent.clone(),
            runner_module: "thalamus-harness".into(),
            harness: "pi".into(),
            native_session: session.into(),
            project_root: self.scratch.path().to_string_lossy().into_owned(),
            model: json!({"provider":"test","model":"test"}),
            plan: json!({"items":[]}),
            plan_identity: "scope-test-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        self.store.record_runner_head_plan(&binding, 11).unwrap();
        assert!(self
            .store
            .mark_runner_head_host_started(&agent, "scope-test-plan", 12)
            .unwrap());
        assert!(self
            .store
            .mark_runner_head_adopted(&agent, "scope-test-plan", 13)
            .unwrap());
    }

    fn worker(&self, harness: &str, session: &str) {
        self.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: session.into(),
                    parent_session_id: Some("ses_head".into()),
                    substrate: Some(harness.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                12,
            )
            .unwrap();
        let version = self.store.get_task(session).unwrap().unwrap().row_version;
        self.store
            .set_task_session(session, session, version, 13)
            .unwrap();
    }
}

#[test]
fn scope_registration_validation_is_read_only_and_proof_free() {
    let fixture = Fixture::new("register-validation");
    let agent = fixture.head(ResidenceHarness::Pi, "ses_head");
    fixture.adopt_pi_head("ses_head");
    let before = fixture
        .store
        .session_scope_for_agent(&agent)
        .unwrap()
        .unwrap();
    let runner = Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    for support in [None, Some("v1")] {
        let mut params = json!({"harness":"pi","session":"ses_head"});
        if let Some(support) = support {
            params["bind_proof"] = json!(support);
        }
        let registration = validate_register(
            &fixture.store,
            params,
            Some(("pi", "ses_head", Some(&runner))),
        )
        .unwrap();
        assert_eq!(registration.scope_ref, before.scope_ref);
        assert_eq!(registration.scope_epoch, before.scope_epoch);
        assert_eq!(registration.support.is_some(), support.is_some());
    }
    assert_eq!(
        fixture
            .store
            .session_scope_for_agent(&agent)
            .unwrap()
            .unwrap(),
        before
    );
    assert_eq!(
        fixture
            .store
            .head_scope_bind_proof_sha256(&before.scope_ref, before.scope_epoch)
            .unwrap(),
        None
    );
}

#[test]
fn scope_register_refuses_other_sessions_workers_and_invalid_versions() {
    let fixture = Fixture::new("register-caller");
    fixture.worker("opencode", "worker");
    for (params, caller, code) in [
        (
            json!({"harness":"opencode","session":"other","bind_proof":"v1"}),
            Some(("opencode", "ses_head", Some(&Principal::Direct))),
            "scope_register_not_permitted",
        ),
        (
            json!({"harness":"opencode","session":"worker","bind_proof":"v1"}),
            Some(("opencode", "worker", Some(&Principal::Direct))),
            "scope_register_not_permitted",
        ),
        (
            json!({"harness":"opencode","session":"ses_head","bind_proof":"not-a-version"}),
            Some(("opencode", "ses_head", Some(&Principal::Direct))),
            "invalid_request",
        ),
    ] {
        assert_eq!(
            validate_register(&fixture.store, params, caller)
                .unwrap_err()
                .code,
            code
        );
    }
}

#[test]
fn runner_head_scope_registration_requires_its_attested_runner() {
    let fixture = Fixture::new("register-runner");
    let agent = fixture.head(ResidenceHarness::Pi, "ses_head");
    fixture.adopt_pi_head("ses_head");
    let before = fixture
        .store
        .session_scope_for_agent(&agent)
        .unwrap()
        .unwrap();
    let register = |principal: &Principal| {
        validate_register(
            &fixture.store,
            json!({"harness":"pi","session":"ses_head","bind_proof":"v1"}),
            Some(("pi", "ses_head", Some(principal))),
        )
    };
    for principal in [
        Principal::Direct,
        Principal::Unverified,
        Principal::Reserved {
            module_id: "other-runner".into(),
        },
    ] {
        assert_eq!(
            register(&principal).unwrap_err().code,
            "scope_register_not_permitted"
        );
    }
    let runner = Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    let registration = register(&runner).unwrap();
    assert_eq!(registration.scope_ref, before.scope_ref);
    assert_eq!(registration.scope_epoch, before.scope_epoch);
    assert!(
        matches!(&registration.authority, HeadRegistrationAuthority::Runner(module) if module == "thalamus-harness")
    );
    assert_eq!(
        fixture
            .store
            .session_scope_for_agent(&agent)
            .unwrap()
            .unwrap(),
        before
    );
    assert!(fixture
        .store
        .pending_head_scope_registration(&before.scope_ref)
        .unwrap()
        .is_none());
    assert!(fixture
        .store
        .stage_host_head_scope_registration(
            &before,
            before.scope_epoch + 1,
            None,
            Some(&registration.authority),
        )
        .unwrap());
}

#[test]
fn unbound_opencode_head_scope_registration_refuses_unattested_routes() {
    let fixture = Fixture::new("register-unbound");
    let agent = fixture.head(ResidenceHarness::OpenCode, "ses_head");
    fixture
        .store
        .register_head_session_scope(&agent, 2)
        .unwrap();
    let reserved = Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    for caller in [
        Some(("opencode", "ses_head", Some(&Principal::Direct))),
        Some(("opencode", "ses_head", Some(&reserved))),
        Some(("opencode", "ses_head", Some(&Principal::Unverified))),
        Some(("opencode", "ses_head", None)),
        Some((
            "alfonso",
            prefrontal_core::MODULE_ID,
            Some(&Principal::Direct),
        )),
        Some(("fed-phone:test", "ses_head", Some(&Principal::Direct))),
        None,
    ] {
        assert_eq!(
            validate_register(
                &fixture.store,
                json!({"harness":"opencode","session":"ses_head"}),
                caller
            )
            .unwrap_err()
            .code,
            "scope_register_not_permitted"
        );
    }
}
