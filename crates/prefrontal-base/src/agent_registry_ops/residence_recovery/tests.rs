use super::*;
use crate::agent_registry_ops::{tests::fresh_store, RegistryResidenceEnvironment};
use crate::machine_binding::MachineBindingRegistry;
use crate::residence::{FileQuarantineSidecar, ResidenceError, StaticResidenceDrivers};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, NewResidenceFlip, ResidenceHarness, ResidenceState,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const START: i64 = 10;

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    bindings: MachineBindingRegistry,
    agent_id: String,
    source: AgentResidence,
    destination: AgentResidence,
    scratch: prefrontal_test_support::ScratchDir,
}

impl Fixture {
    fn prepared() -> Self {
        let store = Arc::new(fresh_store());
        let bindings = MachineBindingRegistry::new(Arc::clone(&store), "test-local");
        let source = AgentResidence {
            machine_id: bindings.ensure_local().unwrap().machine_id,
            harness: ResidenceHarness::ClaudeCode,
            address_json: r#"{"project_root":"/project","session":"source"}"#.to_owned(),
            epoch: 0,
            state: ResidenceState::Live,
        };
        let agent_id = store
            .create_agent_row(&CreateAgentRow {
                name: "Residence Recovery".into(),
                tag: "head".into(),
                role: AgentRole::Head,
                project_id: Some("project-recovery".into()),
                workspace_id: None,
                persona_ref: None,
                residence: source.clone(),
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let destination = AgentResidence {
            address_json: r#"{"project_root":"/project","session":"destination"}"#.to_owned(),
            ..source.clone()
        };
        store
            .begin_residence_flip(&NewResidenceFlip {
                agent_id: agent_id.clone(),
                flip_id: "flip".into(),
                canonical_input_hash: "b".repeat(64),
                expected_residence_epoch: source.epoch,
                expected_machine_id: Some(source.machine_id.clone()),
                expected_harness: Some(source.harness),
                destination: destination.clone(),
                mode: "forced".into(),
                started_at_ms: START,
            })
            .unwrap();
        Self {
            store,
            bindings,
            agent_id,
            source,
            destination,
            scratch: prefrontal_test_support::ScratchDir::new("residence-recovery"),
        }
    }

    fn environment(&self) -> RegistryResidenceEnvironment {
        RegistryResidenceEnvironment::new(
            self.bindings.clone(),
            Arc::new(StaticResidenceDrivers::new()),
            Arc::new(FileQuarantineSidecar::new(
                self.scratch.path().to_path_buf(),
            )),
        )
    }

    fn flip(&self) -> ResidenceFlipRow {
        self.store
            .get_residence_flip(&self.agent_id, "flip")
            .unwrap()
            .unwrap()
    }

    fn residence(&self) -> AgentResidence {
        self.store
            .get_agent_row(&self.agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
    }

    fn record_unreachable(&self, updated_at_ms: i64) {
        self.store
            .record_residence_flip_refusal(
                &self.agent_id,
                "flip",
                "health_unreachable",
                r#"{"code":"health_unreachable","message":"unreachable","operation":"source_active_run"}"#,
                updated_at_ms,
            )
            .unwrap();
    }
}

#[test]
fn unreachable_prepared_flip_ends_at_its_deadline_without_another_probe() {
    let fixture = Fixture::prepared();
    let deadline = START + PREPARED_DEADLINE_MS;
    fixture.record_unreachable(deadline - 2);
    assert_eq!(fixture.residence().state, ResidenceState::ForcedFlipPending);
    let no_environment = || -> Option<Box<RegistryResidenceEnvironment>> {
        panic!("a backed-off or expired flip must not acquire an environment")
    };
    assert_eq!(
        recover_at(&fixture.store, no_environment, deadline - 1).unwrap(),
        0
    );
    assert_eq!(fixture.flip().phase, "prepared");
    assert_eq!(
        recover_at(&fixture.store, no_environment, deadline).unwrap(),
        1
    );
    let ended = fixture.flip();
    assert_eq!(ended.phase, "failed");
    assert_eq!(ended.terminal_status.as_deref(), Some(DEADLINE_STATUS));
    assert_eq!(
        ended.last_refusal_code.as_deref(),
        Some("health_unreachable")
    );
    assert_eq!(fixture.residence(), fixture.source);
    assert!(!fixture
        .store
        .agent_has_nonterminal_flip(&fixture.agent_id)
        .unwrap());
    assert_eq!(
        recover_at(&fixture.store, no_environment, deadline + 1).unwrap(),
        0
    );
}

#[test]
fn prepared_source_probe_backs_off_from_thirty_seconds_to_two_minutes() {
    for (age, delay) in [
        (0, 30_000),
        (30_000, 60_000),
        (90_000, 120_000),
        (300_000, 120_000),
    ] {
        let fixture = Fixture::prepared();
        let updated_at = START + age;
        fixture.record_unreachable(updated_at);
        let probes = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&probes);
        let environment =
            fixture
                .environment()
                .with_runner_source_probe(Arc::new(move |_, _, _| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Err(ResidenceError::health_unreachable("runner_unreachable"))
                }));
        let build = || Some(Box::new(environment.clone()));
        assert_eq!(
            recover_at(&fixture.store, build, updated_at + delay - 1).unwrap(),
            0
        );
        assert_eq!(probes.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.flip().updated_at_ms, updated_at);
        assert_eq!(
            recover_at(&fixture.store, build, updated_at + delay).unwrap(),
            0
        );
        assert_eq!(probes.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.flip().phase, "prepared");
    }
}

#[test]
fn reachable_local_runner_source_completes_the_flip() {
    let fixture = Fixture::prepared();
    let source = fixture.source.clone();
    let agent_id = fixture.agent_id.clone();
    let environment =
        fixture
            .environment()
            .with_runner_source_probe(Arc::new(move |agent, residence, _| {
                assert_eq!(agent, agent_id);
                assert_eq!(*residence, source);
                Ok(None)
            }));
    assert_eq!(
        recover_at(&fixture.store, || Some(Box::new(environment)), START).unwrap(),
        1
    );
    assert_eq!(fixture.flip().phase, "completed");
    assert_eq!(
        fixture.residence(),
        AgentResidence {
            epoch: 1,
            ..fixture.destination
        }
    );
}

#[test]
fn stale_prepared_recovery_does_not_restore_a_flip_that_has_advanced() {
    let fixture = Fixture::prepared();
    let prepared = fixture.flip();
    fixture
        .store
        .advance_residence_flip(
            &fixture.agent_id,
            "flip",
            "prepared",
            "source_drained",
            START + 1,
        )
        .unwrap();
    let unchanged = expire_prepared(&fixture.store, &prepared, START + PREPARED_DEADLINE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.phase, "source_drained");
    assert_eq!(fixture.residence().state, ResidenceState::ForcedFlipPending);
}
