use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::harness::{
    CreateHarnessInstanceInput, HarnessAdapterClass, HarnessFailureOutcome, HarnessFailurePhase,
    HarnessInstanceWriteOutcome, HarnessLifecycleStore, HarnessLifecycleStoreError,
    HarnessOwnership, HarnessRecoveryOutcome, HarnessSessionScope, LifecycleHarness,
    LifecycleOperationKind, MarkHarnessHealthyInput, ObservedHarnessState, ProcessIdentity,
    RecordHarnessFailureInput, RecordHarnessProbeMissInput, RecordPortIntentInput,
    RecordProcessIdentityInput, RecordRecoveryObservationInput, RecordStdioSpawnIntentInput,
    RecordStopIntentInput, RecordStoppedInput, RecoveryObservation, BIND_CONFLICT_RETRY_LIMIT,
    HEALTH_PROBE_MISS_THRESHOLD,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use rusqlite::{params, Connection};

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

struct TestDb {
    directory: PathBuf,
    database: PathBuf,
    store: Option<AlfonsoCoreStore>,
}

impl TestDb {
    fn new(label: &str) -> Self {
        let serial = NEXT_DB.fetch_add(1, Ordering::Relaxed);
        let directory = prefrontal_core_store::scratch_root().join(format!(
            "harness-lifecycle-store-{label}-{}-{serial}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let database = directory.join("store.sqlite");
        let store = open_store(&database);
        Self {
            directory,
            database,
            store: Some(store),
        }
    }

    fn store(&self) -> &AlfonsoCoreStore {
        self.store.as_ref().expect("test store must be open")
    }

    fn reopen(&mut self) {
        drop(self.store.take());
        self.store = Some(open_store(&self.database));
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        drop(self.store.take());
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn open_store(database: &Path) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "harness-lifecycle-store-test",
        database.to_string_lossy().to_string(),
    ))
    .unwrap()
}

fn create_input(id: &str) -> CreateHarnessInstanceInput {
    CreateHarnessInstanceInput {
        instance_id: id.to_string(),
        harness: LifecycleHarness::Opencode,
        adapter_class: prefrontal_core::harness::HarnessAdapterClass::TcpServer,
        ownership: HarnessOwnership::Owned,
        machine_id: "machine-a".to_string(),
        work_directory: "/tmp/harness-worker".to_string(),
        session_scope: None,
        cooldown_key: Some("route:opencode:machine-a".to_string()),
        created_at_ms: 1_000,
    }
}

fn identity(port: u16, pid: u32, at_ms: i64) -> ProcessIdentity {
    ProcessIdentity {
        endpoint_host: Some("127.0.0.1".to_string()),
        endpoint_port: Some(port),
        pid,
        spawn_time_ms: at_ms - 1,
        cmdline_digest: vec![0x9a, 0x7c, 0x11],
        persisted_at_ms: at_ms,
    }
}

#[test]
fn v1_owned_opencode_policy_allows_only_one_running_worker_per_machine() {
    let db = TestDb::new("single-opencode-worker");
    db.store()
        .create_harness_instance(&create_input("opencode-a"))
        .unwrap();
    db.store()
        .create_harness_instance(&create_input("opencode-b"))
        .unwrap();
    db.store()
        .record_port_intent(&RecordPortIntentInput {
            instance_id: "opencode-a".to_string(),
            expected_generation: 0,
            operation_id: "spawn-a".to_string(),
            operation_kind: LifecycleOperationKind::Spawn,
            port: 41_100,
            recorded_at_ms: 1_001,
        })
        .unwrap();
    let duplicate = db
        .store()
        .record_port_intent(&RecordPortIntentInput {
            instance_id: "opencode-b".to_string(),
            expected_generation: 0,
            operation_id: "spawn-b".to_string(),
            operation_kind: LifecycleOperationKind::Spawn,
            port: 41_101,
            recorded_at_ms: 1_002,
        })
        .unwrap_err();
    assert!(
        matches!(duplicate, HarnessLifecycleStoreError::Storage(_)),
        "the durable machine policy must reject a second worker before it can spawn: {duplicate:?}"
    );
    db.store()
        .record_stop_intent(&RecordStopIntentInput {
            instance_id: "opencode-a".to_string(),
            expected_generation: 1,
            operation_id: "stop-a".to_string(),
            recorded_at_ms: 1_003,
        })
        .unwrap();
    let while_stopping = db
        .store()
        .record_port_intent(&RecordPortIntentInput {
            instance_id: "opencode-b".to_string(),
            expected_generation: 0,
            operation_id: "spawn-b".to_string(),
            operation_kind: LifecycleOperationKind::Spawn,
            port: 41_101,
            recorded_at_ms: 1_004,
        })
        .unwrap_err();
    assert!(
        matches!(while_stopping, HarnessLifecycleStoreError::Storage(_)),
        "a graceful stop retains the worker claim until the process is observed stopped: {while_stopping:?}"
    );
}

fn spawn_intent(
    id: &str,
    generation: u64,
    operation_id: &str,
    port: u16,
    at_ms: i64,
) -> RecordPortIntentInput {
    RecordPortIntentInput {
        instance_id: id.to_string(),
        expected_generation: generation,
        operation_id: operation_id.to_string(),
        operation_kind: if generation == 0 {
            LifecycleOperationKind::Spawn
        } else {
            LifecycleOperationKind::Restart
        },
        port,
        recorded_at_ms: at_ms,
    }
}

fn stdio_spawn_intent(
    id: &str,
    generation: u64,
    operation_id: &str,
    at_ms: i64,
) -> RecordStdioSpawnIntentInput {
    RecordStdioSpawnIntentInput {
        instance_id: id.to_string(),
        expected_generation: generation,
        operation_id: operation_id.to_string(),
        operation_kind: if generation == 0 {
            LifecycleOperationKind::Spawn
        } else {
            LifecycleOperationKind::Restart
        },
        recorded_at_ms: at_ms,
    }
}

#[test]
fn port_intent_crash_recovery_adopts_without_duplicate_spawn_and_gates_traffic() {
    let mut db = TestDb::new("intent-recovery");
    let id = "hi_opencode_machine_a";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();

    let intent = spawn_intent(id, 0, "op-spawn-1", 41_231, 1_010);
    let recorded = db.store().record_port_intent(&intent).unwrap();
    assert!(matches!(recorded, HarnessInstanceWriteOutcome::Applied(_)));
    assert_eq!(
        recorded.record().observed_state,
        ObservedHarnessState::PortIntent
    );
    assert!(recorded.record().process_identity.is_none());
    assert!(db
        .store()
        .list_ready_owned_harness_instances("machine-a", LifecycleHarness::Opencode)
        .unwrap()
        .is_empty());

    // Simulate a core crash after the before-spawn write. Boot has no in-memory
    // executor state, so it must seed reconciliation from this durable intent.
    db.reopen();
    let recovery = db
        .store()
        .list_owned_harness_instances_for_recovery()
        .unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].observed_state, ObservedHarnessState::PortIntent);
    assert_eq!(
        recovery[0].operation.as_ref().unwrap().operation_id,
        "op-spawn-1"
    );

    // Replaying the same intent is idempotent and records no permission for a
    // duplicate spawn. A different operation remains a typed refusal until the
    // old intent converges to an observed process or absence.
    assert!(matches!(
        db.store().record_port_intent(&intent).unwrap(),
        HarnessInstanceWriteOutcome::Existing(_)
    ));
    let refusal = db
        .store()
        .record_port_intent(&spawn_intent(id, 1, "op-spawn-duplicate", 41_232, 1_011))
        .unwrap_err();
    assert!(
        matches!(
            refusal,
            HarnessLifecycleStoreError::InvalidTransition { .. }
        ),
        "{refusal:?}"
    );

    let adopted = db
        .store()
        .record_recovery_observation(&RecordRecoveryObservationInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "op-spawn-1".to_string(),
            observation: RecoveryObservation::Adopted {
                identity: identity(41_231, 41_001, 1_020),
            },
            observed_at_ms: 1_020,
        })
        .unwrap();
    assert!(matches!(&adopted, HarnessRecoveryOutcome::Adopted(_)));
    assert_eq!(
        adopted.record().observed_state,
        ObservedHarnessState::IdentityPersisted
    );
    assert!(db
        .store()
        .list_ready_owned_harness_instances("machine-a", LifecycleHarness::Opencode)
        .unwrap()
        .is_empty());

    db.reopen();
    let healthy = db
        .store()
        .mark_harness_healthy(&MarkHarnessHealthyInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "op-spawn-1".to_string(),
            observed_at_ms: 1_030,
        })
        .unwrap();
    assert_eq!(healthy.record().observed_state, ObservedHarnessState::Ready);
    let discoverable = db
        .store()
        .list_ready_owned_harness_instances("machine-a", LifecycleHarness::Opencode)
        .unwrap();
    assert_eq!(discoverable.len(), 1);
    assert_eq!(
        discoverable[0]
            .process_identity
            .as_ref()
            .unwrap()
            .endpoint_port,
        Some(41_231)
    );

    // Stop is also intent-then-observe. Each post-intent restart sees the exact
    // operation and cannot infer a different process identity from a PID alone.
    db.reopen();
    let after_ready_restart = db.store().harness_instance(id).unwrap().unwrap();
    assert_eq!(
        after_ready_restart.observed_state,
        ObservedHarnessState::Ready
    );
    let stopping = db
        .store()
        .record_stop_intent(&RecordStopIntentInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "op-stop-1".to_string(),
            recorded_at_ms: 1_040,
        })
        .unwrap();
    assert_eq!(
        stopping.record().observed_state,
        ObservedHarnessState::Stopping
    );
    db.reopen();
    let stopped = db
        .store()
        .record_stopped(&RecordStoppedInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "op-stop-1".to_string(),
            observed_at_ms: 1_050,
        })
        .unwrap();
    assert_eq!(
        stopped.record().observed_state,
        ObservedHarnessState::Stopped
    );
    assert!(stopped.record().process_identity.is_none());
}

#[test]
fn a_terminal_failure_gives_up_on_its_first_occurrence() {
    let db = TestDb::new("terminal-failure");
    let id = "hi_pi_missing_executable";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();
    db.store()
        .record_port_intent(&spawn_intent(id, 0, "op-spawn-1", 42_011, 3_000))
        .unwrap();
    let outcome = db
        .store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "op-spawn-1".to_string(),
            phase: HarnessFailurePhase::Spawn,
            detail: "spawn pi: No such file or directory (os error 2)".to_string(),
            observed_at_ms: 3_010,
            terminal: true,
        })
        .unwrap();
    assert!(matches!(outcome, HarnessFailureOutcome::GaveUp(_)));
    assert_eq!(
        outcome.record().observed_state,
        ObservedHarnessState::GiveUp
    );
    assert_eq!(outcome.record().restart_ledger.same_signature_failures, 1);
}

#[test]
fn same_signature_failures_give_up_with_harness_backoff_and_refusal_blocks_respawn() {
    let mut db = TestDb::new("failure-ledger");
    let id = "hi_opencode_failure";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();
    db.store()
        .record_port_intent(&spawn_intent(id, 0, "op-spawn-1", 42_001, 2_000))
        .unwrap();

    let first = db
        .store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "op-spawn-1".to_string(),
            phase: HarnessFailurePhase::Spawn,
            detail: "bind failed because host is busy".to_string(),
            observed_at_ms: 2_010,
            terminal: false,
        })
        .unwrap();
    assert!(matches!(first, HarnessFailureOutcome::RetryScheduled(_)));
    assert_eq!(first.record().restart_ledger.same_signature_failures, 1);
    db.reopen();

    db.store()
        .record_port_intent(&spawn_intent(id, 1, "op-restart-2", 42_002, 2_020))
        .unwrap();
    let gave_up = db
        .store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 2,
            operation_id: "op-restart-2".to_string(),
            phase: HarnessFailurePhase::Spawn,
            detail: "bind failed because host is busy".to_string(),
            observed_at_ms: 2_030,
            terminal: false,
        })
        .unwrap();
    assert!(matches!(gave_up, HarnessFailureOutcome::GaveUp(_)));
    assert_eq!(
        gave_up.record().observed_state,
        ObservedHarnessState::GiveUp
    );
    assert_eq!(gave_up.record().restart_ledger.same_signature_failures, 2);
    assert_eq!(
        gave_up.record().restart_ledger.cooldown_until_ms,
        Some(2_030 + 600_000)
    );
    db.reopen();

    let cooling = db
        .store()
        .record_port_intent(&spawn_intent(id, 2, "op-recovery-too-early", 42_003, 2_031))
        .unwrap_err();
    assert!(
        matches!(cooling, HarnessLifecycleStoreError::CoolingDown { .. }),
        "{cooling:?}"
    );
    let recovered = db
        .store()
        .record_port_intent(&spawn_intent(
            id,
            2,
            "op-recovery-probe",
            42_003,
            2_030 + 600_000,
        ))
        .unwrap();
    assert_eq!(recovered.record().generation, 3);
    db.reopen();

    // A failed adoption is durable, typed, and intentionally terminal for spawn
    // decisions: the record must be manually terminated or orphaned before any
    // executor can try another child.
    let refusal = db
        .store()
        .record_recovery_observation(&RecordRecoveryObservationInput {
            instance_id: id.to_string(),
            expected_generation: 3,
            operation_id: "op-recovery-probe".to_string(),
            observation: RecoveryObservation::Refused {
                reason: "cmdline digest does not match durable identity".to_string(),
            },
            observed_at_ms: 3_000,
        })
        .unwrap();
    assert!(matches!(&refusal, HarnessRecoveryOutcome::Refused(_)));
    assert_eq!(
        refusal.record().observed_state,
        ObservedHarnessState::Orphaned
    );
    db.reopen();
    let blocked = db
        .store()
        .record_port_intent(&spawn_intent(id, 3, "op-must-not-spawn", 42_004, 3_001))
        .unwrap_err();
    assert!(
        matches!(
            blocked,
            HarnessLifecycleStoreError::InvalidTransition { .. }
        ),
        "{blocked:?}"
    );
}

#[test]
fn first_healthy_recovery_probe_clears_lifecycle_and_route_cooldown_progressions() {
    let db = TestDb::new("healthy-recovery-probe");
    let id = "healthy-recovery-probe";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();
    let first = spawn_intent(id, 0, "spawn-1", 43_001, 10_000);
    db.store().record_port_intent(&first).unwrap();
    db.store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: first.operation_id,
            phase: HarnessFailurePhase::Spawn,
            detail: "same process failure".to_string(),
            observed_at_ms: 10_001,
            terminal: false,
        })
        .unwrap();
    let second = spawn_intent(id, 1, "restart-2", 43_002, 10_002);
    db.store().record_port_intent(&second).unwrap();
    let gave_up = db
        .store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 2,
            operation_id: second.operation_id,
            phase: HarnessFailurePhase::Spawn,
            detail: "same process failure".to_string(),
            observed_at_ms: 10_003,
            terminal: false,
        })
        .unwrap();
    let cooldown_until = gave_up
        .record()
        .restart_ledger
        .cooldown_until_ms
        .expect("second same signature starts cooldown immediately");

    let recovery = spawn_intent(id, 2, "recovery-probe", 43_003, cooldown_until);
    db.store().record_port_intent(&recovery).unwrap();
    db.store()
        .record_process_identity(&RecordProcessIdentityInput {
            instance_id: id.to_string(),
            expected_generation: 3,
            operation_id: recovery.operation_id.clone(),
            identity: identity(43_003, 90_003, cooldown_until + 1),
        })
        .unwrap();
    let healthy = db
        .store()
        .mark_harness_healthy(&MarkHarnessHealthyInput {
            instance_id: id.to_string(),
            expected_generation: 3,
            operation_id: recovery.operation_id,
            observed_at_ms: cooldown_until + 2,
        })
        .unwrap();
    assert_eq!(healthy.record().restart_ledger.same_signature_failures, 0);
    assert_eq!(healthy.record().restart_ledger.cooldown_level, 0);
    assert_eq!(healthy.record().restart_ledger.cooldown_until_ms, None);
}

#[test]
fn missed_probes_persist_across_reopen_and_dead_mark_on_the_third_miss() {
    let mut db = TestDb::new("durable-probe-misses");
    let ready = prepare_recovery_state(&db, ObservedHarnessState::Ready);
    for miss in 1..=HEALTH_PROBE_MISS_THRESHOLD {
        let at_ms = 20_000 + i64::from(miss);
        let result = db
            .store()
            .record_harness_probe_miss(&RecordHarnessProbeMissInput {
                instance_id: ready.id.clone(),
                expected_generation: ready.generation,
                operation_id: ready.operation_id.clone(),
                detail: format!("miss {miss}"),
                observed_at_ms: at_ms,
            })
            .unwrap();
        assert_eq!(
            result.record().restart_ledger.consecutive_probe_misses,
            miss
        );
        assert_eq!(result.record().restart_ledger.last_probe_at_ms, Some(at_ms));
        assert_eq!(
            result.record().observed_state,
            if miss == HEALTH_PROBE_MISS_THRESHOLD {
                ObservedHarnessState::Dead
            } else {
                ObservedHarnessState::Ready
            }
        );
        db.reopen();
    }
}

struct RecoveryCase {
    id: String,
    adapter_class: HarnessAdapterClass,
    generation: u64,
    operation_id: String,
    port: u16,
    identity: Option<ProcessIdentity>,
}

fn record_identity(db: &TestDb, case: &RecoveryCase, at_ms: i64) -> ProcessIdentity {
    let mut identity = identity(case.port, 50_000 + case.generation as u32, at_ms);
    if case.adapter_class == HarnessAdapterClass::Stdio {
        identity.endpoint_host = None;
        identity.endpoint_port = None;
    }
    db.store()
        .record_process_identity(&RecordProcessIdentityInput {
            instance_id: case.id.clone(),
            expected_generation: case.generation,
            operation_id: case.operation_id.clone(),
            identity: identity.clone(),
        })
        .unwrap();
    identity
}

fn prepare_recovery_state(db: &TestDb, state: ObservedHarnessState) -> RecoveryCase {
    let id = format!("matrix-{}", state.as_str());
    let adapter_class = if state == ObservedHarnessState::StdioSpawnIntent {
        HarnessAdapterClass::Stdio
    } else {
        HarnessAdapterClass::TcpServer
    };
    let mut input = create_input(&id);
    if adapter_class == HarnessAdapterClass::Stdio {
        input.harness = LifecycleHarness::Pi;
        input.adapter_class = HarnessAdapterClass::Stdio;
        input.session_scope = Some(HarnessSessionScope {
            session_id: format!("session-{id}"),
            directory_ref: input.work_directory.clone(),
        });
    }
    db.store().create_harness_instance(&input).unwrap();
    let mut case = RecoveryCase {
        id,
        adapter_class,
        generation: 0,
        operation_id: String::new(),
        port: 43_000,
        identity: None,
    };
    match state {
        ObservedHarnessState::Stopped => {
            // A never-started row is already converged; there is no effect to adopt.
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::Stopped
            );
        }
        ObservedHarnessState::PortIntent => {
            let intent = spawn_intent(&case.id, 0, "matrix-port-intent", case.port, 10_000);
            db.store().record_port_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = intent.operation_id;
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::PortIntent
            );
        }
        ObservedHarnessState::StdioSpawnIntent => {
            let intent = stdio_spawn_intent(&case.id, 0, "matrix-stdio-intent", 10_000);
            db.store().record_stdio_spawn_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = intent.operation_id;
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::StdioSpawnIntent
            );
        }
        ObservedHarnessState::IdentityPersisted => {
            let intent = spawn_intent(&case.id, 0, "matrix-identity", case.port, 10_000);
            db.store().record_port_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = intent.operation_id;
            case.identity = Some(record_identity(db, &case, 10_010));
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::IdentityPersisted
            );
        }
        ObservedHarnessState::Ready => {
            let intent = spawn_intent(&case.id, 0, "matrix-ready", case.port, 10_000);
            db.store().record_port_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = intent.operation_id;
            case.identity = Some(record_identity(db, &case, 10_010));
            db.store()
                .mark_harness_healthy(&MarkHarnessHealthyInput {
                    instance_id: case.id.clone(),
                    expected_generation: case.generation,
                    operation_id: case.operation_id.clone(),
                    observed_at_ms: 10_020,
                })
                .unwrap();
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::Ready
            );
        }
        ObservedHarnessState::Dead => {
            let intent = spawn_intent(&case.id, 0, "matrix-dead", case.port, 10_000);
            db.store().record_port_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = intent.operation_id;
            db.store()
                .record_harness_failure(&RecordHarnessFailureInput {
                    instance_id: case.id.clone(),
                    expected_generation: case.generation,
                    operation_id: case.operation_id.clone(),
                    phase: HarnessFailurePhase::Spawn,
                    detail: "matrix dead process".to_string(),
                    observed_at_ms: 10_010,
                    terminal: false,
                })
                .unwrap();
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::Dead
            );
        }
        ObservedHarnessState::Stopping => {
            let intent = spawn_intent(&case.id, 0, "matrix-stopping", case.port, 10_000);
            db.store().record_port_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = "matrix-stop".to_string();
            db.store()
                .record_stop_intent(&RecordStopIntentInput {
                    instance_id: case.id.clone(),
                    expected_generation: case.generation,
                    operation_id: case.operation_id.clone(),
                    recorded_at_ms: 10_010,
                })
                .unwrap();
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::Stopping
            );
        }
        ObservedHarnessState::GiveUp => {
            let first = spawn_intent(&case.id, 0, "matrix-give-up-1", case.port, 10_000);
            db.store().record_port_intent(&first).unwrap();
            db.store()
                .record_harness_failure(&RecordHarnessFailureInput {
                    instance_id: case.id.clone(),
                    expected_generation: 1,
                    operation_id: first.operation_id,
                    phase: HarnessFailurePhase::Spawn,
                    detail: "matrix repeated crash".to_string(),
                    observed_at_ms: 10_010,
                    terminal: false,
                })
                .unwrap();
            let second = spawn_intent(&case.id, 1, "matrix-give-up-2", case.port + 1, 10_020);
            db.store().record_port_intent(&second).unwrap();
            case.generation = 2;
            case.operation_id = second.operation_id;
            case.port += 1;
            db.store()
                .record_harness_failure(&RecordHarnessFailureInput {
                    instance_id: case.id.clone(),
                    expected_generation: case.generation,
                    operation_id: case.operation_id.clone(),
                    phase: HarnessFailurePhase::Spawn,
                    detail: "matrix repeated crash".to_string(),
                    observed_at_ms: 10_030,
                    terminal: false,
                })
                .unwrap();
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::GiveUp
            );
        }
        ObservedHarnessState::Orphaned => {
            let intent = spawn_intent(&case.id, 0, "matrix-orphaned", case.port, 10_000);
            db.store().record_port_intent(&intent).unwrap();
            case.generation = 1;
            case.operation_id = intent.operation_id;
            db.store()
                .record_recovery_observation(&RecordRecoveryObservationInput {
                    instance_id: case.id.clone(),
                    expected_generation: case.generation,
                    operation_id: case.operation_id.clone(),
                    observation: RecoveryObservation::Refused {
                        reason: "matrix identity refusal".to_string(),
                    },
                    observed_at_ms: 10_010,
                })
                .unwrap();
            assert_eq!(
                db.store()
                    .harness_instance(&case.id)
                    .unwrap()
                    .unwrap()
                    .observed_state,
                ObservedHarnessState::Orphaned
            );
        }
    }
    case
}

#[test]
fn recovery_matrix_is_total_over_every_durable_observed_state() {
    for state in [
        ObservedHarnessState::Stopped,
        ObservedHarnessState::PortIntent,
        ObservedHarnessState::StdioSpawnIntent,
        ObservedHarnessState::IdentityPersisted,
        ObservedHarnessState::Ready,
        ObservedHarnessState::Dead,
        ObservedHarnessState::Stopping,
        ObservedHarnessState::GiveUp,
        ObservedHarnessState::Orphaned,
    ] {
        let mut db = TestDb::new(state.as_str());
        let case = prepare_recovery_state(&db, state);
        // The test's process crash discards every transient executor fact. Only
        // the durable row can drive the boot decision below.
        db.reopen();
        match state {
            ObservedHarnessState::Stopped => {
                assert!(db
                    .store()
                    .list_owned_harness_instances_for_recovery()
                    .unwrap()
                    .is_empty());
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            0,
                            "matrix-stopped-new",
                            case.port,
                            11_000,
                        ))
                        .unwrap(),
                    HarnessInstanceWriteOutcome::Applied(_)
                ));
            }
            ObservedHarnessState::PortIntent => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1
                );
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-port-intent-duplicate",
                            case.port + 9,
                            11_000,
                        ))
                        .unwrap_err(),
                    HarnessLifecycleStoreError::InvalidTransition { .. }
                ));
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Absent,
                            observed_at_ms: 11_001,
                        })
                        .unwrap(),
                    HarnessRecoveryOutcome::Absent(_)
                ));
            }
            ObservedHarnessState::StdioSpawnIntent => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1
                );
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-stdio-must-not-port",
                            case.port,
                            11_000,
                        ))
                        .unwrap_err(),
                    HarnessLifecycleStoreError::InvalidInput { .. }
                ));
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Absent,
                            observed_at_ms: 11_001,
                        })
                        .unwrap(),
                    HarnessRecoveryOutcome::Absent(_)
                ));
                assert!(matches!(
                    db.store()
                        .record_stdio_spawn_intent(&stdio_spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-stdio-restart",
                            11_002,
                        ))
                        .unwrap(),
                    HarnessInstanceWriteOutcome::Applied(_)
                ));
            }
            ObservedHarnessState::IdentityPersisted | ObservedHarnessState::Ready => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1
                );
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-identity-duplicate",
                            case.port + 9,
                            11_000,
                        ))
                        .unwrap_err(),
                    HarnessLifecycleStoreError::InvalidTransition { .. }
                ));
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Adopted {
                                identity: case.identity.clone().unwrap(),
                            },
                            observed_at_ms: 11_001,
                        })
                        .unwrap(),
                    HarnessRecoveryOutcome::Adopted(_)
                ));
            }
            ObservedHarnessState::Dead => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1
                );
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Absent,
                            observed_at_ms: 11_001,
                        })
                        .unwrap(),
                    HarnessRecoveryOutcome::Absent(_)
                ));
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-dead-restart",
                            case.port + 9,
                            11_002,
                        ))
                        .unwrap(),
                    HarnessInstanceWriteOutcome::Applied(_)
                ));
            }
            ObservedHarnessState::Stopping => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1,
                    "boot must replay a durable stop intent instead of forgetting the owned process"
                );
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Absent,
                            observed_at_ms: 11_001,
                        })
                        .unwrap_err(),
                    HarnessLifecycleStoreError::InvalidTransition { .. }
                ));
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-stopping-duplicate",
                            case.port + 9,
                            11_002,
                        ))
                        .unwrap_err(),
                    HarnessLifecycleStoreError::InvalidTransition { .. }
                ));
            }
            ObservedHarnessState::GiveUp => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1
                );
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Absent,
                            observed_at_ms: 11_001,
                        })
                        .unwrap(),
                    HarnessRecoveryOutcome::Absent(_)
                ));
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-give-up-duplicate",
                            case.port + 9,
                            11_002,
                        ))
                        .unwrap_err(),
                    HarnessLifecycleStoreError::CoolingDown { .. }
                ));
            }
            ObservedHarnessState::Orphaned => {
                assert_eq!(
                    db.store()
                        .list_owned_harness_instances_for_recovery()
                        .unwrap()
                        .len(),
                    1
                );
                assert!(matches!(
                    db.store()
                        .record_recovery_observation(&RecordRecoveryObservationInput {
                            instance_id: case.id.clone(),
                            expected_generation: case.generation,
                            operation_id: case.operation_id.clone(),
                            observation: RecoveryObservation::Refused {
                                reason: "matrix identity refusal".to_string(),
                            },
                            observed_at_ms: 11_001,
                        })
                        .unwrap(),
                    HarnessRecoveryOutcome::Refused(_)
                ));
                assert!(matches!(
                    db.store()
                        .record_port_intent(&spawn_intent(
                            &case.id,
                            case.generation,
                            "matrix-orphaned-duplicate",
                            case.port + 9,
                            11_002,
                        ))
                        .unwrap_err(),
                    HarnessLifecycleStoreError::InvalidTransition { .. }
                ));
            }
        }
    }
}

#[test]
fn recovery_refusals_record_identity_and_dead_process_evidence_without_adoption() {
    let mut db = TestDb::new("recovery-refusals");
    let ready = prepare_recovery_state(&db, ObservedHarnessState::Ready);
    db.reopen();
    let mut mismatched = ready.identity.clone().unwrap();
    mismatched.cmdline_digest.push(0xff);
    let mismatch = db
        .store()
        .record_recovery_observation(&RecordRecoveryObservationInput {
            instance_id: ready.id.clone(),
            expected_generation: ready.generation,
            operation_id: ready.operation_id.clone(),
            observation: RecoveryObservation::Adopted {
                identity: mismatched,
            },
            observed_at_ms: 12_000,
        })
        .unwrap();
    assert!(matches!(mismatch, HarnessRecoveryOutcome::Refused(_)));
    let refused = mismatch.record();
    assert_eq!(refused.observed_state, ObservedHarnessState::Orphaned);
    assert_eq!(
        refused.last_failure.as_ref().unwrap().phase,
        HarnessFailurePhase::Recovery
    );
    assert!(refused
        .last_failure
        .as_ref()
        .unwrap()
        .detail
        .contains("terminate_or_orphan"));

    let mut dead = TestDb::new("dead-pid");
    let dead_case = prepare_recovery_state(&dead, ObservedHarnessState::Ready);
    dead.reopen();
    let absence = dead
        .store()
        .record_recovery_observation(&RecordRecoveryObservationInput {
            instance_id: dead_case.id.clone(),
            expected_generation: dead_case.generation,
            operation_id: dead_case.operation_id.clone(),
            observation: RecoveryObservation::Absent,
            observed_at_ms: 12_100,
        })
        .unwrap();
    assert!(matches!(absence, HarnessRecoveryOutcome::Absent(_)));
    assert_eq!(absence.record().observed_state, ObservedHarnessState::Dead);
    assert_eq!(
        absence.record().last_failure.as_ref().unwrap().phase,
        HarnessFailurePhase::Recovery
    );
    assert!(absence
        .record()
        .last_failure
        .as_ref()
        .unwrap()
        .detail
        .contains("absent"));

    let no_row = dead
        .store()
        .record_recovery_observation(&RecordRecoveryObservationInput {
            instance_id: "live-process-without-store-row".to_string(),
            expected_generation: 1,
            operation_id: "unknown-live-process".to_string(),
            observation: RecoveryObservation::Adopted {
                identity: identity(49_001, 99_999, 12_200),
            },
            observed_at_ms: 12_200,
        })
        .unwrap_err();
    assert!(matches!(
        no_row,
        HarnessLifecycleStoreError::NotFound { .. }
    ));
}

#[test]
fn restart_ledger_resets_different_signatures_and_isolates_bind_conflicts() {
    let db = TestDb::new("restart-accounting");
    let id = "restart-accounting";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();
    let first = spawn_intent(id, 0, "restart-first", 44_000, 20_000);
    db.store().record_port_intent(&first).unwrap();
    db.store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: first.operation_id,
            phase: HarnessFailurePhase::Spawn,
            detail: "first crash".to_string(),
            observed_at_ms: 20_010,
            terminal: false,
        })
        .unwrap();
    let second = spawn_intent(id, 1, "restart-second", 44_001, 20_020);
    db.store().record_port_intent(&second).unwrap();
    let different = db
        .store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 2,
            operation_id: second.operation_id,
            phase: HarnessFailurePhase::Readiness,
            detail: "different readiness failure".to_string(),
            observed_at_ms: 20_030,
            terminal: false,
        })
        .unwrap();
    assert!(matches!(
        different,
        HarnessFailureOutcome::RetryScheduled(_)
    ));
    assert_eq!(different.record().restart_ledger.restart_count, 2);
    assert_eq!(different.record().restart_ledger.same_signature_failures, 1);
    assert_eq!(
        different.record().restart_ledger.cooldown_key.as_deref(),
        Some("route:opencode:machine-a")
    );
    assert_eq!(different.record().restart_ledger.cooldown_until_ms, None);

    let mut generation = 2;
    for attempt in 1..=BIND_CONFLICT_RETRY_LIMIT {
        let intent = spawn_intent(
            id,
            generation,
            &format!("bind-conflict-{attempt}"),
            44_100 + attempt as u16,
            20_100 + i64::from(attempt),
        );
        db.store().record_port_intent(&intent).unwrap();
        generation += 1;
        let outcome = db
            .store()
            .record_harness_failure(&RecordHarnessFailureInput {
                instance_id: id.to_string(),
                expected_generation: generation,
                operation_id: intent.operation_id,
                phase: HarnessFailurePhase::BindConflict,
                detail: format!("raced bind allocation {attempt}"),
                observed_at_ms: 20_200 + i64::from(attempt),
                terminal: false,
            })
            .unwrap();
        if attempt < BIND_CONFLICT_RETRY_LIMIT {
            assert!(matches!(outcome, HarnessFailureOutcome::RetryScheduled(_)));
        } else {
            assert!(matches!(outcome, HarnessFailureOutcome::GaveUp(_)));
        }
        assert_eq!(outcome.record().restart_ledger.restart_count, 2);
        assert_eq!(outcome.record().restart_ledger.same_signature_failures, 1);
        assert_eq!(
            outcome
                .record()
                .restart_ledger
                .last_signature
                .as_ref()
                .unwrap()
                .0,
            HarnessFailurePhase::Readiness
        );
        assert_eq!(
            outcome.record().restart_ledger.cooldown_key.as_deref(),
            Some("route:opencode:machine-a")
        );
        assert_eq!(outcome.record().restart_ledger.cooldown_until_ms, None);
        assert_eq!(outcome.record().restart_ledger.bind_conflict_count, attempt);
    }
    assert!(matches!(
        db.store()
            .record_port_intent(&spawn_intent(
                id,
                generation,
                "bind-conflict-four",
                44_200,
                20_300
            ))
            .unwrap_err(),
        HarnessLifecycleStoreError::InvalidTransition { .. }
    ));
}

#[test]
fn mutation_proofs_port_intent_and_identity_barriers_redden_their_guards() {
    let mut db = TestDb::new("barrier-mutations");
    let id = "barrier-port-intent";
    let mut corrupted_input = create_input(id);
    corrupted_input.machine_id = "machine-barrier".to_string();
    db.store()
        .create_harness_instance(&corrupted_input)
        .unwrap();
    let intent = spawn_intent(id, 0, "barrier-intent", 45_000, 30_000);
    db.store().record_port_intent(&intent).unwrap();
    drop(db.store.take());
    let connection = Connection::open(&db.database).unwrap();
    connection
        .pragma_update(None, "ignore_check_constraints", "ON")
        .unwrap();
    connection
        .execute(
            "UPDATE harness_instance SET port_intent_port = NULL, port_intent_at_ms = NULL WHERE instance_id = ?1",
            params![id],
        )
        .unwrap();
    drop(connection);
    db.reopen();
    let missing_intent = db
        .store()
        .record_recovery_observation(&RecordRecoveryObservationInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: "barrier-intent".to_string(),
            observation: RecoveryObservation::Adopted {
                identity: identity(45_000, 70_000, 30_010),
            },
            observed_at_ms: 30_010,
        })
        .unwrap_err();
    assert!(matches!(
        missing_intent,
        HarnessLifecycleStoreError::IdentityMismatch { .. }
    ));

    let ready = prepare_recovery_state(&db, ObservedHarnessState::Ready);
    drop(db.store.take());
    let connection = Connection::open(&db.database).unwrap();
    connection
        .pragma_update(None, "ignore_check_constraints", "ON")
        .unwrap();
    connection
        .execute(
            "UPDATE harness_instance
             SET endpoint_host = NULL, endpoint_port = NULL, pid = NULL, spawn_time_ms = NULL,
                 cmdline_digest = NULL, identity_persisted_at_ms = NULL
             WHERE instance_id = ?1",
            params![ready.id],
        )
        .unwrap();
    drop(connection);
    db.reopen();
    assert!(
        db.store()
            .list_ready_owned_harness_instances("machine-a", LifecycleHarness::Opencode)
            .unwrap()
            .is_empty(),
        "dropping the before-traffic identity barrier must make the traffic gate red"
    );
}

#[test]
fn stdio_barrier_keeps_ports_absent_and_reddens_an_endpoint_mutation() {
    let mut db = TestDb::new("stdio-barrier");
    let id = "pi-stdio-barrier";
    let mut input = create_input(id);
    input.harness = LifecycleHarness::Pi;
    input.adapter_class = HarnessAdapterClass::Stdio;
    input.session_scope = Some(HarnessSessionScope {
        session_id: "pi-session".to_string(),
        directory_ref: input.work_directory.clone(),
    });
    db.store().create_harness_instance(&input).unwrap();
    let intent = stdio_spawn_intent(id, 0, "pi-stdio-spawn", 40_000);
    db.store().record_stdio_spawn_intent(&intent).unwrap();
    let mut process_identity = identity(1, 80_001, 40_010);
    process_identity.endpoint_host = None;
    process_identity.endpoint_port = None;
    db.store()
        .record_process_identity(&RecordProcessIdentityInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: intent.operation_id.clone(),
            identity: process_identity,
        })
        .unwrap();
    db.store()
        .mark_harness_healthy(&MarkHarnessHealthyInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: intent.operation_id,
            observed_at_ms: 40_020,
        })
        .unwrap();
    assert_eq!(
        db.store()
            .list_ready_owned_harness_instances("machine-a", LifecycleHarness::Pi)
            .unwrap()
            .len(),
        1
    );

    drop(db.store.take());
    let connection = Connection::open(&db.database).unwrap();
    connection
        .pragma_update(None, "ignore_check_constraints", "ON")
        .unwrap();
    connection
        .execute(
            "UPDATE harness_instance
             SET endpoint_host='127.0.0.1', endpoint_port=45000, port_intent_port=45000,
                 port_intent_at_ms=40000
             WHERE instance_id=?1",
            params![id],
        )
        .unwrap();
    drop(connection);
    db.reopen();
    assert!(
        db.store()
            .list_ready_owned_harness_instances("machine-a", LifecycleHarness::Pi)
            .unwrap()
            .is_empty(),
        "a stdio record carrying an invented endpoint must fail the traffic barrier"
    );
}

#[test]
fn first_healthy_probe_resets_the_bounded_bind_conflict_budget_only() {
    let db = TestDb::new("bind-conflict-reset");
    let id = "bind-conflict-reset";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();
    let first = spawn_intent(id, 0, "bind-race-first", 46_000, 50_000);
    db.store().record_port_intent(&first).unwrap();
    db.store()
        .record_harness_failure(&RecordHarnessFailureInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: first.operation_id,
            phase: HarnessFailurePhase::BindConflict,
            detail: "EADDRINUSE".to_string(),
            observed_at_ms: 50_001,
            terminal: false,
        })
        .unwrap();
    let retry = spawn_intent(id, 1, "bind-race-retry", 46_001, 50_002);
    db.store().record_port_intent(&retry).unwrap();
    db.store()
        .record_process_identity(&RecordProcessIdentityInput {
            instance_id: id.to_string(),
            expected_generation: 2,
            operation_id: retry.operation_id.clone(),
            identity: identity(46_001, 90_001, 50_003),
        })
        .unwrap();
    let healthy = db
        .store()
        .mark_harness_healthy(&MarkHarnessHealthyInput {
            instance_id: id.to_string(),
            expected_generation: 2,
            operation_id: retry.operation_id,
            observed_at_ms: 50_004,
        })
        .unwrap();
    assert_eq!(healthy.record().restart_ledger.bind_conflict_count, 0);
    assert_eq!(healthy.record().restart_ledger.restart_count, 0);
    assert_eq!(healthy.record().restart_ledger.same_signature_failures, 0);
}

/// A successful probe of an instance that is already ready with no misses
/// advances the durable probe timestamp and appends nothing to the transition
/// history; the first healthy probe and a recovery after a miss still do.
/// Every fifteen seconds of a healthy instance's life once became a permanent
/// row, and nothing read them.
#[test]
fn unchanged_healthy_probes_advance_the_timestamp_without_growing_history() {
    let db = TestDb::new("healthy-probe-history");
    let id = "healthy-probe-history";
    db.store()
        .create_harness_instance(&create_input(id))
        .unwrap();
    let spawn = spawn_intent(id, 0, "spawn-1", 43_101, 20_000);
    db.store().record_port_intent(&spawn).unwrap();
    db.store()
        .record_process_identity(&RecordProcessIdentityInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: spawn.operation_id.clone(),
            identity: identity(43_101, 90_101, 20_001),
        })
        .unwrap();
    let healthy = |at_ms: i64| {
        db.store()
            .mark_harness_healthy(&MarkHarnessHealthyInput {
                instance_id: id.to_string(),
                expected_generation: 1,
                operation_id: spawn.operation_id.clone(),
                observed_at_ms: at_ms,
            })
            .unwrap()
    };
    let transitions = || -> i64 {
        Connection::open(&db.database)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM harness_instance_transition WHERE instance_id = ?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap()
    };

    healthy(20_002);
    let after_first = transitions();

    for tick in 1..=200 {
        let record = healthy(20_002 + tick * 15_000);
        assert_eq!(
            record.record().restart_ledger.last_probe_at_ms,
            Some(20_002 + tick * 15_000),
            "the probe timestamp advances on every healthy probe"
        );
    }
    assert_eq!(
        transitions(),
        after_first,
        "two hundred unchanged healthy probes append no transition rows"
    );

    db.store()
        .record_harness_probe_miss(&RecordHarnessProbeMissInput {
            instance_id: id.to_string(),
            expected_generation: 1,
            operation_id: spawn.operation_id.clone(),
            detail: "one miss".to_string(),
            observed_at_ms: 20_002 + 201 * 15_000,
        })
        .unwrap();
    let after_miss = transitions();
    healthy(20_002 + 202 * 15_000);
    assert_eq!(
        transitions(),
        after_miss + 1,
        "a healthy probe after a miss is a recovery and is recorded"
    );
}
