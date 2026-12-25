use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use prefrontal_core_module::agent_registry_ops::{
    self, AuthorityAgreement, AuthorityAgreementState, ResidenceEnvironment,
};
use prefrontal_core_module::machine_binding::MachineBindingRegistry;
use prefrontal_core_module::projects_consumer::{
    ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult,
};
use prefrontal_core_module::residence::{
    ActiveRun, Delivery, DrainResult, FakeRemoteResidenceTransport, FileQuarantineSidecar,
    QuarantineRecord, QuarantineSidecar, RemoteResidenceTransport, ResidenceDriver,
    ResidenceDriverRegistry, ResidenceError, RunnerHostedResidenceDriver,
};
use prefrontal_core_store::agent_registry::{
    AgentResidence, NewResidenceFlip, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
struct ActiveAgreement;

impl AuthorityAgreement for ActiveAgreement {
    fn evaluate(&self) -> AuthorityAgreementState {
        AuthorityAgreementState::RegistryActive
    }
}

struct EmptyProjects;

impl ProjectsConsumer for EmptyProjects {
    fn enumerate<'a>(
        &'a self,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        ProjectsEnumerateResult,
                        prefrontal_core_module::projects_consumer::UnavailableCause,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async {
            Ok(ProjectsEnumerateResult {
                workspaces: Vec::new(),
                projects: Vec::new(),
                generation: 1,
            })
        })
    }

    fn resolve<'a>(
        &'a self,
        _canonical_root: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[derive(Default)]
struct FakeDriver {
    delivered: Mutex<Vec<String>>,
    delivered_bodies: Mutex<Vec<(String, Value)>>,
    attempted: Mutex<Vec<String>>,
    delivery_unavailable: AtomicBool,
    health_unreachable_reason: Mutex<Option<String>>,
    blocked_health_session: Mutex<Option<String>>,
    blocked_health_delay_ms: AtomicI64,
    health_started: Mutex<Option<mpsc::Sender<()>>>,
    materialized: AtomicI64,
    drained: AtomicI64,
    active_since: AtomicI64,
    divergent_tail: Mutex<Option<Vec<u8>>>,
}

impl FakeDriver {
    fn set_active(&self, since_ms: Option<i64>) {
        self.active_since
            .store(since_ms.unwrap_or(-1), Ordering::SeqCst);
    }

    fn set_delivery_unavailable(&self, unavailable: bool) {
        self.delivery_unavailable
            .store(unavailable, Ordering::SeqCst);
    }

    fn set_health_unreachable_reason(&self, reason: Option<&str>) {
        *self.health_unreachable_reason.lock().unwrap() = reason.map(str::to_owned);
    }

    fn active_run(&self) -> Option<ActiveRun> {
        let since_ms = self.active_since.load(Ordering::SeqCst);
        (since_ms >= 0).then(|| ActiveRun {
            kind: "test_run".to_owned(),
            since_ms,
        })
    }
}

impl ResidenceDriver for FakeDriver {
    fn deliver(
        &self,
        _residence: &AgentResidence,
        delivery: Delivery<'_>,
    ) -> Result<(), ResidenceError> {
        self.attempted
            .lock()
            .unwrap()
            .push(delivery.delivery_id.to_owned());
        if let Some(reason) = self.health_unreachable_reason.lock().unwrap().clone() {
            return Err(ResidenceError::health_unreachable(reason));
        }
        if self.delivery_unavailable.load(Ordering::SeqCst) {
            return Err(ResidenceError::transient_transport(
                "test residence unavailable",
            ));
        }
        let mut delivered = self.delivered.lock().unwrap();
        if !delivered.iter().any(|id| id == delivery.delivery_id) {
            delivered.push(delivery.delivery_id.to_owned());
            self.delivered_bodies.lock().unwrap().push((
                delivery.delivery_id.to_owned(),
                Value::Object(delivery.body.clone()),
            ));
        }
        Ok(())
    }

    fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        let blocked_session = self.blocked_health_session.lock().unwrap().clone();
        if blocked_session.is_some_and(|session| residence.address_json.contains(&session)) {
            if let Some(sender) = self.health_started.lock().unwrap().take() {
                let _ = sender.send(());
            }
            std::thread::sleep(Duration::from_millis(
                self.blocked_health_delay_ms.load(Ordering::SeqCst) as u64,
            ));
        }
        Ok(())
    }

    fn materialize(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
        self.materialized.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn drain(&self, _residence: &AgentResidence) -> Result<DrainResult, ResidenceError> {
        self.drained.fetch_add(1, Ordering::SeqCst);
        let active_run = self.active_run();
        Ok(DrainResult {
            drained: active_run.is_none(),
            active_run,
        })
    }

    fn active_run(&self, _residence: &AgentResidence) -> Result<Option<ActiveRun>, ResidenceError> {
        Ok(self.active_run())
    }

    fn take_divergent_tail(
        &self,
        _residence: &AgentResidence,
    ) -> Result<Option<Vec<u8>>, ResidenceError> {
        Ok(self.divergent_tail.lock().unwrap().take())
    }
}

struct FakeEnvironment {
    opencode: Arc<FakeDriver>,
    broca: Arc<RunnerHostedResidenceDriver>,
    quarantine: FileQuarantineSidecar,
}

impl ResidenceEnvironment for FakeEnvironment {
    fn validate_contact(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
        Ok(())
    }

    fn driver(&self, harness: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
        match harness {
            ResidenceHarness::OpenCode => self.opencode.clone(),
            ResidenceHarness::Broca => self.broca.clone(),
            ResidenceHarness::Pi => panic!("this residence-flip fixture has no Pi driver"),
            ResidenceHarness::OpenCode2
            | ResidenceHarness::ClaudeCode
            | ResidenceHarness::Antigravity => {
                panic!("this residence-flip fixture has no runner-head driver")
            }
        }
    }

    fn flip_probe_deadline(&self) -> Duration {
        Duration::from_millis(100)
    }

    fn publish_quarantine(
        &self,
        agent_id: &str,
        flip_id: &str,
        epoch: i64,
        bytes: &[u8],
    ) -> Result<QuarantineRecord, ResidenceError> {
        self.quarantine.publish(agent_id, flip_id, epoch, bytes)
    }
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    path: std::path::PathBuf,
    environment: FakeEnvironment,
    driver: Arc<FakeDriver>,
}

fn fixture(label: &str, activated: bool) -> Fixture {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let root = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-agent-registry-{label}-{}-{nanos}-{serial}",
        std::process::id()
    ));
    let path = root.join("registry.sqlite");
    std::fs::create_dir_all(&root).unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("agent-registry-{label}-{}-{serial}", std::process::id()),
            path.to_string_lossy().to_string(),
        ))
        .unwrap(),
    );
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('machine-local','local','local')",
            [],
        )
        .unwrap();
    // Test stores open with the identity replica active; an unactivated
    // fixture is a store still waiting for its first identity import.
    if !activated {
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE agent_identity_cutover SET state='awaiting_import'",
                [],
            )
            .unwrap();
    }
    let driver = Arc::new(FakeDriver::default());
    driver.set_active(None);
    Fixture {
        store,
        path,
        environment: FakeEnvironment {
            opencode: driver.clone(),
            broca: Arc::new(RunnerHostedResidenceDriver),
            quarantine: FileQuarantineSidecar::new(root.join("quarantine")),
        },
        driver,
    }
}

fn activate(path: &std::path::Path) {
    Connection::open(path)
        .unwrap()
        .execute("UPDATE agent_identity_cutover SET state='active'", [])
        .unwrap();
}

fn residence_at(machine_id: &str, harness: &str, session: &str) -> Value {
    match harness {
        "opencode" => json!({
            "machine_id": machine_id,
            "harness": "opencode",
            "address_json": { "version": 1, "server": "server-1", "session": session },
        }),
        "broca" => json!({
            "machine_id": machine_id,
            "harness": "broca",
            "address_json": { "version": 1, "lineage": session },
        }),
        _ => unreachable!(),
    }
}

fn create_agent_at(
    fixture: &Fixture,
    name: &str,
    harness: &str,
    machine_id: &str,
    session: &str,
) -> String {
    let result = agent_registry_ops::dispatch(
        "agent.create",
        json!({
            "role": "assistant",
            "name": name,
            "tag": "registry test",
            "residence": residence_at(machine_id, harness, session),
        }),
        fixture.store.as_ref(),
    )
    .unwrap();
    result["agent"]["agent_id"].as_str().unwrap().to_owned()
}

fn create_agent(fixture: &Fixture, name: &str, harness: &str) -> String {
    create_agent_at(fixture, name, harness, "machine-local", "source-session")
}

fn create_agent_without_binding_fixture(fixture: &Fixture) -> String {
    let agent_id = "agent-unbound-remote".to_owned();
    let connection = Connection::open(&fixture.path).unwrap();
    // The durable foreign key normally prevents this orphaned residence. This
    // fixture isolates dispatch ordering when the binding record is absent.
    connection
        .execute_batch("PRAGMA foreign_keys = OFF")
        .unwrap();
    connection
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,name_version,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,'Unbound Remote','registry test','assistant',1,'machine-unbound','opencode','{\"server\":\"server-1\",\"session\":\"remote-session\",\"version\":1}',0,'live',1,1)",
            params![agent_id],
        )
        .unwrap();
    agent_id
}

fn create_workspace_head_at(fixture: &Fixture, name: &str, machine_id: &str) -> String {
    let result = agent_registry_ops::dispatch(
        "agent.create",
        json!({
            "role": "workspace_head",
            "name": name,
            "tag": "registry test",
            "workspace_id": "workspace-1",
            "residence": residence_at(machine_id, "opencode", "workspace-session"),
        }),
        fixture.store.as_ref(),
    )
    .unwrap();
    result["agent"]["agent_id"].as_str().unwrap().to_owned()
}

fn enroll_remote_binding(fixture: &Fixture, machine_id: &str, pairing_state: &str) {
    fixture
        .store
        .insert_machine_binding_fixture(&prefrontal_core_store::agent_registry::MachineBindingRow {
            machine_id: machine_id.to_owned(),
            binding_kind: "remote".to_owned(),
            pairing_state: pairing_state.to_owned(),
            callo_peer_id: None,
            binding_version: None,
            transport_binding_digest: None,
            source_locator: None,
            observed_at_ms: None,
            rebind_generation: 1,
        })
        .unwrap();
}

fn registry_drivers(fixture: &Fixture) -> Arc<dyn ResidenceDriverRegistry> {
    struct FixtureDrivers(Arc<dyn ResidenceDriver>);
    impl ResidenceDriverRegistry for FixtureDrivers {
        fn driver(&self, harness: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
            match harness {
                ResidenceHarness::OpenCode2
                | ResidenceHarness::ClaudeCode
                | ResidenceHarness::Antigravity
                | ResidenceHarness::Broca
                | ResidenceHarness::Pi => {
                    prefrontal_core_module::residence::StaticResidenceDrivers::new().driver(harness)
                }
                _ => Arc::clone(&self.0),
            }
        }
    }
    Arc::new(FixtureDrivers(fixture.driver.clone()))
}

fn remote_environment(
    fixture: &Fixture,
    remote: Arc<dyn RemoteResidenceTransport>,
) -> agent_registry_ops::RegistryResidenceEnvironment {
    agent_registry_ops::RegistryResidenceEnvironment::with_remote_transport(
        MachineBindingRegistry::new(fixture.store.clone(), "test-local-identity"),
        registry_drivers(fixture),
        remote,
        Arc::new(FileQuarantineSidecar::new(
            fixture.path.parent().unwrap().join("remote-quarantine"),
        )),
    )
}

fn production_environment(fixture: &Fixture) -> agent_registry_ops::RegistryResidenceEnvironment {
    agent_registry_ops::RegistryResidenceEnvironment::new(
        MachineBindingRegistry::new(fixture.store.clone(), "test-local-identity"),
        registry_drivers(fixture),
        Arc::new(FileQuarantineSidecar::new(
            fixture.path.parent().unwrap().join("production-quarantine"),
        )),
    )
}

fn contact_with_environment(
    fixture: &Fixture,
    environment: &dyn ResidenceEnvironment,
    method: &str,
    params: Value,
) -> Result<Value, agent_registry_ops::RegistryOpError> {
    contact_as(
        fixture,
        environment,
        method,
        params,
        &agent_registry_ops::RegistryCaller::Operator,
    )
}

fn contact_as(
    fixture: &Fixture,
    environment: &dyn ResidenceEnvironment,
    method: &str,
    params: Value,
    caller: &agent_registry_ops::RegistryCaller,
) -> Result<Value, agent_registry_ops::RegistryOpError> {
    agent_registry_ops::dispatch_with_residence(
        method,
        params,
        fixture.store.as_ref(),
        &agent_registry_ops::DisabledWorkspaceAuthority,
        &ActiveAgreement,
        environment,
        caller,
    )
}

fn contact(
    fixture: &Fixture,
    method: &str,
    params: Value,
) -> Result<Value, agent_registry_ops::RegistryOpError> {
    contact_with_environment(fixture, &fixture.environment, method, params)
}

fn deliver_params(agent_id: &str, delivery_id: &str, value: i64) -> Value {
    json!({
        "agent_id": agent_id,
        "delivery_id": delivery_id,
        "body": { "value": value },
        "urgency": "normal",
    })
}

fn queue_registry_peer(
    fixture: &Fixture,
    recipient_id: &str,
    sender_id: &str,
    sender_name: &str,
    pmid: &str,
    content: &str,
) {
    assert_eq!(
        agent_registry_ops::queue_peer_delivery(
            fixture.store.as_ref(),
            recipient_id,
            pmid,
            Some(pmid),
            None,
            false,
            sender_name,
            Some(sender_id),
            None,
            content,
            "normal",
        )
        .unwrap(),
        "queued"
    );
}

/// Leave the agent with a residence move that has not finished.
fn begin_flip(fixture: &Fixture, agent_id: &str) {
    let source = fixture
        .store
        .get_agent_row(agent_id)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let destination = AgentResidence {
        machine_id: "machine-local".to_owned(),
        harness: ResidenceHarness::OpenCode,
        address_json: r#"{"server":"server-1","session":"destination-session","version":1}"#
            .to_owned(),
        epoch: 0,
        state: ResidenceState::Live,
    };
    fixture
        .store
        .begin_residence_flip(&NewResidenceFlip {
            agent_id: agent_id.to_owned(),
            flip_id: "f1".to_owned(),
            canonical_input_hash: "b".repeat(64),
            expected_residence_epoch: 0,
            expected_machine_id: Some(source.machine_id),
            expected_harness: Some(source.harness),
            destination,
            mode: "graceful".to_owned(),
            started_at_ms: 10,
        })
        .unwrap();
}

#[test]
fn registry_acceptance_queues_without_contacting_any_harness_driver() {
    let fixture = fixture("drivers", true);
    let opencode = create_agent(&fixture, "OpenCode", "opencode");
    let reply = contact(
        &fixture,
        "agent.deliver",
        deliver_params(&opencode, "d1", 1),
    )
    .unwrap();
    assert_eq!(reply["disposition"], "queued");
    assert!(fixture.driver.delivered.lock().unwrap().is_empty());

    let broca = create_agent(&fixture, "Broca", "broca");
    let queued = contact(&fixture, "agent.deliver", deliver_params(&broca, "d2", 2)).unwrap();
    assert_eq!(queued["disposition"], "queued");
    let prepared = fixture
        .store
        .get_agent_delivery(&broca, "d2")
        .unwrap()
        .unwrap();
    assert_eq!(prepared.state, "accepted_queued");
}

#[test]
fn historical_local_lifecycle_remains_unpaired_across_reopen() {
    let fixture = fixture("decoder-rollout", true);
    // Local identity writes survive only as historical fault-seam fixtures.
    // Request keys belong to the production identity relay, not these payloads.
    let created = agent_registry_ops::dispatch(
        "agent.create",
        json!({
            "role":"assistant", "name":"Before", "tag":"registry test",
            "residence":residence_at("machine-local", "opencode", "source-session"),
            "callerHarness":"opencode", "callerSession":"source-session",
        }),
        fixture.store.as_ref(),
    )
    .unwrap();
    let id = created["agent"]["agent_id"].as_str().unwrap();
    let renamed = agent_registry_ops::dispatch("agent.rename", json!({
        "agent_id":id, "name":"After", "callerHarness":"opencode", "callerSession":"source-session",
    }), fixture.store.as_ref()).unwrap();
    assert_eq!(renamed["agent"]["name"], "After");
    assert!(renamed.get("incarnation").is_none());
    assert!(renamed["agent"].get("agent_generation").is_none());
    assert_eq!(
        contact(
            &fixture,
            "agent.deliver",
            deliver_params(id, "decoder-delivery", 1)
        )
        .unwrap()["disposition"],
        "queued"
    );
    assert!(fixture.driver.attempted.lock().unwrap().is_empty());
    // The store accepts writers only from the owner that first opened it, and
    // the fixture's writer still holds the lease, so read a committed copy.
    let owner: String = Connection::open(&fixture.path)
        .unwrap()
        .query_row("SELECT module_id FROM cortexkit_owner", [], |row| {
            row.get(0)
        })
        .unwrap();
    let reopened = prefrontal_test_support::copy_store_for_restart(&fixture.path, &owner);
    let resolved =
        agent_registry_ops::dispatch("agent.resolve", json!({"agent_id":id}), &reopened).unwrap();
    assert_eq!(resolved, renamed);
    let disposed = agent_registry_ops::dispatch(
        "agent.dispose",
        json!({
            "agent_id":id, "callerHarness":"opencode", "callerSession":"source-session",
        }),
        &reopened,
    )
    .unwrap();
    assert_eq!(disposed["gone"]["reason"], "deleted");
    assert_eq!(disposed["bounced_deliveries"], 1);
    assert!(disposed.get("incarnation").is_none());
    let terminal =
        agent_registry_ops::dispatch("agent.resolve", json!({"agent_id":id}), &reopened).unwrap();
    assert_eq!(terminal, json!({"gone":disposed["gone"]}));
}

#[test]
fn delivery_is_durable_idempotent_and_conflicting_reuse_is_rejected() {
    let fixture = fixture("delivery-idempotency", true);
    let agent_id = create_agent(&fixture, "Delivery", "opencode");
    let first = contact(
        &fixture,
        "agent.deliver",
        deliver_params(&agent_id, "d1", 1),
    )
    .unwrap();
    let replay = contact(
        &fixture,
        "agent.deliver",
        deliver_params(&agent_id, "d1", 1),
    )
    .unwrap();
    assert_eq!(replay, first);
    assert!(fixture.driver.delivered.lock().unwrap().is_empty());

    let conflict = contact(
        &fixture,
        "agent.deliver",
        deliver_params(&agent_id, "d1", 2),
    )
    .unwrap_err();
    assert_eq!(conflict.code, "idempotency_conflict");
    let row = fixture
        .store
        .get_agent_delivery(&agent_id, "d1")
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "accepted_queued");
    assert_eq!(row.accepted_disposition.as_deref(), Some("queued"));
}

#[test]
fn peer_rehost_keeps_store_order_and_recovery_never_injects() {
    let fixture = fixture("peer-rehost-bus", true);
    let sender = create_agent(&fixture, "Sender", "opencode");
    let recipient = create_agent(&fixture, "Recipient", "opencode");
    for id in ["pm_z_first", "pm_a_second"] {
        queue_registry_peer(&fixture, &recipient, &sender, "Sender", id, id);
    }
    let target = prefrontal_core_store::inbox::InboxTarget::Head(recipient.clone());
    let original = fixture.store.inbox_pending_items(&target).unwrap();
    Connection::open(&fixture.path).unwrap().execute(
        r#"UPDATE agent SET residence_address_json='{"server":"server-2","session":"ses_rehosted","version":1}',residence_epoch=residence_epoch+1 WHERE agent_id=?1"#,
        [&recipient],
    ).unwrap();
    for _ in 0..2 {
        assert_eq!(
            agent_registry_ops::recover_residence_work(fixture.store.as_ref(), || Some(
                &fixture.environment
            ))
            .unwrap(),
            0
        );
    }
    assert!(fixture.driver.delivered.lock().unwrap().is_empty());
    let rows = fixture
        .store
        .list_agent_deliveries_by_state(Some(&recipient), "accepted_queued")
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r.delivery_id.as_str())
            .collect::<Vec<_>>(),
        vec!["pm_z_first", "pm_a_second"]
    );
    for row in &rows {
        fixture
            .store
            .bus_produce_peer(&recipient, &row.delivery_id)
            .unwrap();
        fixture
            .store
            .bus_produce_peer(&recipient, &row.delivery_id)
            .unwrap();
    }
    let items = fixture.store.inbox_pending_items(&target).unwrap();
    assert_eq!(
        items
            .iter()
            .map(|item| item.notice.idempotency_key.as_str())
            .collect::<Vec<_>>(),
        vec!["peer_message:pm_z_first", "peer_message:pm_a_second"]
    );
    assert_eq!(
        items.iter().map(|item| &item.item_id).collect::<Vec<_>>(),
        original
            .iter()
            .map(|item| &item.item_id)
            .collect::<Vec<_>>()
    );
    assert!(fixture
        .store
        .list_pending_wake_fires(&recipient)
        .unwrap()
        .is_empty());
    assert!(fixture.driver.attempted.lock().unwrap().is_empty());
}

#[test]
fn peer_consumer_absorbs_an_already_committed_inbox_receipt() {
    let fixture = fixture("peer-live-notice-dedup", true);
    let sender_id = create_agent(&fixture, "Notice Sender", "opencode");
    let recipient_id = create_agent(&fixture, "Notice Recipient", "opencode");
    queue_registry_peer(
        &fixture,
        &recipient_id,
        &sender_id,
        "Notice Sender",
        "pm_live_notice",
        "one canonical notice",
    );

    Connection::open(&fixture.path)
        .unwrap()
        .execute(
            "UPDATE peer_messages SET delivered_at=100 WHERE id='pm_live_notice'",
            [],
        )
        .unwrap();

    assert_eq!(
        agent_registry_ops::recover_residence_work(fixture.store.as_ref(), || Some(
            &fixture.environment
        ))
        .unwrap(),
        0
    );
    fixture
        .store
        .bus_produce_peer(&recipient_id, "pm_live_notice")
        .unwrap();
    assert!(
        fixture.driver.attempted.lock().unwrap().is_empty(),
        "a delivered inbox notice must settle its joined registry row without another injection"
    );
    let delivery = fixture
        .store
        .get_agent_delivery(&recipient_id, "pm_live_notice")
        .unwrap()
        .unwrap();
    assert_eq!(delivery.state, "accepted_delivered");
    assert_eq!(delivery.accepted_disposition.as_deref(), Some("delivered"));
}

#[test]
fn plugin_backed_peer_waits_for_its_pending_notice_instead_of_injecting() {
    let fixture = fixture("peer-pending-notice", true);
    let sender_id = create_agent(&fixture, "Pending Sender", "opencode");
    let recipient_id = create_agent(&fixture, "Pending Recipient", "opencode");
    queue_registry_peer(
        &fixture,
        &recipient_id,
        &sender_id,
        "Pending Sender",
        "pm_pending_notice",
        "wait for the canonical notice",
    );
    Connection::open(&fixture.path)
        .unwrap()
        .execute(
            "UPDATE peer_messages SET to_directory='/plugin/project' WHERE id='pm_pending_notice'",
            [],
        )
        .unwrap();

    assert_eq!(
        agent_registry_ops::recover_residence_work(fixture.store.as_ref(), || Some(
            &fixture.environment
        ))
        .unwrap(),
        0
    );
    assert!(fixture.driver.attempted.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .store
            .get_agent_delivery(&recipient_id, "pm_pending_notice")
            .unwrap()
            .unwrap()
            .state,
        "accepted_queued"
    );
}

#[test]
fn dormant_peer_item_survives_rehosting_and_cursor_replay() {
    let fixture = fixture("peer-dormant-wake-body", true);
    let sender_id = create_agent(&fixture, "Dormant Sender", "opencode");
    let recipient_id = create_agent(&fixture, "Dormant Recipient", "opencode");
    Connection::open(&fixture.path)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id=?1",
            params![recipient_id],
        )
        .unwrap();
    queue_registry_peer(
        &fixture,
        &recipient_id,
        &sender_id,
        "Dormant Sender",
        "pm_dormant_wake",
        "body survives dormancy",
    );
    let target = prefrontal_core_store::inbox::InboxTarget::Head(recipient_id.clone());
    let original = fixture.store.inbox_pending_items(&target).unwrap();
    assert_eq!(original.len(), 1);
    assert!(fixture.driver.delivered.lock().unwrap().is_empty());

    Connection::open(&fixture.path)
        .unwrap()
        .execute(
            r#"UPDATE agent SET residence_machine_id='machine-local',residence_harness='opencode',residence_address_json='{"server":"server-1","session":"ses_dormant_wake","version":1}',residence_epoch=1,residence_state='live' WHERE agent_id=?1"#,
            params![recipient_id],
        )
        .unwrap();
    assert!(fixture.driver.delivered_bodies.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .store
            .get_agent_delivery(&recipient_id, "pm_dormant_wake")
            .unwrap()
            .unwrap()
            .state,
        "accepted_queued"
    );
    fixture
        .store
        .bus_produce_peer(&recipient_id, "pm_dormant_wake")
        .unwrap();
    fixture
        .store
        .bus_produce_peer(&recipient_id, "pm_dormant_wake")
        .unwrap();
    let items = fixture.store.inbox_pending_items(&target).unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].item_id, original[0].item_id);
    assert_eq!(
        items[0].notice.idempotency_key,
        "peer_message:pm_dormant_wake"
    );
    assert!(fixture
        .store
        .list_pending_wake_fires(&recipient_id)
        .unwrap()
        .is_empty());
}

#[test]
fn peer_delivery_without_plugin_channel_has_no_residence_fallback() {
    let fixture = fixture("peer-no-fallback", true);
    let sender = create_agent(&fixture, "Sender", "opencode");
    let recipient = create_agent(&fixture, "Recipient", "opencode");
    queue_registry_peer(
        &fixture,
        &recipient,
        &sender,
        "Sender",
        "pm_no_channel",
        "durable body",
    );
    assert_eq!(
        agent_registry_ops::recover_residence_work(fixture.store.as_ref(), || Some(
            &fixture.environment
        ))
        .unwrap(),
        0
    );
    assert!(fixture.driver.delivered_bodies.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .store
            .get_agent_delivery(&recipient, "pm_no_channel")
            .unwrap()
            .unwrap()
            .state,
        "accepted_queued"
    );
    assert!(
        fixture
            .store
            .list_pending_wake_fires(&recipient)
            .unwrap()
            .is_empty(),
        "only the PEER cursor produces a fire"
    );
}

#[test]
fn transport_availability_never_drives_queue_acceptance_or_recovery() {
    let fixture = fixture("delivery-no-transport-fallback", true);
    let agent = create_agent(&fixture, "Recipient", "opencode");
    fixture.driver.set_delivery_unavailable(true);
    let reply = contact(
        &fixture,
        "agent.deliver",
        deliver_params(&agent, "send-1", 1),
    )
    .unwrap();
    assert_eq!(reply["disposition"], "queued");
    let queued = fixture
        .store
        .get_agent_delivery(&agent, "send-1")
        .unwrap()
        .unwrap();
    assert_eq!(queued.attempts, 0);
    assert_eq!(
        queued.expires_at_ms.unwrap() - queued.queued_at_ms.unwrap(),
        prefrontal_core_store::agent_registry::PEER_DELIVERY_TTL_MS
    );
    fixture.driver.set_delivery_unavailable(false);
    for _ in 0..2 {
        assert_eq!(
            agent_registry_ops::recover_residence_work(fixture.store.as_ref(), || Some(
                &fixture.environment
            ))
            .unwrap(),
            0
        );
    }
    assert!(fixture.driver.attempted.lock().unwrap().is_empty());
    assert_eq!(
        fixture
            .store
            .get_agent_delivery(&agent, "send-1")
            .unwrap()
            .unwrap()
            .state,
        "accepted_queued"
    );
}

#[test]
fn queued_internal_delivery_past_ttl_bounces_exactly_once_to_sender_mutation_proof() {
    let fixture = fixture("internal-delivery-ttl", true);
    let sender_id = create_agent(&fixture, "TTL Sender", "opencode");
    let recipient_id = create_agent(&fixture, "TTL Recipient", "opencode");
    assert_eq!(
        agent_registry_ops::queue_peer_delivery(
            fixture.store.as_ref(),
            &recipient_id,
            "internal-ttl-1",
            Some("internal-ttl-1"),
            None,
            false,
            "TTL Sender",
            Some(&sender_id),
            None,
            "bounded internal message",
            "normal",
        )
        .unwrap(),
        "queued"
    );

    let queued = fixture
        .store
        .get_agent_delivery(&recipient_id, "internal-ttl-1")
        .unwrap()
        .unwrap();
    let queued_at = queued.queued_at_ms.expect("queued delivery has timestamp");
    let expires_at = queued.expires_at_ms.expect("queued delivery has expiry");
    assert_eq!(
        expires_at - queued_at,
        prefrontal_core_store::agent_registry::PEER_DELIVERY_TTL_MS
    );
    assert!(fixture
        .store
        .expire_agent_deliveries(expires_at - 1)
        .unwrap()
        .is_empty());

    let bounce_ids = fixture.store.expire_agent_deliveries(expires_at).unwrap();
    assert_eq!(bounce_ids.len(), 1);
    assert!(fixture
        .store
        .expire_agent_deliveries(expires_at + 1)
        .unwrap()
        .is_empty());

    let original = fixture
        .store
        .get_agent_delivery(&recipient_id, "internal-ttl-1")
        .unwrap()
        .unwrap();
    assert_eq!(
        original.failure_reason.as_deref(),
        Some("delivery_ttl_expired")
    );
    assert_eq!(original.bounced_at_ms, Some(expires_at));
    let bounce = fixture
        .store
        .get_agent_delivery(&sender_id, &bounce_ids[0])
        .unwrap()
        .unwrap();
    assert_eq!(bounce.state, "accepted_queued");
    assert_eq!(
        bounce.sender_agent_id, None,
        "a bounce must not bounce again"
    );
    let body: Value = serde_json::from_slice(&bounce.canonical_body_bytes).unwrap();
    assert_eq!(
        body.pointer("/delivery_failure/reason"),
        Some(&json!("delivery_ttl_expired"))
    );
    assert_eq!(
        body.pointer("/delivery_failure/delivery_id"),
        Some(&json!("internal-ttl-1"))
    );
    assert!(body["content"].as_str().unwrap().contains("TTL Recipient"));
}

#[test]
fn registry_recovery_expires_deliveries_without_a_flip_environment() {
    let fixture = fixture("expiry-only-recovery", true);
    let sender = create_agent(&fixture, "Sender", "opencode");
    let recipient = create_agent(&fixture, "Recipient", "opencode");
    queue_registry_peer(
        &fixture,
        &recipient,
        &sender,
        "Sender",
        "pm_expired",
        "expired",
    );
    Connection::open(&fixture.path).unwrap().execute(
        "UPDATE agent_delivery SET queued_at_ms=1,expires_at_ms=2 WHERE agent_id=?1 AND delivery_id='pm_expired'",
        [&recipient],
    ).unwrap();
    let recover = || {
        agent_registry_ops::recover_residence_work::<FakeEnvironment, &FakeEnvironment>(
            &fixture.store,
            || panic!("expiry must not create a flip environment"),
        )
        .unwrap()
    };
    assert_eq!(recover(), 1);
    assert_eq!(recover(), 0);
    assert_eq!(
        fixture
            .store
            .get_agent_delivery(&recipient, "pm_expired")
            .unwrap()
            .unwrap()
            .failure_reason
            .as_deref(),
        Some("delivery_ttl_expired")
    );
}

#[test]
fn internal_delivery_attempt_cap_bounces_once_mutation_proof() {
    let fixture = fixture("internal-delivery-attempt-cap", true);
    let sender_id = create_agent(&fixture, "Attempt Sender", "opencode");
    let recipient_id = create_agent(&fixture, "Attempt Recipient", "opencode");
    agent_registry_ops::queue_peer_delivery(
        fixture.store.as_ref(),
        &recipient_id,
        "internal-attempt-1",
        Some("internal-attempt-1"),
        None,
        false,
        "Attempt Sender",
        Some(&sender_id),
        None,
        "retry me",
        "normal",
    )
    .unwrap();

    for attempt in 1..prefrontal_core_store::agent_registry::DELIVERY_FAILURE_CAP {
        assert!(fixture
            .store
            .record_agent_delivery_failure(&recipient_id, "internal-attempt-1", attempt)
            .unwrap()
            .is_none());
    }
    let bounce_id = fixture
        .store
        .record_agent_delivery_failure(
            &recipient_id,
            "internal-attempt-1",
            prefrontal_core_store::agent_registry::DELIVERY_FAILURE_CAP,
        )
        .unwrap()
        .expect("the fifth failure creates the sender bounce");
    assert!(fixture
        .store
        .record_agent_delivery_failure(&recipient_id, "internal-attempt-1", 6)
        .unwrap()
        .is_none());

    let original = fixture
        .store
        .get_agent_delivery(&recipient_id, "internal-attempt-1")
        .unwrap()
        .unwrap();
    assert_eq!(
        original.attempts,
        prefrontal_core_store::agent_registry::DELIVERY_FAILURE_CAP
    );
    assert_eq!(
        original.failure_reason.as_deref(),
        Some("delivery_attempts_exhausted")
    );
    let bounce = fixture
        .store
        .get_agent_delivery(&sender_id, &bounce_id)
        .unwrap()
        .unwrap();
    let body: Value = serde_json::from_slice(&bounce.canonical_body_bytes).unwrap();
    assert_eq!(
        body.pointer("/delivery_failure/reason"),
        Some(&json!("delivery_attempts_exhausted"))
    );
}

#[test]
fn unknown_transport_shaped_reason_queues_with_bounded_ttl_mutation_proof() {
    let fixture = fixture("unknown-transport-reason", true);
    let sender_id = create_agent(&fixture, "Classifier Sender", "opencode");
    let recipient_id = create_agent(&fixture, "Classifier Recipient", "opencode");
    fixture
        .driver
        .set_health_unreachable_reason(Some("opencode_new_transport_gap"));

    let reply = contact(
        &fixture,
        "agent.deliver",
        json!({
            "agent_id": recipient_id,
            "delivery_id": "unknown-transport-1",
            "body": {
                "kind": "peer_message",
                "from_agent": "Classifier Sender",
                "content": "survive vocabulary drift"
            },
            "urgency": "normal"
        }),
    )
    .unwrap();
    assert_eq!(reply["disposition"], "queued");
    let queued = fixture
        .store
        .get_agent_delivery(&recipient_id, "unknown-transport-1")
        .unwrap()
        .unwrap();
    assert_eq!(queued.sender_agent_id.as_deref(), Some(sender_id.as_str()));
    assert_eq!(queued.attempts, 0);
    assert_eq!(
        queued.expires_at_ms.unwrap() - queued.queued_at_ms.unwrap(),
        prefrontal_core_store::agent_registry::PEER_DELIVERY_TTL_MS
    );
}

#[test]
fn dispose_agent_bounces_queued_rows_with_reason_and_counts_reply_mutation_proof() {
    let fixture = fixture("dispose-delivery-drain", true);
    let sender_id = create_agent(&fixture, "Dispose Sender", "opencode");
    let recipient_id = create_agent(&fixture, "Dispose Recipient", "opencode");
    for delivery_id in ["dispose-queued-1", "dispose-queued-2"] {
        agent_registry_ops::queue_peer_delivery(
            fixture.store.as_ref(),
            &recipient_id,
            delivery_id,
            Some(delivery_id),
            None,
            false,
            "Dispose Sender",
            Some(&sender_id),
            None,
            delivery_id,
            "normal",
        )
        .unwrap();
    }

    let disposed = agent_registry_ops::dispatch(
        "agent.dispose",
        json!({ "agent_id": recipient_id }),
        fixture.store.as_ref(),
    )
    .unwrap();
    assert_eq!(disposed["gone"]["reason"], "deleted");
    assert_eq!(disposed["bounced_deliveries"], 2);
    let replay = agent_registry_ops::dispatch(
        "agent.dispose",
        json!({ "agent_id": recipient_id }),
        fixture.store.as_ref(),
    )
    .unwrap();
    assert_eq!(replay, disposed, "dispose replay preserves the drain count");

    for delivery_id in ["dispose-queued-1", "dispose-queued-2"] {
        let original = fixture
            .store
            .get_agent_delivery(&recipient_id, delivery_id)
            .unwrap()
            .unwrap();
        assert_eq!(original.failure_reason.as_deref(), Some("agent_disposed"));
        assert!(original.bounced_at_ms.is_some());
    }
    let bounces = fixture
        .store
        .list_agent_deliveries_by_state(Some(&sender_id), "accepted_queued")
        .unwrap();
    assert_eq!(bounces.len(), 2);
    for bounce in bounces {
        let body: Value = serde_json::from_slice(&bounce.canonical_body_bytes).unwrap();
        assert_eq!(
            body.pointer("/delivery_failure/reason"),
            Some(&json!("agent_disposed"))
        );
    }
}

#[test]
fn legacy_prepared_delivery_requires_acceptance_before_bus_production() {
    let fixture = fixture("delivery-legacy-prepared", true);
    let agent = create_agent(&fixture, "Recipient", "opencode");
    let body = br#"{"value":1}"#;
    let begin = fixture
        .store
        .begin_agent_delivery(
            &agent,
            "prepared-1",
            &"a".repeat(64),
            body,
            "normal",
            None,
            None,
        )
        .unwrap();
    assert!(matches!(
        begin,
        prefrontal_core_store::agent_registry::BeginDelivery::Prepared { .. }
    ));
    let target = prefrontal_core_store::inbox::InboxTarget::Head(agent.clone());
    assert!(fixture
        .store
        .inbox_pending_items(&target)
        .unwrap()
        .is_empty());
    assert_eq!(
        agent_registry_ops::recover_residence_work(fixture.store.as_ref(), || Some(
            &fixture.environment
        ))
        .unwrap(),
        0
    );
    assert!(fixture.driver.delivered.lock().unwrap().is_empty());
    assert!(fixture
        .store
        .bus_lookup(&prefrontal_core_store::bus_peer::message_id(
            &agent,
            "prepared-1"
        ))
        .unwrap()
        .is_none());
    fixture
        .store
        .queue_agent_delivery(
            &agent,
            Some("prepared-1"),
            &"a".repeat(64),
            body,
            "normal",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert!(fixture
        .store
        .bus_lookup(&prefrontal_core_store::bus_peer::message_id(
            &agent,
            "prepared-1"
        ))
        .unwrap()
        .is_some());
    fixture
        .store
        .bus_produce_peer(&agent, "prepared-1")
        .unwrap();
    fixture
        .store
        .bus_produce_peer(&agent, "prepared-1")
        .unwrap();
    let items = fixture.store.inbox_pending_items(&target).unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].notice.idempotency_key, "peer_message:prepared-1");
    assert!(fixture
        .store
        .list_pending_wake_fires(&agent)
        .unwrap()
        .is_empty());
    assert!(fixture.driver.delivered.lock().unwrap().is_empty());
}

#[test]
fn activation_boundary_precedes_target_reads_and_marker_enters_real_ladder() {
    let fixture = fixture("activation", false);
    let marker_driven = struct_marker_agreement();
    let deliver = || {
        agent_registry_ops::dispatch_with_residence(
            "agent.deliver",
            deliver_params("missing", "d1", 1),
            fixture.store.as_ref(),
            &agent_registry_ops::DisabledWorkspaceAuthority,
            &marker_driven,
            &fixture.environment,
            &agent_registry_ops::RegistryCaller::Operator,
        )
        .unwrap_err()
    };
    assert_eq!(deliver().code, "registry_not_activated");
    activate(&fixture.path);
    assert_eq!(deliver().code, "unknown_agent");
}

fn struct_marker_agreement() -> impl AuthorityAgreement {
    struct Marker;
    impl AuthorityAgreement for Marker {
        fn evaluate(&self) -> AuthorityAgreementState {
            AuthorityAgreementState::ReplicaActive
        }
    }
    Marker
}

#[test]
fn registry_checks_storage_faults_unknown_agents_and_competing_flips() {
    let fixture = fixture("precedence", true);
    assert_eq!(
        contact(
            &fixture,
            "agent.deliver",
            deliver_params("missing", "d0", 1)
        )
        .unwrap_err()
        .code,
        "unknown_agent"
    );
    let agent_id = create_agent(&fixture, "Ordering", "opencode");
    begin_flip(&fixture, &agent_id);
    assert_eq!(
        contact(
            &fixture,
            "agent.deliver",
            deliver_params(&agent_id, "d1", 1)
        )
        .unwrap_err()
        .code,
        "residence_busy"
    );

    Connection::open(&fixture.path)
        .unwrap()
        .execute("DROP TABLE agent_identity_cutover", [])
        .unwrap();
    let marker = struct_marker_agreement();
    let error = agent_registry_ops::dispatch_with_residence(
        "agent.deliver",
        deliver_params("missing", "d2", 1),
        fixture.store.as_ref(),
        &agent_registry_ops::DisabledWorkspaceAuthority,
        &marker,
        &fixture.environment,
        &agent_registry_ops::RegistryCaller::Operator,
    )
    .unwrap_err();
    assert_eq!(error.code, "transient_storage_failure");
}

#[test]
fn interrupted_flip_recovers_from_each_nonterminal_phase() {
    for (index, phase) in [
        "prepared",
        "source_drained",
        "source_revoked",
        "destination_minted",
        "destination_materialized",
    ]
    .into_iter()
    .enumerate()
    {
        let fixture = fixture(&format!("recover-{phase}"), true);
        let agent_id = create_agent(&fixture, &format!("Recover {index}"), "opencode");
        begin_flip(&fixture, &agent_id);
        if matches!(
            phase,
            "source_drained" | "source_revoked" | "destination_minted" | "destination_materialized"
        ) {
            fixture
                .store
                .advance_residence_flip(&agent_id, "f1", "prepared", "source_drained", 11)
                .unwrap();
        }
        if matches!(
            phase,
            "source_revoked" | "destination_minted" | "destination_materialized"
        ) {
            fixture
                .store
                .advance_residence_flip(&agent_id, "f1", "source_drained", "source_revoked", 12)
                .unwrap();
        }
        if matches!(phase, "destination_minted" | "destination_materialized") {
            fixture
                .store
                .mint_flip_destination(&agent_id, "f1", 13)
                .unwrap();
        }
        if phase == "destination_materialized" {
            fixture
                .store
                .advance_residence_flip(
                    &agent_id,
                    "f1",
                    "destination_minted",
                    "destination_materialized",
                    14,
                )
                .unwrap();
        }
        let flip = fixture
            .store
            .get_residence_flip(&agent_id, "f1")
            .unwrap()
            .unwrap();
        let recovered =
            agent_registry_ops::recover_flip(fixture.store.as_ref(), &fixture.environment, flip)
                .unwrap();
        assert_eq!(recovered.phase, "completed", "phase {phase}");
        assert_eq!(
            fixture
                .store
                .get_agent_row(&agent_id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap()
                .epoch,
            1,
            "phase {phase}"
        );
    }
}

#[test]
fn local_machine_binding_mints_once_and_reads_for_validation() {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let path = prefrontal_test_support::scratch_root().join(format!(
        "registry-binding-{}-{nanos}-{serial}.sqlite",
        std::process::id()
    ));
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("registry-binding-{}-{serial}", std::process::id()),
            path.to_string_lossy().to_string(),
        ))
        .unwrap(),
    );
    let bindings = MachineBindingRegistry::new(store, "local-daemon-identity");
    let first = bindings.ensure_local().unwrap();
    let replay = bindings.ensure_local().unwrap();
    assert_eq!(first, replay);
    assert_eq!(first.rebind_generation, 1);
    assert_eq!(first.local_identity, "local-daemon-identity");
    assert_eq!(
        bindings
            .read(&first.machine_id)
            .unwrap()
            .unwrap()
            .pairing_state,
        "local"
    );
}

#[test]
fn unbound_remote_refuses_before_fake_transport_selection() {
    let fixture = fixture("unbound-remote", true);
    let agent_id = create_agent_without_binding_fixture(&fixture);
    let remote = Arc::new(FakeRemoteResidenceTransport::forwarding(
        fixture.driver.clone(),
    ));
    remote.fail_when_called();
    let environment = remote_environment(&fixture, remote.clone());

    let error = contact_with_environment(
        &fixture,
        &environment,
        "agent.deliver",
        deliver_params(&agent_id, "never-paired", 1),
    )
    .unwrap_err();
    assert_eq!(error.code, "health_unreachable");
    assert!(error.message.contains("never_paired"));
    assert_eq!(remote.total_calls(), 0);
}

#[test]
fn remote_delivery_acceptance_does_not_contact_the_disabled_transport() {
    let fixture = fixture("production-remote", true);
    enroll_remote_binding(&fixture, "machine-production-remote", "paired");
    let agent_id = create_agent_at(
        &fixture,
        "Production Remote",
        "opencode",
        "machine-production-remote",
        "remote-session",
    );
    let environment = production_environment(&fixture);

    let reply = contact_with_environment(
        &fixture,
        &environment,
        "agent.deliver",
        deliver_params(&agent_id, "remote-disabled", 1),
    )
    .unwrap();
    assert_eq!(reply["disposition"], "queued");
}

#[tokio::test]
async fn query_reachability_uses_binding_provenance_without_contacting_remote_transport() {
    let fixture = fixture("reachability", true);
    enroll_remote_binding(&fixture, "machine-paired", "paired");
    enroll_remote_binding(&fixture, "machine-revoked", "revoked");
    enroll_remote_binding(
        &fixture,
        "machine-transport-disabled",
        "remote_not_activated",
    );
    let paired = create_agent_at(
        &fixture,
        "Paired Remote",
        "opencode",
        "machine-paired",
        "paired-session",
    );
    let revoked = create_agent_at(
        &fixture,
        "Revoked Remote",
        "opencode",
        "machine-revoked",
        "revoked-session",
    );
    let disabled = create_agent_at(
        &fixture,
        "Disabled Remote",
        "opencode",
        "machine-transport-disabled",
        "disabled-session",
    );
    let unbound = create_agent_without_binding_fixture(&fixture);
    let roster_agent = create_workspace_head_at(&fixture, "Roster Remote", "machine-revoked");
    let remote = Arc::new(FakeRemoteResidenceTransport::forwarding(
        fixture.driver.clone(),
    ));
    let environment = remote_environment(&fixture, remote.clone());

    let resolved = contact_with_environment(
        &fixture,
        &environment,
        "agent.resolve",
        json!({ "agent_id": paired }),
    )
    .unwrap();
    assert_eq!(
        resolved["agent"]["reachability"],
        json!({ "state": "unreachable", "reason": "remote_not_activated" })
    );

    let listed = contact_with_environment(&fixture, &environment, "agent.list", json!({})).unwrap();
    let reachability_for = |agent_id: &str| {
        listed["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|agent| agent["agent_id"] == agent_id)
            .unwrap()["reachability"]
            .clone()
    };
    assert_eq!(
        reachability_for(&revoked),
        json!({ "state": "unreachable", "reason": "revoked" })
    );
    assert_eq!(
        reachability_for(&disabled),
        json!({ "state": "unreachable", "reason": "remote_not_activated" })
    );
    assert_eq!(
        reachability_for(&unbound),
        json!({ "state": "unreachable", "reason": "never_paired" })
    );

    fixture
        .store
        .replace_agent_placement(
            &prefrontal_core_store::agent_identity_replica::PlacementSnapshot {
                watermark: "reachability-fixture".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: vec![],
            },
        )
        .unwrap();
    let roster = agent_registry_ops::dispatch_peer_roster_with_projects(
        json!({ "workspace_id": "workspace-1" }),
        fixture.store.as_ref(),
        &EmptyProjects,
    )
    .await
    .unwrap();
    assert_eq!(roster["peers"][0]["agent_id"], roster_agent);
    assert_eq!(
        roster["peers"][0]["reachability"],
        json!({ "state": "unreachable", "reason": "revoked" })
    );
    assert_eq!(remote.total_calls(), 0);
}
