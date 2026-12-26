use super::*;
use crate::bus::entorhinal_changes::Refresh;
use crate::catalog_blob::digest;
use crate::catalog_consumer::{
    tests::tar, CatalogConsumer, PersonaRoleReadState, CHECK_OP, PREFETCH_OP,
};
use crate::catalog_generation::PinState;
use crate::persona::role::contract::workers::worker_contract;
use crate::persona::role::roots::{
    resolve_role_layers, select_role_layers, RoleRootInputs, RoleTier, SelectedRoleLayer,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::poll;
use prefrontal_test_support::ScratchDir;
use std::collections::VecDeque;
use std::sync::Mutex as SyncMutex;
use std::time::Duration;
use subc_protocol::Principal;
use tokio::time::{advance, Instant};

#[path = "catalog_publication_tests.rs"]
mod publication;

const CONTRACT: &str = "prefrontal/worker.swe@1";
const PROMPT: &str = "prompt.jinja";
const STATUS: &[u8] = include_bytes!("../../../test-vectors/catalog-install-target-v1/status.json");
const DETACH: &[u8] =
    include_bytes!("../../../test-vectors/catalog-install-target-v1/detach-from-lock.json");

fn vectors(bytes: &[u8]) -> Vec<Value> {
    serde_json::from_slice(bytes).unwrap()
}

fn vector_case<'a>(records: &'a [Value], name: &str) -> &'a Value {
    records
        .iter()
        .find(|record| record["case"] == name)
        .unwrap()
}

fn reply_bytes(record: &Value) -> &[u8] {
    record["reply_bytes"].as_str().unwrap().as_bytes()
}

struct CapturedAck<'a>(&'a Value);

#[async_trait::async_trait]
impl CatalogWire for CapturedAck<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        let captured: Value =
            serde_json::from_str(self.0["request_bytes"].as_str().unwrap()).unwrap();
        assert_eq!(json!({"method": method, "params": params}), captured);
        if self.0["outcome"] == "error" {
            return Err(serde_json::from_value(self.0["error"].clone()).unwrap());
        }
        Ok(reply_bytes(self.0).to_vec())
    }
}

#[derive(Default)]
struct Wire {
    generations: SyncMutex<Value>,
    read_replies: SyncMutex<VecDeque<Result<Vec<u8>, CatalogRefusal>>>,
    ack_refusals: SyncMutex<VecDeque<&'static str>>,
    blobs: BTreeMap<String, Vec<u8>>,
    unreadable_blob: SyncMutex<Option<String>>,
    requests: SyncMutex<Vec<String>>,
    active_at_ack: SyncMutex<Vec<Option<CatalogPin>>>,
    consumer: Option<Arc<InstallRoleConsumer>>,
}

impl Wire {
    fn install_reads(&self) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|op| *op == INSTALL_GENERATION_OP)
            .count()
    }

    fn answer(&self, active: Value, ready: Vec<Value>) {
        self.answer_at(7, active, ready);
    }

    fn answer_at(&self, journal: u64, active: Value, ready: Vec<Value>) {
        let selected = ready.last().unwrap_or(&active);
        let locked: Vec<_> = selected["closure"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|pin| json!({"name": pin["name"], "incarnation": pin["incarnation"]}))
            .collect();
        *self.generations.lock().unwrap() =
            json!({"generation": journal, "locked": locked, "active": active, "ready": ready});
    }

    fn package(&mut self, name: &str, version: &str, prompt: &[u8]) -> CatalogPin {
        self.role(
            name,
            version,
            prompt,
            CONTRACT,
            &["code.read/v1", "code.edit/v1"],
        )
    }

    fn role(
        &mut self,
        name: &str,
        version: &str,
        prompt: &[u8],
        contract: &str,
        tags: &[&str],
    ) -> CatalogPin {
        let manifest = serde_json::to_vec(&json!({
            "schema": "ck-package/v1", "name": name, "version": version, "kind": "role",
            "summary": "Test worker role", "license": "MIT", "source": "https://example.test/role",
            "requires": {"capabilities": [], "packages": {}},
            "files": [{"path": PROMPT, "sha256": digest(prompt), "bytes": prompt.len()}],
            "body": {"prompt": PROMPT, "implements": contract, "capabilities": tags},
        }))
        .unwrap();
        let archive = tar(&[("ck.json", &manifest), (PROMPT, prompt)]);
        let (manifest_sha256, archive_sha256) = (digest(&manifest), digest(&archive));
        self.blobs.insert(manifest_sha256.clone(), manifest);
        self.blobs.insert(archive_sha256.clone(), archive);
        CatalogPin {
            incarnation: Some("41".repeat(16)),
            name: name.into(),
            version: version.into(),
            kind: PackageKind::Role,
            manifest_sha256,
            archive_sha256,
            github: None,
            publisher_fingerprint: "03".repeat(32),
            publisher: None,
            root: false,
        }
    }
}

#[async_trait::async_trait]
impl CatalogWire for Wire {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        self.requests.lock().unwrap().push(method.to_owned());
        let result = match method {
            INSTALL_GENERATION_OP => {
                assert_eq!(params, json!({}));
                if let Some(reply) = self.read_replies.lock().unwrap().pop_front() {
                    return reply;
                }
                self.generations.lock().unwrap().clone()
            }
            "catalog.read_blob" => {
                assert_eq!(params["offset"], 0);
                let sha256 = params["sha256"].as_str().unwrap();
                if self.unreadable_blob.lock().unwrap().as_deref() == Some(sha256) {
                    return Err(CatalogRefusal::named("catalog_unavailable", Value::Null));
                }
                let bytes = self.blobs.get(sha256).ok_or_else(|| {
                    CatalogRefusal::named("blob_unknown", json!({"sha256": sha256}))
                })?;
                json!({"offset": 0, "total": bytes.len(), "bytes": STANDARD.encode(bytes)})
            }
            ACK_ACTIVATION_OP => {
                let active = self.consumer.as_ref().unwrap().active();
                assert!(self.consumer.as_ref().unwrap().ready_snapshot().is_some());
                let generation = self.generations.lock().unwrap()["ready"]
                    .as_array()
                    .unwrap()
                    .last()
                    .unwrap()
                    .clone();
                assert_eq!(
                    params,
                    json!({"target": "install", "generation": generation["generation_id"]})
                );
                assert_eq!(
                    active.generation_id.as_deref(),
                    generation["generation_id"].as_str()
                );
                self.active_at_ack
                    .lock()
                    .unwrap()
                    .push(active.role(CONTRACT).cloned());
                if let Some(code) = self.ack_refusals.lock().unwrap().pop_front() {
                    return Err(CatalogRefusal::named(code, Value::Null));
                }
                // Another consumer can still owe an ack; this reply stays ready.
                json!({"generation": generation})
            }
            _ => panic!("unexpected call {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
    }
}

fn generation(id: &str, state: &str, pins: &[CatalogPin]) -> Value {
    json!({
        "target": "install", "generation_id": id, "state": state, "closure": pins,
        "pin_digest": digest(id.as_bytes()), "created_at_ms": 100, "activated_at_ms": null,
        "error": null,
    })
}

#[tokio::test]
async fn worker_launch_tracks_the_published_computer_pin_without_an_alfonso() {
    use crate::persona::role::launch::WorkerRoleSource;

    let root = ScratchDir::new("catalog-worker-launch-computer");
    let mut wire = Wire::default();
    let a = wire.package("@cortexkit/role-a", "1.0.0", b"First role");
    let b = wire.package("@cortexkit/role-b", "2.0.0", b"Second role");
    let cache = BlobCache::new(root.path().join("blobs"));
    let installed = InstallRoleConsumer::default();
    let wire = Arc::new(wire);
    let consumer = CatalogConsumer::new(wire.clone(), cache.clone());
    let contract = worker_contract(CONTRACT).unwrap();
    let builtin = consumer
        .select_worker_role(contract, &installed.active(), None, None)
        .unwrap();
    wire.answer(
        generation("first", "active", std::slice::from_ref(&a)),
        vec![],
    );
    installed.refresh(&cache, wire.as_ref()).await.unwrap();
    let first = consumer
        .select_worker_role(contract, &installed.active(), None, None)
        .unwrap();
    assert_eq!(first.choice.id, "@cortexkit/role-a@1.0.0");
    assert_eq!(first.choice.source, WorkerRoleSource::Computer);
    assert!(consumer.catalog_role_launch(&first).unwrap().is_some());
    assert_eq!(
        consumer
            .select_worker_role(contract, &installed.active(), None, Some(&builtin.choice))
            .unwrap()
            .choice,
        builtin.choice
    );

    wire.answer(generation("second", "active", &[b]), vec![]);
    installed.refresh(&cache, wire.as_ref()).await.unwrap();
    let selected = consumer
        .select_worker_role(contract, &installed.active(), None, Some(&first.choice))
        .unwrap();
    assert_eq!(selected.choice.id, "@cortexkit/role-b@2.0.0");
    assert!(selected.reselected);

    wire.answer(Value::Null, vec![]);
    installed.refresh(&cache, wire.as_ref()).await.unwrap();
    let selected = consumer
        .select_worker_role(contract, &installed.active(), None, Some(&first.choice))
        .unwrap();
    assert_eq!(selected.choice, builtin.choice);
    assert!(selected.reselected);
    assert!(consumer.catalog_role_launch(&selected).unwrap().is_none());
}

fn role_layers(root: &ScratchDir) -> Vec<crate::persona::role::ResolvedRoleLayer> {
    let inputs = RoleRootInputs {
        home: root.path().join("home"),
        project_root: Some(root.path().join("project")),
        project_id: None,
        workspace_id: Some("workspace".into()),
    };
    let layers = resolve_role_layers(&inputs, "mason").unwrap();
    assert_eq!(
        layers.iter().map(|layer| layer.tier).collect::<Vec<_>>(),
        [RoleTier::Base]
    );
    layers
}

#[tokio::test]
async fn catalog_install_activates_before_ack_and_preserves_role_layer_precedence() {
    let root = ScratchDir::new("catalog-install");
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(consumer.clone()),
        ..Default::default()
    };
    let pin = wire.package(
        "@cortexkit/role-default",
        "1.0.0",
        b"Computer-wide prompt\n",
    );
    let delegate = wire.package("@cortexkit/role-delegate", "1.0.0", b"Alfonso prompt\n");
    let ready = generation("g1", "ready", std::slice::from_ref(&pin));

    let layers = role_layers(&root);
    assert_eq!(
        select_role_layers(CONTRACT, None, &consumer.active(), layers.clone())[0],
        SelectedRoleLayer::Existing(layers[0].clone())
    );
    wire.answer(Value::Null, vec![ready]);
    consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(*wire.active_at_ack.lock().unwrap(), vec![Some(pin.clone())]);
    assert_eq!(
        *wire.requests.lock().unwrap(),
        [
            INSTALL_GENERATION_OP,
            "catalog.read_blob",
            "catalog.read_blob",
            ACK_ACTIVATION_OP
        ]
    );

    let active = consumer.active();
    assert_eq!(active.role(CONTRACT), Some(&pin));
    assert_eq!(
        cache.read(&pin.manifest_sha256).unwrap().as_ref(),
        wire.blobs.get(&pin.manifest_sha256)
    );
    assert_eq!(
        cache.read(&pin.archive_sha256).unwrap().as_ref(),
        wire.blobs.get(&pin.archive_sha256)
    );
    assert_eq!(
        select_role_layers(CONTRACT, None, &active, layers.clone()),
        [SelectedRoleLayer::CatalogBase(&pin)]
    );
    assert_eq!(
        select_role_layers(CONTRACT, Some(&delegate), &active, layers.clone()),
        [SelectedRoleLayer::CatalogBase(&delegate)]
    );

    consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(
        wire.active_at_ack.lock().unwrap().len(),
        1,
        "a ready ack is already recorded"
    );

    wire.answer(
        generation("g1", "active", &[pin]),
        vec![generation("g2", "ready", &[])],
    );
    consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(wire.active_at_ack.lock().unwrap().last(), Some(&None));
    assert!(consumer.active().role(CONTRACT).is_none());
    assert_eq!(
        select_role_layers(CONTRACT, None, &consumer.active(), layers.clone()),
        layers
            .into_iter()
            .map(SelectedRoleLayer::Existing)
            .collect::<Vec<_>>()
    );
}

/// The install set is shared by every catalog consumer, so a generation that
/// also holds memory profiles, abilities and kinds added after this build still
/// activates prefrontal's own packages.
#[tokio::test]
async fn catalog_install_reads_past_kinds_other_consumers_own() {
    let root = ScratchDir::new("catalog-install-other-kinds");
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(consumer.clone()),
        ..Default::default()
    };
    let pin = wire.package("@cortexkit/role-default", "1.0.0", b"Role prompt\n");
    let mut ready = generation("g1", "ready", std::slice::from_ref(&pin));
    for (name, kind) in [
        ("@cortexkit/memory-swe", "memory-profile"),
        ("@cortexkit/ability-install-check", "ability"),
        ("@cortexkit/future-thing", "kind-from-a-later-catalog"),
    ] {
        let mut other = serde_json::to_value(&pin).unwrap();
        other["name"] = json!(name);
        other["kind"] = json!(kind);
        other["manifest_sha256"] = json!("0a".repeat(32));
        other["archive_sha256"] = json!("0b".repeat(32));
        ready["closure"].as_array_mut().unwrap().push(other);
    }
    wire.answer(Value::Null, vec![ready]);

    consumer.refresh(&cache, &wire).await.unwrap();

    assert_eq!(consumer.active().role(CONTRACT), Some(&pin));
    assert_eq!(*wire.active_at_ack.lock().unwrap(), vec![Some(pin)]);
}

#[tokio::test]
async fn catalog_install_bad_blob_and_bad_role_keep_the_previous_generation() {
    let root = ScratchDir::new("catalog-install-refuse");
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = InstallRoleConsumer::default();
    let mut wire = Wire::default();
    let pin = wire.package("@cortexkit/role-default", "1.0.0", b"Known good\n");
    let active = generation("g1", "active", std::slice::from_ref(&pin));
    let corrupt = wire.package(&pin.name, "2.0.0", b"Unverified\n");
    wire.blobs
        .insert(corrupt.archive_sha256.clone(), b"Wrong bytes".to_vec());
    let invalid = wire.package(&pin.name, "3.0.0", b"\xff");
    let duplicate = wire.package("@cortexkit/role-duplicate", "1.0.0", b"Second default\n");

    for (id, pins) in [
        ("corrupt", vec![corrupt]),
        ("invalid", vec![invalid]),
        ("ambiguous", vec![pin.clone(), duplicate]),
    ] {
        wire.answer(active.clone(), vec![generation(id, "ready", &pins)]);
        consumer.refresh(&cache, &wire).await.unwrap();
        consumer.refresh(&cache, &wire).await.unwrap();
        assert_eq!(consumer.active().role(CONTRACT), Some(&pin));
        assert_eq!(consumer.active().generation_id.as_deref(), Some("g1"));
        assert!(!wire
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|op| op == ACK_ACTIVATION_OP));
    }
    assert_eq!(
        consumer.progress.lock().await.logged_generations,
        HashSet::from([
            "corrupt".to_owned(),
            "invalid".to_owned(),
            "ambiguous".to_owned(),
        ])
    );
}

#[tokio::test(start_paused = true)]
async fn catalog_install_gate_waits_for_a_successful_publish_and_keeps_it_on_failure() {
    let root = ScratchDir::new("catalog-install-first-publish");
    let mut wire = Wire::default();
    let pin = wire.package(
        "@cortexkit/role-default",
        "1.0.0",
        b"First published prompt",
    );
    let replacement = wire.package(&pin.name, "2.0.0", b"Replacement prompt");
    let wire = Arc::new(wire);
    let consumer = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
    let contract = worker_contract(CONTRACT).unwrap();
    let wake = Refresh::default();
    let mut follower = Box::pin(consumer.follow_install_roles(&wake));

    assert!(matches!(
        consumer.install_role_read_state(),
        InstallRoleReadState::Unattempted
    ));
    assert!(poll!(&mut follower).is_pending()); // The first generation reply is unreadable.
    assert!(matches!(
        consumer.install_role_read_state(),
        InstallRoleReadState::Failed(_)
    ));
    wire.answer(
        generation("first", "active", std::slice::from_ref(&pin)),
        vec![],
    );
    *wire.unreadable_blob.lock().unwrap() = Some(pin.archive_sha256.clone());
    advance(READ_RETRY_INITIAL).await;
    assert!(poll!(&mut follower).is_pending());
    let InstallRoleReadState::Failed(error) = consumer.install_role_read_state() else {
        panic!("a blob fetch failure cannot publish the first generation");
    };
    assert_eq!(error.code, "catalog_unavailable");

    let start = Instant::now();
    let mut wait = Box::pin(consumer.wait_for_worker_roles(contract, None));
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(9)).await;
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(1)).await;
    let refusal = wait.await.unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert_eq!(refusal.code, "catalog_roles_unavailable");
    assert!(refusal.retryable);
    // The read itself failed, so the refusal names it instead of promising seconds.
    assert_eq!(refusal.details["retry_after_ms"], 60_000);
    assert_eq!(refusal.details["read_error"], "catalog_unavailable");
    assert!(refusal
        .message
        .starts_with("Prefrontal can't read this computer's installed worker roles from Entorhinal (catalog_unavailable)"));

    let start = Instant::now();
    let mut wait = Box::pin(consumer.wait_for_worker_roles(contract, None));
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(3)).await;
    *wire.unreadable_blob.lock().unwrap() = None;
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    let published = wait.await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(3));
    assert_eq!(published.role(CONTRACT), Some(&pin));

    wire.answer(
        generation("next", "active", std::slice::from_ref(&replacement)),
        vec![],
    );
    *wire.unreadable_blob.lock().unwrap() = Some(replacement.archive_sha256.clone());
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    let retained = consumer
        .wait_for_worker_roles(contract, None)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&retained, &published));
}

#[tokio::test(start_paused = true)]
async fn catalog_install_reads_the_released_reply_without_a_journal_generation() {
    // Agents and Projects (Entorhinal) releases before its install-set release
    // send no top-level `generation` and omit `pending_error` when there is none. An empty
    // target there means "no installed roles", so built-in roles serve.
    let root = ScratchDir::new("catalog-install-released-reply");
    let wire = Arc::new(Wire::default());
    *wire.generations.lock().unwrap() = json!({"active": null, "locked": [], "ready": []});
    let consumer = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
    consumer.read_install_target().await.unwrap();
    let contract = worker_contract(CONTRACT).unwrap();
    let ready = consumer
        .wait_for_worker_roles(contract, None)
        .await
        .unwrap();
    assert!(ready.generation_id.is_none());
}

#[tokio::test(start_paused = true)]
async fn catalog_install_gate_gives_install_and_persona_one_budget() {
    let root = ScratchDir::new("catalog-install-persona-gate");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "catalog-install-persona-gate",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let wire = Arc::new(Wire::default());
    let consumer = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
    consumer.attach_install_store(Arc::clone(&store));
    let contract = worker_contract(CONTRACT).unwrap();
    let agent = "agent_fixture";
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation)
                 VALUES (?1,'@example/persona',1,1,'person','inc')",
                [agent],
            )
        })
        .unwrap();

    let start = Instant::now();
    let mut wait = Box::pin(consumer.wait_for_worker_roles(contract, Some(agent)));
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(3)).await;
    // The target has been read, but this persona is still locked and unready.
    *wire.generations.lock().unwrap() = json!({"generation":7,"locked":[{"name":"@example/persona","incarnation":"inc"}],"active":null,"ready":[]});
    consumer.read_install_target().await.unwrap();
    let ready = consumer
        .wait_for_worker_roles(contract, None)
        .await
        .unwrap();
    assert!(ready.generation_id.is_none());
    assert_eq!(
        consumer.persona_role_read_state(agent),
        PersonaRoleReadState::Unattempted
    );
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(6)).await;
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(1)).await;
    let refusal = wait.await.unwrap_err();
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert_eq!(refusal.code, "catalog_roles_unavailable");
    assert!(refusal.retryable);
    assert_eq!(refusal.details["retry_after_ms"], 5000);
    assert!(refusal.message.starts_with("This Fonso's persona"));

    let mut wait = Box::pin(consumer.wait_for_worker_roles(contract, Some(agent)));
    assert!(poll!(&mut wait).is_pending());
    // A built-in seat is ready on the same projection but cannot open the
    // gate for the unready configured persona.
    consumer
        .wait_for_worker_roles(contract, Some("agent_other"))
        .await
        .unwrap();
    assert!(poll!(&mut wait).is_pending());
    advance(Duration::from_secs(3)).await;
    wire.answer_at(8, Value::Null, vec![]);
    consumer.read_install_target().await.unwrap();
    assert_eq!(
        store
            .agent_configuration(agent)
            .unwrap()
            .unwrap()
            .persona_id,
        crate::persona::catalog::loader::DEFAULT_HEAD_PERSONA
    );
    assert!(poll!(&mut wait).is_pending());
    assert_eq!(wait.await.unwrap_err().code, "catalog_roles_unavailable");
}

#[tokio::test]
async fn catalog_install_invalid_active_pin_only_refuses_its_contract() {
    let root = ScratchDir::new("catalog-install-invalid-active");
    let mut wire = Wire::default();
    let reader = worker_contract("prefrontal/reader@1").unwrap();
    let panelist = worker_contract("prefrontal/panelist@1").unwrap();
    let mason = worker_contract(CONTRACT).unwrap();
    let valid_reader = wire.role(
        "@cortexkit/role-reader",
        "1.0.0",
        b"Reader prompt",
        reader.id,
        reader.required_tags,
    );
    let missing_tag = wire.role(
        "@cortexkit/role-mason",
        "1.0.0",
        b"Mason prompt",
        mason.id,
        &["code.read/v1"],
    );
    let bad_template = wire.package(
        &missing_tag.name,
        "2.0.0",
        b"---\nname: mason\n---\nMason prompt",
    );
    let wire = Arc::new(wire);
    let consumer = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
    let wake = Refresh::default();
    let mut follower = Box::pin(consumer.follow_install_roles(&wake));

    wire.answer(
        Value::Null,
        vec![generation(
            "ready",
            "ready",
            std::slice::from_ref(&missing_tag),
        )],
    );
    assert!(poll!(&mut follower).is_pending());
    let InstallRoleReadState::Failed(error) = consumer.install_role_read_state() else {
        panic!("a ready invalid pin must not be published or acknowledged");
    };
    assert_eq!(error.code, "role_capability_refused");

    for (generation_id, pin, rule) in [
        ("tag", missing_tag, "role_capability_refused"),
        ("template", bad_template, "role_frontmatter_present"),
    ] {
        wire.answer(
            generation(
                generation_id,
                "active",
                &[pin.clone(), valid_reader.clone()],
            ),
            vec![],
        );
        wake.changed().notify_one();
        assert!(poll!(&mut follower).is_pending());
        let refusal = consumer
            .wait_for_worker_roles(mason, None)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "catalog_role_invalid");
        assert!(!refusal.retryable);
        assert_eq!(
            refusal.message,
            format!(
                "The worker role {}@{} installed on this computer fails prefrontal's check ({rule}), so no worker of this kind starts with it. Install a version that passes, or remove it to use the built-in role.",
                pin.name, pin.version
            )
        );
        assert_eq!(
            refusal.details,
            json!({"package": pin.name, "version": pin.version, "rule": rule})
        );
        let snapshot = consumer.wait_for_worker_roles(reader, None).await.unwrap();
        assert_eq!(snapshot.role(reader.id), Some(&valid_reader));
        assert_eq!(snapshot.invalid_role(mason.id), Some((&pin, rule)));
        assert!(snapshot.role(mason.id).is_none());
        let snapshot = consumer
            .wait_for_worker_roles(panelist, None)
            .await
            .unwrap();
        assert!(snapshot.role(panelist.id).is_none());
        assert!(snapshot.invalid_role(panelist.id).is_none());
    }
}

#[tokio::test]
async fn catalog_install_standalone_role_passes_check_and_prefetch_with_no_agent() {
    let root = ScratchDir::new("catalog-install-check");
    let mut wire = Wire::default();
    let pin = wire.package("@cortexkit/role-default", "1.0.0", b"Verified prompt\n");
    wire.answer(Value::Null, vec![]);
    let consumer = CatalogConsumer::new(Arc::new(wire), BlobCache::new(root.path().join("blobs")));
    let principal = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let card = consumer
        .internal(
            Some(&principal),
            CHECK_OP,
            json!({"plan_id": "p1", "packages": [pin]}),
        )
        .await
        .unwrap();
    assert_eq!(
        card,
        json!({"ok": true, "card_section": "Role @cortexkit/role-default 1.0.0: Test worker role"})
    );
    let ready = consumer
        .internal(
            Some(&principal),
            PREFETCH_OP,
            json!({"generation_id": "g1", "packages": [pin]}),
        )
        .await
        .unwrap();
    assert_eq!(ready, json!({"ready": true}));
    assert!(
        consumer.installed_roles().role(CONTRACT).is_none(),
        "checks and prefetch do not activate pins"
    );
}

#[tokio::test]
async fn catalog_install_checks_role_contracts_in_refusal_order() {
    let root = ScratchDir::new("catalog-install-contracts");
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire::default();
    let name = "@cortexkit/role-default";
    let unknown = "prefrontal/unknown@1";
    for (prompt, code, field) in [
        (&b""[..], "role_prompt_invalid", "body.prompt"),
        (&b" \n"[..], "role_prompt_invalid", "body.prompt"),
        (&b"\xff"[..], "role_prompt_invalid", "body.prompt"),
        (&b"Prompt"[..], "role_contract_unknown", "body.implements"),
    ] {
        let pin = wire.role(name, "1.1.0", prompt, unknown, &[]);
        let err = check_roles(&[pin], &BTreeSet::new(), &PackageReads::new(&cache, &wire))
            .await
            .unwrap_err();
        assert_eq!(err.code, code);
        let expected = if code == "role_prompt_invalid" {
            crate::catalog_package_persona::RoleRefusal::PromptInvalid.message()
        } else {
            crate::catalog_package_persona::RoleRefusal::ContractUnknown.message()
        };
        assert_eq!(err.message, expected);
        assert_eq!(
            err.detail,
            json!({"field": field, "name": name, "version": "1.1.0"})
        );
    }

    for (id, refused_lists, allowed) in [
        (
            CONTRACT,
            [&[][..], &["code.read/v1"][..], &["code.edit/v1"][..]],
            &["code.read/v1", "code.edit/v1", "shell.exec/v1"][..],
        ),
        (
            "prefrontal/reader@1",
            [
                &[][..],
                &["code.read/v1", "code.edit/v1"][..],
                &["code.read/v1", "shell.exec/v1"][..],
            ],
            &["code.read/v1", "aft:code.edit/v1"][..],
        ),
        (
            "prefrontal/panelist@1",
            [
                &[][..],
                &["code.read/v1", "code.edit/v1"][..],
                &["code.read/v1", "shell.exec/v1"][..],
            ],
            &["code.read/v1", "plugin:code.edit/v1", "basal:shell.exec/v1"][..],
        ),
    ] {
        for tags in refused_lists {
            let pin = wire.role(name, "1.2.0", b"Prompt", id, tags);
            let err = check_roles(&[pin], &BTreeSet::new(), &PackageReads::new(&cache, &wire))
                .await
                .unwrap_err();
            assert_eq!(err.code, "role_capability_refused", "{id} {tags:?}");
            assert_eq!(
                err.message,
                crate::catalog_package_persona::RoleRefusal::CapabilityRefused.message()
            );
            assert_eq!(
                err.detail,
                json!({"field": "body.capabilities[]", "name": name, "version": "1.2.0"})
            );
        }
        let pin = wire.role(name, "1.3.0", b"Prompt", id, allowed);
        assert!(
            check_roles(&[pin], &BTreeSet::new(), &PackageReads::new(&cache, &wire))
                .await
                .is_ok(),
            "{id}"
        );
    }
}

#[tokio::test]
async fn catalog_install_refuses_invalid_worker_templates_with_check_codes() {
    use crate::persona::template::codes;
    use crate::persona::wire::codes::ROLE_BARE_TOOL_LITERAL;

    let root = ScratchDir::new("catalog-install-template");
    let mut wire = Wire::default();
    let name = "@cortexkit/role-default";
    let pins = [
        ("---\nname: mason\n---\nPrompt", "role_frontmatter_present"),
        (
            "{% if false %}{% include 'hidden' %}{% endif %}",
            "role_template_import",
        ),
        ("{% import 'hidden' as piece %}", "role_template_import"),
        ("{% from 'hidden' import piece %}", "role_template_import"),
        ("{% extends 'mason' %}", "role_template_import"),
        (
            "{% if tools.grep %}{{ typo }}{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        (
            "{% if tools.grep and harness.capabilities.enqueue_native %}P{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        (
            "{% if tools.grep %}{{ config.substrates['workloads'].x }}{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        (
            "{% if false %}{{ contract }}{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        (
            "{% if contract.text %}P{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        (
            "{% if false %}{{ lane }}{% endif %}",
            codes::UNKNOWN_REFERENCE,
        ),
        ("Use `grep`.", ROLE_BARE_TOOL_LITERAL),
        ("Use `read`.", ROLE_BARE_TOOL_LITERAL),
        ("Use `submit`.", ROLE_BARE_TOOL_LITERAL),
        ("{% if false %}", codes::PARSE_FAILURE),
    ]
    .map(|(prompt, check)| (wire.package(name, "1.0.0", prompt.as_bytes()), check));
    let consumer = CatalogConsumer::new(Arc::new(wire), BlobCache::new(root.path().join("blobs")));
    let principal = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    for (pin, check) in pins {
        let result = consumer
            .internal(
                Some(&principal),
                CHECK_OP,
                json!({"plan_id": "p1", "packages": [pin]}),
            )
            .await
            .unwrap();
        assert_eq!(
            result,
            json!({"ok": false, "refusals": [{
                "package": name, "version": "1.0.0",
                "code": "role_template_invalid",
                "message": crate::catalog_package_persona::RoleRefusal::TEMPLATE_INVALID_MESSAGE,
                "detail": {"field": "body.prompt", "name": name, "version": "1.0.0", "check": check}
            }]})
        );
    }
}

#[tokio::test]
async fn catalog_install_refuses_two_defaults_for_one_contract() {
    let root = ScratchDir::new("catalog-install-ambiguous");
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire::default();
    let first = wire.package("@cortexkit/first", "1.0.0", b"First");
    let second = wire.package("@cortexkit/second", "2.0.0", b"Second");
    let err = check_roles(
        &[first, second],
        &BTreeSet::new(),
        &PackageReads::new(&cache, &wire),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "role_default_ambiguous");
    assert_eq!(
        err.message,
        crate::catalog_package_persona::RoleRefusal::AMBIGUOUS_MESSAGE
    );
    assert_eq!(
        err.detail,
        json!({
            "field": "body.implements", "name": "@cortexkit/second", "version": "2.0.0", "contract": CONTRACT,
        })
    );
}

#[tokio::test]
async fn catalog_check_verifies_present_roles_without_reserving_the_contract() {
    let root = ScratchDir::new("catalog-install-present-role");
    let mut wire = Wire::default();
    let present = wire.package("@cortexkit/present", "1.0.0", b"Present worker prompt");
    let added = wire.package("@cortexkit/added", "2.0.0", b"Added worker prompt");
    let mut invalid = json!(wire.package("@cortexkit/invalid", "1.0.0", b""));
    invalid["status"] = json!("present");
    invalid["root"] = json!(false);
    wire.answer(Value::Null, vec![]);
    let consumer = CatalogConsumer::new(Arc::new(wire), BlobCache::new(root.path().join("blobs")));
    let principal = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let mut present = json!(present);
    present["status"] = json!("present");
    present["root"] = json!(true);
    let mut added = json!(added);
    added["root"] = json!(true);
    let result = consumer
        .internal(
            Some(&principal),
            CHECK_OP,
            json!({"plan_id": "plan", "packages": [present, added]}),
        )
        .await
        .unwrap();
    assert_eq!(
        result,
        json!({"ok": true, "card_section":
        "Role @cortexkit/added 2.0.0: Test worker role"})
    );

    let refused = consumer
        .internal(
            Some(&principal),
            CHECK_OP,
            json!({"plan_id": "plan", "packages": [invalid]}),
        )
        .await
        .unwrap();
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["refusals"][0]["package"], "@cortexkit/invalid");
    assert_eq!(refused["refusals"][0]["code"], "role_prompt_invalid");
}

#[tokio::test]
async fn catalog_install_decodes_pinned_entorhinal_read_and_ack_replies() {
    const SERVED: &[u8] =
        include_bytes!("../../../test-vectors/catalog-install-target-v1/served.json");
    const README: &[u8] =
        include_bytes!("../../../test-vectors/catalog-install-target-v1/README.md");
    const SUMS: &str = include_str!("../../../test-vectors/catalog-install-target-v1/SHA256SUMS");
    let files: [(&str, &[u8]); 8] = [
        ("served.json", SERVED),
        ("README.md", README),
        ("status.json", STATUS),
        ("detach-from-lock.json", DETACH),
        (
            "pending.json",
            include_bytes!("../../../test-vectors/catalog-install-target-v1/pending.json"),
        ),
        (
            "platform-unsupported.json",
            include_bytes!(
                "../../../test-vectors/catalog-install-target-v1/platform-unsupported.json"
            ),
        ),
        (
            "reviews.json",
            include_bytes!("../../../test-vectors/catalog-install-target-v1/reviews.json"),
        ),
        (
            "version-holds.json",
            include_bytes!("../../../test-vectors/catalog-install-target-v1/version-holds.json"),
        ),
    ];
    assert_eq!(SUMS.lines().count(), files.len());
    for (name, bytes) in files {
        assert!(
            SUMS.lines()
                .any(|line| line == format!("{}  {name}", digest(bytes))),
            "{name}"
        );
    }
    let records = vectors(SERVED);
    let case = |name| vector_case(&records, name);
    let request = |vector: &Value| {
        serde_json::from_str::<Value>(vector["request_bytes"].as_str().unwrap()).unwrap()
    };
    let read = case("role-consumer");
    assert_eq!(
        request(read),
        json!({"method": INSTALL_GENERATION_OP, "params": {}})
    );
    let decoded: InstallTarget =
        decode_result(read["reply_bytes"].as_str().unwrap().as_bytes()).unwrap();
    assert!(decoded.active.is_none());
    let [ready] = decoded.ready.as_slice() else {
        panic!("expected one ready generation")
    };
    assert_eq!(ready.state, GenerationState::Ready);
    assert_eq!(ready.generation_id, "generation:install:both");
    let [pin] = ready.closure.as_slice() else {
        panic!("expected the visible role only")
    };
    assert_eq!(pin.kind, PackageKind::Role);
    assert_eq!(pin.name, "@example/role-default");
    assert_eq!(pin.archive_sha256, "02".repeat(32));
    assert_eq!(
        pin.incarnation.as_deref(),
        Some("41414141414141414141414141414141")
    );
    assert_eq!(decoded.generation, 7);
    assert_eq!(
        decoded.locked[0].incarnation,
        pin.incarnation.as_deref().unwrap()
    );

    acknowledge(&CapturedAck(case("last-ack")), ready)
        .await
        .unwrap();
    let removal = case("removal-ready");
    // The pinned removal read's active entry is the plugin view. The removal
    // pending entry itself is empty and identical for both consumers.
    let envelope: Value = serde_json::from_str(removal["reply_bytes"].as_str().unwrap()).unwrap();
    let pending: InstallGeneration =
        serde_json::from_value(envelope["result"]["ready"][0].clone()).unwrap();
    assert!(pending.closure.is_empty());
    assert_eq!(pending.state, GenerationState::Ready);
    for label in ["first-removal-ack", "last-removal-ack"] {
        acknowledge(&CapturedAck(case(label)), &pending)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn catalog_install_decodes_tagged_pin_status_and_activation_cases() {
    let records = vectors(STATUS);
    let case = |name| vector_case(&records, name);
    let read = |name| decode_result::<InstallTarget>(reply_bytes(case(name))).unwrap();

    let ready = read("ready");
    assert!(ready.active.is_none());
    let [candidate] = ready.ready.as_slice() else {
        panic!("expected one ready generation")
    };
    assert_eq!(candidate.state, GenerationState::Ready);
    assert_eq!(candidate.closure.len(), 2);
    for pin in &candidate.closure {
        let locked = ready
            .locked
            .iter()
            .find(|entry| entry.name == pin.name)
            .unwrap();
        assert_eq!(pin.incarnation.as_ref(), Some(&locked.incarnation));
    }
    assert!(candidate.pinned_status.is_empty());
    acknowledge(&CapturedAck(case("ack_success")), candidate)
        .await
        .unwrap();

    let available = read("active_available");
    let active = available.active.unwrap();
    assert!(available.ready.is_empty());
    assert_eq!(active.state, GenerationState::Active);
    assert!(active.pinned_status.is_empty());

    let withdrawn = read("active_withdrawn");
    assert_eq!(withdrawn.generation, available.generation);
    let active = withdrawn.active.unwrap();
    let pin = active
        .closure
        .iter()
        .find(|pin| pin.name == "@example/hello-skill")
        .unwrap();
    assert_eq!(active.state, GenerationState::Active);
    let status = active.status(pin).unwrap();
    assert_eq!(status.state, PinState::Withdrawn);
    assert_eq!(status.reason.as_deref(), Some("publisher security notice"));
    assert!(!active.blocked(pin));

    let blocked = read("degraded_and_ready_blocked");
    assert_eq!(blocked.generation, available.generation);
    let degraded = blocked.active.unwrap();
    let [candidate] = blocked.ready.as_slice() else {
        panic!("expected one blocked candidate")
    };
    assert_eq!(degraded.state, GenerationState::Degraded);
    assert_eq!(degraded.error.as_ref().unwrap().code, "pinned_revoked");
    assert_eq!(candidate.state, GenerationState::Ready);
    for generation in [&degraded, candidate] {
        assert_eq!(generation.pinned_status[0].state, PinState::Revoked);
        assert_eq!(
            generation
                .closure
                .iter()
                .filter(|pin| generation.blocked(pin))
                .map(|pin| pin.name.as_str())
                .collect::<Vec<_>>(),
            ["@example/hello-skill"]
        );
    }
    let refusal = acknowledge(&CapturedAck(case("ack_blocked")), candidate)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "activation_blocked");
}

#[tokio::test(start_paused = true)]
async fn catalog_hire_owed_read_retries_until_first_applied_generation_qualifies() {
    let root = ScratchDir::new("catalog-hire-owed-install-read");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "catalog-hire-owed-install-read",
            root.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
        "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation)
           VALUES ('agent','@example/persona',1,1,'person','inc');
         INSERT INTO agent_catalog_hire_fence VALUES ('agent','request','@example/persona','1',9);
         INSERT INTO catalog_hire_read_due VALUES ('request');",
    )
        })
        .unwrap();
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = InstallRoleConsumer::default();
    consumer.attach_store(Arc::clone(&store));
    let wire = Wire::default();
    let read = |generation| {
        Ok(serde_json::to_vec(&json!({"result": {
            "generation": generation, "locked":[{"name":"@example/persona","incarnation":"inc"}],
            "active":null,"ready":[],"pending_error":{"code":"preparation_pending"}
        }}))
        .unwrap())
    };
    wire.read_replies.lock().unwrap().extend([
        read(8),
        Err(CatalogRefusal::named("catalog_timeout", Value::Null)),
        read(9),
    ]);
    let wake = Refresh::default();
    let mut follower = Box::pin(consumer.follow(&cache, &wire, &wake));
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 1);
    assert!(store.agent_hire_in_progress("agent").unwrap());
    assert_eq!(store.catalog_hire_read_obligations().unwrap(), ["request"]);
    advance(READ_RETRY_INITIAL).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 2);
    assert!(store.agent_hire_in_progress("agent").unwrap());
    advance(READ_RETRY_INITIAL * 2).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 3);
    assert!(!store.agent_hire_in_progress("agent").unwrap());
    assert!(store.catalog_hire_read_obligations().unwrap().is_empty());
    assert!(consumer.active().persona("@example/persona").is_none());
    // The regular disconnected-watch poll still runs later; the hire should
    // not cause another read at the next retry interval.
    advance(READ_RETRY_INITIAL * 4).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 3);
}

#[tokio::test(start_paused = true)]
async fn catalog_install_retries_timeout_then_applies_tagged_degradation_at_same_generation() {
    let root = ScratchDir::new("catalog-install-status-retry");
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = InstallRoleConsumer::default();
    let mut wire = Wire::default();
    let role = wire.package("@example/role-default", "1.0.0", b"Previous role\n");
    wire.answer_at(4, generation("previous", "active", &[role.clone()]), vec![]);
    let status = vectors(STATUS);
    let wake = Refresh::default();
    let mut follower = Box::pin(consumer.follow(&cache, &wire, &wake));

    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 1);
    let served = consumer.active();
    assert_eq!(served.role(CONTRACT), Some(&role));
    wire.read_replies.lock().unwrap().extend([
        Err(CatalogRefusal::named("catalog_timeout", Value::Null)),
        Ok(reply_bytes(vector_case(&status, "degraded_and_ready_blocked")).to_vec()),
    ]);
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 2);
    assert!(Arc::ptr_eq(&consumer.active(), &served));
    assert_eq!(
        consumer
            .progress
            .lock()
            .await
            .applied
            .as_ref()
            .unwrap()
            .generation,
        4
    );

    advance(Duration::from_millis(99)).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(wire.install_reads(), 2);
    advance(Duration::from_millis(1)).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(
        wire.install_reads(),
        3,
        "retry must not need another marker change"
    );
    let progress = consumer.progress.lock().await;
    let applied = progress.applied.as_ref().unwrap();
    let active = applied.active.as_ref().unwrap();
    assert_eq!(applied.generation, 4);
    assert_eq!(active.state, GenerationState::Degraded);
    assert_eq!(active.pinned_status[0].state, PinState::Revoked);
    assert_eq!(active.error.as_ref().unwrap().code, "pinned_revoked");
}

#[tokio::test]
async fn catalog_install_publishes_new_ready_at_equal_generation_and_ignores_lower_reply() {
    let root = ScratchDir::new("catalog-install-ready-same-generation");
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = Arc::new(InstallRoleConsumer::default());
    let mut wire = Wire {
        consumer: Some(consumer.clone()),
        ..Default::default()
    };
    let mut pin = wire.package("@example/waiting-plugin", "1.0.0", b"Newly ready role\n");
    pin.incarnation = Some("42".repeat(16));
    let records = vectors(DETACH);
    wire.read_replies
        .lock()
        .unwrap()
        .push_back(Ok(reply_bytes(vector_case(
            &records,
            "waiting-after-removal",
        ))
        .to_vec()));

    let waiting = consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(waiting.generation, 10);
    assert_eq!(
        waiting.locked[0].incarnation,
        pin.incarnation.as_deref().unwrap()
    );
    assert_eq!(
        waiting.pending_error.as_ref().unwrap()["code"],
        "publisher_trust_required"
    );
    assert!(consumer.active().role(CONTRACT).is_none());

    wire.answer_at(
        10,
        Value::Null,
        vec![generation("publishable", "ready", &[pin.clone()])],
    );
    let ready = consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(ready.generation, waiting.generation);
    assert!(ready.pending_error.is_none());
    let published = consumer.active();
    assert_eq!(published.role(CONTRACT), Some(&pin));
    assert_eq!(wire.active_at_ack.lock().unwrap().as_slice(), [Some(pin)]);

    wire.answer_at(9, Value::Null, vec![]);
    let refusal = consumer.refresh(&cache, &wire).await.unwrap_err();
    assert_eq!(refusal.code, "catalog_generation_stale");
    assert!(Arc::ptr_eq(&consumer.active(), &published));
    assert!(Arc::ptr_eq(
        consumer.progress.lock().await.applied.as_ref().unwrap(),
        &ready
    ));
}

#[tokio::test(start_paused = true)]
async fn catalog_install_restart_serves_pins_after_startup_read_with_unchanged_markers() {
    let root = ScratchDir::new("catalog-install-restart");
    let cache = BlobCache::new(root.path().join("blobs"));
    let mut wire = Wire::default();
    let role = wire.package("@example/role-default", "1.0.0", b"Installed role\n");
    wire.answer(generation("first", "active", &[role.clone()]), vec![]);
    let wire = Arc::new(wire);
    let wake = Refresh::default();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "catalog-install-restart",
        root.path().join("core.sqlite").to_string_lossy(),
    );

    for read_count in 1..=2 {
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let consumer = CatalogConsumer::new(wire.clone(), cache.clone());
        consumer.attach_install_store(Arc::clone(&store));
        let selections = consumer.install_selection_changes();
        assert!(consumer.installed_roles().role(CONTRACT).is_none());
        assert!(store.catalog_use_lock().is_none());
        let mut follower = Box::pin(consumer.follow_install_roles(&wake));
        assert!(poll!(&mut follower).is_pending());
        assert_eq!(wire.install_reads(), read_count);
        assert_eq!(consumer.installed_roles().role(CONTRACT), Some(&role));
        assert_eq!(
            store.catalog_use_lock().unwrap().get(&role.name),
            role.incarnation.as_ref(),
        );
        assert!(selections.has_changed().unwrap());
    }
}

#[tokio::test]
async fn catalog_install_reconciles_served_generation_on_change_or_owed_read() {
    let root = ScratchDir::new("catalog-install-lock-change");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "catalog-install-lock-change",
            root.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let cache = BlobCache::new(root.path().join("blobs"));
    let consumer = InstallRoleConsumer::default();
    consumer.attach_store(Arc::clone(&store));
    let wire = Wire::default();
    wire.answer(generation("active", "active", &[]), vec![]);
    consumer.refresh(&cache, &wire).await.unwrap();
    let mut selections = consumer.selection_changes();
    let initial = (*selections.borrow(), store.catalog_projection_version().1);
    let mut writers = store.writer_access_call_count();

    let mut fresh = Box::pin(consumer.fresh_applied_read(Duration::from_secs(4)));
    assert!(poll!(&mut fresh).is_pending());
    let read = consumer.refresh(&cache, &wire).await.unwrap();
    assert!(Arc::ptr_eq(&read, &fresh.await.unwrap()));
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(store.catalog_projection_version().1, initial.1);
    assert!(!selections.has_changed().unwrap());

    wire.generations.lock().unwrap()["locked"] =
        json!([{"name": "@example/new", "incarnation": "new"}]);
    consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(store.catalog_use_lock().unwrap()["@example/new"], "new");
    assert_eq!(store.writer_access_call_count() - writers, 2);
    assert_eq!(*selections.borrow_and_update(), initial.0 + 1);
    assert_eq!(store.catalog_projection_version().1, initial.1 + 2);

    writers = store.writer_access_call_count();
    consumer.refresh(&cache, &wire).await.unwrap();
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(store.catalog_projection_version().1, initial.1 + 2);
    assert!(!selections.has_changed().unwrap());

    store
        .with_board_write_for_test(|c| {
            c.execute_batch("INSERT INTO catalog_hire_read_due VALUES ('request')")
        })
        .unwrap();
    consumer.refresh(&cache, &wire).await.unwrap();
    assert!(store.catalog_hire_read_obligations().unwrap().is_empty());
    assert_eq!(store.catalog_projection_version().1, initial.1 + 2);
    assert_eq!(*selections.borrow(), initial.0 + 2);
}

#[tokio::test]
async fn catalog_install_read_through_returns_each_read_outcome_without_retrying() {
    let root = ScratchDir::new("catalog-install-read-through");
    let wire = Arc::new(Wire::default());
    let records = vectors(DETACH);
    wire.read_replies.lock().unwrap().extend([
        Ok(br#"{"result":{"active":null,"ready":[]}}"#.to_vec()),
        Ok(reply_bytes(vector_case(&records, "waiting-after-removal")).to_vec()),
    ]);
    let consumer = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));

    let refusal = consumer.read_install_target().await.unwrap_err();
    assert_eq!(refusal.code, "catalog_decode");
    assert_eq!(wire.install_reads(), 1);
    let target = consumer.read_install_target().await.unwrap();
    assert_eq!(target.generation, 10);
    assert_eq!(wire.install_reads(), 2);
}

#[tokio::test]
async fn catalog_install_consumers_member_is_ignored_by_reader_and_fence() {
    const CONSUMERS: &[u8] =
        include_bytes!("../../../test-vectors/ento-catalog-install-consumers-v1/consumers.json");
    const SUMS: &str =
        include_str!("../../../test-vectors/ento-catalog-install-consumers-v1/SHA256SUMS");
    assert!(
        SUMS.lines()
            .any(|line| line == format!("{}  consumers.json", digest(CONSUMERS))),
        "consumers.json is not pinned"
    );
    let records = vectors(CONSUMERS);
    assert_eq!(records.len(), 3, "expected the three consumers cases");

    // The install-target reader serves the install-generation reply for the
    // real consumer; every other wire call (blob and skill fetches for the
    // stand-in pins, which carry no servable bytes) is refused, which the
    // reader records without failing the read itself.
    struct ConsumersWire {
        read: Vec<u8>,
    }

    #[async_trait::async_trait]
    impl CatalogWire for ConsumersWire {
        async fn call(&self, method: &str, _params: Value) -> Result<Vec<u8>, CatalogRefusal> {
            if method == INSTALL_GENERATION_OP {
                return Ok(self.read.clone());
            }
            Err(CatalogRefusal::named(
                "consumers_vector_unserved",
                Value::Null,
            ))
        }
    }

    struct AckWire<'a>(&'a [u8]);

    #[async_trait::async_trait]
    impl CatalogWire for AckWire<'_> {
        async fn call(&self, _method: &str, _params: Value) -> Result<Vec<u8>, CatalogRefusal> {
            Ok(self.0.to_vec())
        }
    }

    fn without_consumers(envelope: &Value) -> Value {
        let mut envelope = envelope.clone();
        if let Some(active) = envelope["result"].get_mut("active") {
            if let Some(object) = active.as_object_mut() {
                object.remove("consumers");
            }
        }
        if let Some(ready) = envelope["result"].get_mut("ready") {
            if let Some(ready) = ready.as_array_mut() {
                for generation in ready {
                    if let Some(object) = generation.as_object_mut() {
                        object.remove("consumers");
                    }
                }
            }
        }
        envelope
    }

    fn without_consumers_generation(generation: &Value) -> Value {
        let mut generation = generation.clone();
        if let Some(object) = generation.as_object_mut() {
            object.remove("consumers");
        }
        generation
    }

    for name in ["legacy", "ready", "active"] {
        let record = vector_case(&records, name);
        assert_eq!(record["outcome"], "response", "{name}");
        let request: Value =
            serde_json::from_str(record["request_bytes"].as_str().unwrap()).unwrap();
        assert_eq!(
            request,
            json!({"method": INSTALL_GENERATION_OP, "params": {}}),
            "{name}"
        );
        let envelope: Value =
            serde_json::from_str(record["reply_bytes"].as_str().unwrap()).unwrap();
        match name {
            "legacy" => {
                assert_eq!(envelope["result"]["generation"], 7, "{name}");
                assert!(
                    envelope["result"]["active"].get("consumers").is_none(),
                    "{name}"
                );
                assert!(
                    envelope["result"]["ready"].as_array().unwrap().is_empty(),
                    "{name}"
                );
            }
            "ready" => {
                assert_eq!(envelope["result"]["generation"], 8, "{name}");
                assert!(
                    envelope["result"]["active"].get("consumers").is_none(),
                    "{name}"
                );
                let ready = envelope["result"]["ready"].as_array().unwrap();
                assert_eq!(ready.len(), 1, "{name}");
                // Sorted module ids; the install fence and reader ignore them.
                assert_eq!(
                    ready[0]["consumers"],
                    json!(["prefrontal", "zeta"]),
                    "{name}"
                );
                assert_eq!(ready[0]["state"], "ready", "{name}");
            }
            "active" => {
                assert_eq!(envelope["result"]["generation"], 8, "{name}");
                assert_eq!(
                    envelope["result"]["active"]["consumers"],
                    json!(["prefrontal", "zeta"]),
                    "{name}"
                );
                assert!(
                    envelope["result"]["ready"].as_array().unwrap().is_empty(),
                    "{name}"
                );
            }
            _ => unreachable!("unexpected consumers case"),
        }
        // The real decoder accepts the reply with `consumers` present ...
        let decoded: InstallTarget = decode_result(reply_bytes(record)).unwrap();
        // ... and through the real install-target reader.
        let root = ScratchDir::new("catalog-install-consumers");
        let consumer = CatalogConsumer::new(
            Arc::new(ConsumersWire {
                read: reply_bytes(record).to_vec(),
            }),
            BlobCache::new(root.path().join("blobs")),
        );
        let read = consumer.read_install_target().await.unwrap();
        assert_eq!(read.generation, decoded.generation, "{name}");
        assert_eq!(read.locked, decoded.locked, "{name}");
        assert_eq!(read.active, decoded.active, "{name}");
        assert_eq!(read.ready, decoded.ready, "{name}");
        assert_eq!(read.pending_error, decoded.pending_error, "{name}");
        // ... and decodes identically once every `consumers` member is removed.
        let stripped: InstallTarget =
            decode_result(&serde_json::to_vec(&without_consumers(&envelope)).unwrap()).unwrap();
        assert_eq!(stripped.generation, decoded.generation, "{name}");
        assert_eq!(stripped.locked, decoded.locked, "{name}");
        assert_eq!(stripped.active, decoded.active, "{name}");
        assert_eq!(stripped.ready, decoded.ready, "{name}");
        assert_eq!(stripped.pending_error, decoded.pending_error, "{name}");
        // The install fence compares only generation id, pin digest, closure
        // and state, so an acknowledgement carrying `consumers` activates the
        // same generation as one without it.
        let mut generations: Vec<(&Value, &InstallGeneration)> = Vec::new();
        if let Some(active) = decoded.active.as_ref() {
            generations.push((&envelope["result"]["active"], active));
        }
        for (raw, generation) in envelope["result"]["ready"]
            .as_array()
            .unwrap()
            .iter()
            .zip(decoded.ready.iter())
        {
            generations.push((raw, generation));
        }
        assert!(!generations.is_empty(), "{name}");
        for (raw, generation) in generations {
            for variant in [raw.clone(), without_consumers_generation(raw)] {
                let ack = serde_json::to_vec(&json!({"result": {"generation": variant}})).unwrap();
                acknowledge(&AckWire(&ack), generation).await.unwrap();
            }
        }
    }
}
