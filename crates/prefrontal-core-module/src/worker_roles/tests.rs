use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::{poll, FutureExt};
use prefrontal_base::bus::entorhinal_changes::Refresh;
use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::catalog_blob::{digest, BlobCache, CatalogWire};
use crate::catalog_generation::CatalogRefusal;
use crate::manager_runtime::{tests::runtime, ManagerRuntime};

const AGENT: &str = "agent_00000001";
const MASON: &str = "prefrontal/worker.swe@1";
const READER: &str = "prefrontal/reader@1";
const PANELIST: &str = "prefrontal/panelist@1";

#[derive(Default)]
struct Wire {
    calls: AtomicUsize,
    install: Mutex<Value>,
    blobs: BTreeMap<String, Vec<u8>>,
}

#[async_trait::async_trait]
impl CatalogWire for Wire {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let result = match method {
            prefrontal_base::catalog_install::INSTALL_GENERATION_OP => {
                let install = self.install.lock().unwrap().clone();
                if install.is_null() {
                    return Err(CatalogRefusal::named("catalog_unavailable", Value::Null));
                }
                install
            }
            "catalog.read_blob" => {
                let bytes = &self.blobs[params["sha256"].as_str().unwrap()];
                json!({"offset": 0, "total": bytes.len(), "bytes": STANDARD.encode(bytes)})
            }
            _ => panic!("unexpected catalog call {method}"),
        };
        Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
    }
}

impl Wire {
    fn set_install(&self, sequence: u64, pins: &[CatalogPin], pending: &[CatalogPin]) {
        let locked: Vec<_> = pins
            .iter()
            .chain(pending)
            .map(|pin| json!({"name": pin.name, "incarnation": pin.incarnation}))
            .collect();
        let active = if pins.is_empty() {
            Value::Null
        } else {
            generation(&format!("install-{sequence}"), pins)
        };
        *self.install.lock().unwrap() =
            json!({"generation": sequence, "locked": locked, "active": active, "ready": []});
    }

    fn package(&mut self, name: &str, kind: &str, body: Value, packages: Value) -> CatalogPin {
        let prompt = b"Catalog fixture prompt";
        let manifest = serde_json::to_vec(&json!({
            "schema": "ck-package/v1", "name": name, "version": "1.0.0", "kind": kind,
            "summary": "Worker roles test package", "license": "MIT", "source": "https://example.test/role",
            "requires": {"capabilities": [], "packages": packages},
            "files": [{"path": "prompt.jinja", "sha256": digest(prompt), "bytes": prompt.len()}],
            "body": body,
        })).unwrap();
        let archive = tar(&[("ck.json", &manifest), ("prompt.jinja", prompt)]);
        let manifest_sha256 = digest(&manifest);
        let archive_sha256 = digest(&archive);
        self.blobs.insert(manifest_sha256.clone(), manifest);
        self.blobs.insert(archive_sha256.clone(), archive);
        serde_json::from_value(json!({
            "name": name, "version": "1.0.0", "kind": kind, "manifest_sha256": manifest_sha256,
            "incarnation": &digest(name.as_bytes())[..32],
            "archive_sha256": archive_sha256, "publisher_fingerprint": "03".repeat(32), "root": kind == "persona",
        })).unwrap()
    }

    fn reader_or_invalid_mason(&mut self, name: &str, contract: &str) -> CatalogPin {
        self.package(
            name,
            "role",
            json!({
                "prompt": "prompt.jinja", "implements": contract, "capabilities": ["code.read/v1"],
            }),
            json!({}),
        )
    }
}

fn tar(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut archive = Vec::new();
    for (name, bytes) in members {
        let mut header = [0u8; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..136].copy_from_slice(format!("{:011o}\0", bytes.len()).as_bytes());
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: usize = header.iter().map(|byte| *byte as usize).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend(header);
        archive.extend_from_slice(bytes);
        archive.resize(archive.len().div_ceil(512) * 512, 0);
    }
    archive.resize(archive.len() + 1024, 0);
    archive
}

fn generation(id: &str, pins: &[CatalogPin]) -> Value {
    json!({"target": "install", "generation_id": id, "state": "active", "closure": pins,
        "pin_digest": digest(id.as_bytes()), "created_at_ms": 100, "activated_at_ms": 200})
}

fn revoke(generation: &mut Value, pin: &CatalogPin) {
    generation["pinned_status"] = json!([{
        "name": pin.name, "version": pin.version, "state": "revoked", "reason": null,
    }]);
}

fn answer(rt: &Arc<ManagerRuntime>, wire: &Wire, request: Value) -> Value {
    let reads_before = wire.calls.load(Ordering::Relaxed);
    let result = rt
        .dispatch(OP, request)
        .now_or_never()
        .expect("a role query must not wait for a catalog read")
        .unwrap();
    assert_eq!(wire.calls.load(Ordering::Relaxed), reads_before);
    result
}

#[tokio::test]
async fn worker_roles_vectors_match_real_handler() {
    assert!(ManagerRuntime::handles(OP));
    let rt = runtime();
    rt.store
        .register_inbox_test_head(AGENT, "opencode", "ses_worker_roles")
        .unwrap();
    let root = ScratchDir::new("worker-roles-vectors");
    let mut wire = Wire::default();
    let mut computer_pin = wire.reader_or_invalid_mason("@example/computer-reader", READER);
    computer_pin.root = true;
    let delegate = wire.reader_or_invalid_mason("@example/persona-reader", READER);
    let invalid = wire.reader_or_invalid_mason("@example/invalid-mason", MASON);
    let head = wire.package(
        "@example/alfonso",
        "persona",
        json!({"prompt": "prompt.jinja", "capabilities": [], "skills": [], "flows": [],
            "delegates_to": {(READER): delegate.name}}),
        json!({(delegate.name.clone()): "^1"}),
    );
    let wire = Arc::new(wire);
    let consumer = rt
        .persona
        .attach_catalog_consumer(Arc::new(CatalogConsumer::new(
            wire.clone(),
            BlobCache::new(root.path().join("blobs")),
        )));
    let wake = Refresh::default();
    let mut follower = Box::pin(consumer.follow_install_roles(&wake));
    let mut samples = BTreeMap::new();
    let mut capture = |name, request: Value| {
        let result = answer(&rt, &wire, request.clone());
        samples.insert(name, json!({"request": request, "result": result}));
        result
    };

    let all = |role: Value, source: Value, state| {
        let contracts = [MASON, READER, PANELIST]
            .map(|id| json!({"contract": id, "role": role, "source": source, "state": state}));
        json!({"contracts": contracts})
    };
    let unknown = all(Value::Null, Value::Null, "unknown");
    let builtin = all(json!("builtin"), json!("builtin"), "ok");
    assert_eq!(capture("before-first-read.json", json!({})), unknown);
    wire.set_install(1, &[], &[]);
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(capture("computer-no-pin.json", json!({})), builtin);

    wire.set_install(
        2,
        std::slice::from_ref(&computer_pin),
        std::slice::from_ref(&head),
    );
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    let reader = |name, source| {
        json!({
            "contract": READER, "role": {"package": name, "version": "1.0.0"}, "source": source, "state": "ok",
        })
    };
    let mut computer_choice = builtin.clone();
    computer_choice["contracts"][1] = reader("@example/computer-reader", "computer");
    assert_eq!(capture("computer-pin.json", json!({})), computer_choice);
    rt.store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: AGENT,
            persona_id: &head.name,
            persona_incarnation: head.incarnation.as_deref(),
            expected_revision: 0,
            updated_at_ms: crate::clock::now_ms(),
            updated_by: ConfigurationActor::Person,
            request_key: "fixture-select-reader-persona",
            changes: &[],
        })
        .unwrap();
    let agent = json!({"agent_id": AGENT});
    assert_eq!(capture("persona-unread.json", agent.clone()), unknown);

    wire.set_install(3, &[computer_pin.clone(), head, delegate], &[]);
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    let mut persona_choice = builtin.clone();
    persona_choice["contracts"][1] = reader("@example/persona-reader", "persona");
    assert_eq!(
        capture("persona-delegate.json", agent.clone()),
        persona_choice
    );

    // A failed refresh cannot discard the already published install projection.
    *wire.install.lock().unwrap() = Value::Null;
    assert!(consumer.read_install_target().await.is_err());
    assert_eq!(answer(&rt, &wire, agent.clone()), persona_choice);
    assert_eq!(answer(&rt, &wire, json!({})), computer_choice);

    wire.set_install(4, std::slice::from_ref(&computer_pin), &[]);
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    // The fallback catalog persona isn't installed, so its delegates are unknown.
    assert_eq!(answer(&rt, &wire, agent), unknown);
    assert_eq!(answer(&rt, &wire, json!({})), computer_choice);

    wire.set_install(5, std::slice::from_ref(&computer_pin), &[]);
    revoke(&mut wire.install.lock().unwrap()["active"], &computer_pin);
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(answer(&rt, &wire, json!({})), builtin);

    wire.set_install(6, &[invalid], &[]);
    wake.changed().notify_one();
    assert!(poll!(&mut follower).is_pending());
    let mut invalid_choice = builtin;
    invalid_choice["contracts"][0] = json!({
        "contract": MASON, "role": {"package": "@example/invalid-mason", "version": "1.0.0"},
        "source": "computer", "state": "invalid", "reason": "catalog_role_invalid",
    });
    assert_eq!(capture("invalid-pin.json", json!({})), invalid_choice);
    check_or_record(samples);
}

#[tokio::test]
async fn worker_roles_refuses_unknown_and_foreign_agent_ids() {
    const FOREIGN: &str = "agent_00000002";
    const MACHINE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let rt = runtime();
    rt.store
        .register_inbox_test_head(FOREIGN, "opencode", "ses_foreign_worker_roles")
        .unwrap();
    rt.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES(?1,'remote','never_paired')",
                [MACHINE],
            )?;
            conn.execute(
                "UPDATE agent SET residence_machine_id=?1 WHERE agent_id=?2",
                [MACHINE, FOREIGN],
            )?;
            Ok(())
        })
        .unwrap();
    let foreign = rt.store.get_agent_row(FOREIGN).unwrap().unwrap();
    assert_eq!(foreign.residence.unwrap().machine_id, MACHINE);
    for id in [FOREIGN, "agent_00000003"] {
        let refusal = rt.dispatch(OP, json!({"agent_id": id})).await.unwrap_err();
        assert_eq!(refusal.code, "agent_not_found");
        assert_eq!(refusal.message, "No agent has this id on this computer.");
    }
}

fn check_or_record(samples: BTreeMap<&str, Value>) {
    let mut files: BTreeMap<_, _> = samples
        .into_iter()
        .map(|(name, sample)| {
            (
                name,
                format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
            )
        })
        .collect();
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{}  {name}\n", digest(bytes.as_bytes())))
        .collect::<String>();
    files.insert("SHA256SUMS", sums);
    let pinned = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/worker-roles-v1");
    let output = std::env::var_os("UPDATE_WORKER_ROLES_VECTORS").map(PathBuf::from);
    if let Some(output) = &output {
        fs::create_dir_all(output).unwrap();
    }
    for (name, data) in files {
        if let Some(output) = &output {
            fs::write(output.join(name), data).unwrap();
        } else {
            assert_eq!(
                fs::read_to_string(pinned.join(name)).unwrap(),
                data,
                "{name} drift"
            );
        }
    }
}
