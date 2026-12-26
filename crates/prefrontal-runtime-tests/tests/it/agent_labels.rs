use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core_module::agent_registry_ops;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);
const FIXTURE_BYTES: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/agent_labels/contract_vectors.json"
);
const FIXTURE_SHA256: &str = "36921504763f27c162d82a4274d2361f08bb5d386ee961235ae79c9a622c599f";

fn fixture() -> Value {
    serde_json::from_slice(FIXTURE_BYTES).expect("decode agent label contract vectors")
}

fn fresh_store() -> (AlfonsoCoreStore, std::path::PathBuf) {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let path = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-agent-labels-{}-{serial}.sqlite",
        std::process::id()
    ));
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &format!("agent-labels-{}-{serial}", std::process::id()),
        path.to_string_lossy(),
    ))
    .expect("open agent label fixture store");
    let connection = Connection::open(&path).expect("open fixture connection");
    connection
        .execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('machine-local','local','local')",
            [],
        )
        .expect("seed machine binding");
    for (agent_id, name, session) in [
        ("agent-label-target", "Label Target", "target-session"),
        ("agent-label-foreign", "Label Foreign", "foreign-session"),
    ] {
        connection
            .execute(
                "INSERT INTO agent (
                    agent_id,name,tag,role,residence_machine_id,residence_harness,
                    residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms
                 ) VALUES (?1,?2,'label fixture','assistant','machine-local','opencode',?3,0,'live',1,1)",
                params![
                    agent_id,
                    name,
                    format!(r#"{{"server":"server-1","session":"{session}","version":1}}"#),
                ],
            )
            .expect("seed registry agent");
    }
    (store, path)
}

fn dispatch(
    store: &AlfonsoCoreStore,
    request: Value,
) -> Result<Value, agent_registry_ops::RegistryOpError> {
    agent_registry_ops::dispatch(agent_registry_ops::OP_SET_LABELS, request, store)
}

#[test]
fn set_labels_persists_and_registry_reads_serve_array_mutation_proof() {
    let contract = fixture();
    let (store, path) = fresh_store();
    let vectors = contract["vectors"].as_array().expect("vectors array");

    let happy = dispatch(&store, vectors[0]["request"].clone()).expect("happy set labels");
    assert_eq!(happy["agent"]["labels"], vectors[0]["reply"]["labels"]);
    for method in ["agent.resolve", "agent.list"] {
        let reply = agent_registry_ops::dispatch(
            method,
            if method == "agent.resolve" {
                json!({ "agent_id": "agent-label-target" })
            } else {
                json!({ "limit": 10 })
            },
            &store,
        )
        .expect("read labels projection");
        let labels = if method == "agent.resolve" {
            &reply["agent"]["labels"]
        } else {
            &reply["agents"]
                .as_array()
                .expect("agent list")
                .iter()
                .find(|row| row["agent_id"] == "agent-label-target")
                .expect("target list row")["labels"]
        };
        assert_eq!(labels, &vectors[0]["reply"]["labels"], "{method}");
    }

    let empty = dispatch(&store, vectors[1]["request"].clone()).expect("empty label set");
    assert_eq!(empty["agent"]["labels"], vectors[1]["reply"]["labels"]);
    assert!(empty["agent"]
        .as_object()
        .expect("agent reply")
        .contains_key("labels"));

    for vector in &vectors[2..6] {
        let refusal = dispatch(&store, vector["request"].clone()).expect_err("vector must refuse");
        assert_eq!(
            refusal.code,
            vector["error"]["code"].as_str().expect("error code")
        );
        if let Some(message) = vector["error"].get("message") {
            assert_eq!(refusal.message, message.as_str().expect("error message"));
        }
    }

    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn set_labels_authority_gate_foreign_caller_mutation_proof() {
    let (store, path) = fresh_store();
    let refusal = dispatch(
        &store,
        json!({
            "agent_id": "agent-label-target",
            "labels": ["Personal"],
            "callerHarness": "opencode",
            "callerSession": "foreign-session"
        }),
    )
    .expect_err("foreign caller must not replace labels");
    assert_eq!(refusal.code, "identity_conflict");
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn case_insensitive_label_deduplication_mutation_proof() {
    let (store, path) = fresh_store();
    let refusal = dispatch(
        &store,
        json!({
            "agent_id": "agent-label-target",
            "labels": ["Work", "work"],
            "callerHarness": "opencode",
            "callerSession": "target-session"
        }),
    )
    .expect_err("case-insensitive duplicate labels must refuse");
    assert_eq!(refusal.code, "invalid_labels");
    assert_eq!(refusal.message, "labels must be unique ignoring case");
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn agent_label_vector_digest_is_producer_pinned() {
    assert_eq!(
        format!("{:x}", Sha256::digest(FIXTURE_BYTES)),
        FIXTURE_SHA256,
        "fixture bytes changed without updating the producer pin"
    );
}
