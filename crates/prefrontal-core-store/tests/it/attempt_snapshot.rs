use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::consult::{payload_digest, ConsultPhase, ConsultStore};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::Connection;
use serde_json::json;

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

fn open_fixture(label: &str) -> (PathBuf, String, AlfonsoCoreStore) {
    let id = NEXT_DB.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let directory = prefrontal_core_store::scratch_root().join(format!(
        "prefrontal-attempt-snapshot-{label}-{}-{nanos}-{id}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let database = directory.join("core.db");
    let module_id = format!("prefrontal-attempt-snapshot-{label}-{id}");
    let descriptor = dev_descriptor(&module_id, database.to_string_lossy().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    (database, module_id, store)
}

fn create_consult(store: &AlfonsoCoreStore, consult_id: &str) {
    {
        let input = &prefrontal_core::consult::CreateConsultInput {
            consult_id: consult_id.to_string(),
            caller_kind: "athena".to_string(),
            caller_session: Some("session".to_string()),
            caller_directory: "/repo".to_string(),
            spec_draft_snapshot: None,
            prompt_json: json!({"prompt":"frozen"}).to_string(),
            panel_context: None,
            resolved_scope_json: "{}".to_string(),
            roster_json: "[]".to_string(),
            selection_mode: "roster".to_string(),
            effective_config_json: None,
            available_models_json: "[]".to_string(),
            exclude_route_keys_json: "[]".to_string(),
            subscription_keys_json: "[]".to_string(),
            caller_provider_id: "provider".to_string(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
        };
        store.create_consult_with_project_identity(
            input,
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
    }
    .unwrap();
}

#[test]
fn both_snapshot_forms_are_lean_and_payload_lookup_follows_attempt_lifetime() {
    let (database, module_id, store) = open_fixture("lifetime");
    let consult_id = "consult-lean";
    let attempt_id = "attempt-lean";
    create_consult(&store, consult_id);
    let payload = json!({
        "method": "session.send",
        "params": {"prompt": "frozen", "large": "payload-bytes"}
    })
    .to_string();
    store
        .prepare_llm_attempt(
            &prefrontal_core::consult::PrepareLlmAttemptInput {
                attempt_id: attempt_id.to_string(),
                consult_id: consult_id.to_string(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "".to_string(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest(&payload).unwrap(),
                send_payload_json: payload.clone(),
                registry_context_json: Some(json!({"routeKey":"provider/model"}).to_string()),
                session_id: "session-lean".to_string(),
                send_id: "send-lean".to_string(),
                next_action_at: 2,
            },
            2,
        )
        .unwrap();

    let full = store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(
        store.get_llm_attempt_payload(attempt_id).unwrap(),
        Some(payload.clone())
    );
    let mut expected_lean = full.clone();
    expected_lean.send_payload_json.clear();

    let snapshot = store.get_consult_snapshot(consult_id).unwrap().unwrap();
    assert_eq!(snapshot.attempts, vec![expected_lean.clone()]);
    let drive_snapshot = store
        .get_consult_drive_snapshot(consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(drive_snapshot.attempts, vec![expected_lean]);

    drop(store);
    let connection = Connection::open(&database).unwrap();
    connection
        .execute(
            "UPDATE llm_attempt SET state='superseded' WHERE attempt_id=?1",
            [attempt_id],
        )
        .unwrap();
    drop(connection);
    let descriptor = dev_descriptor(&module_id, database.to_string_lossy());
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(
        store.get_llm_attempt_payload(attempt_id).unwrap(),
        Some(payload.clone())
    );
    drop(store);

    let connection = Connection::open(&database).unwrap();
    connection
        .execute("DELETE FROM llm_attempt WHERE attempt_id=?1", [attempt_id])
        .unwrap();
    drop(connection);
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(store.get_llm_attempt_payload(attempt_id).unwrap(), None);
    drop(store);
    let _ = std::fs::remove_dir_all(database.parent().unwrap());
}
