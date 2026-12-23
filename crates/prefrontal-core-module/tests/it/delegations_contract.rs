use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_module::work_delegations::OP_DELEGATIONS;
use prefrontal_core_store::dev_descriptor;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);
const OWNER_SESSION: &str = "ses_phone_owner";
const OWNER_DIRECTORY: &str = "/project/phone-owner";
const FOREIGN_SESSION: &str = "ses_foreign";
const FIXTURE_BYTES: &[u8] = include_bytes!("../fixtures/delegations/contract_vectors.json");
const FIXTURE_SHA256: &str = "671c28e7d6c14153e9cc385c2682d1370410610514b4286e88b62925030fbbd6";

fn runtime() -> Arc<ManagerRuntime> {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let root = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delegations-{}-{serial}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("create delegation fixture root");
    let sqlite_path = root.join("store.db");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("delegations-contract-{}-{serial}", std::process::id()),
            sqlite_path.to_string_lossy(),
        ))
        .expect("open delegation fixture store"),
    );
    seed_store(&sqlite_path);
    Arc::new(ManagerRuntime::new_for_tests(
        store,
        root.join("connection.json"),
        sqlite_path,
        root,
    ))
}

fn insert_task(
    connection: &Connection,
    task_id: &str,
    owner_session: &str,
    title: &str,
    state: &str,
    session_id: Option<&str>,
    substrate: Option<&str>,
    created_at: i64,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    updated_at: i64,
) {
    connection
        .execute(
            "INSERT INTO manager_task
             (background_task_id,parent_session_id,parent_directory,description,agent,substrate,
              session_id,task_state,status_snapshot,queued_at,started_at,completed_at,
              time_created,time_updated)
             VALUES (?1,?2,?3,?4,'explore',?5,?6,?7,?7,?8,?9,?10,?11,?12)",
            params![
                task_id,
                owner_session,
                if owner_session == OWNER_SESSION {
                    OWNER_DIRECTORY
                } else {
                    "/project/foreign"
                },
                title,
                substrate,
                session_id,
                state,
                created_at,
                started_at,
                completed_at,
                created_at,
                updated_at,
            ],
        )
        .expect("insert manager task");
}

fn insert_consult(
    connection: &Connection,
    id: &str,
    kind: &str,
    phase: &str,
    title: &str,
    owner_session: &str,
    created_at: i64,
    updated_at: i64,
) {
    let directory = if owner_session == OWNER_SESSION {
        OWNER_DIRECTORY
    } else {
        "/project/foreign"
    };
    connection
        .execute(
            "INSERT INTO consult
             (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES (?1, ?2, 'standalone', 'primary', ?3, ?4, ?5, NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-phone', 'opencode', ?6, 0, -1, ?7, ?8, ?4, 'fixture-project', 0, NULL)",
            params![
                id,
                kind,
                owner_session,
                directory,
                json!({"prompt": title}).to_string(),
                phase,
                created_at,
                updated_at,
            ],
        )
        .expect("insert consult");
}

fn seed_store(sqlite_path: &std::path::Path) {
    let connection = Connection::open(sqlite_path).expect("open delegation fixture connection");

    insert_task(
        &connection,
        "bg_mason_live",
        OWNER_SESSION,
        "Live mason",
        "running",
        Some("ses_mason_live"),
        None,
        1_000,
        Some(1_100),
        None,
        8_000,
    );
    connection
        .execute(
            "INSERT INTO work_items (id,type,title,status,created_at,updated_at)
             VALUES ('wi_mason_live','task','Live mason','in_progress',1000,8000)",
            [],
        )
        .expect("insert mason work item");
    connection
        .execute(
            "INSERT INTO work_item_executions
             (id,work_item_id,background_task_id,created_at,origin_directory)
             VALUES ('wex_mason_live','wi_mason_live','bg_mason_live',1000,?1)",
            [OWNER_DIRECTORY],
        )
        .expect("link mason execution");

    insert_task(
        &connection,
        "bg_sidekick_live",
        OWNER_SESSION,
        "Live sidekick",
        "running",
        Some("ses_sidekick_live"),
        Some("broca"),
        1_200,
        Some(1_300),
        None,
        7_900,
    );
    insert_task(
        &connection,
        "bg_sidekick_steered",
        OWNER_SESSION,
        "Steered dead worker",
        "running",
        Some("ses_sidekick_steered"),
        None,
        1_400,
        Some(1_500),
        None,
        9_000,
    );

    insert_consult(
        &connection,
        "ct_consult_live",
        "verdict",
        "gather",
        "Live consult",
        OWNER_SESSION,
        2_000,
        7_800,
    );
    connection
        .execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
              input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at)
             VALUES ('att_consult_live','ct_consult_live','verdict','gather',-1,'gather',1,0,
              0,'digest','ses_consult_runner','send-consult-live','sent',9000,2100,2200)",
            [],
        )
        .expect("insert live consult runner");

    insert_consult(
        &connection,
        "ct_spec_live",
        "spec",
        "dispatch",
        "Live spec campaign",
        OWNER_SESSION,
        2_500,
        8_500,
    );
    connection
        .execute(
            "INSERT INTO work_items
             (id,type,title,status,parent_id,created_by,created_at,updated_at,
              campaign_id,campaign_revision,campaign_role,mint_payload_hash,requires_merged_ref)
             VALUES ('wi:ct_spec_live:1:s1','task','Never-launched slice','open',NULL,
              'spec_campaign',2600,8500,'ct_spec_live',1,'s1','hash',0)",
            [],
        )
        .expect("insert never-launched spec slice");

    for (task_id, title, state, created_at, completed_at, updated_at) in [
        (
            "bg_terminal_completed",
            "Completed tail",
            "completed",
            3_000,
            5_900,
            6_000,
        ),
        (
            "bg_terminal_failed",
            "Failed tail",
            "error",
            3_100,
            6_000,
            6_100,
        ),
        (
            "bg_terminal_cancelled",
            "Cancelled tail",
            "cancelled",
            3_200,
            6_100,
            6_200,
        ),
        (
            "bg_terminal_outside",
            "Outside since window",
            "completed",
            2_800,
            3_900,
            4_000,
        ),
    ] {
        insert_task(
            &connection,
            task_id,
            OWNER_SESSION,
            title,
            state,
            Some(&format!("ses_{task_id}")),
            None,
            created_at,
            Some(created_at + 100),
            Some(completed_at),
            updated_at,
        );
    }

    insert_task(
        &connection,
        "bg_foreign",
        FOREIGN_SESSION,
        "Foreign caller row",
        "running",
        Some("ses_foreign_worker"),
        None,
        4_000,
        Some(4_100),
        None,
        9_500,
    );
}

fn fixture() -> Value {
    serde_json::from_slice(FIXTURE_BYTES).expect("decode delegation contract vectors")
}

async fn real_reply(runtime: &Arc<ManagerRuntime>, request: Value) -> Value {
    runtime
        .dispatch(OP_DELEGATIONS, request)
        .await
        .expect("real work.delegations dispatch")
}

#[tokio::test]
async fn delegation_vectors_are_minted_by_the_real_dispatch_entry() {
    let fixture = fixture();
    let runtime = runtime();
    for vector in fixture["vectors"].as_array().expect("vectors array") {
        let actual = real_reply(&runtime, vector["request"].clone()).await;
        assert_eq!(actual, vector["reply"], "vector {}", vector["name"]);
    }
}

#[test]
fn delegation_vector_digest_is_producer_pinned() {
    let actual = format!("{:x}", Sha256::digest(FIXTURE_BYTES));
    assert_eq!(
        actual, FIXTURE_SHA256,
        "fixture bytes changed without updating the producer pin"
    );
}

#[tokio::test]
async fn delegation_caller_scope_excludes_foreign_rows() {
    let runtime = runtime();
    let reply = real_reply(
        &runtime,
        json!({"callerSession": OWNER_SESSION, "sinceMs": 5_000}),
    )
    .await;
    let rendered = reply.to_string();
    assert!(
        !rendered.contains("Foreign caller row"),
        "foreign caller leaked: {reply}"
    );

    let foreign = real_reply(
        &runtime,
        json!({"callerSession": FOREIGN_SESSION, "sinceMs": 5_000}),
    )
    .await;
    assert_eq!(foreign["delegations"].as_array().unwrap().len(), 1);
    assert_eq!(foreign["delegations"][0]["title"], "Foreign caller row");
}

#[test]
fn delegation_activity_prefers_live_candidacy_over_the_store_generation_clock() {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let root = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delegations-candidacy-{}-{serial}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let sqlite_path = root.join("store.db");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &format!("delegations-candidacy-{}-{serial}", std::process::id()),
        sqlite_path.to_string_lossy(),
    ))
    .unwrap();
    let connection = Connection::open(&sqlite_path).unwrap();
    insert_task(
        &connection,
        "bg_candidacy",
        OWNER_SESSION,
        "Candidacy worker",
        "running",
        Some("ses_candidacy"),
        None,
        1_000,
        Some(1_100),
        None,
        1_200,
    );
    let activity = std::collections::HashMap::from([(
        "ses_candidacy".to_string(),
        prefrontal_core_module::work_delegations::SessionActivityOverlay {
            last_activity_ms: 9_900,
            last_tool: Some(("grep".into(), 9_900)),
        },
    )]);
    let reply = prefrontal_core_module::work_delegations::dispatch(
        json!({"callerSession": OWNER_SESSION}),
        &store,
        &activity,
        10_000,
        20 * 60_000,
    )
    .unwrap();
    assert_eq!(reply["delegations"][0]["lastActivityMs"], 9_900);
    assert_eq!(reply["delegations"][0]["activitySource"], "candidacy");
    assert_eq!(reply["delegations"][0]["lastActivity"]["atMs"], 9_900);
    assert_eq!(
        reply["delegations"][0]["lastActivity"]["source"],
        "candidacy"
    );
    assert_eq!(reply["delegations"][0]["lastToolCall"]["name"], "grep");
    assert_eq!(reply["delegations"][0]["lastToolCall"]["atMs"], 9_900);
}

#[test]
fn delegation_fixture_keeps_row_mutation_distinct_from_generation_activity() {
    let fixture = fixture();
    let rows = fixture["vectors"][0]["reply"]["delegations"]
        .as_array()
        .unwrap();
    let steered = rows
        .iter()
        .find(|row| row["title"] == "Steered dead worker")
        .expect("steered-dead vector row");
    assert_eq!(steered["updatedAtMs"], 9_000);
    assert_eq!(steered["lastActivityMs"], 1_500);
    assert_eq!(steered["activitySource"], "store");
    assert!(steered["updatedAtMs"].as_i64() > steered["lastActivityMs"].as_i64());
}
