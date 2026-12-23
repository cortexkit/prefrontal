#![forbid(unsafe_code)]

//! Real-daemon e2e for `athena.spec_status`: only a real daemon
//! exercises the wire envelope. Seeds a spec consult + campaign + minted
//! graph directly into the daemon's SQLite store, then calls
//! `athena.spec_status` over the wire and asserts:
//!   - the envelope decodes (Response frame, not Error),
//!   - one consult round-trips with the fixture field names (camelCase),
//!   - the not_found arm returns an Error frame with code `not_found`.
//!
//! `#[ignore]` by default (builds subc-core in ../subconscious and binds
//! loopback ports):
//!   cargo test -p prefrontal-core-module --test e2e spec_status_e2e:: -- --ignored --nocapture --test-threads=1

use crate::common;

use rusqlite::{params, Connection};
use serde_json::{json, Value};

use common::host_rig::{HostState, Rig};
use common::wait_for_catalog;

pub(super) const CONSULT_ID: &str = "ct_00000000-0000-4000-98c4-spec-status-e2e";

/// Atomically seed rows read by athena.spec_status. Core's background spec
/// campaign driver also parses their SpecDocument, even in a query-only test;
/// an incomplete or malformed seed can be terminalized before the first query.
pub(super) fn seed_spec_status_store(store_db: &std::path::Path) {
    seed_spec_status_store_with(store_db, |_| {});
}

pub(super) fn seed_spec_status_store_with(
    store_db: &std::path::Path,
    customize: impl FnOnce(&rusqlite::Transaction<'_>),
) {
    let mut conn = Connection::open(store_db).unwrap();
    let tx = conn.transaction().unwrap();
    let now: i64 = 1784800000000;
    tx.execute(
        // Fresh rig stores are born post-cutover, so raw consult inserts must
        // satisfy the identity trigger exactly as production writers do.
        "INSERT INTO consult
         (consult_id,consult_kind,consult_role,caller_kind,caller_session,caller_directory,
          prompt_json,panel_context,resolved_scope_json,roster_json,selection_mode,
          effective_config_json,available_models_json,exclude_route_keys_json,
          subscription_keys_json,caller_provider_id,caller_harness,
          phase,phase_epoch,round,created_at,updated_at,
          caller_origin_dir,caller_project_id,caller_project_id_provisional,
          caller_project_id_provisional_since)
         VALUES (?1,'spec','standalone','primary','ses-e2e','/tmp',
          '{}',NULL,'{}','[]','roster',NULL,'[]','[]','[]','provider-e2e',NULL,
          'dispatch',0,1,?2,?2,
          '/tmp','pj-test-spec-status',0,NULL)",
        params![CONSULT_ID, now],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO campaign
         (campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
          spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
          objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
          authority_revision,authority_plan_hash,authority_decision,round_cursor,epoch_counter,
          created_at,updated_at)
          VALUES (?1,'dispatch',0,'/tmp/spec-draft.md',1,1,?3,'[]','{}','{}','{}','{}','{}','','',
           1,'hash','operator_raw',1,0,?2,?2)",
        params![
            CONSULT_ID,
            now,
            serde_json::to_string(&prefrontal_core::campaign::spec::SpecDocument::new()).unwrap()
        ],
    )
    .unwrap();
    // Mint a 1-slice R2 graph via raw SQL (the op only reads; we don't need the
    // mint_graph store method's validation, just the rows the projection joins).
    let epic_id = format!("wi:{CONSULT_ID}:1:e");
    let slice_id = format!("wi:{CONSULT_ID}:1:s1");
    let verify_id = format!("wi:{CONSULT_ID}:1:s1v");
    tx.execute(
        "INSERT INTO work_items
         (id,type,title,description,acceptance_criteria,status,parent_id,created_by,
          created_at,updated_at,campaign_id,campaign_revision,campaign_role,
          mint_payload_hash,requires_merged_ref)
         VALUES (?1,'epic','Spec epic',NULL,NULL,'open',NULL,'spec_campaign',?2,?2,
          ?3,1,'e','hash',0)",
        params![epic_id, now, CONSULT_ID],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO work_items
         (id,type,title,description,acceptance_criteria,status,parent_id,created_by,
          created_at,updated_at,campaign_id,campaign_revision,campaign_role,
          mint_payload_hash,requires_merged_ref)
         VALUES (?1,'task','S1-slice','{}','criterion','open',?2,'spec_campaign',?3,?3,
          ?4,1,'s1','hash',0)",
        params![slice_id, epic_id, now, CONSULT_ID],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO work_items
         (id,type,title,description,acceptance_criteria,status,parent_id,created_by,
          created_at,updated_at,campaign_id,campaign_revision,campaign_role,
          mint_payload_hash,requires_merged_ref)
         VALUES (?1,'task','Verify slice 1',NULL,NULL,'open',?2,'spec_campaign',?3,?3,
          ?4,1,'s1v','hash',1)",
        params![verify_id, epic_id, now, CONSULT_ID],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO work_graph_mint
         (campaign_id,revision,epic_id,payload_hash,payload_json,rigor,verifier_inventory,created_at)
         VALUES (?1,1,?2,'hash','{}','R2',1,?3)",
        params![CONSULT_ID, epic_id, now],
    )
    .unwrap();
    customize(&tx);
    tx.commit().unwrap();
}

/// The full wire proof: the catalog lists the op; seed a spec consult, call `athena.spec_status` over the
/// wire, assert the envelope decodes and one consult round-trips with the
/// fixture field names. Then assert the not_found arm for an unknown consult.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_spec_status_round_trips() {
    let mut rig = Rig::start("spec-status-e2e", "provider-e2e", HostState::default()).await;
    let entry = wait_for_catalog(&mut rig.consumer, common::MODULE_ID, common::SETUP_TIMEOUT).await;
    // The catalog advertises `athena.spec_status` (the entry the Swift app discovers).
    let exposes_spec_status = entry["roles"].as_array().is_some_and(|roles| {
        roles.iter().any(|role| {
            role["operations"]
                .as_array()
                .is_some_and(|ops| ops.iter().any(|op| op["name"] == "athena.spec_status"))
        })
    });
    assert!(
        exposes_spec_status,
        "module must expose athena.spec_status in its catalog: {entry}"
    );

    // Seed the store DB directly (the op is read-only; no driver needed).
    let store_db = rig.core_store_path();
    seed_spec_status_store(&store_db);

    // params {} -> all spec consults (the one we seeded).
    let result = rig.op("athena.spec_status", json!({})).await;
    let consults = result["consults"].as_array().expect("consults is an array");
    assert_eq!(consults.len(), 1, "one seeded spec consult");
    let consult = &consults[0];
    // Fixture field names (camelCase).
    assert_eq!(consult["consultId"], json!(CONSULT_ID));
    assert_eq!(consult["phase"], json!("dispatch"));
    assert_eq!(consult["graphState"], json!("dispatch_pending"));
    assert_eq!(consult["round"], json!(1));
    assert!(
        consult["updatedAtMs"].as_i64().is_some(),
        "updatedAtMs present"
    );
    assert_eq!(consult["draftPath"], json!("/tmp/spec-draft.md"));
    // epic is present (graph was minted).
    let epic = &consult["epic"];
    assert_eq!(epic["id"], json!(format!("wi:{CONSULT_ID}:1:e")));
    assert_eq!(epic["title"], json!("Spec epic"));
    assert_eq!(epic["status"], json!("open"));
    // slices in ladder order (one slice).
    let slices = consult["slices"].as_array().expect("slices is an array");
    assert_eq!(slices.len(), 1, "one slice");
    let slice = &slices[0];
    assert_eq!(slice["id"], json!(format!("wi:{CONSULT_ID}:1:s1")));
    assert_eq!(slice["title"], json!("S1-slice"));
    assert_eq!(slice["status"], json!("open"));
    assert!(
        slice["updatedAtMs"].as_i64().is_some(),
        "slice updatedAtMs present"
    );
    // verifyLeaf present (R2 rigor mints s1v).
    assert_eq!(
        slice["verifyLeaf"]["id"],
        json!(format!("wi:{CONSULT_ID}:1:s1v"))
    );
    assert_eq!(slice["verifyLeaf"]["status"], json!("open"));
    // dispatch is null (no manager_task row for this slice).
    assert_eq!(
        slice["dispatch"],
        Value::Null,
        "undispatched slice has null dispatch"
    );

    // params {consultId} -> the one consult.
    let one = rig
        .op("athena.spec_status", json!({ "consultId": CONSULT_ID }))
        .await;
    let one_consults = one["consults"]
        .as_array()
        .expect("single consult is an array");
    assert_eq!(one_consults.len(), 1, "single consult by id");
    assert_eq!(one_consults[0]["consultId"], json!(CONSULT_ID));

    // not_found arm: an unknown consult id returns an Error frame with code not_found.
    let not_found = rig
        .try_op(
            "athena.spec_status",
            json!({ "consultId": "ct_does-not-exist" }),
        )
        .await;
    let error_body = not_found.expect_err("unknown consult must error");
    assert_eq!(
        error_body["code"], "not_found",
        "not_found code for unknown consult: {error_body}"
    );
}

fn seed_held_spec_fanout(store_db: &std::path::Path, directory: &std::path::Path) {
    std::fs::create_dir_all(store_db.parent().unwrap()).unwrap();
    let store = prefrontal_core_store::open_migrated_for_tests(
        &prefrontal_core_store::dev_descriptor(common::MODULE_ID, store_db.to_string_lossy()),
    )
    .unwrap();
    drop(store);
    let conn = Connection::open(store_db).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let draft = directory.join("spec.md");
    let directory = directory.to_string_lossy().to_string();
    // Publish the consult, its campaign, panel, and holding attempt together:
    // the live daemon must never recover a partially seeded fanout.
    let tx = conn.unchecked_transaction().unwrap();
    tx.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, effective_config_json, caller_provider_id, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES (?1, 'spec', 'primary', 'ses-e2e', ?2, '{\"mint\":\"owner\"}', '{}', '{\"spec\":{\"ownerLoop\":true}}', 'provider-e2e', 'fanout', 2, 0, ?3, ?3, ?2, 'pj-test-work-cancel', 0, NULL)",
        params![CONSULT_ID, directory, now],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO campaign
         (campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
          spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
          objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
          authority_revision,authority_plan_hash,authority_decision,round_cursor,epoch_counter,
          created_at,updated_at)
         VALUES (?1,'fanout',2,?2,0,2,'{}','[]','{}','{}','{}','{}','{}','','',
          1,'hash','operator_raw',0,0,?3,?3)",
        params![CONSULT_ID, draft.to_string_lossy(), now],
    )
    .unwrap();
    let plan = json!({
        "schema": 1,
        "class": "SPEC",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "iq_floor": 0, "diversity": "family", "class": "SPEC"},
        "gather": false,
    });
    tx.execute(
        "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
        params![
            CONSULT_ID,
            json!({
                "requestedPlan": plan,
                "executedPlan": plan,
                "requestedPanelOfOne": true,
                "clamps": [],
            })
            .to_string()
        ],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO panel_round
         (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
          evidence_watermark,shortfall_json,selection_meta_json,created_at)
         VALUES (?1,0,?2,'[]','test-admission',0,'{\"requested\":1,\"seated\":0,\"causes\":[]}','{}',?3)",
        params![
            CONSULT_ID,
            json!([{
                "routeKey": "test-provider/test-model",
                "promptParams": {},
                "contextWindow": null,
                "family": null,
                "temperature": null,
                "maxOutputTokens": null,
            }])
            .to_string(),
            now
        ],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at)
         VALUES ('spec-cancel-member',?1,'spec','fanout',0,'slot0:test-provider/test-model',1,2,
          'hash','spec-member-session','spec-member-send','sent',?2,?3,?3)",
        params![CONSULT_ID, now + 3_600_000, now],
    )
    .unwrap();
    tx.commit().unwrap();
}

/// The spec consult is live, but has not created an epic or manager controller.
/// Cancellation must still stop the consult when there are no worker tasks.
/// Seed a complete one-seat fanout with a future-dated sent attempt so recovery
/// can run before cancellation without failing the fixture.
#[tokio::test]
#[ignore = "real daemon e2e"]
async fn work_cancel_pre_mint_spec_fanout_terminalizes_without_new_attempts() {
    let mut rig = Rig::start_with_store_seed(
        "work-cancel-spec",
        "provider-e2e",
        HostState::default(),
        |store_db, home| {
            let project = home.join("cancel-project");
            std::fs::create_dir_all(&project).unwrap();
            let project = project.canonicalize().unwrap();
            seed_held_spec_fanout(store_db, &project);
        },
    )
    .await;
    let conn = Connection::open(rig.core_store_path()).unwrap();
    // Observe recovery reconciling the seated count before cancellation. A
    // manager sweep does not drive Consult recovery, and a sleep cannot prove
    // that the background cadence has visited this fixture.
    let deadline = tokio::time::Instant::now() + common::SETUP_TIMEOUT;
    loop {
        let (phase, reason, shortfall): (String, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT c.phase,c.terminal_reason,p.shortfall_json
                 FROM consult c LEFT JOIN panel_round p
                 ON p.consult_id=c.consult_id AND p.round=c.round WHERE c.consult_id=?1",
                [CONSULT_ID],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            phase, "fanout",
            "recovery terminalized the fixture: {reason:?}"
        );
        if shortfall
            .as_deref()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap()["seated"] == 1)
            .unwrap_or(false)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Consult recovery did not reconcile the held fanout"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let view = rig
        .op("work.campaign_view", json!({"id": CONSULT_ID}))
        .await;
    assert_eq!(view["campaign"]["phase"], "fanout");
    assert!(view["campaign"]["epicId"].is_null());
    assert_eq!(view["rows"], json!([]));
    assert_eq!(
        rig.op("manager.get_task", json!({"backgroundTaskId": CONSULT_ID}))
            .await["found"],
        false
    );

    // Send the cancellation directly to the daemon so this test protects the
    // consult lifecycle without depending on a host tool adapter.
    let result = rig
        .op(
            "athena.cancel",
            json!({
                "consultId": CONSULT_ID,
                "idempotencyKey": "work-cancel-ses-e2e-cancel"
            }),
        )
        .await;
    assert_eq!(
        result,
        json!({"state": "canceled", "phase": "failed", "terminalReason": "canceled"})
    );

    for _ in 0..2 {
        // Manager maintenance after cancellation must not resurrect work.
        rig.sweep().await;
        let terminal: (String, String, String, i64, i64) = conn
            .query_row(
                "SELECT c.phase,c.terminal_reason,ca.phase,
             (SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1),
             (SELECT COUNT(*) FROM work_graph_mint WHERE campaign_id=?1)
             FROM consult c JOIN campaign ca ON ca.campaign_id=c.consult_id WHERE c.consult_id=?1",
                [CONSULT_ID],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            terminal,
            ("failed".into(), "canceled".into(), "failed".into(), 1, 0)
        );
        let state: String = conn
            .query_row(
                "SELECT state FROM llm_attempt WHERE attempt_id='spec-cancel-member'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            state, "canceled",
            "the sent attempt must be settled, not left live"
        );
    }
}
