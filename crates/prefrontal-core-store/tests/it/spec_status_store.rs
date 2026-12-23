//! Store-level scenario test for the `athena.spec_status` projection helpers.
//!
//! Builds a spec consult + minted graph + dispatch tasks in various states
//! (running no-scores, completed with scores, rejected with failureReason,
//! undispatched null) and asserts the store helpers return the shapes the op
//! needs to assemble the fixture-faithful wire projection: camelCase field
//! names, ladder order by slice ordinal, the updatedAtMs max rule, null
//! dispatch until a manager_task row exists, and failureReason only for
//! rejected|cancelled|error.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::{RecordTaskEvaluationInput, RecordTaskInput};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{
    ClaimDispatchInput, MintGraphInput, MintSliceInput, RigorLevel, WorkItemStatus,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use serde_json::json;

static N: AtomicU64 = AtomicU64::new(0);

/// A unique temp DB path + descriptor (one DB per test, like the TS mkdtemp).
fn fresh_store() -> (PathBuf, AlfonsoCoreStore) {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let mut dir = prefrontal_core_store::scratch_root();
    dir.push(format!("spec-status-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("spec.db");
    let desc = dev_descriptor("prefrontal-core-test", db.to_string_lossy().to_string());
    let store =
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store");
    (dir, store)
}

fn db_path(dir: &Path) -> PathBuf {
    dir.join("spec.db")
}

const CONSULT_ID: &str = "ct_00000000-0000-4000-8000-000000000101";

/// Seed a spec consult + campaign follower row directly via SQL (the full spec
/// promotion path is an op-level concern; the store helpers only need the rows).
fn seed_spec_consult(dir: &Path, consult_id: &str, round: i64, phase: &str, updated_at: i64) {
    let conn = Connection::open(db_path(dir)).unwrap();
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES (?1, 'spec', 'standalone', 'primary', 'ses-test', '/tmp', '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, ?2, 0, ?3, ?4, ?4, '/tmp', 'fixture-project', 0, NULL)",
        params![consult_id, phase, round, updated_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO campaign
         (campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
          spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
          objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
          authority_revision,authority_plan_hash,authority_decision,round_cursor,epoch_counter,
          created_at,updated_at)
         VALUES (?1,'dispatch',0,'/tmp/draft.md',0,1,'{}','[]','{}','{}','{}','{}','{}','','',
          1,'hash','operator_raw',?2,0,?3,?3)",
        params![consult_id, round, updated_at],
    )
    .unwrap();
    // The owner-loop mint gate refuses a graph without a FOLD_AND_MINT verdict
    // (or an owner decision); these fixtures model a legitimately minted spec,
    // so they carry the verdict row the real pipeline would have written.
    conn.execute(
        "INSERT INTO spec_decision
         (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
          novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
         VALUES (?1,0,0,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                 'FOLD_AND_MINT','module',?2,'test-edition-000')",
        params![consult_id, updated_at],
    )
    .unwrap();
}

fn mint_graph(store: &AlfonsoCoreStore, revision: i64, slice_count: usize) {
    let slices: Vec<MintSliceInput> = (1..=slice_count)
        .map(|_| MintSliceInput {
            title: "S-slice".to_string(),
            acceptance_criteria: vec!["criterion".into()],
            dependencies: vec![],
            file_fence: vec![],
            description: None,
        })
        .collect();
    store
        .mint_graph(&MintGraphInput {
            campaign_id: CONSULT_ID.into(),
            revision,
            rigor: RigorLevel::R2,
            epic_title: "Spec epic".into(),
            spec_document_ref: "/tmp/draft.md".into(),
            slices,
        })
        .unwrap();
}

fn claim_dispatch(store: &AlfonsoCoreStore, slice_ordinal: usize, revision: i64) -> String {
    let item_id = format!("wi:{CONSULT_ID}:{revision}:s{slice_ordinal}");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: item_id.clone(),
            revision,
            launch_payload_json: json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    intent.bg_task_id
}

fn record_task(
    store: &AlfonsoCoreStore,
    bg_task_id: &str,
    task_state: &str,
    status_snapshot: &str,
    time_updated: i64,
) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: bg_task_id.into(),
                task_state: Some(task_state.into()),
                status_snapshot: status_snapshot.into(),
                ..Default::default()
            },
            time_updated,
        )
        .unwrap();
}

fn record_eval(
    store: &AlfonsoCoreStore,
    bg_task_id: &str,
    outcome: &str,
    correctness: Option<i64>,
    code_quality: Option<i64>,
    notes: Option<&str>,
) {
    store
        .record_evaluation(&RecordTaskEvaluationInput {
            background_task_id: bg_task_id.into(),
            outcome: outcome.into(),
            correctness,
            code_quality,
            notes: notes.map(str::to_string),
            ..Default::default()
        })
        .unwrap();
}

/// set_status refuses campaign-owned items (they advance via dispatch
/// settlement); update the row directly for deterministic fixture values.
fn set_item_status(dir: &Path, item_id: &str, status: WorkItemStatus, updated_at: i64) {
    let conn = Connection::open(db_path(dir)).unwrap();
    conn.execute(
        "UPDATE work_items SET status=?1,updated_at=?2 WHERE id=?3",
        params![status.as_str(), updated_at, item_id],
    )
    .unwrap();
}

/// The full projection scenario: a spec consult with a minted graph of 3 slices
/// in 4 dispatch states (completed with scores, rejected with failureReason,
/// running no-scores, undispatched null). Asserts the store helpers return the
/// shapes the op assembles into the fixture-faithful wire projection.
#[test]
fn spec_status_projection_scenario() {
    let (dir, store) = fresh_store();
    let revision = 4;
    seed_spec_consult(&dir, CONSULT_ID, revision, "dispatch", 1784800000000);

    // Mint a 3-slice R2 graph (epic + s1/s2/s3 + s1v/s2v/s3v verify leaves).
    mint_graph(&store, revision, 3);

    // s1: completed with scores. Claim dispatch, record a completed task, eval.
    let s1_id = format!("wi:{CONSULT_ID}:{revision}:s1");
    let s1_bg = claim_dispatch(&store, 1, revision);
    record_task(&store, &s1_bg, "completed", "completed", 1784900000000);
    record_eval(&store, &s1_bg, "finalized", Some(95), Some(94), None);
    set_item_status(&dir, &s1_id, WorkItemStatus::Done, 1784900000000);

    // s2: rejected with failureReason. Claim dispatch, completed task, reject eval.
    let s2_id = format!("wi:{CONSULT_ID}:{revision}:s2");
    let s2_bg = claim_dispatch(&store, 2, revision);
    record_task(&store, &s2_bg, "completed", "completed", 1784949000000);
    record_eval(
        &store,
        &s2_bg,
        "rejected",
        Some(30),
        Some(25),
        Some("placeholder implementation; core acceptance criteria unmet"),
    );
    set_item_status(&dir, &s2_id, WorkItemStatus::InProgress, 1784949000000);

    // s3: running, no scores. Claim dispatch, running task, no eval.
    let s3_id = format!("wi:{CONSULT_ID}:{revision}:s3");
    let s3_bg = claim_dispatch(&store, 3, revision);
    record_task(&store, &s3_bg, "running", "running", 1784958301000);
    set_item_status(&dir, &s3_id, WorkItemStatus::InProgress, 1784958301000);

    // --- Assert the store helpers return the expected shapes ---

    // list_spec_status_consults: the one non-terminal spec consult.
    let consults = store.list_spec_status_consults(5).unwrap();
    assert_eq!(consults.len(), 1, "one non-terminal spec consult");
    assert_eq!(consults[0].consult_id, CONSULT_ID);
    assert_eq!(consults[0].kind, ConsultKind::Spec);

    // get_spec_status_consult: found.
    let one = store.get_spec_status_consult(CONSULT_ID).unwrap();
    assert!(one.is_some());

    // list_campaign_items: epic + 3 slices + 3 verify leaves = 7 items.
    let items = store.list_campaign_items(CONSULT_ID).unwrap();
    assert_eq!(items.len(), 7, "epic + 3 slices + 3 verify leaves");
    let epic = items
        .iter()
        .find(|i| i.campaign_role.as_deref() == Some("e"));
    assert!(epic.is_some(), "epic present");
    let slices: Vec<_> = items
        .iter()
        .filter(|i| {
            i.campaign_role
                .as_deref()
                .is_some_and(|r| r.starts_with('s') && !r.ends_with('v') && r != "ec")
        })
        .collect();
    assert_eq!(slices.len(), 3, "three slices");

    // get_dispatch_intent_for_item: s1 has an intent bound to its bg task.
    let s1_intent = store.get_dispatch_intent_for_item(&s1_id).unwrap();
    assert!(s1_intent.is_some(), "s1 dispatch intent exists");
    assert_eq!(s1_intent.unwrap().bg_task_id, s1_bg);

    // get_evaluation: s1 has an eval with scores (the finalize-accept shape).
    let s1_eval = store.get_evaluation(&s1_bg).unwrap();
    assert!(s1_eval.is_some());
    let s1_eval = s1_eval.unwrap();
    assert_eq!(s1_eval.outcome, "finalized");
    assert_eq!(s1_eval.correctness, Some(95));
    assert_eq!(s1_eval.code_quality, Some(94));

    // get_task: s3 is running (no eval → scores null on the wire).
    let s3_task = store.get_task(&s3_bg).unwrap().unwrap();
    assert_eq!(s3_task.task_state.as_deref(), Some("running"));

    // s2: rejected eval carries the failureReason source (notes first line).
    let s2_eval = store.get_evaluation(&s2_bg).unwrap().unwrap();
    assert_eq!(s2_eval.outcome, "rejected");
    assert_eq!(
        s2_eval.notes.as_deref(),
        Some("placeholder implementation; core acceptance criteria unmet")
    );

    // get_campaign: the campaign follower carries spec_draft_path.
    let campaign = store.get_campaign(CONSULT_ID).unwrap().unwrap();
    assert_eq!(
        campaign.spec_draft_path.as_deref(),
        Some("/tmp/draft.md"),
        "draftPath sourced from campaign.spec_draft_path"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Ladder order: s10 must sort AFTER s9 (numeric-aware, not lexicographic).
/// The DB ORDER BY campaign_role is lexicographic (s1, s10, s2, ...); the op's
/// numeric-aware sort reorders to s1..s10. This test verifies the raw roles
/// exist so the op's sort can be exercised at the op level.
#[test]
fn spec_status_ten_slices_present_for_numeric_sort() {
    let (dir, store) = fresh_store();
    let revision = 1;
    seed_spec_consult(&dir, CONSULT_ID, revision, "dispatch", 1000);
    mint_graph(&store, revision, 10);
    let items = store.list_campaign_items(CONSULT_ID).unwrap();
    let slice_roles: Vec<String> = items
        .iter()
        .filter(|i| {
            i.campaign_role
                .as_deref()
                .is_some_and(|r| r.starts_with('s') && !r.ends_with('v') && r != "ec")
        })
        .map(|i| i.campaign_role.clone().unwrap())
        .collect();
    assert!(slice_roles.contains(&"s1".to_string()));
    assert!(slice_roles.contains(&"s10".to_string()));
    assert!(slice_roles.contains(&"s9".to_string()));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Pre-mint consult (round < 0, no campaign row): epic is null, slices empty.
#[test]
fn spec_status_pre_mint_consult_has_no_graph() {
    let (dir, store) = fresh_store();
    let consult_id = "ct_pre-mint-test";
    let conn = Connection::open(db_path(&dir)).unwrap();
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES (?1, 'spec', 'standalone', 'primary', 'ses-test', '/tmp', '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, 'spec_rounds_pending', 0, -1, 1000, 1000, '/tmp', 'fixture-project', 0, NULL)",
        params![consult_id],
    )
    .unwrap();
    let consult = store.get_spec_status_consult(consult_id).unwrap();
    assert!(consult.is_some(), "pre-mint spec consult found");
    let consult = consult.unwrap();
    assert_eq!(consult.round, -1, "pre-mint round is -1");
    // No campaign row → no graph. list_campaign_items returns empty.
    let items = store.list_campaign_items(consult_id).unwrap();
    assert!(items.is_empty(), "no minted graph for pre-mint consult");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Terminal consults: the last 5 are returned, older ones are truncated.
#[test]
fn spec_status_lists_non_terminal_plus_last_5_terminal() {
    let (dir, store) = fresh_store();
    let conn = Connection::open(db_path(&dir)).unwrap();
    // 3 non-terminal + 7 terminal spec consults.
    for i in 0..3 {
        let cid = format!("ct_non-term-{i}");
        conn.execute(
            "INSERT INTO consult
             (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES (?1, 'spec', 'standalone', 'primary', 'ses-test', '/tmp', '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, 'dispatch', 0, 1, ?2, ?2, '/tmp', 'fixture-project', 0, NULL)",
            params![cid, 1000 + i],
        )
        .unwrap();
    }
    for i in 0..7 {
        let cid = format!("ct_term-{i}");
        conn.execute(
            "INSERT INTO consult
             (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
             VALUES (?1, 'spec', 'standalone', 'primary', 'ses-test', '/tmp', '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, 'done', 0, 1, ?2, ?2, '/tmp', 'fixture-project', 0, NULL)",
            params![cid, 2000 + i],
        )
        .unwrap();
    }
    let consults = store.list_spec_status_consults(5).unwrap();
    // 3 non-terminal + 5 terminal (last 5 by updated_at) = 8.
    assert_eq!(consults.len(), 8, "3 non-terminal + last 5 terminal");
    let non_terminal: Vec<_> = consults.iter().filter(|c| !c.phase.is_terminal()).collect();
    assert_eq!(non_terminal.len(), 3);
    let terminal: Vec<_> = consults.iter().filter(|c| c.phase.is_terminal()).collect();
    assert_eq!(terminal.len(), 5);
    // The 5 terminal are the newest by updated_at: ct-term-2 through ct-term-6.
    let terminal_ids: Vec<_> = terminal.iter().map(|c| c.consult_id.as_str()).collect();
    assert!(terminal_ids.contains(&"ct_term-6"));
    assert!(terminal_ids.contains(&"ct_term-2"));
    assert!(!terminal_ids.contains(&"ct_term-1"));
    assert!(!terminal_ids.contains(&"ct_term-0"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// `get_spec_status_consult` returns None for a non-spec consult (the op maps
/// this to the not_found wire arm).
#[test]
fn get_spec_status_consult_returns_none_for_non_spec() {
    let (dir, store) = fresh_store();
    let conn = Connection::open(db_path(&dir)).unwrap();
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES (?1, 'verdict', 'standalone', 'primary', 'ses-test', '/tmp', '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, 'done', 0, 1, 1000, 1000, '/tmp', 'fixture-project', 0, NULL)",
        params!["ct_verdict-test"],
    )
    .unwrap();
    assert!(
        store
            .get_spec_status_consult("ct_verdict-test")
            .unwrap()
            .is_none(),
        "non-spec consult returns None"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Undispatched slice: `get_dispatch_intent_for_item` returns None → the op
/// renders `dispatch: null` on the wire.
#[test]
fn undispatched_slice_has_no_dispatch_intent() {
    let (dir, store) = fresh_store();
    let revision = 2;
    seed_spec_consult(&dir, CONSULT_ID, revision, "dispatch", 1000);
    mint_graph(&store, revision, 2);
    let s2_id = format!("wi:{CONSULT_ID}:{revision}:s2");
    // Claim dispatch for s1 only; s2 stays undispatched.
    claim_dispatch(&store, 1, revision);
    let s2_intent = store.get_dispatch_intent_for_item(&s2_id).unwrap();
    assert!(s2_intent.is_none(), "undispatched slice has no intent");
    let _ = std::fs::remove_dir_all(&dir);
}
