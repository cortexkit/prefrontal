//! Work-graph store tests.

use prefrontal_core::manager::{
    store::{
        FinalizeDisposition, FinalizeLatchOutcome, ManagerTaskStore, TaskCasOutcome,
        TaskStateUpdate,
    },
    task_record::{FinalizationIntentSpec, RecordTaskInput},
};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{
    dispatch_intent_id, dispatch_task_id, ClaimDispatchInput, ClaimDispatchSuccessorInput,
    ClaimResult, CreateWorkItemInput, DispatchFailureOutcome, DispatchIntentState, MintGraphInput,
    MintSliceInput, RearmContinuation, RearmSliceInput, RigorLevel, WorkItemDepType,
    WorkItemStatus, WorkItemType, MAX_DISPATCH_ATTEMPTS,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-test monotonic counter so parallel tests never share a DB path (the lease
/// is co-located with the DB file, so a unique path = a unique lease). A bare
/// timestamp can collide across threads; the counter cannot. The nanos component
/// prevents stale-directory collisions when the OS reuses a pid across runs.
static N: AtomicU64 = AtomicU64::new(0);

/// A unique temp DB path + descriptor (one DB per test, like the TS mkdtemp). The
/// store is the single multi-domain `AlfonsoCoreStore`; work-graph methods come
/// from its `WorkGraphStore` trait impl.
fn fresh_store() -> (PathBuf, AlfonsoCoreStore) {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let mut dir = prefrontal_core_store::scratch_root();
    dir.push(format!("wg-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("wg.db");
    let desc = dev_descriptor("prefrontal-core-test", db.to_string_lossy().to_string());
    let store =
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store");
    (dir, store)
}

/// The owner-loop dispatch guard requires the owning campaign and its consult
/// authority row to sit in phase 'dispatch' (and mint requires a FOLD_AND_MINT
/// verdict). These fixtures model a legitimately minted-and-dispatching spec,
/// so tests that claim dispatch seed the authority rows the real pipeline
/// would have written.
fn seed_dispatch_authority(dir: &Path, campaign_id: &str) {
    let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    conn.execute(
        "INSERT INTO consult
         (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, panel_context, resolved_scope_json, roster_json, selection_mode, effective_config_json, available_models_json, exclude_route_keys_json, subscription_keys_json, caller_provider_id, caller_harness, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES (?1, 'spec', 'standalone', 'primary', 'ses-test', '/tmp', '{}', NULL, '{}', '[]', 'roster', NULL, '[]', '[]', '[]', 'provider-test', NULL, 'dispatch', 0, 1, 0, 0, '/tmp', 'fixture-project', 0, NULL)",
        rusqlite::params![campaign_id],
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
          1,'hash','operator_raw',1,0,0,0)",
        rusqlite::params![campaign_id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO spec_decision
         (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
          novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
         VALUES (?1,0,0,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                 'FOLD_AND_MINT','module',0,'test-edition-000')",
        rusqlite::params![campaign_id],
    )
    .unwrap();
}

fn record_background_task(store: &AlfonsoCoreStore, background_task_id: &str) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: background_task_id.into(),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            0,
        )
        .unwrap();
}

fn task(title: &str) -> CreateWorkItemInput {
    CreateWorkItemInput::new(WorkItemType::Task, title)
}

#[test]
fn refused_launch_item_retains_brief_and_run_defaults_without_an_execution() {
    let (dir, store) = fresh_store();
    let mut input = task("Retryable brief");
    input.id = Some("wi_refused_launch".into());
    input.description = Some("Exact original brief.\n".into());
    input.run_defaults = Some(serde_json::json!({
        "iq": 72, "eq": 35, "base": "main", "root": "/repo",
        "file_fence": ["src/"], "model": "test/model:high",
        "attach": ["/repo/ignored.txt"],
        "allow_paths": [{"path": "/shared", "mode": "read"}]
    }));
    let created = store.create_item(&input).unwrap();
    assert_eq!(created.status, WorkItemStatus::Open);
    assert_eq!(created.description, input.description);
    assert_eq!(created.run_defaults, input.run_defaults);
    assert!(store.executions(&created.id).unwrap().is_empty());
    drop(store);
    let desc = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    assert_eq!(reopened.get_item(&created.id).unwrap(), Some(created));
    drop(reopened);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn refused_launch_item_is_project_visible_before_execution_and_after_reopen() {
    let (dir, store) = fresh_store();
    let mut input = task("refused head approval");
    input.created_by = Some("same-head".into());
    input.origin_directory = Some("/caller".into());
    input.run_defaults = Some(serde_json::json!({"root":"/target", "iq":72}));
    let item = store.create_item(&input).unwrap();
    let legacy = store.create_item(&task("unknown project")).unwrap();
    drop(store);
    let desc = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    assert!(store
        .work_item_belongs_to_directory(&item.id, "/caller")
        .unwrap());
    for foreign in ["/target", "/sibling"] {
        assert!(!store
            .work_item_belongs_to_directory(&item.id, foreign)
            .unwrap());
    }
    assert!(!store
        .work_item_belongs_to_directory(&legacy.id, "/caller")
        .unwrap());
    for section in ["standalone", "all_today"] {
        let visible = store
            .list_scoped_work_items(section, None, Some("/caller"), item.created_at)
            .unwrap();
        assert_eq!(
            visible
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec![item.id.as_str()]
        );
        assert!(store
            .list_scoped_work_items(section, None, Some("/target"), item.created_at)
            .unwrap()
            .is_empty());
    }
    store
        .discard_unexecuted_work_item(&item.id, "not needed")
        .unwrap();
    assert_eq!(
        store.get_item(&item.id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert!(store
        .work_item_belongs_to_directory(&item.id, "/caller")
        .unwrap());
}

#[test]
fn work_visibility_uses_one_directory_key_for_created_items_and_execution_origins() {
    let (dir, store) = fresh_store();
    let (written, lookup, other) = if cfg!(windows) {
        (
            r"\\?\C:\Owner\Project",
            "c:/Owner/Project/",
            "c:/Owner/Project-other/",
        )
    } else {
        ("/Owner/Project", "/Owner/Project", "/Owner/Project-other")
    };
    let mut input = task("Project-owned item");
    input.origin_directory = Some(written.into());
    let item = store.create_item(&input).unwrap();
    for linked in [false, true] {
        if linked {
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: "bg_directory_key".into(),
                        parent_directory: Some(lookup.into()),
                        status_snapshot: "pending".into(),
                        ..Default::default()
                    },
                    0,
                )
                .unwrap();
            store.link_execution(&item.id, "bg_directory_key").unwrap();
        }
        assert!(store
            .work_item_belongs_to_directory(&item.id, written)
            .unwrap());
        assert!(store
            .work_item_belongs_to_directory(&item.id, lookup)
            .unwrap());
        assert!(!store
            .work_item_belongs_to_directory(&item.id, other)
            .unwrap());
        assert_eq!(
            store
                .list_scoped_work_items("standalone", None, Some(lookup), item.created_at)
                .unwrap()
                .len(),
            1
        );
    }
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn policy_refusal_survives_reopen_and_execution_pruning_without_affecting_other_items() {
    use prefrontal_core::manager::provider_policy::ProviderPolicyRefusal;
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("refused work")).unwrap();
    let other = store.create_item(&task("unrelated work")).unwrap();
    record_background_task(&store, "bg_old_policy");
    store.link_execution(&item.id, "bg_old_policy").unwrap();
    rusqlite::Connection::open(dir.join("wg.db")).unwrap().execute(
        "UPDATE manager_task SET task_state='error', completed_at=123, model_json=?1, last_error=?2 WHERE background_task_id='bg_old_policy'",
        rusqlite::params![r#"{"providerID":"openai","modelID":"gpt-6.1-sol"}"#, "Broca run ended in error: class permanent; provider code cyber_policy; HTTP 400; Broca said: body omitted"],
    ).unwrap();
    let expected = ProviderPolicyRefusal {
        provider: "openai".into(),
        provider_code: "cyber_policy".into(),
        refused_at: 123,
    };
    assert_eq!(
        store.work_policy_refusals(&item.id).unwrap(),
        vec![expected.clone()],
        "legacy failures are readable before their first retry"
    );
    store
        .record_work_policy_refusal(&item.id, &expected)
        .unwrap();
    store
        .record_work_policy_refusal(
            &item.id,
            &ProviderPolicyRefusal {
                refused_at: 456,
                ..expected.clone()
            },
        )
        .unwrap();
    rusqlite::Connection::open(dir.join("wg.db"))
        .unwrap()
        .execute(
            "DELETE FROM manager_task WHERE background_task_id='bg_old_policy'",
            [],
        )
        .unwrap();
    drop(store);
    let desc = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    assert_eq!(
        store.work_policy_refusals(&item.id).unwrap(),
        vec![expected],
        "first refusal persists on the item independently of task retention"
    );
    assert!(store.work_policy_refusals(&other.id).unwrap().is_empty());
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

fn epic(title: &str) -> CreateWorkItemInput {
    CreateWorkItemInput::new(WorkItemType::Epic, title)
}

fn claimed_ok(r: &ClaimResult) -> bool {
    matches!(r, ClaimResult::Ok(_))
}

fn mint_input(rigor: RigorLevel) -> MintGraphInput {
    MintGraphInput {
        campaign_id: "ct_12345678-1234-1234-1234-123456789abc".into(),
        revision: 2,
        rigor,
        epic_title: "Durable campaign".into(),
        spec_document_ref: ".cortexkit/prefrontal/specs/durable.md".into(),
        slices: vec![
            MintSliceInput {
                title: "Schema".into(),
                acceptance_criteria: vec!["migration is atomic".into()],
                dependencies: vec![],
                file_fence: vec!["schema.sql".into()],
                description: None,
            },
            MintSliceInput {
                title: "Runtime".into(),
                acceptance_criteria: vec!["runtime adopts replay".into()],
                dependencies: vec![1],
                file_fence: vec!["runtime.rs".into()],
                description: None,
            },
        ],
    }
}

#[test]
fn create_reads_back_open_with_wi_id() {
    let (dir, store) = fresh_store();
    let mut input = task("Cut release");
    input.acceptance_criteria = Some("tag pushed, CI green".into());
    let item = store.create_item(&input).unwrap();

    assert!(
        item.id.starts_with("wi_") && item.id.len() == "wi_".len() + 16,
        "id shape wi_<16hex>: {}",
        item.id
    );
    assert!(item.id[3..].chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(item.status, WorkItemStatus::Open);
    assert_eq!(
        store
            .get_item(&item.id)
            .unwrap()
            .unwrap()
            .acceptance_criteria
            .as_deref(),
        Some("tag pushed, CI green")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_blocks_b_until_a_done() {
    let (dir, store) = fresh_store();
    let a = store.create_item(&task("A")).unwrap();
    let b = store.create_item(&task("B")).unwrap();
    store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();

    let ready: Vec<String> = store
        .list_ready()
        .unwrap()
        .into_iter()
        .map(|i| i.id)
        .collect();
    assert_eq!(ready, vec![a.id.clone()]); // only A
    assert!(!store.is_ready(&b.id).unwrap());

    store.set_status(&a.id, WorkItemStatus::Done).unwrap();
    assert!(store.is_ready(&b.id).unwrap());
    assert!(store.list_ready().unwrap().iter().any(|i| i.id == b.id));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn multiple_blockers_all_done() {
    let (dir, store) = fresh_store();
    let a = store.create_item(&task("A")).unwrap();
    let a2 = store.create_item(&task("A2")).unwrap();
    let b = store.create_item(&task("B")).unwrap();
    store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();
    store
        .add_dep(&a2.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();
    store.set_status(&a.id, WorkItemStatus::Done).unwrap();
    assert!(!store.is_ready(&b.id).unwrap()); // a2 still open
    store.set_status(&a2.id, WorkItemStatus::Done).unwrap();
    assert!(store.is_ready(&b.id).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn non_blocking_edges_do_not_gate_ready() {
    let (dir, store) = fresh_store();
    let parent = store.create_item(&epic("Epic")).unwrap();
    let child = store.create_item(&task("Child")).unwrap();
    store
        .add_dep(&parent.id, &child.id, WorkItemDepType::DelegatedFrom)
        .unwrap();
    let reviewer = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Decision, "Review"))
        .unwrap();
    store
        .add_dep(&reviewer.id, &child.id, WorkItemDepType::Validates)
        .unwrap();
    assert!(store.is_ready(&child.id).unwrap()); // neither edge blocks
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cancelled_parent_blocks_child() {
    let (dir, store) = fresh_store();
    let e = store.create_item(&epic("Epic")).unwrap();
    let mut child = task("Child");
    child.parent_id = Some(e.id.clone());
    let child = store.create_item(&child).unwrap();
    assert!(store.is_ready(&child.id).unwrap());
    store.set_status(&e.id, WorkItemStatus::Cancelled).unwrap();
    assert!(!store.is_ready(&child.id).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn in_progress_parent_children_still_ready() {
    let (dir, store) = fresh_store();
    let e = store.create_item(&epic("Epic")).unwrap();
    let mut child = task("Child");
    child.parent_id = Some(e.id.clone());
    let child = store.create_item(&child).unwrap();
    store.set_status(&e.id, WorkItemStatus::InProgress).unwrap();
    assert!(store.is_ready(&child.id).unwrap());
    let kids: Vec<String> = store
        .children(&e.id)
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(kids, vec![child.id]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn two_workers_race_exactly_one_wins() {
    let (dir, store) = fresh_store();
    let t = store.create_item(&task("T")).unwrap();
    let first = store.claim(&t.id, "w1", true).unwrap();
    let second = store.claim(&t.id, "w2", true).unwrap();
    assert!(claimed_ok(&first));
    assert_eq!(second, ClaimResult::Conflict);
    let item = store.get_item(&t.id).unwrap().unwrap();
    assert_eq!(item.claimed_by.as_deref(), Some("w1"));
    assert_eq!(item.status, WorkItemStatus::InProgress);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn leaf_claimer_rejected_on_epic() {
    let (dir, store) = fresh_store();
    let e = store.create_item(&epic("Epic")).unwrap();
    let res = store.claim(&e.id, "mason", true).unwrap();
    assert_eq!(res, ClaimResult::NotLeaf);
    // a non-leaf-claimer (a hire/head) may still claim an epic
    assert!(claimed_ok(&store.claim(&e.id, "head", false).unwrap()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn blocked_task_claim_conflict() {
    let (dir, store) = fresh_store();
    let a = store.create_item(&task("A")).unwrap();
    let b = store.create_item(&task("B")).unwrap();
    store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();
    assert_eq!(
        store.claim(&b.id, "w1", true).unwrap(),
        ClaimResult::Conflict
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn unknown_item_claim_not_found() {
    let (dir, store) = fresh_store();
    assert_eq!(
        store.claim("wi_nope", "w1", false).unwrap(),
        ClaimResult::NotFound
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn add_dep_is_idempotent_and_reads_back() {
    let (dir, store) = fresh_store();
    let a = store.create_item(&task("A")).unwrap();
    let b = store.create_item(&task("B")).unwrap();
    let first = store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();
    let second = store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();
    assert_eq!(first.id, second.id); // ON CONFLICT DO NOTHING → same surviving row
    let blocks = store
        .deps(&b.id)
        .unwrap()
        .into_iter()
        .filter(|d| d.dep_type == WorkItemDepType::Blocks)
        .count();
    assert_eq!(blocks, 1);
    assert_eq!(first.from_id, a.id);
    assert_eq!(first.to_id, b.id);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn executions_dedup_and_list() {
    let (dir, store) = fresh_store();
    let t = store.create_item(&task("T")).unwrap();
    record_background_task(&store, "bg_1");
    record_background_task(&store, "bg_2");
    store.link_execution(&t.id, "bg_1").unwrap();
    store.link_execution(&t.id, "bg_2").unwrap();
    store.link_execution(&t.id, "bg_1").unwrap(); // dup ignored
    assert_eq!(store.executions(&t.id).unwrap(), vec!["bg_1", "bg_2"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn linking_an_already_owned_background_task_refuses_and_names_the_owner() {
    let (dir, store) = fresh_store();
    let owner = store.create_item(&task("owner")).unwrap();
    let second = store.create_item(&task("second")).unwrap();
    record_background_task(&store, "bg_owned");
    store.link_execution(&owner.id, "bg_owned").unwrap();

    let error = store
        .link_execution(&second.id, "bg_owned")
        .expect_err("one execution cannot acquire a second live owner");

    assert!(error.0.contains(&format!(
        "background task bg_owned is already linked to work item {}; cannot link to work item {}",
        owner.id, second.id
    )));
    assert_eq!(store.executions(&owner.id).unwrap(), vec!["bg_owned"]);
    assert!(store.executions(&second.id).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn work_launch_registration_is_visible_when_the_store_call_returns() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("visible launch")).unwrap();
    let task_id = "bg_visible_before_reply";
    let (registered, adopted) = store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            &item.id,
            100,
        )
        .unwrap();

    assert!(!adopted);
    assert_eq!(registered.background_task_id, task_id);
    assert_eq!(store.executions(&item.id).unwrap(), vec![task_id]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn indeterminate_retry_adopts_a_live_unlinked_execution_without_a_sibling() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("adopt live launch")).unwrap();
    let task_id = "bg_stable_item_attempt";
    record_background_task(&store, task_id);
    assert!(store.executions(&item.id).unwrap().is_empty());

    let adopted = store
        .adopt_work_item_execution(&item.id, task_id, 101)
        .unwrap()
        .expect("the retry must adopt the durable manager task");

    assert_eq!(adopted.background_task_id, task_id);
    assert_eq!(store.executions(&item.id).unwrap(), vec![task_id]);
    assert!(store.get_task("bg_unwanted_sibling").unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn campaign_mint_records_each_slice_fence_in_its_own_column() {
    // The delivery snapshot freezes work_items.file_fence_json as review
    // provenance, so the mint must write it in the same transaction; a slice
    // whose fence lived only in the description JSON froze as "no fence" for
    // every campaign delivery. Rows that carry no fence (the epic,
    // verifiers) stay NULL rather than an explicitly empty [].
    let (dir, store) = fresh_store();
    let minted = store.mint_graph(&mint_input(RigorLevel::R3)).unwrap();
    let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    let fence = |role: &str| -> Option<String> {
        conn.query_row(
            "SELECT file_fence_json FROM work_items WHERE campaign_role=?1 AND campaign_id=?2",
            rusqlite::params![role, "ct_12345678-1234-1234-1234-123456789abc"],
            |row| row.get(0),
        )
        .unwrap()
    };
    assert_eq!(fence("s1").as_deref(), Some("[\"schema.sql\"]"));
    assert_eq!(fence("s2").as_deref(), Some("[\"runtime.rs\"]"));
    assert_eq!(fence("e"), None, "the epic records no fence");
    assert_eq!(fence("s1v"), None, "a verifier records no fence");
    assert!(minted.item_ids.iter().any(|id| id.ends_with(":s1")));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn campaign_mint_is_atomic_deterministic_and_hash_guarded() {
    let (dir, store) = fresh_store();
    let input = mint_input(RigorLevel::R3);
    let first = store.mint_graph(&input).unwrap();
    assert_eq!(
        first.epic_id,
        "wi:ct_12345678-1234-1234-1234-123456789abc:2:e"
    );
    assert!(!first.replayed);
    for role in ["s1", "s2", "s1v", "s2v", "ec"] {
        assert!(first
            .item_ids
            .iter()
            .any(|id| id.ends_with(&format!(":{role}"))));
    }
    let replay = store.mint_graph(&input).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.payload_hash, first.payload_hash);
    assert_eq!(replay.item_ids.len(), first.item_ids.len());

    let mut corrupt_replay = input;
    corrupt_replay.slices[0].title = "Changed after commit".into();
    let error = store.mint_graph(&corrupt_replay).unwrap_err().to_string();
    assert!(error.contains("mint payload corruption"), "{error}");
    assert_eq!(store.list_items(None).unwrap().len(), first.item_ids.len());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn campaign_ready_scope_matches_the_generic_ready_subset() {
    const UNRELATED_READY_ITEMS: usize = 128;

    let (dir, store) = fresh_store();
    for n in 0..UNRELATED_READY_ITEMS {
        store
            .create_item(&task(&format!("Unrelated ready item {n}")))
            .unwrap();
    }
    let input = mint_input(RigorLevel::R2);
    store.mint_graph(&input).unwrap();

    let prefix = format!("wi:{}:{}:", input.campaign_id, input.revision);
    let global = store.list_ready().unwrap();
    let expected = global
        .iter()
        .filter(|item| item.id.starts_with(&prefix))
        .map(|item| item.id.clone())
        .collect::<BTreeSet<_>>();
    let scoped = store
        .list_ready_for_campaign(&input.campaign_id, input.revision)
        .unwrap()
        .into_iter()
        .map(|item| item.id)
        .collect::<BTreeSet<_>>();

    assert_eq!(scoped, expected);
    assert_eq!(scoped.len(), 2);
    assert_eq!(global.len(), UNRELATED_READY_ITEMS + 2);
    assert!(scoped.iter().all(|id| id.starts_with(&prefix)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cancelling_an_epic_cancels_the_slices_it_parents() {
    // Cancelling the EPIC is how an operator stops a graph that should never have
    // been minted (e.g. a spec that never converged). An edge-only cascade left
    // every slice open while reporting success, because an epic has no outgoing
    // 'blocks' edge to its slices: it parents them, and the slices block each
    // other. A stop verb that reports success while the work stays dispatchable is
    // worse than one that refuses.
    let (dir, store) = fresh_store();
    let minted = store.mint_graph(&mint_input(RigorLevel::R3)).unwrap();

    let cancelled = store.cancel_campaign_item(&minted.epic_id).unwrap();
    assert!(
        cancelled.len() > 1,
        "cancelling an epic must reach its slices, got only {cancelled:?}"
    );

    for id in &minted.item_ids {
        let item = store.get_item(id).unwrap().unwrap();
        assert_eq!(
            item.status,
            WorkItemStatus::Cancelled,
            "{id} survived the epic cancel and would still dispatch"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn campaign_owned_status_close_and_cancel_use_guarded_verbs() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 0);
    let mut input = mint_input(RigorLevel::R3);
    input.slices.truncate(1);
    let minted = store.mint_graph(&input).unwrap();
    let slice = "wi:ct_12345678-1234-1234-1234-123456789abc:2:s1";
    let verifier = "wi:ct_12345678-1234-1234-1234-123456789abc:2:s1v";
    let epic_close = "wi:ct_12345678-1234-1234-1234-123456789abc:2:ec";

    let status_error = store
        .set_status(slice, WorkItemStatus::Done)
        .unwrap_err()
        .to_string();
    assert!(status_error.contains("inspect readiness with work(action=\"list\", id=\"ct_12345678-1234-1234-1234-123456789abc\")"));
    let claim_error = store.claim(slice, "bypass", true).unwrap_err().to_string();
    assert!(claim_error.contains("inspect readiness with work(action=\"list\", id=\"ct_12345678-1234-1234-1234-123456789abc\")"));
    let close_error = store
        .close_epic(&minted.epic_id, &[])
        .unwrap_err()
        .to_string();
    assert!(close_error.contains(slice));

    let cancelled = store.cancel_campaign_item(slice).unwrap();
    assert!(cancelled.iter().any(|id| id == slice));
    assert!(cancelled.iter().any(|id| id == verifier));
    assert!(cancelled.iter().any(|id| id == epic_close));
    let close_error = store
        .close_epic(&minted.epic_id, &[])
        .unwrap_err()
        .to_string();
    assert!(close_error.contains(verifier));
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 0);
    store
        .close_epic(
            &minted.epic_id,
            &[slice.into(), verifier.into(), epic_close.into()],
        )
        .unwrap();
    assert_eq!(
        store.get_item(&minted.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert!(store.get_consult_usage_summary(campaign).unwrap().is_none());
    assert_eq!(store.backfill_terminal_consult_usage(128).unwrap(), 1);
    assert!(store.validate_consult_usage_summary(campaign).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn slice_owner_addenda_survive_reopen_and_fence_dispatch_claims() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let item = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    assert!(!store
        .append_slice_owner_addendum(item, "someone-else", "Untrusted", 10)
        .unwrap());
    assert!(!store
        .append_slice_owner_addendum(item, "ses-test", " \n ", 11)
        .unwrap());
    assert!(store
        .append_slice_owner_addendum(item, "ses-test", "First amendment", 20)
        .unwrap());
    assert!(store
        .append_slice_owner_addendum(item, "ses-test", "Second amendment", 10)
        .unwrap());
    drop(store);
    let descriptor = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let addenda = store.slice_owner_addenda(item).unwrap();
    assert_eq!(
        addenda
            .iter()
            .map(|row| (row.ordinal, row.text.as_str()))
            .collect::<Vec<_>>(),
        [(1, "First amendment"), (2, "Second amendment")]
    );
    assert!(addenda.iter().all(|row| row.owner_session == "ses-test"));
    let input = ClaimDispatchSuccessorInput {
        item_id: item.clone(),
        revision: 2,
        ordinal: 1,
        launch_payload_json:
            serde_json::json!({"prompt":"Minted brief\nFirst amendment\nSecond amendment"})
                .to_string(),
    };
    assert!(store
        .claim_dispatch_with_owner_addenda(&input, 1, None)
        .unwrap()
        .is_none());
    assert!(store
        .list_unsettled_dispatch_intents(campaign)
        .unwrap()
        .is_empty());
    let claimed = store
        .claim_dispatch_with_owner_addenda(&input, 2, None)
        .unwrap()
        .unwrap();
    assert!(!store
        .append_slice_owner_addendum(item, "ses-test", "Too late", 30)
        .unwrap());
    assert_eq!(
        store
            .claim_dispatch_with_owner_addenda(&input, 2, None)
            .unwrap(),
        Some(claimed)
    );
    assert_eq!(store.slice_owner_addenda(item).unwrap(), addenda);
}

#[test]
fn slice_owner_demand_merges_lowers_and_fences_dispatch_claims() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let item = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    assert!(!store
        .amend_slice_owner(item, "other", "", Some(88), None, None, 10)
        .unwrap());
    assert!(store
        .amend_slice_owner(
            item,
            "ses-test",
            "Keep scoped tests",
            Some(88),
            Some(30),
            None,
            20
        )
        .unwrap());
    let stale = store.slice_owner_demand(item).unwrap().unwrap();
    assert!(store
        .amend_slice_owner(
            item,
            "ses-test",
            "",
            Some(60),
            None,
            Some("provider/model"),
            30
        )
        .unwrap());
    let current = store.slice_owner_demand(item).unwrap().unwrap();
    assert_eq!(
        (current.iq, current.eq, current.model.as_deref()),
        (Some(60), Some(30), Some("provider/model"))
    );
    assert_eq!(current.owner_session, "ses-test");
    let input = ClaimDispatchSuccessorInput {
        item_id: item.clone(),
        revision: 2,
        ordinal: 1,
        launch_payload_json: "{}".into(),
    };
    assert!(store
        .claim_dispatch_with_owner_addenda(&input, 1, Some(&stale))
        .unwrap()
        .is_none());
    assert!(store
        .claim_dispatch_with_owner_addenda(&input, 1, Some(&current))
        .unwrap()
        .is_some());
    assert!(!store
        .amend_slice_owner(item, "ses-test", "Too late", Some(99), None, None, 40)
        .unwrap());
    assert_eq!(store.slice_owner_demand(item).unwrap(), Some(current));
    assert_eq!(store.slice_owner_addenda(item).unwrap().len(), 1);
}

#[test]
fn dispatch_claim_replay_adopts_the_same_durable_intent() {
    let (dir, store) = fresh_store();
    seed_dispatch_authority(&dir, "ct_12345678-1234-1234-1234-123456789abc");
    let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let item_id = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();
    let input = ClaimDispatchInput {
        item_id: item_id.clone(),
        revision: 2,
        launch_payload_json: serde_json::json!({
            "agent": "mason",
            "work_item_id": item_id,
            "acceptance_criteria": ["migration is atomic"],
            "file_fence": ["schema.sql"]
        })
        .to_string(),
    };
    let first = store.claim_dispatch(&input).unwrap();
    assert!(store.get_task(&first.bg_task_id).unwrap().is_none());
    let pending = store
        .list_unsettled_dispatch_intents(&first.campaign_id)
        .unwrap();
    assert_eq!(pending, vec![first.clone()]);
    assert_eq!(pending[0].launch_payload_json, input.launch_payload_json);

    // If the process stops after storing the intent but before creating the background task,
    // re-entry uses the stored payload and task ID rather than generating a second launch.
    record_background_task(&store, &first.bg_task_id);
    store
        .link_execution(&first.item_id, &first.bg_task_id)
        .unwrap();
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    let replay = store.claim_dispatch(&input).unwrap();
    assert_eq!(replay.intent_id, first.intent_id);
    assert_eq!(replay.bg_task_id, first.bg_task_id);
    assert_eq!(replay.state, DispatchIntentState::Launched);
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    assert_eq!(
        store.executions(&first.item_id).unwrap(),
        vec![first.bg_task_id]
    );

    let mut mismatch = input;
    mismatch.launch_payload_json = serde_json::json!({"agent":"mason","changed":true}).to_string();
    let error = store.claim_dispatch(&mismatch).unwrap_err().to_string();
    assert!(error.contains("dispatch payload corruption"), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}

fn rejected_slice_redispatch(dir: &Path, store: &AlfonsoCoreStore) -> ClaimDispatchSuccessorInput {
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(dir, campaign);
    let mut mint = mint_input(RigorLevel::R1);
    mint.slices.truncate(1);
    store.mint_graph(&mint).unwrap();
    let slice = format!("wi:{campaign}:2:s1");
    let first = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: first.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            &slice,
            10,
        )
        .unwrap();
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    store
        .mark_finalized_if_terminal(
            &first.bg_task_id,
            FinalizeDisposition::Reject {
                notes: "missing dependency contract".into(),
                demand: None,
            },
            12,
        )
        .unwrap();
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    ClaimDispatchSuccessorInput {
        item_id: slice,
        revision: 2,
        ordinal: 3,
        launch_payload_json: "{}".into(),
    }
}

#[test]
fn cancel_before_redispatch_claim_cannot_replay_pending_authority() {
    let (dir, store) = fresh_store();
    let input = rejected_slice_redispatch(&dir, &store);
    let pending = store.claim_dispatch_successor(&input).unwrap();
    store.cancel_campaign_item(&input.item_id).unwrap();

    // Recovery may hold the same deterministic claim across a restart. The
    // cancellation committed before this replay, so it cannot return permission
    // to launch the old pending attempt.
    let replay = store.claim_dispatch_successor(&input).unwrap();
    assert_eq!(replay.intent_id, pending.intent_id);
    assert_eq!(replay.state, DispatchIntentState::Failed);
    assert!(replay
        .failure_reason
        .as_deref()
        .unwrap()
        .starts_with("not launched: this campaign slice"));
    assert!(store.get_task(&pending.bg_task_id).unwrap().is_none());
    assert_eq!(
        store.get_item(&input.item_id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cancel_before_new_redispatch_claim_never_creates_an_intent() {
    let (dir, store) = fresh_store();
    let input = rejected_slice_redispatch(&dir, &store);
    let attempts = store
        .list_dispatch_attempts(&input.item_id, input.revision)
        .unwrap();
    store.cancel_campaign_item(&input.item_id).unwrap();
    assert!(store.claim_dispatch_successor(&input).is_err());
    assert_eq!(
        store
            .list_dispatch_attempts(&input.item_id, input.revision)
            .unwrap(),
        attempts
    );
    assert_eq!(
        store.get_item(&input.item_id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cancel_between_redispatch_claim_and_launch_refuses_task_recording() {
    let (dir, store) = fresh_store();
    let input = rejected_slice_redispatch(&dir, &store);
    let pending = store.claim_dispatch_successor(&input).unwrap();
    let executions_before = store.executions(&input.item_id).unwrap();
    store.cancel_campaign_item(&input.item_id).unwrap();

    let error = store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: pending.bg_task_id.clone(),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            &input.item_id,
            20,
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("not launched: this campaign slice"),
        "{error}"
    );
    assert!(store.mark_dispatch_launched(&pending.intent_id).is_err());
    let refused = store
        .get_dispatch_intent(&pending.intent_id)
        .unwrap()
        .unwrap();
    assert_eq!(refused.state, DispatchIntentState::Failed);
    assert!(refused
        .failure_reason
        .unwrap()
        .starts_with("not launched: this campaign slice"));
    assert!(store.get_task(&pending.bg_task_id).unwrap().is_none());
    assert_eq!(store.executions(&input.item_id).unwrap(), executions_before);
    assert_eq!(
        store.get_item(&input.item_id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cancel_after_dispatch_task_recording_fences_worker_start() {
    let (dir, store) = fresh_store();
    let input = rejected_slice_redispatch(&dir, &store);
    let pending = store.claim_dispatch_successor(&input).unwrap();
    let (task, _) = store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: pending.bg_task_id.clone(),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            &input.item_id,
            20,
        )
        .unwrap();
    assert_eq!(
        store
            .get_dispatch_intent(&pending.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Launched
    );
    store.cancel_campaign_item(&input.item_id).unwrap();
    assert_eq!(
        store
            .get_dispatch_intent(&pending.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Failed
    );
    assert!(matches!(
        store
            .update_task_state(
                &task.background_task_id,
                &TaskStateUpdate {
                    task_state: Some("starting".into()),
                    status_snapshot: Some("starting".into()),
                    ..Default::default()
                },
                task.row_version,
                21
            )
            .unwrap(),
        TaskCasOutcome::Lost
    ));
    assert_eq!(
        store
            .get_task(&task.background_task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("pending")
    );
    assert_eq!(
        store.get_item(&input.item_id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn terminal_slice_fences_launch_acknowledgement_and_task_creation() {
    for status in ["cancelled", "done"] {
        let (dir, store) = fresh_store();
        let input = rejected_slice_redispatch(&dir, &store);
        let pending = store.claim_dispatch_successor(&input).unwrap();
        // Isolate the launch transaction from cancellation's eager intent
        // retirement: a stale pending row must still fail at admission.
        let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
        conn.execute(
            "UPDATE work_items SET status=?1 WHERE id=?2",
            rusqlite::params![status, input.item_id],
        )
        .unwrap();
        assert_eq!(
            store.claim_dispatch_successor(&input).unwrap().state,
            DispatchIntentState::Failed
        );
        conn.execute("UPDATE work_dispatch_intent SET state='pending',failure_reason=NULL WHERE intent_id=?1", [&pending.intent_id]).unwrap();
        assert!(store
            .record_task_with_work_item_execution(
                &RecordTaskInput {
                    background_task_id: pending.bg_task_id.clone(),
                    task_state: Some("pending".into()),
                    status_snapshot: "pending".into(),
                    ..Default::default()
                },
                &input.item_id,
                20
            )
            .is_err());
        assert!(store.get_task(&pending.bg_task_id).unwrap().is_none());
        assert_eq!(
            store
                .get_dispatch_intent(&pending.intent_id)
                .unwrap()
                .unwrap()
                .state,
            DispatchIntentState::Failed
        );

        conn.execute("UPDATE work_dispatch_intent SET state='pending',failure_reason=NULL WHERE intent_id=?1", [&pending.intent_id]).unwrap();
        assert!(store.mark_dispatch_launched(&pending.intent_id).is_err());
        assert_eq!(
            store
                .get_dispatch_intent(&pending.intent_id)
                .unwrap()
                .unwrap()
                .state,
            DispatchIntentState::Failed
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn done_and_verifier_charge_follow_finalize_accept_and_merged_ref() {
    let (dir, store) = fresh_store();
    seed_dispatch_authority(&dir, "ct_12345678-1234-1234-1234-123456789abc");
    let mut mint = mint_input(RigorLevel::R2);
    mint.slices.truncate(1);
    store.mint_graph(&mint).unwrap();
    let slice = "wi:ct_12345678-1234-1234-1234-123456789abc:2:s1";
    let verifier = "wi:ct_12345678-1234-1234-1234-123456789abc:2:s1v";
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.into(),
            revision: 2,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    assert_eq!(
        store.settle_dispatch_accept(&intent.bg_task_id).unwrap(),
        None
    );
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::InProgress
    );
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    assert_eq!(
        store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Launched
    );
    assert_eq!(
        store
            .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Accept, 11)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Done,
        "the accept latch itself marks the slice done"
    );
    assert_eq!(
        store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Settled,
        "the accept latch itself settles the dispatch intent"
    );
    assert_eq!(
        store.settle_dispatch_accept(&intent.bg_task_id).unwrap(),
        Some("ct_12345678-1234-1234-1234-123456789abc".into())
    );
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert_eq!(
        store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Settled
    );
    assert_eq!(
        store
            .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Accept, 12)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::AlreadyFinalized
    );

    let blocked = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: verifier.into(),
            revision: 2,
            launch_payload_json: serde_json::json!({"class":"audit"}).to_string(),
        })
        .unwrap_err()
        .to_string();
    assert!(blocked.contains("requires_merged_ref"), "{blocked}");
    store
        .stamp_merged(&prefrontal_core::work_graph::types::StampMergedInput {
            item_id: verifier.into(),
            merged_ref: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        })
        .unwrap();
    // A stamp IS the verify leaf's completion (the dispatcher skips `*v` roles by
    // design, so stamp is the only affirmative exit; leaves that only recorded the
    // ref stayed open forever and every spec epic closed by cancellation). The
    // completed leaf is no longer dispatchable: this test previously asserted a
    // post-stamp verifier dispatch, a path work mode retired.
    let stamped = store.get_item(verifier).unwrap().unwrap();
    assert_eq!(stamped.status, WorkItemStatus::Done);
    assert!(
        stamped.completed_at.is_some(),
        "a stamped leaf records its completion time"
    );
    let not_ready = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: verifier.into(),
            revision: 2,
            launch_payload_json: serde_json::json!({"class":"audit"}).to_string(),
        })
        .unwrap_err()
        .to_string();
    assert!(not_ready.contains("not ready"), "{not_ready}");
    // Re-stamping the same ref stays idempotent; a DIFFERENT ref is refused
    // (the recorded verification is immutable except through audited restamp).
    store
        .stamp_merged(&prefrontal_core::work_graph::types::StampMergedInput {
            item_id: verifier.into(),
            merged_ref: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        })
        .unwrap();
    let mismatch = store
        .stamp_merged(&prefrontal_core::work_graph::types::StampMergedInput {
            item_id: verifier.into(),
            merged_ref: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".into(),
        })
        .unwrap_err()
        .to_string();
    assert!(mismatch.contains("refused"), "{mismatch}");
    // The refusal must NAME the recorded ref and the rejected stamp: a text that only
    // lists guesses ("unknown, not a verifier, or ref mismatch") sends the operator to
    // parameter binding instead of comparing refs. With both refs named, the operator
    // can see whether the recorded slice ref or the new campaign merge ref is the one to
    // correct.
    assert!(
        mismatch.contains("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        "mismatch refusal must carry the recorded ref: {mismatch}"
    );
    assert!(
        mismatch.contains("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"),
        "mismatch refusal must carry the rejected stamp: {mismatch}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rejected_finalize_is_atomic_and_keeps_dependents_unclaimable_after_reopen() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign_id);
    store.mint_graph(&mint_input(RigorLevel::R2)).unwrap();
    let slice = format!("wi:{campaign_id}:2:s1");
    let dependent = format!("wi:{campaign_id}:2:s2");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();

    let result = store
        .mark_finalized_if_terminal(
            &intent.bg_task_id,
            FinalizeDisposition::Reject {
                notes: "dependency contract missing".into(),
                demand: None,
            },
            11,
        )
        .unwrap();
    assert_eq!(result.outcome, FinalizeLatchOutcome::Latched);
    assert!(matches!(
        result.rejection,
        Some(prefrontal_core_store::CampaignDeliveryRejectionOutcome::Reopened {
            ref item_id,
            next_ordinal: 2,
        }) if item_id == &slice
    ));

    let assert_rejected_state = |store: &AlfonsoCoreStore| {
        assert_eq!(
            store.get_item(&slice).unwrap().unwrap().status,
            WorkItemStatus::Open,
            "rejection must not publish a done slice"
        );
        let rejected_intent = store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .unwrap();
        assert_eq!(rejected_intent.state, DispatchIntentState::Failed);
        assert_eq!(
            rejected_intent.failure_reason.as_deref(),
            Some("delivery_rejected")
        );
        assert!(rejected_intent.superseded_at.is_some());
        let blocked = store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: dependent.clone(),
                revision: 2,
                launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
            })
            .unwrap_err()
            .to_string();
        assert!(blocked.contains("not ready"), "{blocked}");
    };
    assert_rejected_state(&store);

    drop(store);
    let reopened = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    ))
    .expect("reopen prefrontal-core store");
    assert_rejected_state(&reopened);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A worker can terminalize without producing a delivery, leaving its intent
/// settled negatively and superseded. A later chair rejection must still reopen
/// the slice: otherwise it sits in_progress with nothing running, dispatch only
/// launches open items, and rearm only accepts cancelled ones.
#[test]
fn rejecting_a_task_that_terminalized_without_completing_still_reopens_the_slice() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign_id);
    let mut mint = mint_input(RigorLevel::R2);
    mint.slices.truncate(1);
    store.mint_graph(&mint).unwrap();
    let slice = format!("wi:{campaign_id}:2:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("cancelled".into()),
                status_snapshot: "cancelled".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    // Terminalization without completion: the latch settles the intent negatively.
    let latched = store
        .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Cancel, 11)
        .unwrap();
    assert_eq!(latched.outcome, FinalizeLatchOutcome::Latched);
    let settled = store
        .get_dispatch_intent(&intent.intent_id)
        .unwrap()
        .unwrap();
    assert!(
        settled.superseded_at.is_some(),
        "negative settle supersedes the intent"
    );
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::InProgress
    );

    // The chair rejects the empty delivery afterwards (the recovery loop replays the
    // same call on every dispatch tick): the slice must reopen for attempt 2.
    let outcome = store
        .record_campaign_delivery_rejection(&intent.bg_task_id, "no delivery: rate limited", 12)
        .unwrap();
    assert!(
        matches!(
            outcome,
            prefrontal_core_store::CampaignDeliveryRejectionOutcome::Reopened { ref item_id, next_ordinal: 2 }
                if item_id == &slice
        ),
        "{outcome:?}"
    );
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn board_work_wait_rejected_slice_stays_open_during_redispatch() {
    use prefrontal_core::rooms::{
        BoardLaneElement, BoardLaneRefState, BoardUpdateInput, RoomIdentity,
    };

    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign_id);
    store.mint_graph(&mint_input(RigorLevel::R2)).unwrap();
    let slice = format!("wi:{campaign_id}:2:s1");
    let first = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: first.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            &slice,
            10,
        )
        .unwrap();
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    assert!(store
        .record_terminal_delivery_result(
            &first.bg_task_id,
            "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
            "slice-worker",
            11,
        )
        .unwrap());
    let owner = RoomIdentity::new("opencode", "slice-wait-owner");
    store
        .seed_board_boot_agent_for_tests(
            "ag_slice_wait",
            &owner.session_id,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let reference = format!("work:{slice}");
    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"lane","lane":{
                    "title":"Slice review","status":"waiting","items":[
                        {"text":"Review slice","state":"blocked","wait":{"ref":reference}}
                    ]
                }})],
                now: Some(1_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    let read_wait = || {
        let (_, state) = store
            .board_agent_state_with_change_seq("ag_slice_wait", 10_000_000)
            .unwrap();
        let BoardLaneElement::Lane(mut lane) = state.lane_blocks.into_iter().next().unwrap() else {
            panic!("expected a lane");
        };
        lane.items.remove(0).wait.unwrap()
    };
    assert_eq!(read_wait().ref_state, BoardLaneRefState::Terminal);

    let rejected = store
        .mark_finalized_if_terminal(
            &first.bg_task_id,
            FinalizeDisposition::Reject {
                notes: "missing dependency contract".into(),
                demand: None,
            },
            12,
        )
        .unwrap();
    assert_eq!(rejected.outcome, FinalizeLatchOutcome::Latched);
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert_eq!(read_wait().ref_state, BoardLaneRefState::Pending);

    let successor = store
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice.clone(),
            revision: 2,
            ordinal: 3,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    assert_eq!(successor.ordinal, 3);
    store.mark_dispatch_launched(&successor.intent_id).unwrap();
    let (task, _) = store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: successor.bg_task_id.clone(),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            &slice,
            20,
        )
        .unwrap();
    let queued = read_wait();
    assert_eq!(queued.ref_state, BoardLaneRefState::Pending);
    assert_eq!(queued.ref_terminal_at_ms, None);
    assert!(!queued.rotten);
    store
        .update_task_state(
            &successor.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("running".into()),
                status_snapshot: Some("running".into()),
                ..Default::default()
            },
            task.row_version,
            21,
        )
        .unwrap();
    let running = read_wait();
    assert_eq!(running.ref_state, BoardLaneRefState::Pending);
    assert_eq!(running.ref_terminal_at_ms, None);
    assert!(!running.rotten);
    assert!(store
        .board_waiting_items(&owner, &[reference])
        .unwrap()
        .direct
        .is_empty());
}

#[test]
fn discard_and_cancel_finalization_never_publish_done() {
    for (suffix, disposition, failure_reason) in [
        (
            "discard",
            FinalizeDisposition::Discard,
            "delivery_discarded",
        ),
        ("cancel", FinalizeDisposition::Cancel, "cancelled"),
    ] {
        let (dir, store) = fresh_store();
        let campaign_id = "ct_12345678-1234-1234-1234-123456789abc";
        seed_dispatch_authority(&dir, campaign_id);
        let mut mint = mint_input(RigorLevel::R2);
        mint.slices.truncate(1);
        store.mint_graph(&mint).unwrap();
        let slice = format!("wi:{campaign_id}:2:s1");
        let intent = store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: slice.clone(),
                revision: 2,
                launch_payload_json: serde_json::json!({"case":suffix}).to_string(),
            })
            .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id.clone(),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        store.mark_dispatch_launched(&intent.intent_id).unwrap();

        let result = store
            .mark_finalized_if_terminal(&intent.bg_task_id, disposition, 11)
            .unwrap();
        assert_eq!(result.outcome, FinalizeLatchOutcome::Latched);
        assert_eq!(result.rejection, None);
        assert_eq!(
            store.get_item(&slice).unwrap().unwrap().status,
            if suffix == "discard" {
                WorkItemStatus::Open
            } else {
                WorkItemStatus::InProgress
            },
            "{suffix} must not mark the work item done"
        );
        let retired = store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .unwrap();
        assert_eq!(retired.state, DispatchIntentState::Failed);
        assert_eq!(retired.failure_reason.as_deref(), Some(failure_reason));
        assert!(retired.superseded_at.is_some());
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn discarded_slice_attempts_do_not_spend_the_worker_failure_budget() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let mut mint = mint_input(RigorLevel::R2);
    mint.slices.truncate(1);
    store.mint_graph(&mint).unwrap();
    let slice = format!("wi:{campaign}:2:s1");
    for ordinal in 1..=MAX_DISPATCH_ATTEMPTS + 1 {
        let intent = store
            .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
                item_id: slice.clone(),
                revision: 2,
                ordinal,
                launch_payload_json: "{}".into(),
            })
            .unwrap();
        let state = if ordinal == 1 { "completed" } else { "error" };
        store
            .record_task_with_work_item_execution(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id.clone(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                &slice,
                10 + ordinal,
            )
            .unwrap();
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        if ordinal == 1 {
            store
                .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Discard, 20)
                .unwrap();
            assert_eq!(
                store.get_item(&slice).unwrap().unwrap().status,
                WorkItemStatus::Open
            );
        } else {
            let outcome = store
                .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, "worker failed")
                .unwrap();
            if ordinal < MAX_DISPATCH_ATTEMPTS + 1 {
                assert_eq!(
                    outcome,
                    DispatchFailureOutcome::Rearmed {
                        next_ordinal: ordinal + 1
                    }
                );
            } else {
                let DispatchFailureOutcome::Exhausted(failure) = outcome else {
                    panic!("expected exhausted, got {outcome:?}");
                };
                assert_eq!(failure.attempt_ordinal, MAX_DISPATCH_ATTEMPTS);
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stamp_input_accepts_the_legacy_wire_spellings() {
    // Old plugin dists send {"id", "mergedRef"}; the module contract is
    // {"itemId", "ref"}. Both decode to the same input: dists reload only on a
    // host restart, so the module must accept the spelling of every dist that
    // can still be running. Otherwise an old wrapper's stamp fails with
    // `missing field itemId` even though it named the same operation.
    let legacy: prefrontal_core::work_graph::types::StampMergedInput =
        serde_json::from_str(r#"{"id":"wi:x:1:s1v","mergedRef":"abc1234"}"#).unwrap();
    assert_eq!(legacy.item_id, "wi:x:1:s1v");
    assert_eq!(legacy.merged_ref, "abc1234");
    let current: prefrontal_core::work_graph::types::StampMergedInput =
        serde_json::from_str(r#"{"itemId":"wi:x:1:s1v","ref":"abc1234"}"#).unwrap();
    assert_eq!(current, legacy);
}

#[test]
fn completed_second_dispatch_advances_delivery_execution_cursor() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-123456789abd";
    seed_dispatch_authority(&dir, campaign_id);
    let mut mint = mint_input(RigorLevel::R1);
    mint.campaign_id = campaign_id.into();
    mint.slices.truncate(1);
    let minted = store.mint_graph(&mint).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();

    let first = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    record_background_task(&store, &first.bg_task_id);
    store.link_execution(&slice, &first.bg_task_id).unwrap();
    let first_task = store.get_task(&first.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &first.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("cancelled".into()),
                status_snapshot: Some("cancelled".into()),
                terminal_reason: Some("cancelled generation one".into()),
                completed_at: Some(10),
                ..Default::default()
            },
            first_task.row_version,
            10,
        )
        .unwrap();
    assert!(matches!(
        store
            .reconcile_dispatch_failure(
                &first.intent_id,
                &first.bg_task_id,
                "cancelled generation one"
            )
            .unwrap(),
        DispatchFailureOutcome::Rearmed { next_ordinal: 2 }
    ));

    let second = store
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice.clone(),
            revision: 2,
            ordinal: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&second.intent_id).unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: second.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            20,
        )
        .unwrap();
    store.link_execution(&slice, &second.bg_task_id).unwrap();
    assert_eq!(
        store
            .mark_finalized_if_terminal(&second.bg_task_id, FinalizeDisposition::Accept, 21)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );

    assert_eq!(
        store.delivery_execution_cursor(&slice).unwrap(),
        Some(second.bg_task_id.clone()),
        "the completion transaction must move review to generation two"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn premature_close_names_every_blocking_leaf() {
    let (dir, store) = fresh_store();
    let minted = store.mint_graph(&mint_input(RigorLevel::R2)).unwrap();
    let error = store
        .close_epic(&minted.epic_id, &[])
        .unwrap_err()
        .to_string();
    for role in ["s1", "s2", "s1v", "s2v"] {
        let blocker = format!("wi:ct_12345678-1234-1234-1234-123456789abc:2:{role}");
        assert!(error.contains(&blocker), "missing {blocker} in {error}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dead_slice_retries_are_deterministic_and_store_raw_failure_detail_mutation_proof() {
    let (dir, store) = fresh_store();
    seed_dispatch_authority(&dir, "ct_12345678-1234-1234-1234-123456789abc");
    let mut mint = mint_input(RigorLevel::R1);
    mint.slices.truncate(1);
    let minted = store.mint_graph(&mint).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();
    let prompt = "Implement the slice exactly as specified.\nDo not include prior failures.";
    let payload_for = |ordinal: i64| {
        let intent_id = dispatch_intent_id(&slice, 2, ordinal);
        serde_json::json!({
            "backgroundTaskId": dispatch_task_id(&intent_id),
            "prompt": prompt,
            "model": format!("model-{ordinal}"),
            "routing": {"routeKey": format!("route-{ordinal}"), "decisionID": format!("decision-{ordinal}")},
            "preserved": {"workItemID": slice.clone(), "fileFence": ["runtime.rs"]}
        })
        .to_string()
    };
    let first = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: payload_for(1),
        })
        .unwrap();
    assert_eq!(first.ordinal, 1);
    assert_eq!(first.intent_id, dispatch_intent_id(&slice, 2, 1));
    assert_eq!(first.bg_task_id, dispatch_task_id(&first.intent_id));
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    record_background_task(&store, &first.bg_task_id);
    let task = store.get_task(&first.bg_task_id).unwrap().unwrap();
    assert!(matches!(
        store.update_task_state(
            &first.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                terminal_reason: Some("  worker   died\nwith context ".into()),
                completed_at: Some(10),
                ..Default::default()
            },
            task.row_version,
            10,
        ),
        Ok(TaskCasOutcome::Applied { .. })
    ));
    let predecessor_error = store
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice.clone(),
            revision: 2,
            ordinal: 2,
            launch_payload_json: payload_for(2),
        })
        .unwrap_err()
        .to_string();
    assert!(predecessor_error.contains("preceding dispatch attempt is not failed"));
    let raw_first_failure_detail = "  worker   died\nwith context ";
    let first_failure = store
        .reconcile_dispatch_failure(
            &first.intent_id,
            &first.bg_task_id,
            raw_first_failure_detail,
        )
        .unwrap();
    assert!(matches!(
        first_failure,
        DispatchFailureOutcome::Rearmed { next_ordinal: 2 }
    ));
    assert_eq!(
        store
            .get_dispatch_intent(&first.intent_id)
            .unwrap()
            .unwrap()
            .failure_reason,
        Some(raw_first_failure_detail.into())
    );
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );

    // A replay of the same successor claim returns the original pending row,
    // while its task identity and prompt are distinct/stable by ordinal.
    let second_input = ClaimDispatchSuccessorInput {
        item_id: slice.clone(),
        revision: 2,
        ordinal: 2,
        launch_payload_json: payload_for(2),
    };
    let second = store.claim_dispatch_successor(&second_input).unwrap();
    let second_replay = store.claim_dispatch_successor(&second_input).unwrap();
    assert_eq!(second, second_replay);
    assert_ne!(first.bg_task_id, second.bg_task_id);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&first.launch_payload_json).unwrap()["prompt"],
        serde_json::from_str::<serde_json::Value>(&second.launch_payload_json).unwrap()["prompt"]
    );
    store.mark_dispatch_launched(&second.intent_id).unwrap();
    record_background_task(&store, &second.bg_task_id);
    let task = store.get_task(&second.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &second.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("cancelled".into()),
                status_snapshot: Some("cancelled".into()),
                terminal_reason: Some("cancelled by host".into()),
                completed_at: Some(20),
                ..Default::default()
            },
            task.row_version,
            20,
        )
        .unwrap();
    assert!(matches!(
        store
            .reconcile_dispatch_failure(&second.intent_id, &second.bg_task_id, "cancelled by host")
            .unwrap(),
        DispatchFailureOutcome::Rearmed { next_ordinal: 3 }
    ));

    let third = store
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice.clone(),
            revision: 2,
            ordinal: 3,
            launch_payload_json: payload_for(3),
        })
        .unwrap();
    store.mark_dispatch_launched(&third.intent_id).unwrap();
    record_background_task(&store, &third.bg_task_id);
    let task = store.get_task(&third.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &third.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("interrupt".into()),
                status_snapshot: Some("interrupt".into()),
                terminal_reason: Some("interrupt".into()),
                completed_at: Some(30),
                ..Default::default()
            },
            task.row_version,
            30,
        )
        .unwrap();
    let raw_exhaustion_failure_detail = "x".repeat(10_000);
    let failure = store
        .reconcile_dispatch_failure(
            &third.intent_id,
            &third.bg_task_id,
            &raw_exhaustion_failure_detail,
        )
        .unwrap();
    let epic_failure = match failure {
        DispatchFailureOutcome::Exhausted(failure) => failure,
        other => panic!("expected exhaustion, got {other:?}"),
    };
    assert_eq!(epic_failure.attempt_ordinal, MAX_DISPATCH_ATTEMPTS);
    assert_eq!(epic_failure.failure_reason, raw_exhaustion_failure_detail);
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.list_epic_failures(&mint.campaign_id).unwrap().len(),
        1
    );
    assert_eq!(store.list_dispatch_attempts(&slice, 2).unwrap().len(), 3);
    assert_eq!(
        store
            .reconcile_dispatch_failure(&third.intent_id, &third.bg_task_id, "again")
            .unwrap(),
        DispatchFailureOutcome::Lost
    );
    assert!(store
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice.clone(),
            revision: 2,
            ordinal: 4,
            launch_payload_json: payload_for(4),
        })
        .is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn terminal_bad_variants_rearm_without_touching_accepted_success() {
    for (index, state) in ["error", "cancelled", "interrupt"].into_iter().enumerate() {
        let (dir, store) = fresh_store();
        // This test mints one campaign per loop iteration under a per-index id.
        let campaign_id = format!("ct_12345678-1234-1234-1234-123456789{index:03}");
        seed_dispatch_authority(&dir, &campaign_id);
        let mut mint = mint_input(RigorLevel::R1);
        mint.campaign_id = campaign_id;
        mint.slices.truncate(1);
        let minted = store.mint_graph(&mint).unwrap();
        let slice = minted
            .item_ids
            .iter()
            .find(|id| id.ends_with(":s1"))
            .unwrap()
            .clone();
        let intent = store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: slice.clone(),
                revision: 2,
                launch_payload_json: serde_json::json!({
                    "backgroundTaskId": dispatch_task_id(&dispatch_intent_id(&slice, 2, 1))
                })
                .to_string(),
            })
            .unwrap();
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        record_background_task(&store, &intent.bg_task_id);
        let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
        store
            .update_task_state(
                &intent.bg_task_id,
                &TaskStateUpdate {
                    task_state: Some(state.into()),
                    status_snapshot: Some(state.into()),
                    ..Default::default()
                },
                task.row_version,
                100,
            )
            .unwrap();
        assert!(matches!(
            store
                .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, state)
                .unwrap(),
            DispatchFailureOutcome::Rearmed { next_ordinal: 2 }
        ));
        assert_eq!(
            store.get_item(&slice).unwrap().unwrap().status,
            WorkItemStatus::Open
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn redispatch_attempt_state_converges_after_store_restart() {
    let (dir, store) = fresh_store();
    seed_dispatch_authority(&dir, "ct_12345678-1234-1234-1234-123456789abc");
    let mut mint = mint_input(RigorLevel::R1);
    mint.slices.truncate(1);
    let minted = store.mint_graph(&mint).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();
    let intent_id = dispatch_intent_id(&slice, 2, 1);
    let task_id = dispatch_task_id(&intent_id);
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: serde_json::json!({
                "backgroundTaskId": task_id,
                "prompt": "restart-stable-prompt"
            })
            .to_string(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    record_background_task(&store, &intent.bg_task_id);
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &intent.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                terminal_reason: Some("crashed before handoff".into()),
                ..Default::default()
            },
            task.row_version,
            50,
        )
        .unwrap();
    assert!(matches!(
        store
            .reconcile_dispatch_failure(
                &intent.intent_id,
                &intent.bg_task_id,
                "crashed before handoff"
            )
            .unwrap(),
        DispatchFailureOutcome::Rearmed { next_ordinal: 2 }
    ));
    drop(store);

    let reopened = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    ))
    .unwrap();
    let attempts = reopened.list_dispatch_attempts(&slice, 2).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].ordinal, 1);
    assert_eq!(attempts[0].state, DispatchIntentState::Failed);
    let successor_id = dispatch_intent_id(&slice, 2, 2);
    let successor = reopened
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice,
            revision: 2,
            ordinal: 2,
            launch_payload_json: serde_json::json!({
                "backgroundTaskId": dispatch_task_id(&successor_id),
                "prompt": "restart-stable-prompt"
            })
            .to_string(),
        })
        .unwrap();
    assert_eq!(successor.intent_id, successor_id);
    assert_eq!(successor.bg_task_id, dispatch_task_id(&successor_id));
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rearm_at_fences_old_attempts_but_not_terminal_campaign_sweep() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign_id);
    let mut mint = mint_input(RigorLevel::R1);
    mint.slices.truncate(1);
    let minted = store.mint_graph(&mint).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();

    let mut prior_intents = Vec::new();
    let mut prior_tasks = Vec::new();
    for ordinal in 1..=MAX_DISPATCH_ATTEMPTS {
        let intent = if ordinal == 1 {
            store
                .claim_dispatch(&ClaimDispatchInput {
                    item_id: slice.clone(),
                    revision: 2,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        } else {
            store
                .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
                    item_id: slice.clone(),
                    revision: 2,
                    ordinal,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        };
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        record_background_task(&store, &intent.bg_task_id);
        store.link_execution(&slice, &intent.bg_task_id).unwrap();
        let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
        store
            .update_task_state(
                &intent.bg_task_id,
                &TaskStateUpdate {
                    task_state: Some("error".into()),
                    status_snapshot: Some("error".into()),
                    terminal_reason: Some(format!("transient transport wave {ordinal}")),
                    completed_at: Some(ordinal * 10),
                    ..Default::default()
                },
                task.row_version,
                ordinal * 10,
            )
            .unwrap();
        let outcome = store
            .reconcile_dispatch_failure(
                &intent.intent_id,
                &intent.bg_task_id,
                &format!("transient transport wave {ordinal}"),
            )
            .unwrap();
        if ordinal < MAX_DISPATCH_ATTEMPTS {
            assert!(matches!(outcome, DispatchFailureOutcome::Rearmed { .. }));
        } else {
            assert!(matches!(outcome, DispatchFailureOutcome::Exhausted(_)));
        }
        prior_intents.push(intent.intent_id);
        prior_tasks.push(intent.bg_task_id);
    }
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(store.list_epic_failures(campaign_id).unwrap().len(), 1);

    let input = RearmSliceInput {
        item_id: slice.clone(),
        idempotency_key: "rearm-specimen-s2".into(),
        caller_session_id: Some("ses-test".into()),
    };
    let rearmed = store.rearm_slice(&input).unwrap();
    assert_eq!(rearmed.attempts_superseded, MAX_DISPATCH_ATTEMPTS);
    assert!(rearmed.epic_failure_cleared);
    assert_eq!(rearmed.next_ordinal, 1);
    assert_eq!(store.rearm_slice(&input).unwrap(), rearmed);
    let item = store.get_item(&slice).unwrap().unwrap();
    assert_eq!(item.status, WorkItemStatus::Open);
    assert_eq!(item.rearm_at, Some(rearmed.rearm_at));
    assert!(store
        .list_ready_for_campaign(campaign_id, 2)
        .unwrap()
        .iter()
        .any(|item| item.id == slice));
    assert!(store.list_epic_failures(campaign_id).unwrap().is_empty());
    assert!(store.list_dispatch_attempts(&slice, 2).unwrap().is_empty());
    for intent_id in &prior_intents {
        let forensic = store.get_dispatch_intent(intent_id).unwrap().unwrap();
        assert_eq!(forensic.state, DispatchIntentState::Failed);
        assert_eq!(forensic.superseded_at, Some(rearmed.rearm_at));
    }
    let connection = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    connection
        .execute(
            "UPDATE manager_task SET finalized_at=completed_at WHERE background_task_id=?1",
            rusqlite::params![prior_tasks.last().unwrap()],
        )
        .unwrap();
    drop(connection);
    assert!(matches!(
        store
            .record_campaign_delivery_rejection(
                prior_tasks.last().unwrap(),
                "historical rejection repair",
                rearmed.rearm_at + 1,
            )
            .unwrap(),
        prefrontal_core_store::CampaignDeliveryRejectionOutcome::NotCampaignDelivery
    ));
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert!(store.list_epic_failures(campaign_id).unwrap().is_empty());

    let next = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    assert_eq!(next.ordinal, 1);
    assert_ne!(next.intent_id, dispatch_intent_id(&slice, 2, 1));
    assert!(next
        .intent_id
        .contains(&format!("rearm{}-a1", rearmed.rearm_at)));
    assert_eq!(
        store.list_dispatch_attempts(&slice, 2).unwrap(),
        vec![next.clone()]
    );

    // Leave the re-armed slice stranded as if the campaign failed before
    // the terminal cascade ran. Reopening the store must settle it.
    let connection = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    connection
        .execute(
            "UPDATE consult SET phase='failed' WHERE consult_id=?1",
            rusqlite::params![campaign_id],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign SET phase='failed' WHERE campaign_id=?1",
            rusqlite::params![campaign_id],
        )
        .unwrap();
    drop(connection);
    drop(store);

    let descriptor = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(
        reopened.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        reopened
            .get_dispatch_intent(&next.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Failed
    );
    assert_eq!(
        reopened.get_item(&minted.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A rejected delivery settles its dispatch intent ('settled'), and the dispatcher
/// reads a live settled newest intent as "delivered, awaiting review" and mints no
/// further attempt. A rearm must therefore supersede EVERY live intent of the
/// prior era, not only failed strikes; rejected deliveries can be the newest
/// live rows and would otherwise leave the slice undispatched.
/// A finalized task whose delivery the chair REJECTED, or whose dispatch intent
/// belongs to a superseded era, must never settle its slice as accepted. The
/// self-heal must not mark the rejected attempt as delivery or dispatch work
/// that was never built.
#[test]
fn settle_dispatch_accept_refuses_rejected_deliveries_and_superseded_eras() {
    let (dir, store) = fresh_store();
    seed_dispatch_authority(&dir, "ct_12345678-1234-1234-1234-123456789abc");
    let mut mint = mint_input(RigorLevel::R2);
    mint.slices.truncate(1);
    store.mint_graph(&mint).unwrap();
    let slice = "wi:ct_12345678-1234-1234-1234-123456789abc:2:s1";
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.into(),
            revision: 2,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    let rejection = store
        .mark_finalized_if_terminal(
            &intent.bg_task_id,
            FinalizeDisposition::Reject {
                notes: "wrong seam".into(),
                demand: None,
            },
            11,
        )
        .unwrap();
    assert_eq!(rejection.outcome, FinalizeLatchOutcome::Latched);
    assert!(matches!(
        rejection.rejection,
        Some(prefrontal_core_store::CampaignDeliveryRejectionOutcome::Reopened { .. })
    ));
    // The graph is already reopened when the latch returns. The evaluation row below remains a
    // separate routing-feedback record and is not needed to correct graph state.
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    let connection = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    connection
        .execute(
            "INSERT INTO manager_task_evaluation (background_task_id,outcome,agent,model_json,work_quality,notes,evaluator_session_id,created_at)
             VALUES (?1,'rejected','mason','{}',30,'wrong seam','ses_chair',12)",
            rusqlite::params![intent.bg_task_id],
        )
        .unwrap();
    drop(connection);
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert_eq!(
        store.settle_dispatch_accept(&intent.bg_task_id).unwrap(),
        None,
        "a rejected delivery must not re-settle the reopened slice"
    );
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );

    // Same task, evaluation removed, but its intent now belongs to a superseded era.
    let connection = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    connection
        .execute(
            "DELETE FROM manager_task_evaluation WHERE background_task_id=?1",
            rusqlite::params![intent.bg_task_id],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE work_dispatch_intent SET superseded_at=99 WHERE intent_id=?1",
            rusqlite::params![intent.intent_id],
        )
        .unwrap();
    drop(connection);
    assert_eq!(
        store.settle_dispatch_accept(&intent.bg_task_id).unwrap(),
        None,
        "a superseded-era delivery must not settle the slice"
    );
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rearm_slice_supersedes_settled_prior_attempts_so_the_dispatcher_can_mint_again() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign_id);
    let mut mint = mint_input(RigorLevel::R1);
    mint.slices.truncate(1);
    let minted = store.mint_graph(&mint).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();

    // Three strikes cancel the item (the sanctioned rearm precondition).
    for ordinal in 1..=MAX_DISPATCH_ATTEMPTS {
        let intent = if ordinal == 1 {
            store
                .claim_dispatch(&ClaimDispatchInput {
                    item_id: slice.clone(),
                    revision: 2,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        } else {
            store
                .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
                    item_id: slice.clone(),
                    revision: 2,
                    ordinal,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        };
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        record_background_task(&store, &intent.bg_task_id);
        store.link_execution(&slice, &intent.bg_task_id).unwrap();
        let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
        store
            .update_task_state(
                &intent.bg_task_id,
                &TaskStateUpdate {
                    task_state: Some("error".into()),
                    status_snapshot: Some("error".into()),
                    terminal_reason: Some(format!("strike {ordinal}")),
                    completed_at: Some(ordinal * 10),
                    ..Default::default()
                },
                task.row_version,
                ordinal * 10,
            )
            .unwrap();
        store
            .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, "strike")
            .unwrap();
    }
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    // The FIRST attempt actually delivered and the chair rejected it: its intent is
    // 'settled' (the rejection path stamps settled), exactly the live-row shape that
    // parks the dispatcher.
    let connection = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    connection
        .execute(
            "UPDATE work_dispatch_intent SET state='settled',settled_at=5 WHERE item_id=?1 AND ordinal=1",
            rusqlite::params![slice],
        )
        .unwrap();
    drop(connection);

    let rearmed = store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "rearm-after-rejected-delivery".into(),
            caller_session_id: Some("ses-test".into()),
        })
        .unwrap();
    assert_eq!(
        rearmed.attempts_superseded, MAX_DISPATCH_ATTEMPTS,
        "the settled (rejected-delivery) intent must be superseded alongside the failed strikes"
    );
    assert!(
        store.list_dispatch_attempts(&slice, 2).unwrap().is_empty(),
        "no live prior-era intent may remain, or the dispatcher reads it as delivered-awaiting-review and never mints ordinal 1"
    );

    // The rearmed era's first worker is settlement generation 1 even though it is
    // the fourth execution in the item's lifetime history. work(show) advertised
    // the position (4) and the advertised settle refused.
    let revived = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&revived.intent_id).unwrap();
    record_background_task(&store, &revived.bg_task_id);
    store.link_execution(&slice, &revived.bg_task_id).unwrap();
    let history = store.executions(&slice).unwrap();
    assert_eq!(history.len(), 4, "history keeps every era");
    assert_eq!(history.last(), Some(&revived.bg_task_id));
    assert_eq!(
        store
            .execution_generation(&slice, &revived.bg_task_id)
            .unwrap(),
        Some(1),
        "the live intent's ordinal is the generation settlement fences on"
    );
    assert_eq!(
        store.execution_generation(&slice, &history[0]).unwrap(),
        None,
        "a superseded era's execution has no live generation"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn continuation_rearm_fixture() -> (PathBuf, AlfonsoCoreStore, RearmSliceInput, String) {
    let (dir, store) = fresh_store();
    let mint = mint_input(RigorLevel::R1);
    seed_dispatch_authority(&dir, &mint.campaign_id);
    store.mint_graph(&mint).unwrap();
    let item_id = format!("wi:{}:2:s1", mint.campaign_id);
    let dependent_id = format!("wi:{}:2:s2", mint.campaign_id);
    store.cancel_campaign_item(&item_id).unwrap();
    let input = RearmSliceInput {
        item_id,
        idempotency_key: "continuation-rearm".into(),
        caller_session_id: Some("ses-test".into()),
    };
    (dir, store, input, dependent_id)
}

fn rearm_saga_snapshot(dir: &Path) -> Vec<Vec<rusqlite::types::Value>> {
    let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    let mut statement = conn
        .prepare("SELECT * FROM work_rearm_saga ORDER BY operation_id")
        .unwrap();
    statement
        .query_map([], |row| {
            (0..row.as_ref().column_count())
                .map(|index| row.get(index))
                .collect()
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn rearm_receipt_item_is_read_only_and_survives_reopen() {
    let (dir, store, input, _) = continuation_rearm_fixture();
    assert_eq!(
        store.rearm_receipt_item(&input.idempotency_key).unwrap(),
        None
    );
    store.rearm_slice(&input).unwrap();
    let saga = rearm_saga_snapshot(&dir);
    assert_eq!(
        store.rearm_receipt_item(&input.idempotency_key).unwrap(),
        Some(input.item_id.clone())
    );
    assert_eq!(store.rearm_receipt_item("absent-receipt").unwrap(), None);
    assert_eq!(rearm_saga_snapshot(&dir), saga);
    drop(store);
    let descriptor = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(
        reopened.rearm_receipt_item(&input.idempotency_key).unwrap(),
        Some(input.item_id)
    );
    assert_eq!(rearm_saga_snapshot(&dir), saga);
}

#[test]
fn rearm_continuation_replay_preserves_the_stored_saga_and_outcome() {
    let (dir, store, input, _) = continuation_rearm_fixture();
    let continuation = RearmContinuation {
        continue_from: Some("unknown execution: accepted without store validation".into()),
        addendum: Some("  Keep the owner's text.\nUnicode: café  ".into()),
    };
    let outcome = store.rearm_slice_continuing(&input, &continuation).unwrap();
    let outcome_bytes = serde_json::to_vec(&outcome).unwrap();
    let saga = rearm_saga_snapshot(&dir);
    assert_eq!(saga.len(), 1);
    assert_eq!(
        store
            .rearm_continuation(&input.item_id, outcome.rearm_at)
            .unwrap(),
        Some(continuation.clone())
    );

    let replacement = RearmContinuation {
        continue_from: Some("different-execution".into()),
        addendum: Some("replacement prompt".into()),
    };
    let replay = store.rearm_slice_continuing(&input, &replacement).unwrap();
    assert_eq!(serde_json::to_vec(&replay).unwrap(), outcome_bytes);
    assert_eq!(
        serde_json::to_vec(&store.rearm_slice(&input).unwrap()).unwrap(),
        outcome_bytes
    );
    assert_eq!(rearm_saga_snapshot(&dir), saga);

    drop(store);
    let descriptor = dev_descriptor(
        "prefrontal-core-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let replay = reopened
        .rearm_slice_continuing(&input, &replacement)
        .unwrap();
    assert_eq!(serde_json::to_vec(&replay).unwrap(), outcome_bytes);
    assert_eq!(rearm_saga_snapshot(&dir), saga);
    assert_eq!(
        reopened
            .rearm_continuation(&input.item_id, outcome.rearm_at)
            .unwrap(),
        Some(continuation)
    );
}

#[test]
fn rearm_continuation_lookup_matches_only_the_saga_item_and_era() {
    let (_, store, mut input, dependent_id) = continuation_rearm_fixture();
    let first = RearmContinuation {
        continue_from: Some("first-execution".into()),
        addendum: Some("first prompt".into()),
    };
    let outcome = store.rearm_slice_continuing(&input, &first).unwrap();
    assert!(outcome.restored_item_ids.contains(&dependent_id));
    assert_eq!(
        store.get_item(&dependent_id).unwrap().unwrap().rearm_at,
        Some(outcome.rearm_at)
    );
    for item in [dependent_id.as_str(), "unknown-item"] {
        assert_eq!(
            store.rearm_continuation(item, outcome.rearm_at).unwrap(),
            None
        );
    }
    assert_eq!(
        store
            .rearm_continuation(&input.item_id, outcome.rearm_at + 1)
            .unwrap(),
        None
    );

    store.cancel_campaign_item(&input.item_id).unwrap();
    input.idempotency_key = "second-continuation-rearm".into();
    let second = RearmContinuation {
        continue_from: Some("second-execution".into()),
        addendum: Some("second prompt".into()),
    };
    let next = store.rearm_slice_continuing(&input, &second).unwrap();
    assert!(next.rearm_at > outcome.rearm_at);
    assert_eq!(
        store
            .rearm_continuation(&input.item_id, outcome.rearm_at)
            .unwrap(),
        Some(first)
    );
    assert_eq!(
        store
            .rearm_continuation(&input.item_id, next.rearm_at)
            .unwrap(),
        Some(second)
    );
    assert_eq!(
        store
            .rearm_continuation(&dependent_id, next.rearm_at)
            .unwrap(),
        None
    );
}

#[test]
fn plain_rearm_keeps_null_continuation_columns_and_the_existing_outcome_bytes() {
    let (dir, store, input, dependent_id) = continuation_rearm_fixture();
    let outcome = store.rearm_slice(&input).unwrap();
    let expected = format!(
        r#"{{"operationId":"{}","itemId":"{}","attemptsSuperseded":0,"epicFailureCleared":false,"nextOrdinal":1,"rearmAt":{},"restoredItemIds":["{}","{}"],"continueBgTaskId":null}}"#,
        outcome.operation_id, input.item_id, outcome.rearm_at, input.item_id, dependent_id
    );
    assert_eq!(serde_json::to_vec(&outcome).unwrap(), expected.as_bytes());
    let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    let columns: (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT continue_from,addendum FROM work_rearm_saga WHERE operation_id=?1",
            [&outcome.operation_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(columns, (None, None));
    assert_eq!(
        store
            .rearm_continuation(&input.item_id, outcome.rearm_at)
            .unwrap(),
        None
    );

    let saga = rearm_saga_snapshot(&dir);
    let replay = store
        .rearm_slice_continuing(
            &input,
            &RearmContinuation {
                continue_from: Some("must-not-be-written".into()),
                addendum: Some("must-not-be-written".into()),
            },
        )
        .unwrap();
    assert_eq!(serde_json::to_vec(&replay).unwrap(), expected.as_bytes());
    assert_eq!(rearm_saga_snapshot(&dir), saga);
    assert_eq!(
        store
            .rearm_continuation(&input.item_id, outcome.rearm_at)
            .unwrap(),
        None
    );
}

#[test]
fn rearm_continuation_round_trips_independently_nullable_and_empty_fields() {
    let (_, store, mut input, _) = continuation_rearm_fixture();
    let cases = [
        RearmContinuation {
            continue_from: Some("".into()),
            addendum: None,
        },
        RearmContinuation {
            continue_from: None,
            addendum: Some("".into()),
        },
        RearmContinuation {
            continue_from: None,
            addendum: Some("addendum without a continuation execution".into()),
        },
    ];
    for (index, continuation) in cases.into_iter().enumerate() {
        input.idempotency_key = format!("nullable-continuation-{index}");
        let outcome = store.rearm_slice_continuing(&input, &continuation).unwrap();
        assert_eq!(
            store
                .rearm_continuation(&input.item_id, outcome.rearm_at)
                .unwrap(),
            Some(continuation)
        );
        store.cancel_campaign_item(&input.item_id).unwrap();
    }
}

#[test]
fn owner_cancelled_slice_rearm_restores_cascade_and_dispatches_in_order() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let mut mint = mint_input(RigorLevel::R1);
    mint.slices = (1..=6)
        .map(|index| MintSliceInput {
            title: format!("s{index}"),
            acceptance_criteria: vec!["work landed".into()],
            dependencies: if index == 6 { vec![5] } else { vec![] },
            file_fence: vec![],
            description: None,
        })
        .collect();
    let graph = store.mint_graph(&mint).unwrap();
    let s5 = format!("wi:{campaign}:2:s5");
    let s6 = format!("wi:{campaign}:2:s6");
    let original_deps = store.deps(&s6).unwrap();
    assert_eq!(
        store.cancel_campaign_item(&s5).unwrap(),
        vec![s5.clone(), s6.clone()]
    );
    for id in [&s5, &s6] {
        assert_eq!(
            store.get_item(id).unwrap().unwrap().status,
            WorkItemStatus::Cancelled
        );
    }
    let input = RearmSliceInput {
        item_id: s5.clone(),
        idempotency_key: "owner-rearm".into(),
        caller_session_id: Some("ses-test".into()),
    };
    let restored = store.rearm_slice(&input).unwrap();
    assert_eq!(restored.restored_item_ids, vec![s5.clone(), s6.clone()]);
    assert_eq!(
        store.rearm_slice(&input).unwrap(),
        restored,
        "the event is replayed, not duplicated"
    );
    assert_eq!(store.deps(&s6).unwrap(), original_deps);
    for id in [&s5, &s6] {
        assert_eq!(
            store.get_item(id).unwrap().unwrap().status,
            WorkItemStatus::Open
        );
    }
    assert!(store.is_ready(&s5).unwrap());
    assert!(!store.is_ready(&s6).unwrap());
    assert!(store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: s6.clone(),
            revision: 2,
            launch_payload_json: "{}".into()
        })
        .is_err());
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: s5.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            100,
        )
        .unwrap();
    store.link_execution(&s5, &intent.bg_task_id).unwrap();
    store
        .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Accept, 101)
        .unwrap();
    store.settle_dispatch_accept(&intent.bg_task_id).unwrap();
    assert_eq!(
        store.get_item(&s5).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert!(store.is_ready(&s6).unwrap());
    let next = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: s6.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    assert_eq!(next.item_id, s6);
    assert_eq!(next.ordinal, 1);
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM work_rearm_saga", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn owner_cancelled_rearm_refuses_non_owner_closed_campaign_and_non_slice() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let graph = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let slice = format!("wi:{campaign}:2:s1");
    store.cancel_campaign_item(&slice).unwrap();
    let mut input = RearmSliceInput {
        item_id: slice.clone(),
        idempotency_key: "owner-rearm-refusal".into(),
        caller_session_id: Some("other".into()),
    };
    assert!(store
        .rearm_slice(&input)
        .unwrap_err()
        .0
        .ends_with("rearm_slice_refused:not_owner"));
    input.caller_session_id = Some("ses-test".into());
    rusqlite::Connection::open(dir.join("wg.db"))
        .unwrap()
        .execute(
            "UPDATE campaign SET phase='done' WHERE campaign_id=?1",
            [campaign],
        )
        .unwrap();
    assert!(store
        .rearm_slice(&input)
        .unwrap_err()
        .0
        .ends_with(&format!("rearm_slice_refused:campaign_closed:{campaign}")));
    input.item_id = graph.epic_id.clone();
    assert!(store.rearm_slice(&input).unwrap_err().0.ends_with(&format!(
        "rearm_slice_refused:non_slice_item:{}",
        graph.epic_id
    )));
}

#[test]
fn owner_rearm_preserves_independent_cancellations_and_recovers_legacy_cascade() {
    for legacy in [false, true] {
        let (dir, store) = fresh_store();
        let campaign = "ct_12345678-1234-1234-1234-123456789abc";
        seed_dispatch_authority(&dir, campaign);
        let mut mint = mint_input(RigorLevel::R2);
        mint.slices.push(MintSliceInput {
            title: "independent cancellation".into(),
            acceptance_criteria: vec!["independent work landed".into()],
            dependencies: vec![1],
            file_fence: vec![],
            description: None,
        });
        store.mint_graph(&mint).unwrap();
        let s1 = format!("wi:{campaign}:2:s1");
        let s2 = format!("wi:{campaign}:2:s2");
        let s3 = format!("wi:{campaign}:2:s3");
        store.cancel_campaign_item(&s3).unwrap();
        store.cancel_campaign_item(&s1).unwrap();
        if legacy {
            let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
            conn.execute("UPDATE work_items SET cancellation_reason=NULL,updated_at=200 WHERE campaign_id=?1 AND id NOT IN (?2,?3)", rusqlite::params![campaign, s3, format!("{s3}v")]).unwrap();
            conn.execute(
                "UPDATE work_items SET cancellation_reason=NULL,updated_at=100 WHERE id IN (?1,?2)",
                rusqlite::params![s3, format!("{s3}v")],
            )
            .unwrap();
        }
        let restored = store
            .rearm_slice(&RearmSliceInput {
                item_id: s1.clone(),
                idempotency_key: "cascade-recovery".into(),
                caller_session_id: Some("ses-test".into()),
            })
            .unwrap();
        assert!(restored.restored_item_ids.contains(&s1));
        assert!(restored.restored_item_ids.contains(&s2));
        assert!(!restored.restored_item_ids.contains(&s3));
        assert_eq!(
            store.get_item(&s3).unwrap().unwrap().status,
            WorkItemStatus::Cancelled
        );
        for slice in [&s1, &s2] {
            assert_eq!(
                store.get_item(slice).unwrap().unwrap().status,
                WorkItemStatus::Open
            );
            assert_eq!(
                store
                    .get_item(&format!("{slice}v"))
                    .unwrap()
                    .unwrap()
                    .status,
                WorkItemStatus::Blocked
            );
        }
    }
}

#[test]
fn settlement_context_skips_superseded_intents_on_ordinal_ties() {
    // Rearm keeps strike rows for forensics and REUSES ordinals, so a live
    // rearm attempt and a superseded corpse can share ordinal 2. The
    // settlement-context picker must never hand provenance resolution the
    // corpse, whose task has no delivery record and cannot authorize settlement.
    let (dir, store) = fresh_store();
    let campaign_id = "ct_12345678-1234-1234-1234-1234567890aa";
    seed_dispatch_authority(&dir, campaign_id);
    let mut mint = mint_input(RigorLevel::R1);
    mint.campaign_id = campaign_id.into();
    mint.slices.truncate(1);
    let minted = store.mint_graph(&mint).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap()
        .clone();

    // Three strikes exhaust the ladder, then a sanctioned rearm supersedes
    // them all and resets the ordinal clock.
    for ordinal in 1..=MAX_DISPATCH_ATTEMPTS {
        let intent = if ordinal == 1 {
            store
                .claim_dispatch(&ClaimDispatchInput {
                    item_id: slice.clone(),
                    revision: 2,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        } else {
            store
                .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
                    item_id: slice.clone(),
                    revision: 2,
                    ordinal,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        };
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        record_background_task(&store, &intent.bg_task_id);
        store.link_execution(&slice, &intent.bg_task_id).unwrap();
        let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
        store
            .update_task_state(
                &intent.bg_task_id,
                &TaskStateUpdate {
                    task_state: Some("error".into()),
                    status_snapshot: Some("error".into()),
                    terminal_reason: Some("strike".into()),
                    completed_at: Some(ordinal * 10),
                    ..Default::default()
                },
                task.row_version,
                ordinal * 10,
            )
            .unwrap();
        let _ = store
            .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, "strike")
            .unwrap();
    }
    store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "tie-specimen".into(),
            caller_session_id: Some("ses-test".into()),
        })
        .unwrap();

    // The rearm generation reuses ordinals 1 and 2; the ordinal-2 attempt is
    // the live one and ties the superseded strike row at ordinal 2.
    let first = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&first.intent_id).unwrap();
    record_background_task(&store, &first.bg_task_id);
    store.link_execution(&slice, &first.bg_task_id).unwrap();
    let task = store.get_task(&first.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &first.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                terminal_reason: Some("rearm strike".into()),
                completed_at: Some(500),
                ..Default::default()
            },
            task.row_version,
            500,
        )
        .unwrap();
    let _ = store
        .reconcile_dispatch_failure(&first.intent_id, &first.bg_task_id, "rearm strike")
        .unwrap();
    let live = store
        .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
            item_id: slice.clone(),
            revision: 2,
            ordinal: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&live.intent_id).unwrap();
    record_background_task(&store, &live.bg_task_id);
    store.link_execution(&slice, &live.bg_task_id).unwrap();

    let context = store.settlement_context(&slice).unwrap();
    assert_eq!(
        context.execution_task_id.as_deref(),
        Some(live.bg_task_id.as_str()),
        "settlement context must pick the live rearm attempt, not the superseded ordinal-2 corpse"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Untouched orphans no longer delay serving. The deferred check must retain
/// the referencing and parent table names needed to repair the read-only store.
#[test]
fn open_succeeds_and_deferred_full_check_names_untouched_orphans() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let mut dir = prefrontal_core_store::scratch_root();
    dir.push(format!("wg-fk-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("wg.db");
    let desc = dev_descriptor("prefrontal-core-test", db.to_string_lossy().to_string());
    {
        let store = prefrontal_core_store::open_migrated_for_tests(&desc).expect("open store");
        drop(store);
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // The summary guard triggers forbid deleting a parent, so orphan a child
        // the way a hand restore does: insert it against a summary that never existed.
        conn.execute_batch(
            "PRAGMA foreign_keys=OFF;
             INSERT INTO consult_usage_model
               (consult_id, model_key, calls, unmeasured, input_tokens, cached_input,
                cache_write, output_tokens, reasoning_tokens, retries_used)
             VALUES ('ct_orphan', 'openai/gpt-6-astra', 1, 0, 1, 0, 0, 1, 0, 0);",
        )
        .unwrap();
    }
    let store = prefrontal_core_store::open_migrated_for_tests(&desc)
        .expect("untouched orphan checks are deferred until after start");
    let error = store
        .check_foreign_keys()
        .expect_err("the deferred full check must detect orphaned children");
    let text = error.to_string();
    assert!(
        text.contains("consult_usage_model") && text.contains("consult_usage_summary"),
        "refusal must name the referencing and parent tables: {text}"
    );
    assert!(
        !text.contains("Query is not read-only"),
        "the bare rusqlite text must not be the whole story: {text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Exhaustion cancels the slice AND its paired verifier; a rearm that revives only
/// the slice left the verifier cancelled, so the replacement could be accepted and
/// stamped and the epic still refused to close without a waiver.
#[test]
fn rearmed_rejected_slice_can_verify_and_close_without_waiver() {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let mut mint = mint_input(RigorLevel::R2);
    mint.slices.truncate(1);
    let graph = store.mint_graph(&mint).unwrap();
    let slice = format!("wi:{campaign}:2:s1");
    let verifier = format!("wi:{campaign}:2:s1v");
    for ordinal in 1..=MAX_DISPATCH_ATTEMPTS {
        let intent = if ordinal == 1 {
            store
                .claim_dispatch(&ClaimDispatchInput {
                    item_id: slice.clone(),
                    revision: 2,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        } else {
            store
                .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
                    item_id: slice.clone(),
                    revision: 2,
                    ordinal,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        };
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        let state = if ordinal == MAX_DISPATCH_ATTEMPTS {
            "completed"
        } else {
            "error"
        };
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id.clone(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                ordinal * 10,
            )
            .unwrap();
        if ordinal == MAX_DISPATCH_ATTEMPTS {
            let rejected = store
                .mark_finalized_if_terminal(
                    &intent.bg_task_id,
                    FinalizeDisposition::Reject {
                        notes: "incorrect implementation".into(),
                        demand: None,
                    },
                    ordinal * 10 + 1,
                )
                .unwrap();
            assert!(matches!(
                rejected.rejection,
                Some(
                    prefrontal_core_store::CampaignDeliveryRejectionOutcome::SliceExhausted { .. }
                )
            ));
        } else {
            assert!(matches!(
                store
                    .reconcile_dispatch_failure(
                        &intent.intent_id,
                        &intent.bg_task_id,
                        "failed launch"
                    )
                    .unwrap(),
                DispatchFailureOutcome::Rearmed { .. }
            ));
        }
    }
    assert_eq!(
        store.get_item(&verifier).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "r52-rearm".into(),
            caller_session_id: Some("ses-test".into()),
        })
        .unwrap();
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            100,
        )
        .unwrap();
    store
        .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Accept, 101)
        .unwrap();
    store.settle_dispatch_accept(&intent.bg_task_id).unwrap();
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    store
        .stamp_merged(&prefrontal_core::work_graph::types::StampMergedInput {
            item_id: verifier.clone(),
            merged_ref: "a".repeat(40),
        })
        .unwrap();
    let status = store.get_item(&verifier).unwrap().unwrap().status;
    let close = store.close_epic(&graph.epic_id, &[]);
    assert!(
        status == WorkItemStatus::Done && close.is_ok(),
        "rearmed verifier must complete without a waiver: status={status:?}, close={close:?}"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

fn assert_failure_rearm(reason: &str, allowed: bool) {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    record_background_task(&store, &intent.bg_task_id);
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &intent.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                last_error: Some(reason.into()),
                completed_at: Some(10),
                ..Default::default()
            },
            task.row_version,
            10,
        )
        .unwrap();
    // Exercise both recorded dispatch failures and terminal executions whose
    // failure has not yet been reconciled into the dispatch ledger.
    for reconciled in [false, true] {
        if reconciled {
            store
                .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, reason)
                .unwrap();
        }
        assert_eq!(
            store.work_item_infrastructure_failed(slice).unwrap(),
            allowed,
            "{reason}"
        );
    }
    if !allowed {
        assert!(store
            .rearm_slice(&RearmSliceInput {
                item_id: slice.clone(),
                idempotency_key: "work-failure-rearm".into(),
                caller_session_id: Some("ses-test".into()),
            })
            .unwrap_err()
            .0
            .contains("not_cancelled"));
        return;
    }
    // A refused follow-up leaves the prior intent settled, with an older work
    // failure. Rearm must classify the current terminal execution instead.
    rusqlite::Connection::open(dir.join("wg.db")).unwrap().execute(
        "UPDATE work_dispatch_intent SET state='settled',failure_reason='delivery_rejected' WHERE intent_id=?1",
        [&intent.intent_id],
    ).unwrap();
    assert!(
        store.work_item_infrastructure_failed(slice).unwrap(),
        "{reason}: settled follow-up"
    );
    for caller_session_id in [None, Some("not-the-owner".into())] {
        let refusal = store
            .rearm_slice(&RearmSliceInput {
                item_id: slice.clone(),
                idempotency_key: "infra-owner-rearm".into(),
                caller_session_id,
            })
            .unwrap_err();
        assert!(
            refusal.0.contains("rearm_slice_refused:not_owner"),
            "{refusal}"
        );
    }
    let outcome = store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "infra-owner-rearm".into(),
            caller_session_id: Some("ses-test".into()),
        })
        .unwrap();
    assert_eq!(outcome.attempts_superseded, 1);
    assert_eq!(outcome.next_ordinal, 1);
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert!(store.list_dispatch_attempts(slice, 2).unwrap().is_empty());
    let fresh = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    assert_ne!(fresh.bg_task_id, intent.bg_task_id);
    assert_eq!(fresh.ordinal, 1);
    assert!(
        !store.work_item_infrastructure_failed(slice).unwrap(),
        "a fresh pending dispatch is not failed"
    );
}

macro_rules! infrastructure_rearm_test {
    ($name:ident, $reason:literal) => {
        #[test]
        fn $name() {
            assert_failure_rearm($reason, true);
        }
    };
}
infrastructure_rearm_test!(
    infra_rearm_plan_unavailable,
    "initial_prompt_failed: plan_unavailable: preflight failed"
);
infrastructure_rearm_test!(
    infra_rearm_plans_unadvertised,
    "plans_unadvertised: Broca did not declare plans"
);
infrastructure_rearm_test!(
    infra_rearm_fetch_unavailable,
    "fetch_unavailable: aft unreachable"
);
infrastructure_rearm_test!(
    infra_rearm_broca_unreachable,
    "broca_unreachable: connection refused"
);
infrastructure_rearm_test!(
    infra_rearm_runner_unreachable,
    "runner_unreachable: connection refused"
);
infrastructure_rearm_test!(
    infra_rearm_host_unreachable,
    "host_unreachable: connection refused"
);
infrastructure_rearm_test!(
    infra_rearm_provider_unavailable,
    "provider_unavailable: no live provider"
);
infrastructure_rearm_test!(
    infra_rearm_provider_outage,
    "broca_provider_outage: provider interrupted run"
);
infrastructure_rearm_test!(
    infra_rearm_provider_unreadable,
    "provider_unreadable: deadline exceeded"
);
infrastructure_rearm_test!(infra_rearm_host_crash, "host_crash: process exited");
infrastructure_rearm_test!(infra_rearm_crashed, "crashed: session missing");
infrastructure_rearm_test!(
    infra_rearm_scope_owner_mismatch,
    "prompt_delivery_refused: scope_owner_mismatch: owner changed"
);
infrastructure_rearm_test!(
    infra_rearm_legacy_create_failure,
    "create_failed: host unreachable"
);
infrastructure_rearm_test!(
    infra_rearm_legacy_create_timeout,
    "session creation did not complete (host unreachable, reconcile gave up)"
);
infrastructure_rearm_test!(
    infra_rearm_legacy_crash,
    "session vanished without assistant output (crashed)"
);
infrastructure_rearm_test!(
    infra_rearm_legacy_unreadable,
    "the session's provider was continuously unreadable past the deadline"
);
infrastructure_rearm_test!(infra_rearm_legacy_hostless, "the session's provider was continuously unreadable past the deadline: no live host served the session's directory for 4 hours");

/// The structural re-arm rule: for the non-infrastructure inputs below, a
/// resultless execution that ended terminally in `error` or `interrupt`
/// re-arms with continuation from its preserved tip, whatever words its
/// failure carries. A captured delivery and a live worker never qualify,
/// and neither does reviewed output. A rejection is only visible once it is
/// reconciled into the dispatch ledger, so the pre-reconcile (launched)
/// expectation is stated separately.
fn assert_failed_execution_rearm(
    reason: &str,
    task_state: &str,
    deliver: bool,
    allowed_launched: bool,
    allowed_failed: bool,
) {
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    record_background_task(&store, &intent.bg_task_id);
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &intent.bg_task_id,
            &TaskStateUpdate {
                task_state: Some(task_state.into()),
                status_snapshot: Some(task_state.into()),
                last_error: Some(reason.into()),
                completed_at: Some(10),
                ..Default::default()
            },
            task.row_version,
            10,
        )
        .unwrap();
    if deliver {
        rusqlite::Connection::open(dir.join("wg.db")).unwrap().execute(
            "INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
             VALUES (?1,1,'captured delivery',11,'ses-test')",
            [&intent.bg_task_id],
        ).unwrap();
    }
    // Exercise both recorded dispatch failures and terminal executions whose
    // failure has not yet been reconciled into the dispatch ledger.
    for reconciled in [false, true] {
        if reconciled {
            store
                .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, reason)
                .unwrap();
        }
        let expected = if reconciled {
            allowed_failed
        } else {
            allowed_launched
        };
        assert_eq!(
            store.work_item_failed_execution_rearmable(slice).unwrap(),
            expected,
            "{reason} task_state={task_state} deliver={deliver} reconciled={reconciled}"
        );
    }
    if !allowed_failed {
        assert!(store
            .rearm_slice(&RearmSliceInput {
                item_id: slice.clone(),
                idempotency_key: "work-failure-rearm".into(),
                caller_session_id: Some("ses-test".into()),
            })
            .unwrap_err()
            .0
            .contains("not_cancelled"));
        return;
    }
    let outcome = store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "failed-execution-rearm".into(),
            caller_session_id: Some("ses-test".into()),
        })
        .unwrap();
    assert_eq!(outcome.restored_item_ids, vec![slice.clone()]);
    assert_eq!(outcome.attempts_superseded, 1);
    assert_eq!(
        outcome.continue_bg_task_id.as_deref(),
        Some(intent.bg_task_id.as_str())
    );
    assert_eq!(
        store.get_item(slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert!(store.list_dispatch_attempts(slice, 2).unwrap().is_empty());
}

#[test]
fn failed_execution_rearm_follows_terminal_resultless_executions() {
    for (reason, task_state) in [
        ("test_failure: unit tests failed", "error"),
        // A bare worker failure inside a dead session qualifies: the rule is
        // structural, so the failure words never decide.
        ("session_error: model returned no output", "error"),
        // The HTTP 400 text in the next example is part of the failure text;
        // it does not determine re-arm eligibility.
        ("session_error: Broca run ses_old failed: provider error; class permanent; provider code request_invalid; HTTP 400", "error"),
        ("create_failed: invalid agent", "error"),
        ("worker mentioned plan_unavailable", "error"),
        ("broca_interrupted: no progress", "error"),
        ("fetch_future: unknown failure", "error"),
        ("worker interrupt", "interrupt"),
    ] {
        assert_failed_execution_rearm(reason, task_state, false, true, true);
    }
    // Reviewed output, a captured delivery and a live worker never qualify.
    // The rejection only reaches the ledger on reconcile, so the launched
    // attempt cannot tell it apart from a plain error yet.
    assert_failed_execution_rearm("delivery_rejected", "error", false, true, false);
    assert_failed_execution_rearm("worker error with a delivery", "error", true, false, false);
    assert_failed_execution_rearm("worker still running", "running", false, false, false);
}

#[test]
fn infrastructure_resume_claims_interrupt_reasons_without_widening_ordinary_follow_up() {
    for (reason, infrastructure, ordinary) in [
        ("provider_quota_exhausted", true, false),
        ("routing_launch_refused", true, false),
        ("broca_provider_outage", true, false),
        ("host_interrupted", true, true),
        ("host_crashed", true, false),
        ("runner_restart", true, false),
        ("runner_shutdown", true, false),
        ("runner_crash", true, false),
        ("broca_interrupted", false, true),
        ("manager_shutdown_abort", false, false),
    ] {
        let (dir, store) = fresh_store();
        seed_dispatch_authority(&dir, "ct_12345678-1234-1234-1234-123456789abc");
        let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
        let slice = minted
            .item_ids
            .iter()
            .find(|id| id.ends_with(":s1"))
            .unwrap();
        let intent = store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: slice.clone(),
                revision: 2,
                launch_payload_json: "{}".into(),
            })
            .unwrap();
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        record_background_task(&store, &intent.bg_task_id);
        store
            .set_task_session(&intent.bg_task_id, "ses_host", 1, 1)
            .unwrap();
        let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
        store
            .update_task_state(
                &intent.bg_task_id,
                &TaskStateUpdate {
                    task_state: Some("interrupt".into()),
                    status_snapshot: Some("interrupt".into()),
                    terminal_reason: Some(reason.into()),
                    last_error: Some(reason.into()),
                    ..Default::default()
                },
                task.row_version,
                10,
            )
            .unwrap();
        store
            .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, reason)
            .unwrap();
        let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
        conn.execute("UPDATE work_items SET status='open' WHERE id=?1", [slice])
            .unwrap();
        let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
        let prompt = FinalizationIntentSpec {
            effect_id: format!("steer-{}", intent.bg_task_id),
            effect_type: "prompt_session".into(),
            target_session: Some("ses_host".into()),
            owner_provider: "prov_a".into(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: "{\"parts\":[]}".into(),
            next_reconcile_at: 9000,
            reconcile_deadline: None,
        };
        assert_eq!(task.can_follow_up(), ordinary, "{reason}");
        if !ordinary {
            assert!(
                matches!(
                    store
                        .claim_follow_up(&intent.bg_task_id, task.row_version, &prompt, 20)
                        .unwrap(),
                    TaskCasOutcome::Lost
                ),
                "{reason}"
            );
        }
        let outcome = store
            .claim_campaign_infrastructure_resume(
                &intent.bg_task_id,
                task.row_version,
                &prompt,
                20,
                &intent.intent_id,
            )
            .unwrap();
        assert_eq!(
            matches!(outcome, TaskCasOutcome::Applied { .. }),
            infrastructure,
            "{reason}: {outcome:?}"
        );
        if infrastructure {
            assert_eq!(
                store
                    .get_task(&intent.bg_task_id)
                    .unwrap()
                    .unwrap()
                    .task_state
                    .as_deref(),
                Some("running"),
                "{reason}"
            );
            assert_eq!(
                store.list_dispatch_attempts(slice, 2).unwrap()[0].state,
                DispatchIntentState::Launched
            );
        } else {
            assert_eq!(
                store.list_dispatch_attempts(slice, 2).unwrap()[0].state,
                DispatchIntentState::Failed
            );
        }
    }
}

#[test]
fn infrastructure_rearm_still_starts_fresh_without_continuation() {
    // An infrastructure failure overlaps the structural rule (terminal error,
    // no delivery), but its re-arm keeps the standing fresh-start contract:
    // accepted, yet naming no continuation for the next dispatch.
    let (dir, store) = fresh_store();
    let campaign = "ct_12345678-1234-1234-1234-123456789abc";
    seed_dispatch_authority(&dir, campaign);
    let minted = store.mint_graph(&mint_input(RigorLevel::R1)).unwrap();
    let slice = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();
    record_background_task(&store, &intent.bg_task_id);
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    store
        .update_task_state(
            &intent.bg_task_id,
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                last_error: Some("plan_unavailable: preflight failed".into()),
                completed_at: Some(10),
                ..Default::default()
            },
            task.row_version,
            10,
        )
        .unwrap();
    store
        .reconcile_dispatch_failure(
            &intent.intent_id,
            &intent.bg_task_id,
            "plan_unavailable: preflight failed",
        )
        .unwrap();
    assert!(store.work_item_infrastructure_failed(slice).unwrap());
    let outcome = store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "infra-fresh-rearm".into(),
            caller_session_id: Some("ses-test".into()),
        })
        .unwrap();
    assert_eq!(outcome.restored_item_ids, vec![slice.clone()]);
    assert_eq!(outcome.continue_bg_task_id, None);
}

#[test]
fn unsettled_work_context_names_owner_session_and_only_waiting_campaign_dependents() {
    let (dir, store) = fresh_store();
    let delivered = store.create_item(&task("Delivered slice")).unwrap();
    let waiting = store.create_item(&task("Waiting slice")).unwrap();
    let finished = store.create_item(&task("Finished slice")).unwrap();
    let cancelled = store.create_item(&task("Cancelled slice")).unwrap();
    let standalone = store.create_item(&task("Standalone follow-up")).unwrap();
    for dependent in [&waiting, &finished, &cancelled, &standalone] {
        store
            .add_dep(&delivered.id, &dependent.id, WorkItemDepType::Blocks)
            .unwrap();
    }
    // A validates edge is not a blocking dependency, so it never makes an item wait.
    let related = store.create_item(&task("Related slice")).unwrap();
    store
        .add_dep(&delivered.id, &related.id, WorkItemDepType::Validates)
        .unwrap();
    // `set_status` refuses items that belong to a campaign (dispatch and
    // settlement own their state), so finish and cancel these two dependents
    // before they join the campaign.
    store
        .set_status(&finished.id, WorkItemStatus::Done)
        .unwrap();
    store
        .set_status(&cancelled.id, WorkItemStatus::Cancelled)
        .unwrap();
    let conn = rusqlite::Connection::open(dir.join("wg.db")).unwrap();
    for (role, item) in [
        ("slice-a", &delivered),
        ("slice-b", &waiting),
        ("slice-c", &finished),
        ("slice-d", &cancelled),
        ("slice-e", &related),
    ] {
        conn.execute(
            "UPDATE work_items SET campaign_id='ct_unsettled',campaign_revision=1,campaign_role=?2 WHERE id=?1",
            rusqlite::params![item.id, role],
        )
        .unwrap();
    }
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: "bg_context".into(),
                parent_session_id: Some("ses_owner_head".into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            &delivered.id,
            100,
        )
        .unwrap();

    let context = store
        .unsettled_work_context(&delivered.id, "bg_context")
        .unwrap()
        .expect("existing work item");
    assert_eq!(context.title, "Delivered slice");
    assert_eq!(context.campaign_id.as_deref(), Some("ct_unsettled"));
    assert_eq!(context.parent_session_id.as_deref(), Some("ses_owner_head"));
    assert_eq!(
        context.blocks,
        vec![(waiting.id.clone(), "Waiting slice".to_string())],
        "only the open campaign dependent still waits on the delivered item"
    );
    assert!(store
        .unsettled_work_context("wi_missing", "bg_context")
        .unwrap()
        .is_none());
    let _ = std::fs::remove_dir_all(&dir);
}
