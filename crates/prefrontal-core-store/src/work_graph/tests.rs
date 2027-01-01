mod attempt_finalization;
pub(super) mod terminal_sweep;

use super::*;
use crate::dev_descriptor;
use prefrontal_core::campaign::{CampaignPhase, CampaignStore, MutationOutcome};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::types::{EffectStatus, RecordIntentInput};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::work_graph::types::{ClaimDispatchInput, MintSliceInput};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static N: AtomicU64 = AtomicU64::new(0);

/// Every named refusal round-trips through its exact text, so a
/// reworded raise site fails here rather than silently reclassifying
/// the reply on the wire.
#[test]
fn named_refusals_round_trip_through_their_exact_text() {
    let refusals = [
        WorkGraphRefusal::campaign_parent_requires_mint("ct_x"),
        WorkGraphRefusal::unexecuted_discard_refused("wi_x"),
        WorkGraphRefusal::DependencyCycle,
        WorkGraphRefusal::UnknownWorkItem("wi_x".into()),
        WorkGraphRefusal::UnknownBackgroundTask("bg_x".into()),
        WorkGraphRefusal::ExecutionNotDelivering {
            execution_id: "bg_x".into(),
            item_id: "wi_x".into(),
        },
        WorkGraphRefusal::UnknownDispatchIntent("wdi_x".into()),
        WorkGraphRefusal::PendingDispatchIntentUnavailable("wdi_x".into()),
        WorkGraphRefusal::campaign_owned_claim("ct_x"),
        WorkGraphRefusal::campaign_owned_status("ct_x"),
        WorkGraphRefusal::settlement_generation_conflict(&Some(1), &Some(2)),
        WorkGraphRefusal::DispatchPayloadCorruption("wdi_x".into()),
        WorkGraphRefusal::DispatchPayloadTaskMismatch("wdi_x".into()),
        WorkGraphRefusal::MintPayloadCorruption("ct_x revision 1".into()),
        WorkGraphRefusal::RequiresMergedRef("wi_x".into()),
        WorkGraphRefusal::stamp_merged_not_verifier("wi_x"),
        WorkGraphRefusal::EnvelopeExhausted,
        WorkGraphRefusal::DispatchItemNotReady("wi_x".into()),
        WorkGraphRefusal::DispatchRequiresCampaignTask("wi_x".into()),
        WorkGraphRefusal::DispatchRevisionMismatch,
        WorkGraphRefusal::DispatchOrdinalRange("1 and 3".into()),
        WorkGraphRefusal::DispatchCheckEraChanged,
        WorkGraphRefusal::DispatchCheckChanged,
        WorkGraphRefusal::DispatchCheckReaskLost,
        WorkGraphRefusal::InvalidDispatchCheckReask,
        WorkGraphRefusal::MissingPrecedingDispatchAttempt("wdi_x".into()),
        WorkGraphRefusal::PrecedingDispatchNotFailed("wdi_x".into()),
        WorkGraphRefusal::InvalidWorkDispatchState("bad".into()),
        WorkGraphRefusal::SliceRequiresTitleAndCriteria("1".into()),
        WorkGraphRefusal::DispatchItemHasNoEpicParent("wi_x".into()),
        WorkGraphRefusal::InvalidCampaignId,
        WorkGraphRefusal::InvalidMintGraphHeader,
        WorkGraphRefusal::MintGraphRequiresSlice,
    ];
    for refusal in refusals {
        let text = refusal.text();
        assert_eq!(WorkGraphRefusal::decode(&text), Some(refusal), "{text}");
    }
}

/// Settlement reads both of a task row's state columns as finished or not; each token
/// core writes there is finished exactly when the state machine says so.
#[test]
fn manager_state_is_terminal_agrees_with_the_state_machine() {
    for state in crate::task_state_token_tests::core_written_states() {
        assert_eq!(
            manager_state_is_terminal(Some(state.task_state)),
            state.terminal(),
            "{}",
            state.task_state
        );
        assert_eq!(
            manager_state_is_terminal(Some(state.status_snapshot)),
            state.terminal(),
            "{}",
            state.status_snapshot
        );
    }
    assert!(!manager_state_is_terminal(None));
}

#[test]
fn racing_adoption_cannot_link_a_different_execution_binding() {
    let (_dir, store) = fresh_store();
    let item = store.create_item(&task("bound retry")).unwrap();
    let mut input = RecordTaskInput {
        background_task_id: "bg_bound_race".into(),
        status_snapshot: "pending".into(), task_state: Some("pending".into()),
        worktree_json: Some(serde_json::json!({"repoRoot":"/repo/a", "executionBinding":{"registrationEpoch":"old"}}).to_string()),
        ..Default::default()
    };
    store.record_task(&input, 1).unwrap();
    input.worktree_json = Some(
        serde_json::json!({"repoRoot":"/repo/a", "executionBinding":{"registrationEpoch":"new"}})
            .to_string(),
    );
    let error = store
        .record_task_with_work_item_execution(&input, &item.id, 2)
        .unwrap_err();
    assert!(error.to_string().contains("adoption_root_mismatch"));
    assert!(store
        .work_item_for_execution("bg_bound_race")
        .unwrap()
        .is_none());
    input.worktree_json = Some(
        serde_json::json!({"repoRoot":"/repo/a", "executionBinding":{"registrationEpoch":"old"}})
            .to_string(),
    );
    assert!(
        store
            .record_task_with_work_item_execution(&input, &item.id, 3)
            .unwrap()
            .1
    );
    assert_eq!(
        store
            .work_item_for_execution("bg_bound_race")
            .unwrap()
            .as_deref(),
        Some(item.id.as_str())
    );
}

fn record_discover_orphan_intent(store: &AlfonsoCoreStore, task_id: &str) -> String {
    let effect_id = format!("discover-orphan-{task_id}");
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: effect_id.clone(),
                task_id: Some(task_id.to_string()),
                effect_type: "discover_orphan".into(),
                target_session: None,
                owner_provider: "prov".into(),
                intent_epoch: 1,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            now_ms(),
        )
        .unwrap();
    effect_id
}

fn second_root_context_fixture(reaped: bool) {
    let (dir, store) = fresh_store();
    let head = dir.join("head");
    let repo = dir.join("execution");
    for path in [&head, &repo] {
        std::fs::create_dir_all(path).unwrap();
        assert!(std::process::Command::new("git")
            .arg("init")
            .arg(path)
            .output()
            .unwrap()
            .status
            .success());
    }
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "second root"))
        .unwrap();
    let metadata = serde_json::json!({"path": dir.join("worker"), "repoRoot":repo, "branch":"task", "baseSha":"base"});
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_second_root".into(),
                parent_directory: Some(head.to_string_lossy().into_owned()),
                worktree_json: (!reaped).then(|| metadata.to_string()),
                task_state: Some("completing".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store.link_execution(&item.id, "bg_second_root").unwrap();
    if reaped {
        let report = serde_json::json!({"artifacts":{"repo_path":repo,"worktree_path":dir.join("worker"),"branch":"task","base_sha":"base"}});
        store
            .snapshot_result(&prefrontal_core::manager::SnapshotTaskResultInput {
                background_task_id: "bg_second_root".into(),
                source_session_id: "session".into(),
                snapshotted_at: 2,
                result_text: Some(format!(
                    "<alfonso_background_result>{report}</alfonso_background_result>"
                )),
                ..Default::default()
            })
            .unwrap();
    }
    let actual = store.settlement_context(&item.id).unwrap().repo_path;
    assert_eq!(actual, repo.to_string_lossy());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn settlement_context_uses_the_worktree_repo_root_not_the_parent_directory() {
    second_root_context_fixture(false);
}

#[test]
fn settlement_context_of_a_reaped_worktree_uses_the_captured_delivery_repo_not_the_parent_directory(
) {
    second_root_context_fixture(true);
}

fn settlement_directory_fixture() -> (
    PathBuf,
    std::sync::Arc<AlfonsoCoreStore>,
    SettleWorkItemInput,
) {
    let (dir, store) = fresh_store();
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let mut campaign = campaign_input("directory-check");
    campaign.caller_directory = dir.to_string_lossy().into_owned();
    campaign.resolved_scope_json = serde_json::json!({"root": repo.join(".")}).to_string();
    store.seed_spec_campaign(&campaign, 100).unwrap();
    let item = store.create_item(&task("Directory check")).unwrap();
    let task_id = "bg_directory_check";
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_owner".into()),
                parent_directory: Some(dir.to_string_lossy().into_owned()),
                worktree_json: Some(serde_json::json!({"repoRoot":repo}).to_string()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            Some(&item.id),
            "work-run-v2:directory-check",
            100,
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE work_items SET campaign_id='directory-check' WHERE id=?1",
                [&item.id],
            )?;
            Ok(())
        })
        .unwrap();
    let context = store.settlement_context(&item.id).unwrap();
    let mut input = settle_input(task_id.into(), "directory-check");
    input.execution_generation = context.execution_generation;
    input.expected_state_version = context.state_version;
    (dir, std::sync::Arc::new(store), input)
}

#[test]
fn settle_directory_canonicalization_does_not_hold_writer() {
    let (dir, store, input) = settlement_directory_fixture();
    let calls = std::rc::Rc::new(std::cell::Cell::new(0));
    let observed = calls.clone();
    let probe = store.clone();
    SETTLEMENT_DIRECTORY_CHECK_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            assert!(!probe.writer_is_held_for_test());
            observed.set(observed.get() + 1);
        }))
    });
    let claim = store.claim_work_settlement(&input, "{}").unwrap();
    let settled = store
        .complete_work_settlement(&input, &claim.operation_id)
        .unwrap();
    SETTLEMENT_DIRECTORY_CHECK_HOOK.with(|hook| hook.borrow_mut().take());
    assert_eq!(calls.get(), 2);
    assert_eq!(settled.outcome, "settled");
    assert_eq!(
        store.settlement_context(&input.item_id).unwrap().status,
        WorkItemStatus::Done
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn settle_directory_pair_changed_after_preparation_is_refused() {
    let (dir, store, input) = settlement_directory_fixture();
    let item_id = store
        .work_item_for_execution(&input.item_id)
        .unwrap()
        .unwrap();
    let probe = store.clone();
    SETTLEMENT_DIRECTORY_CHECK_HOOK.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        assert!(!probe.writer_is_held_for_test());
        probe.with_conn(|conn| {
            conn.execute("UPDATE consult SET resolved_scope_json='{\"root\":\"/changed\"}' WHERE consult_id='directory-check'", [])?;
            Ok(())
        }).unwrap();
    })));
    let error = store.claim_work_settlement(&input, "{}").unwrap_err();
    SETTLEMENT_DIRECTORY_CHECK_HOOK.with(|hook| hook.borrow_mut().take());
    assert_eq!(error.0, "settlement state changed concurrently");
    assert!(store.latest_settlement(&item_id).unwrap().is_none());
    assert!(store.pending_work_settlement(&item_id).unwrap().is_none());
    assert!(store
        .get_task(&input.item_id)
        .unwrap()
        .unwrap()
        .finalized_at
        .is_none());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn settle_relaunch_ancestry_plan_probes_executions_after_ancestry() {
    let (dir, store) = fresh_store();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "ANALYZE; DELETE FROM sqlite_stat1 WHERE tbl='work_item_executions';
            INSERT INTO sqlite_stat1(tbl,idx,stat) VALUES
              ('work_item_executions','work_item_executions_unique','2008 1 1'),
              ('work_item_executions','work_item_executions_item_idx','2008 1 1'),
              ('work_item_executions','sqlite_autoindex_work_item_executions_1','2008 1');
            ANALYZE sqlite_schema;",
            )?;
            let plan = conn
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {SETTLEMENT_RELAUNCH_ANCESTORS_SQL}"
                ))?
                .query_map(params!["bg_none", "wi_none"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                !plan.iter().any(|step| step.contains("SCAN execution")),
                "{plan:?}"
            );
            assert!(
                plan.iter().any(|step| step.contains("SEARCH execution")
                    && step.contains("background_task_id=?")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cancelled_campaign_ids_filter_in_sql_without_decoding_items_on_repeat_passes() {
    let (dir, store) = fresh_store();
    let cancelled = store.create_item(&task("cancelled slice")).unwrap();
    let open = store.create_item(&task("open slice")).unwrap();
    store.with_conn(|c| {
        c.execute("UPDATE work_items SET campaign_id='campaign',campaign_revision=1,campaign_role='slice:0',status='cancelled' WHERE id=?1", [&cancelled.id])?;
        c.execute("UPDATE work_items SET campaign_id='campaign',campaign_revision=1,campaign_role='slice:1' WHERE id=?1", [&open.id])?;
        Ok(())
    }).unwrap();
    let decodes = ITEM_DECODES.with(std::cell::Cell::get);
    for _ in 0..3 {
        assert_eq!(
            store.cancelled_campaign_item_ids("campaign", 1).unwrap(),
            vec![cancelled.id.clone()]
        );
    }
    assert_eq!(
        ITEM_DECODES.with(std::cell::Cell::get),
        decodes,
        "saved-work predicates must never hydrate work items"
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET campaign_revision=2,status='cancelled' WHERE id=?1",
                [&open.id],
            )
        })
        .unwrap();
    assert!(
        store
            .cancelled_campaign_item_ids("campaign", 1)
            .unwrap()
            .is_empty(),
        "older minted revisions stay hidden"
    );
    assert_eq!(
        store.cancelled_campaign_item_ids("campaign", 2).unwrap(),
        vec![open.id]
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

fn fresh_store() -> (PathBuf, AlfonsoCoreStore) {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let mut dir = crate::scratch_root();
    dir.push(format!("wg-src-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("wg.db");
    let desc = dev_descriptor(
        "prefrontal-core-work-graph-src-test",
        db.to_string_lossy().to_string(),
    );
    let store = crate::open_migrated_for_tests(&desc).expect("open prefrontal-core store");
    (dir, store)
}

#[test]
fn dispatch_recovery_candidates_keep_settlement_fences_and_execution_order() {
    let (dir, store) = fresh_store();
    for (id, finalized) in [
        ("legacy", Some(10)),
        ("accepted", Some(10)),
        ("rejected", Some(10)),
        ("discarded", Some(10)),
        ("unfinalized", None),
        ("superseded", Some(10)),
        ("adopted", Some(10)),
        ("old-revision", Some(10)),
    ] {
        insert_unreviewed_fixture(&store, id, id, "/repair", 10, finalized, false);
    }
    store.with_conn(|c| c.execute_batch("UPDATE work_items SET campaign_id='repair',campaign_revision=1,campaign_role=id;
        UPDATE work_items SET campaign_revision=0 WHERE id='old-revision';
        INSERT INTO manager_task_evaluation(background_task_id,outcome,notes,created_at) VALUES
          ('accepted','accepted',NULL,1), ('rejected','rejected','retry with tests',1), ('discarded','discarded',NULL,1);
        UPDATE work_item_executions SET adoption_state='superseded_by_adoption' WHERE background_task_id='adopted';
        INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,launch_payload_json,launch_payload_hash,state,created_at,superseded_at)
          VALUES ('superseded','superseded','repair','superseded','{}','hash','failed',1,2);
    ")).unwrap();
    let (recover_discarded, rows) = store.campaign_dispatch_delivery_repairs("repair").unwrap();
    assert!(!recover_discarded);
    assert_eq!(
        rows.iter()
            .map(|r| r.background_task_id.as_str())
            .collect::<Vec<_>>(),
        vec!["accepted", "legacy", "rejected"]
    );
    assert!(!rows[0].rejected);
    assert!(
        !rows[1].rejected,
        "legacy acceptance does not require an evaluation row"
    );
    assert!(rows[2].rejected);
    assert_eq!(rows[2].notes.as_deref(), Some("retry with tests"));
    assert_eq!(
        store.campaign_dispatch_delivery_repairs("other").unwrap(),
        (false, vec![])
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn dispatch_recovery_intents_seek_campaign_without_sorting_fleet_history() {
    let (dir, store) = fresh_store();
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {UNSETTLED_DISPATCH_INTENTS_SQL}"
                ))?
                .query_map(["repair"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter()
                    .any(|s| s.contains("work_dispatch_intent_recovery_campaign_idx")
                        && s.contains("campaign_id=?")),
                "{plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|s| s.contains("TEMP B-TREE") || s.contains("SCAN work_dispatch_intent")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn settlement_claim_fences_are_migrated_before_admission_and_probe_the_sparse_index_first() {
    let (path, store) = fresh_store();
    store.with_conn(|conn| {
        for name in [
            "settlement_claim_work_items_UPDATE",
            "settlement_claim_work_items_DELETE",
            "settlement_claim_work_item_executions_INSERT",
            "settlement_claim_work_item_executions_UPDATE",
            "settlement_claim_work_item_executions_DELETE",
            "settlement_claim_manager_task_UPDATE",
            "settlement_claim_manager_task_DELETE",
        ] {
            let present: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name=?1)",
                [name], |row| row.get(0),
            )?;
            assert!(present, "{name} must exist before any settlement is admitted");
        }
        let index: String = conn.query_row(
            "SELECT sql FROM sqlite_schema WHERE type='index' AND name='work_settlement_saga_settling_idx'",
            [], |row| row.get(0),
        )?;
        assert!(index.contains("WHERE outcome = 'settling'"), "{index}");
        let trigger: String = conn.query_row(
            "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='settlement_claim_manager_task_UPDATE'",
            [], |row| row.get(0),
        )?;
        let predicate = trigger.split_once("WHEN EXISTS (").unwrap().1.split_once(")\nBEGIN").unwrap().0;
        let explain = format!("EXPLAIN QUERY PLAN {}", predicate.replace("OLD.background_task_id", "?1"));
        let mut query = conn.prepare(&explain)?;
        let plan = query.query_map(["unclaimed-task"], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.first().is_some_and(|step| step.contains("SEARCH s USING INDEX work_settlement_saga_settling_idx")), "{plan:?}");
        assert!(!plan.iter().any(|step| step.starts_with("SCAN s ")), "{plan:?}");
        Ok(())
    }).unwrap();
    let descriptor = dev_descriptor(
        "prefrontal-core-work-graph-src-test",
        path.join("wg.db").to_string_lossy().to_string(),
    );
    drop(store);
    let reopened = crate::open_migrated_for_tests(&descriptor).unwrap();
    reopened.with_conn(|conn| {
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'settlement_claim_*'",
            [], |row| row.get(0),
        )?;
        assert_eq!(count, 7);
        let integrity: String = conn.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        assert_eq!(integrity, "ok");
        let violations: i64 = conn.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| row.get(0))?;
        assert_eq!(violations, 0);
        Ok(())
    }).unwrap();
}

fn insert_unreviewed_fixture(
    store: &AlfonsoCoreStore,
    item_id: &str,
    task_id: &str,
    directory: &str,
    delivered_at: i64,
    finalized_at: Option<i64>,
    captured_declaration: bool,
) {
    store
        .with_conn(|connection| {
            connection.execute(
                "INSERT INTO work_items
                 (id,type,title,status,created_at,updated_at)
                 VALUES (?1,'task',?2,'in_progress',1,1)",
                params![item_id, format!("Review {item_id}")],
            )?;
            connection.execute(
                "INSERT INTO manager_task
                 (background_task_id,session_id,parent_directory,task_state,status_snapshot,
                  terminal_reason,recovery_state,worktree_json,started_at,completed_at,
                  finalized_at,time_created,time_updated)
                 VALUES (?1,?2,?3,'completed','completed',?4,'terminal',?5,10,?6,?7,1,?6)",
                params![
                    task_id,
                    format!("ses-{task_id}"),
                    directory,
                    (!captured_declaration)
                        .then_some("work_execution_reconciled_completed_with_delivery"),
                    format!(
                        r#"{{"repoRoot":"{directory}","path":"{directory}/worktree","branch":"task","baseSha":"base","hydratedPaths":[],"hydrationErrors":[]}}"#
                    ),
                    delivered_at,
                    finalized_at,
                ],
            )?;
            connection.execute(
                "INSERT INTO work_item_executions
                 (id,work_item_id,background_task_id,created_at,origin_directory)
                 VALUES (?1,?2,?3,20,?4)",
                params![format!("wex-{item_id}"), item_id, task_id, directory],
            )?;
            if captured_declaration {
                connection.execute(
                    "INSERT INTO manager_task_result
                     (background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                     VALUES (?1,1,?2,?3,?4)",
                    params![
                        task_id,
                        concat!(
                            "<alfonso_background_result>",
                            r#"{"status":"completed","changed_files":[],"commit_sha":"","verified":[],"artifacts":{},"notes":[]}"#,
                            "</alfonso_background_result>"
                        ),
                        delivered_at,
                        format!("ses-{task_id}"),
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn unreviewed_delivery_query_lists_only_untouched_local_deliveries_past_grace() {
    let (dir, store) = fresh_store();
    let now = 1_000_000;
    insert_unreviewed_fixture(&store, "wi-old", "bg-old", "/project", 100_000, None, false);
    insert_unreviewed_fixture(
        &store,
        "wi-revised",
        "bg-revised",
        "/project",
        110_000,
        None,
        true,
    );
    insert_unreviewed_fixture(
        &store,
        "wi-settled",
        "bg-settled",
        "/project",
        120_000,
        Some(200_000),
        false,
    );
    insert_unreviewed_fixture(
        &store,
        "wi-foreign",
        "bg-foreign",
        "/other-project",
        90_000,
        None,
        false,
    );
    store
        .with_conn(|connection| {
            connection.execute(
                "INSERT INTO effect_intent
                 (effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,
                  payload_json,status,created_at)
                 VALUES ('prompt-revision','bg-revised','prompt_session','ses-bg-revised',
                         'provider',1,'{}','completed',200000)",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let rows = store
        .list_unreviewed_deliveries("/project", 500_000, now)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].item_id, "wi-old");
    assert_eq!(rows[0].title, "Review wi-old");
    assert_eq!(rows[0].delivered_at, 100_000);
    assert_eq!(rows[0].age_ms, 900_000);
    assert!(!rows[0].failed_undeclared);

    let under_grace = store
        .list_unreviewed_deliveries("/project", 950_000, now)
        .unwrap();
    assert!(under_grace.is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

/// A run that failed without declaring a delivery is still listed, flagged, so the runtime
/// can keep it when its task branch holds commits instead of calling the slot idle.
#[test]
fn unreviewed_delivery_query_lists_a_failed_undeclared_run_flagged() {
    let (dir, store) = fresh_store();
    let now = 1_000_000;
    insert_unreviewed_fixture(
        &store,
        "wi-failed",
        "bg-failed",
        "/project",
        100_000,
        None,
        false,
    );
    insert_unreviewed_fixture(
        &store,
        "wi-declared",
        "bg-declared",
        "/project",
        110_000,
        None,
        true,
    );
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE manager_task SET task_state='error',status_snapshot='error',
                     terminal_reason='provider_unreadable'
                 WHERE background_task_id='bg-failed'",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let rows = store
        .list_unreviewed_deliveries("/project", 500_000, now)
        .unwrap();
    let failed = rows
        .iter()
        .find(|row| row.item_id == "wi-failed")
        .expect("failed run listed");
    assert!(failed.failed_undeclared);
    assert_eq!(failed.delivered_at, 100_000);
    let declared = rows
        .iter()
        .find(|row| row.item_id == "wi-declared")
        .expect("declared run listed");
    assert!(!declared.failed_undeclared);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn standalone_work_is_origin_scoped_and_missing_origins_fail_closed() {
    let (dir, store) = fresh_store();
    let fixtures = [
        ("local task", "bg_local_leaf", Some("/repos/aft")),
        (
            "cerebellum prompts task",
            "bg_cerebellum_prompts",
            Some("/repos/cerebellum"),
        ),
        (
            "robin-example wave-7 pair",
            "bg_robin_wave7",
            Some("/repos/prefrontal"),
        ),
        (
            "phone attachment-read task",
            "bg_phone_attachment_read",
            Some("/repos/prefrontal"),
        ),
        ("origin absent", "bg_origin_absent", None),
    ];
    let mut ids = Vec::new();
    for (title, background_task_id, parent_directory) in fixtures {
        let item = store.create_item(&task(title)).unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: background_task_id.into(),
                    parent_directory: parent_directory.map(str::to_string),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                100,
            )
            .unwrap();
        store.link_execution(&item.id, background_task_id).unwrap();
        ids.push((title, item.id));
    }
    let local = store
        .list_scoped_work_items("standalone", None, Some("/repos/aft"), 200)
        .unwrap();
    assert_eq!(
        local
            .iter()
            .map(|item| item.title.as_str())
            .collect::<Vec<_>>(),
        vec!["local task"],
        "foreign and absent-origin leaves must not bleed into a project list"
    );
    let prefrontal = store
        .list_scoped_work_items("standalone", None, Some("/repos/prefrontal"), 200)
        .unwrap();
    assert_eq!(
        prefrontal
            .iter()
            .map(|item| item.title.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["robin-example wave-7 pair", "phone attachment-read task"])
    );
    let executive = store
        .list_scoped_work_items("standalone", None, None, 200)
        .unwrap();
    assert_eq!(
        executive.len(),
        ids.len(),
        "only an executive/operator read may retain absent-origin rows"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn task(title: &str) -> CreateWorkItemInput {
    CreateWorkItemInput::new(WorkItemType::Task, title)
}

fn epic(title: &str) -> CreateWorkItemInput {
    CreateWorkItemInput::new(WorkItemType::Epic, title)
}

fn campaign_input(campaign_id: &str) -> crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
    crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
        campaign_id: campaign_id.to_string(),
        caller_kind: "primary".to_string(),
        caller_session: Some("parent".to_string()),
        caller_directory: "/tmp".to_string(),
        prompt_json: "{}".to_string(),
        resolved_scope_json: "{}".to_string(),
        roster_json: "[]".to_string(),
        selection_mode: "roster".to_string(),
        effective_config_json: None,
        available_models_json: "[]".to_string(),
        exclude_route_keys_json: "[]".to_string(),
        subscription_keys_json: "[]".to_string(),
        caller_provider_id: "provider".to_string(),
        panel_context: None,
        caller_harness: None,
        caller_identity: Some(crate::ProjectIdentitySnapshot {
            origin_dir: "/tmp".to_string(),
            project_id: "fixture-project".into(),
            provisional: false,
            provisional_since: None,
        }),
    }
}

fn authorize_spec_mint(store: &AlfonsoCoreStore, campaign_id: &str) {
    store
        .with_conn(|connection| {
            // The edition column
            // is NOT NULL; a fixed test edition satisfies the dedup key shape.
            connection.execute(
                "INSERT INTO spec_decision
                 (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
                  novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
                 VALUES (?1,0,0,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                         'FOLD_AND_MINT','module',?2,'test-edition-000')",
                params![campaign_id, now_ms()],
            )?;
            Ok(())
        })
        .unwrap();
}

fn prepare_spec_dispatch(store: &AlfonsoCoreStore, campaign_id: &str) {
    store.register_inbox_test_heads_for_parents().unwrap();
    store
        .seed_spec_campaign(&campaign_input(campaign_id), now_ms())
        .unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE consult SET consult_kind='spec',phase='dispatch',phase_epoch=4 WHERE consult_id=?1",
                params![campaign_id],
            )?;
            connection.execute(
                "UPDATE campaign SET phase='dispatch',phase_epoch=4 WHERE campaign_id=?1",
                params![campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    authorize_spec_mint(store, campaign_id);
}

fn prepare_spec_mint(store: &AlfonsoCoreStore, campaign_id: &str) {
    store.register_inbox_test_heads_for_parents().unwrap();
    store
        .seed_spec_campaign(&campaign_input(campaign_id), now_ms())
        .unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE consult SET consult_kind='spec',phase='mint',round=-1,phase_epoch=7 WHERE consult_id=?1",
                params![campaign_id],
            )?;
            connection.execute(
                "UPDATE campaign SET phase='mint',round_cursor=-1,phase_epoch=7,lease_generation=3 WHERE campaign_id=?1",
                params![campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    authorize_spec_mint(store, campaign_id);
}

fn mint_input_for_campaign(campaign_id: &str) -> MintGraphInput {
    MintGraphInput {
        campaign_id: campaign_id.to_string(),
        revision: 4,
        rigor: RigorLevel::R2,
        epic_title: "Owner-authorized graph".to_string(),
        spec_document_ref: "draft.md".to_string(),
        slices: vec![MintSliceInput {
            title: "implementation".to_string(),
            acceptance_criteria: vec!["implementation is complete".to_string()],
            dependencies: vec![],
            file_fence: vec!["src/implementation.rs".to_string()],
            description: None,
        }],
    }
}

#[test]
fn spec_dispatch_recovery_reads_do_not_wait_for_writer() {
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    let (_dir, store) = fresh_store();
    let store = Arc::new(store);
    let campaign_id = "ct_dispatch_recovery_reader";
    prepare_spec_dispatch(&store, campaign_id);
    let campaign = store.get_campaign(campaign_id).unwrap().unwrap();
    let graph = store
        .mint_graph(&mint_input_for_campaign(campaign_id))
        .unwrap();
    let held = store.hold_writer_for_test("dispatch-recovery-reader");
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let result = (
                store.get_campaign(campaign_id).unwrap(),
                store.list_ready_for_campaign(campaign_id, 4).unwrap(),
                store.list_epic_failures(campaign_id).unwrap(),
            );
            let _ = send.send(result);
        });
        let result = receive.recv_timeout(Duration::from_secs(5));
        drop(held);
        let (read_campaign, ready, failures) =
            result.expect("dispatch recovery read waited for the held writer");
        assert_eq!(read_campaign, Some(campaign));
        assert!(ready.iter().any(|item| item.id == graph.item_ids[1]));
        assert!(failures.is_empty());
    });
}

#[test]
fn spec_graph_recovery_noop_preparation_does_not_wait_for_writer() {
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    let (_dir, store) = fresh_store();
    let store = Arc::new(store);
    let campaign_id = "ct_graph_recovery_reader";
    prepare_spec_dispatch(&store, campaign_id);
    store
        .mint_graph(&mint_input_for_campaign(campaign_id))
        .unwrap();
    assert_eq!(
        store
            .spec_graph_projection(campaign_id, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::DispatchPending
    );
    let held = store.hold_writer_for_test("graph-recovery-preparation");
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let _ = send.send(store.recover_spec_graph_wake(campaign_id, 4, now_ms()));
        });
        let result = receive.recv_timeout(Duration::from_secs(5));
        drop(held);
        assert!(!result
            .expect("graph recovery preparation waited for the held writer")
            .unwrap());
    });
}

#[test]
fn spec_mint_freezes_evidence_atomically_and_rejects_stale_document_or_replay() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_mint_frozen_evidence";
    prepare_spec_mint(&store, campaign_id);
    let reviewed = store
        .get_campaign(campaign_id)
        .unwrap()
        .unwrap()
        .spec_document_json;
    let mut document: serde_json::Value = serde_json::from_str(&reviewed).unwrap();
    document["frozenSliceEvidence"] = serde_json::json!({"revision":4,"files":[]});
    let frozen = document.to_string();
    let input = mint_input_for_campaign(campaign_id);
    let fence = || CampaignFence {
        phase: CampaignPhase::Mint,
        round: -1,
        phase_epoch: 7,
        lease_generation: 3,
    };
    let error = store
        .mint_spec_graph_with_evidence(&input, fence(), now_ms(), &[], Some(("{}", &frozen)))
        .unwrap_err();
    assert!(
        error.to_string().contains("spec document changed"),
        "{error}"
    );
    assert!(store
        .spec_graph_projection(campaign_id, 4)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .get_campaign(campaign_id)
            .unwrap()
            .unwrap()
            .spec_document_json,
        reviewed
    );

    let minted = store
        .mint_spec_graph_with_evidence(&input, fence(), now_ms(), &[], Some((&reviewed, &frozen)))
        .unwrap();
    assert!(!minted.replayed);
    assert_eq!(
        store
            .get_campaign(campaign_id)
            .unwrap()
            .unwrap()
            .spec_document_json,
        frozen
    );
    let replayed = store
        .mint_spec_graph_with_evidence(&input, fence(), now_ms(), &[], Some((&frozen, &frozen)))
        .unwrap();
    assert!(replayed.replayed);
    let error = store
        .mint_spec_graph_with_evidence(&input, fence(), now_ms(), &[], Some((&frozen, &reviewed)))
        .unwrap_err();
    assert!(
        error.to_string().contains("changed frozen evidence"),
        "{error}"
    );
    assert_eq!(
        store
            .get_campaign(campaign_id)
            .unwrap()
            .unwrap()
            .spec_document_json,
        frozen
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn mint_two_slice_r1_spec_graph(store: &AlfonsoCoreStore, campaign_id: &str) -> MintGraphResult {
    prepare_spec_mint(store, campaign_id);
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    let mut input = mint_input_for_campaign(campaign_id);
    input.rigor = RigorLevel::R1;
    input.slices.push(MintSliceInput {
        title: "second implementation".to_string(),
        acceptance_criteria: vec!["second implementation is complete".to_string()],
        dependencies: vec![],
        file_fence: vec!["src/second-implementation.rs".to_string()],
        description: None,
    });
    store
        .mint_spec_graph(
            &input,
            CampaignFence {
                phase: CampaignPhase::Mint,
                round: -1,
                phase_epoch: 7,
                lease_generation: 3,
            },
            now_ms(),
        )
        .unwrap()
}

fn insert_cancelled_parent_only_child(store: &AlfonsoCoreStore, epic_id: &str, child_id: &str) {
    store
        .with_conn(|connection| {
            connection.execute(
                "INSERT INTO work_items (id,type,title,status,parent_id,created_at,updated_at)
                 VALUES (?1,'task','historical standalone child','cancelled',?2,?3,?3)",
                params![child_id, epic_id, now_ms()],
            )?;
            Ok(())
        })
        .unwrap();
}

fn mint_spec_graph(store: &AlfonsoCoreStore, campaign_id: &str) -> MintGraphResult {
    store
        .mint_graph(&MintGraphInput {
            campaign_id: campaign_id.to_string(),
            revision: 4,
            rigor: RigorLevel::R2,
            epic_title: "Terminal graph".to_string(),
            spec_document_ref: "draft.md".to_string(),
            slices: vec![
                MintSliceInput {
                    title: "first".to_string(),
                    acceptance_criteria: vec!["first is complete".to_string()],
                    dependencies: vec![],
                    file_fence: vec!["src/first.rs".to_string()],
                    description: None,
                },
                MintSliceInput {
                    title: "second".to_string(),
                    acceptance_criteria: vec!["second is complete".to_string()],
                    dependencies: vec![1],
                    file_fence: vec!["src/second.rs".to_string()],
                    description: None,
                },
            ],
        })
        .unwrap()
}

fn record_captured_delivery(store: &AlfonsoCoreStore, task_id: &str, snapshotted_at: i64) {
    store
        .with_conn(|connection| {
            connection.execute(
                "INSERT INTO manager_task_result
                 (background_task_id,declaration_ordinal,result_text,result_summary,
                  output_file_path,snapshot_error,snapshotted_at,source_session_id)
                 VALUES (?1,1,'<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>',
                         NULL,NULL,NULL,?2,'test-delivery')",
                params![task_id, snapshotted_at],
            )?;
            Ok(())
        })
        .unwrap();
}

fn settle_input(item_id: String, idempotency_key: &str) -> SettleWorkItemInput {
    SettleWorkItemInput {
        scorer_agent_id: None,
        item_id,
        execution_generation: Some(1),
        idempotency_key: idempotency_key.into(),
        expected_state_version: 1,
        merged_ref: "a".repeat(40),
        provenance_ref: "b".repeat(40),
        git_receipt: None,
        outside_graph: false,
        replaced_by: None,
        integrated: true,
        accepted_ref: None,
        left_out: Vec::new(),
        merged_with_changes: Vec::new(),
        candidate_identity:
            prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                "repo".into(),
                "base".into(),
                "base-tree".into(),
                "campaign-base".into(),
                "campaign-tree".into(),
                1,
                "merged".into(),
                "merged-tree".into(),
                "prompt".into(),
                "criteria".into(),
                "fence".into(),
            )
            .unwrap(),
        work_quality: Some(91),
        unscored: false,
        notes: Some("reviewed captured delivery".into()),
        evaluator_session_id: None,
        attested_without_declaration: false,
    }
}

fn settle_first_slice_and_stamp_verifier(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    idempotency_key: &str,
) -> (String, String) {
    let slice = format!("wi:{campaign_id}:4:s1");
    let verifier = format!("wi:{campaign_id}:4:s1v");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id,
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    let mut settle = settle_input(slice.clone(), idempotency_key);
    settle.expected_state_version = store.settlement_context(&slice).unwrap().state_version;
    store.settle_work_item(&settle).unwrap();
    store
        .stamp_merged(&prefrontal_core::work_graph::types::StampMergedInput {
            item_id: verifier.clone(),
            merged_ref: "a".repeat(40),
        })
        .unwrap();
    (slice, verifier)
}

fn create_relaunch_pair(
    store: &AlfonsoCoreStore,
    prefix: &str,
    parent_session: &str,
    launch_key: &str,
) -> (String, String, String, String) {
    let old_item = store
        .create_item(&task(&format!("{prefix} relaunch")))
        .unwrap();
    let new_item = store
        .create_item(&task(&format!("{prefix} replacement")))
        .unwrap();
    let old_task = format!("bg_{prefix}_old");
    let new_task = format!("bg_{prefix}_new");
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: old_task.clone(),
                parent_session_id: Some(parent_session.into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("error".into()),
                status_snapshot: "error".into(),
                ..Default::default()
            },
            Some(&old_item.id),
            launch_key,
            100,
        )
        .unwrap();
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: new_task.clone(),
                parent_session_id: Some(parent_session.into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            Some(&new_item.id),
            launch_key,
            200,
        )
        .unwrap();
    record_captured_delivery(store, &new_task, 200);
    (old_item.id, new_item.id, old_task, new_task)
}

#[test]
fn mint_site_assertion_refuses_graph_without_fold_verdict_or_owner_decision() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_mint_requires_decision";
    store
        .seed_spec_campaign(&campaign_input(campaign_id), now_ms())
        .unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
                params![campaign_id],
            )?;
            Ok(())
        })
        .unwrap();

    let error = store
        .mint_graph(&mint_input_for_campaign(campaign_id))
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("requires zero blocking findings with a FOLD_AND_MINT verdict or an explicit owner decision"));
    assert!(store
        .spec_graph_projection(campaign_id, 4)
        .unwrap()
        .is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A spec campaign with the given owner answers, each `(round, verdict,
/// decision, trigger, recorded_at)`, and optionally an automated
/// FOLD_AND_MINT verdict.
fn spec_campaign_with_owner_answers(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    answers: &[(i64, &str, &str, Option<&str>, i64)],
    automated_fold_and_mint: bool,
) {
    store
        .seed_spec_campaign(&campaign_input(campaign_id), now_ms())
        .unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
                params![campaign_id],
            )?;
            for (index, (round, verdict, decision, trigger, recorded_at)) in
                answers.iter().enumerate()
            {
                connection.execute(
                    "INSERT INTO spec_decision
                     (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
                      novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
                     VALUES (?1,?2,?3,'owner_answer',?4,?5,'[]',NULL,'[]',?6,'campaign_owner',?7,?8)",
                    params![
                        campaign_id,
                        round,
                        index as i64,
                        verdict,
                        trigger,
                        serde_json::json!({ "decision": decision }).to_string(),
                        recorded_at,
                        format!("owneranswer{index:05}"),
                    ],
                )?;
            }
            if automated_fold_and_mint {
                connection.execute(
                    "INSERT INTO spec_decision
                     (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
                      novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
                     VALUES (?1,0,99,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                             'FOLD_AND_MINT','module',?2,'autoverdict00001')",
                    params![campaign_id, now_ms()],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

const MINT_REFUSAL: &str =
    "requires zero blocking findings with a FOLD_AND_MINT verdict or an explicit owner decision";

#[test]
fn copied_owner_answers_alone_authorise_no_mint() {
    let (dir, store) = fresh_store();
    let now = now_ms();
    // A refire whose only fold-and-mint is the one copied from its source.
    spec_campaign_with_owner_answers(
        &store,
        "ct_copied_fold_and_mint",
        &[(
            3,
            "FOLD_AND_MINT",
            "fold_and_mint",
            Some("refire_from:ct_source"),
            now,
        )],
        false,
    );
    let error = store
        .mint_graph(&mint_input_for_campaign("ct_copied_fold_and_mint"))
        .unwrap_err();
    assert!(error.to_string().contains(MINT_REFUSAL), "{error}");
    // The older copy form, a park carried into a mint-only refire.
    spec_campaign_with_owner_answers(
        &store,
        "ct_copied_park",
        &[(
            0,
            "ESCALATE",
            "park",
            Some("mint_only_refire_from:ct_source"),
            now,
        )],
        false,
    );
    let error = store
        .mint_graph(&mint_input_for_campaign("ct_copied_park"))
        .unwrap_err();
    assert!(error.to_string().contains(MINT_REFUSAL), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn owner_fold_and_mint_answered_on_the_refire_itself_authorises_mint() {
    let (dir, store) = fresh_store();
    let now = now_ms();
    let campaign_id = "ct_own_fold_and_mint";
    // The copied source park is older provenance; the refire's own owner loop
    // answered fold-and-mint at its round 1.
    spec_campaign_with_owner_answers(
        &store,
        campaign_id,
        &[
            (
                3,
                "ESCALATE",
                "park",
                Some("refire_from:ct_source"),
                now - 10_000,
            ),
            (1, "FOLD_AND_MINT", "fold_and_mint", None, now),
        ],
        false,
    );
    let graph = store
        .mint_graph(&mint_input_for_campaign(campaign_id))
        .expect("the campaign's own fold-and-mint answer authorises its mint");
    assert!(!graph.epic_id.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mint_only_refire_mints_on_its_own_fire_record() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_mint_only_fire_record";
    spec_campaign_with_owner_answers(
        &store,
        campaign_id,
        &[(
            0,
            "FOLD_AND_MINT",
            "fold_and_mint",
            Some("mint_only_fire:ct_source"),
            now_ms(),
        )],
        false,
    );
    let graph = store
        .mint_graph(&mint_input_for_campaign(campaign_id))
        .expect("a mint-only refire's own fire record authorises its mint");
    assert!(!graph.epic_id.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn owner_fold_and_mint_then_park_on_the_same_campaign_refuses_mint() {
    let (dir, store) = fresh_store();
    let now = now_ms();
    let campaign_id = "ct_fold_then_park";
    // The park is newest and also withdraws the automated fold-and-mint path.
    spec_campaign_with_owner_answers(
        &store,
        campaign_id,
        &[
            (1, "FOLD_AND_MINT", "fold_and_mint", None, now - 10_000),
            (2, "ESCALATE", "park", None, now),
        ],
        true,
    );
    let error = store
        .mint_graph(&mint_input_for_campaign(campaign_id))
        .unwrap_err();
    assert!(error.to_string().contains(MINT_REFUSAL), "{error}");
    assert!(store
        .spec_graph_projection(campaign_id, 4)
        .unwrap()
        .is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

fn owner_policy_store_mint(composed: bool) {
    let (dir, store) = fresh_store();
    let id = "ct_owner_store_gate";
    prepare_spec_mint(&store, id);
    store.with_conn(|conn| {
        conn.execute("UPDATE campaign SET spec_document_json=json_set(spec_document_json,'$.mint','owner') WHERE campaign_id=?1", [id])?;
        conn.execute("INSERT INTO spec_decision (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
            VALUES (?1,0,1,'owner_answer','FOLD_AND_MINT','mint_only_fire:ct_source','[]','[]','{\"decision\":\"fold_and_mint\"}','campaign_owner',?2,'fire-provenance0')", params![id, now_ms()])?;
        Ok(())
    }).unwrap();
    let mint = || {
        if composed {
            store.mint_spec_graph(
                &mint_input_for_campaign(id),
                CampaignFence {
                    phase: CampaignPhase::Mint,
                    round: -1,
                    phase_epoch: 7,
                    lease_generation: 3,
                },
                now_ms(),
            )
        } else {
            store.mint_graph(&mint_input_for_campaign(id))
        }
    };
    let error = mint()
        .expect_err("automatic verdict and mint-only fire cannot approve an owner-held candidate");
    assert!(
        error.to_string().contains("mint_owner_decision_required"),
        "{error}"
    );
    let counts: (i64, i64, i64) = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT (SELECT COUNT(*) FROM work_items WHERE campaign_id=?1),
                (SELECT COUNT(*) FROM work_dispatch_intent WHERE campaign_id=?1),
                (SELECT COUNT(*) FROM manager_task)",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap();
    assert_eq!(counts, (0, 0, 0));
    store.with_conn(|conn| {
        conn.execute("INSERT INTO spec_decision (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
            VALUES (?1,0,2,'owner_answer','FOLD_AND_MINT',NULL,'[]','[]','{\"decision\":\"fold_and_mint\"}','campaign_owner',?2,'explicit-answer0')", params![id, now_ms()])?;
        Ok(())
    }).unwrap();
    assert!(!mint().unwrap().item_ids.is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn mint_owner_reconcile_store_path_requires_explicit_answer() {
    owner_policy_store_mint(false);
}

#[test]
fn mint_owner_composed_store_path_requires_explicit_answer() {
    owner_policy_store_mint(true);
}

#[test]
fn routing_admission_refusals_do_not_spend_the_worker_failure_budget() {
    let (_dir, store) = fresh_store();
    let campaign = "ct_routing_admission_budget";
    prepare_spec_dispatch(&store, campaign);
    mint_spec_graph(&store, campaign);
    let item = store
        .list_campaign_items(campaign)
        .unwrap()
        .into_iter()
        .find(|item| item.campaign_role.as_deref() == Some("s1"))
        .unwrap()
        .item;
    let revision = 4;
    let refused = MAX_DISPATCH_ATTEMPTS + 2;
    for ordinal in 1..=refused + MAX_DISPATCH_ATTEMPTS {
        let intent = if ordinal == 1 {
            store
                .claim_dispatch(&ClaimDispatchInput {
                    item_id: item.id.clone(),
                    revision,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        } else {
            store
                .claim_dispatch_successor(&ClaimDispatchSuccessorInput {
                    item_id: item.id.clone(),
                    revision,
                    ordinal,
                    launch_payload_json: "{}".into(),
                })
                .unwrap()
        };
        store.mark_dispatch_launched(&intent.intent_id).unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id.clone(),
                    task_state: Some("pending".into()),
                    status_snapshot: "pending".into(),
                    scope_workdir: Some("/launch".into()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        store.with_conn(|c| c.execute(
            "UPDATE manager_task SET task_state='error',status_snapshot='error',terminal_reason='routing_launch_refused' WHERE background_task_id=?1",
            [&intent.bg_task_id])).unwrap();
        let reason = if ordinal <= refused {
            assert!(store
                .finalize_unlaunched(&intent.bg_task_id, "routing_launch_refused", 20)
                .unwrap());
            let unchanged = store
                .get_dispatch_intent(&intent.intent_id)
                .unwrap()
                .unwrap();
            assert_eq!(unchanged.state, DispatchIntentState::Launched);
            assert!(unchanged.failure_reason.is_none());
            assert!(unchanged.superseded_at.is_none());
            assert_eq!(
                store.get_item(&item.id).unwrap().unwrap().status,
                WorkItemStatus::InProgress
            );
            r#"{"kind":"routing_launch_refused","code":"no_route"}"#
        } else {
            "worker error"
        };
        let outcome = store
            .reconcile_dispatch_failure(&intent.intent_id, &intent.bg_task_id, reason)
            .unwrap();
        if ordinal < refused + MAX_DISPATCH_ATTEMPTS {
            assert_eq!(
                outcome,
                DispatchFailureOutcome::Rearmed {
                    next_ordinal: ordinal + 1
                }
            );
            assert_eq!(
                store.get_item(&item.id).unwrap().unwrap().status,
                WorkItemStatus::Open
            );
        } else {
            let DispatchFailureOutcome::Exhausted(failure) = outcome else {
                panic!("third worker failure must exhaust");
            };
            assert_eq!(failure.attempt_ordinal, MAX_DISPATCH_ATTEMPTS);
        }
    }
}

#[test]
fn dispatch_check_is_durable_first_write_wins_and_fenced_by_rearm_era() {
    let (dir, store) = fresh_store();
    let campaign = "ct_checked_base_cache";
    prepare_spec_dispatch(&store, campaign);
    mint_spec_graph(&store, campaign);
    let item = store
        .list_campaign_items(campaign)
        .unwrap()
        .into_iter()
        .find(|item| item.campaign_role.as_deref() == Some("s1"))
        .unwrap()
        .item;
    let first =
        serde_json::json!({"base": "first-sha", "prompt": "frozen brief", "rearm_at": null});
    assert_eq!(
        store.work_item_file_fence(&item.id).unwrap(),
        ["src/first.rs"]
    );
    let second =
        serde_json::json!({"base": "moved-sha", "prompt": "changed brief", "rearm_at": null});
    assert_eq!(
        store
            .pin_spec_dispatch_check(&item.id, None, &first)
            .unwrap(),
        first
    );
    assert_eq!(
        store
            .pin_spec_dispatch_check(&item.id, None, &second)
            .unwrap(),
        first
    );
    drop(store);
    let desc = dev_descriptor(
        "prefrontal-core-work-graph-src-test",
        dir.join("wg.db").to_string_lossy().to_string(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    let persisted = store.get_item(&item.id).unwrap().unwrap();
    assert_eq!(
        store.work_item_file_fence(&item.id).unwrap(),
        ["src/first.rs"]
    );
    assert_eq!(
        spec_dispatch_check_view(&persisted).unwrap()["base"],
        "first-sha"
    );
    assert!(persisted.description.unwrap().contains("frozen brief"));
    assert_eq!(
        store
            .refresh_spec_dispatch_check(&item.id, None, &first, &second)
            .unwrap(),
        second
    );
    // A stale validator cannot overwrite the winning refresh.
    assert_eq!(
        store
            .refresh_spec_dispatch_check(&item.id, None, &first, &first)
            .unwrap(),
        second
    );
    assert_eq!(
        spec_dispatch_check_view(&store.get_item(&item.id).unwrap().unwrap()).unwrap()["base"],
        "moved-sha"
    );
    store
        .with_conn(|conn| {
            conn.execute("UPDATE work_items SET rearm_at=123 WHERE id=?1", [&item.id])
        })
        .unwrap();
    assert!(spec_dispatch_check_view(&store.get_item(&item.id).unwrap().unwrap()).is_none());
    assert!(store
        .pin_spec_dispatch_check(&item.id, None, &second)
        .is_err());
    let rearmed = serde_json::json!({"base": "new-era-sha", "prompt": "new era", "rearm_at": 123});
    assert_eq!(
        store
            .pin_spec_dispatch_check(&item.id, Some(123), &rearmed)
            .unwrap(),
        rearmed
    );
    assert_eq!(
        spec_dispatch_check_view(&store.get_item(&item.id).unwrap().unwrap()).unwrap()["base"],
        "new-era-sha"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn spec_final_settlement_ignores_cancelled_nonmember_epic_child() {
    use prefrontal_core::consult::ConsultStore;

    let (dir, store) = fresh_store();
    let campaign_id = "ct_nonmember_cancelled_settlement";
    let minted = mint_two_slice_r1_spec_graph(&store, campaign_id);
    insert_cancelled_parent_only_child(&store, &minted.epic_id, "wi_historical_cancelled_child");

    for ordinal in 1..=2 {
        let slice_id = format!("wi:{campaign_id}:4:s{ordinal}");
        let intent = store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: slice_id.clone(),
                revision: 4,
                launch_payload_json: "{}".into(),
            })
            .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id,
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        let mut settle = settle_input(
            slice_id.clone(),
            &format!("settle-final-r1-slice-{ordinal}"),
        );
        settle.expected_state_version = store.settlement_context(&slice_id).unwrap().state_version;
        store.settle_work_item(&settle).unwrap();

        if ordinal == 1 {
            assert_eq!(
                store.get_item(&minted.epic_id).unwrap().unwrap().status,
                WorkItemStatus::Open
            );
            assert_eq!(
                store
                    .get_consult(campaign_id)
                    .unwrap()
                    .unwrap()
                    .phase
                    .token(),
                "dispatch"
            );
            assert_eq!(
                store.get_campaign(campaign_id).unwrap().unwrap().phase,
                CampaignPhase::Dispatch
            );
        }
    }

    assert_eq!(
        store.get_item(&minted.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert_eq!(
        store
            .get_consult(campaign_id)
            .unwrap()
            .unwrap()
            .phase
            .token(),
        "done"
    );
    assert_eq!(
        store.get_campaign(campaign_id).unwrap().unwrap().phase,
        CampaignPhase::Done
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn dispatch_recovery_completes_stuck_graph_with_cancelled_nonmember_child() {
    use prefrontal_core::consult::ConsultStore;

    let (dir, store) = fresh_store();
    let campaign_id = "ct_nonmember_cancelled_recovery";
    let minted = mint_two_slice_r1_spec_graph(&store, campaign_id);
    insert_cancelled_parent_only_child(
        &store,
        &minted.epic_id,
        "wi_historical_cancelled_recovery_child",
    );
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='done'
                 WHERE campaign_id=?1 AND campaign_revision=4 AND parent_id=?2
                   AND campaign_role IN ('s1','s2')",
                params![campaign_id, minted.epic_id],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        store
            .spec_graph_projection(campaign_id, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::Closable
    );
    assert!(store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap());
    assert_eq!(
        store.get_item(&minted.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert_eq!(
        store
            .get_consult(campaign_id)
            .unwrap()
            .unwrap()
            .phase
            .token(),
        "done"
    );
    assert_eq!(
        store.get_campaign(campaign_id).unwrap().unwrap().phase,
        CampaignPhase::Done
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn spec_campaign_settlement_waits_for_owner_stamps_then_closes_atomically() {
    use prefrontal_core::consult::ConsultStore;
    let (dir, store) = fresh_store();
    let campaign_id = "ct_owner_verification_closure";
    prepare_spec_mint(&store, campaign_id);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    let mut input = mint_input_for_campaign(campaign_id);
    input.slices = (1..=3)
        .map(|n| MintSliceInput {
            title: format!("slice {n}"),
            acceptance_criteria: vec!["land".into()],
            dependencies: vec![],
            file_fence: vec![],
            description: None,
        })
        .collect();
    let minted = store
        .mint_spec_graph(
            &input,
            CampaignFence {
                phase: CampaignPhase::Mint,
                round: -1,
                phase_epoch: 7,
                lease_generation: 3,
            },
            now_ms(),
        )
        .unwrap();
    for n in 1..=3 {
        let id = format!("wi:{campaign_id}:4:s{n}");
        let intent = store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: id.clone(),
                revision: 4,
                launch_payload_json: "{}".into(),
            })
            .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id,
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        let mut settle = settle_input(id.clone(), &format!("settle-{n}"));
        settle.expected_state_version = store.settlement_context(&id).unwrap().state_version;
        store.settle_work_item(&settle).unwrap();
        // The production settlement writes the merge only to sNv.
        let own_ref: Option<String> = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT merged_ref FROM work_items WHERE id=?1",
                    [&id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(own_ref, None);
    }
    let projection = store
        .spec_graph_projection(campaign_id, 4)
        .unwrap()
        .unwrap();
    assert_eq!(projection.state, SpecGraphState::AwaitingVerification);
    assert_eq!(projection.verify_leaves.len(), 3);
    assert!(store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap());
    let activity = store
        .non_terminal_consults_for_caller("parent", i64::MAX)
        .unwrap();
    let waiting = activity
        .stale
        .iter()
        .find(|c| c.consult_id == campaign_id)
        .unwrap()
        .waiting_on
        .as_ref()
        .unwrap();
    assert!(
        waiting.contains(&format!(
            "verify leaf wi:{campaign_id}:4:s1v needs work(action=\"stamp\""
        )),
        "{waiting}"
    );
    assert!(waiting.contains(&"a".repeat(40)));
    for n in 1..=3 {
        store
            .stamp_merged(&StampMergedInput {
                item_id: format!("wi:{campaign_id}:4:s{n}v"),
                merged_ref: "a".repeat(40),
            })
            .unwrap();
        let expected = if n == 3 {
            CampaignPhase::Done
        } else {
            CampaignPhase::Dispatch
        };
        assert_eq!(
            store.get_campaign(campaign_id).unwrap().unwrap().phase,
            expected
        );
    }
    assert_eq!(
        store.get_item(&minted.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert_eq!(
        store
            .get_consult(campaign_id)
            .unwrap()
            .unwrap()
            .phase
            .token(),
        "done"
    );
    assert!(!store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap());
    let pending: i64 = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND status='sent_pending'",
                [campaign_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(pending, 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn spec_campaign_recovery_never_waives_cancelled_verification() {
    let (dir, store) = fresh_store();
    let id = "ct_cancelled_verification";
    prepare_spec_mint(&store, id);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
    let minted = store
        .mint_spec_graph(
            &mint_input_for_campaign(id),
            CampaignFence {
                phase: CampaignPhase::Mint,
                round: -1,
                phase_epoch: 7,
                lease_generation: 3,
            },
            now_ms(),
        )
        .unwrap();
    store.with_conn(|conn| {
        conn.execute("UPDATE work_items SET status='done' WHERE campaign_id=?1 AND campaign_role='s1'", [id])?;
        conn.execute("UPDATE work_items SET status='cancelled' WHERE campaign_id=?1 AND campaign_role='s1v'", [id])?;
        Ok(())
    }).unwrap();
    assert!(!store.recover_spec_graph_wake(id, 4, now_ms()).unwrap());
    assert_eq!(
        store.get_campaign(id).unwrap().unwrap().phase,
        CampaignPhase::Dispatch
    );
    assert_eq!(
        store.get_item(&minted.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn spec_graph_state_distinguishes_dispatch_verification_and_close() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_graph_state_arms";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    assert_eq!(
        store
            .spec_graph_projection(campaign_id, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::DispatchPending,
        "an open implementation leaf is still dispatch-pending"
    );

    let first_ref = "a".repeat(40);
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='done',merged_ref=?1 WHERE campaign_id=?2 AND campaign_role='s1'",
                params![first_ref, campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .spec_graph_projection(campaign_id, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::DispatchPending,
        "one remaining implementation leaf keeps dispatch-pending state"
    );

    let second_ref = "b".repeat(40);
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='done',merged_ref=?1 WHERE campaign_id=?2 AND campaign_role='s2'",
                params![second_ref, campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    let projection = store
        .spec_graph_projection(campaign_id, 4)
        .unwrap()
        .unwrap();
    assert_eq!(projection.state, SpecGraphState::AwaitingVerification);
    assert_eq!(projection.verify_leaves.len(), 2);
    assert_eq!(
        projection.verify_leaves[0].merged_ref.as_deref(),
        Some(first_ref.as_str())
    );
    assert_eq!(
        projection.verify_leaves[1].merged_ref.as_deref(),
        Some(second_ref.as_str())
    );

    store
        .stamp_merged(&StampMergedInput {
            item_id: format!("wi:{campaign_id}:4:s1v"),
            merged_ref: first_ref,
        })
        .unwrap();
    store
        .stamp_merged(&StampMergedInput {
            item_id: format!("wi:{campaign_id}:4:s2v"),
            merged_ref: second_ref,
        })
        .unwrap();
    assert_eq!(
        store
            .spec_graph_projection(campaign_id, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::Closable,
        "all verification leaves stamped makes the graph closable"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn awaiting_verification_wake_is_honest_and_once_per_leaf_projection() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_graph_awaiting_wake";
    prepare_spec_mint(&store, campaign_id);
    store
        .mint_spec_graph(
            &MintGraphInput {
                campaign_id: campaign_id.to_string(),
                revision: 4,
                rigor: RigorLevel::R2,
                epic_title: "Awaiting graph".to_string(),
                spec_document_ref: "draft.md".to_string(),
                slices: vec![
                    MintSliceInput {
                        title: "first".to_string(),
                        acceptance_criteria: vec!["first".to_string()],
                        dependencies: vec![],
                        file_fence: vec![],
                        description: None,
                    },
                    MintSliceInput {
                        title: "second".to_string(),
                        acceptance_criteria: vec!["second".to_string()],
                        dependencies: vec![],
                        file_fence: vec![],
                        description: None,
                    },
                ],
            },
            CampaignFence {
                phase: CampaignPhase::Mint,
                round: -1,
                phase_epoch: 7,
                lease_generation: 3,
            },
            now_ms(),
        )
        .unwrap();
    let first_ref = "c".repeat(40);
    let second_ref = "d".repeat(40);
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='done',merged_ref=?1 WHERE campaign_id=?2 AND campaign_role IN ('s1','s2')",
                params![first_ref, campaign_id],
            )?;
            // Use a different ref for s2 so the wake fixture proves that
            // every human action carries the source merge it must stamp.
            connection.execute(
                "UPDATE work_items SET merged_ref=?1 WHERE campaign_id=?2 AND campaign_role='s2'",
                params![second_ref, campaign_id],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap();
    store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap();

    let (count, payload): (i64, String) = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*),COALESCE(MAX(json_extract(source_json,'$.payload')),'') FROM inbox_item
                  WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE ?1 || '%'",
                params![format!(
                    "notify-spec-awaiting-verification-v1-{campaign_id}-r4"
                )],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(count, 1, "unchanged awaiting graph is surfaced once");
    assert!(payload.contains("<system-reminder>"));
    assert!(payload.contains("</system-reminder>"));
    assert!(payload.contains("work(action=\\\"stamp\\\""));
    assert!(payload.contains(&format!("wi:{campaign_id}:4:s1v")));
    assert!(payload.contains(&format!("wi:{campaign_id}:4:s2v")));
    assert!(payload.contains(&first_ref));
    assert!(payload.contains(&second_ref));
    assert!(!payload.contains("dispatch is pending"));

    // A stamp changes the derived leaf projection, so the content-keyed
    // once-only wake may surface the new remaining set exactly once.
    store
        .stamp_merged(&StampMergedInput {
            item_id: format!("wi:{campaign_id}:4:s1v"),
            merged_ref: first_ref,
        })
        .unwrap();
    store
        .recover_spec_graph_wake(campaign_id, 4, now_ms())
        .unwrap();
    let changed_count: i64 = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE ?1 || '%'",
                params![format!(
                    "notify-spec-awaiting-verification-v1-{campaign_id}-r4"
                )],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        changed_count, 2,
        "a changed leaf projection gets one new wake"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn campaign_ready_query_uses_the_campaign_revision_index() {
    let (dir, store) = fresh_store();
    let details = store
        .with_conn(|connection| {
            let sql = format!("EXPLAIN QUERY PLAN {}", campaign_ready_sql());
            let mut statement = connection.prepare(&sql)?;
            let details = statement
                .query_map(params!["ct_plan", 4], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(details)
        })
        .unwrap();

    assert!(
        details
            .iter()
            .any(|detail| detail.contains("work_items_campaign_ready_idx")),
        "campaign readiness plan did not use its scoped index: {details:?}"
    );
    assert!(
        details
            .iter()
            .all(|detail| !detail.contains("work_items_status_idx")),
        "campaign readiness plan fell back to the global status index: {details:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn blocks_dep_rejects_direct_cycle() {
    let (dir, store) = fresh_store();
    let a = store.create_item(&task("A")).unwrap();
    let b = store.create_item(&task("B")).unwrap();
    store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();

    let err = store
        .add_dep(&b.id, &a.id, WorkItemDepType::Blocks)
        .unwrap_err();
    assert_eq!(err.0, "dependency cycle");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn blocks_dep_rejects_transitive_cycle() {
    let (dir, store) = fresh_store();
    let a = store.create_item(&task("A")).unwrap();
    let b = store.create_item(&task("B")).unwrap();
    let c = store.create_item(&task("C")).unwrap();
    store
        .add_dep(&a.id, &b.id, WorkItemDepType::Blocks)
        .unwrap();
    store
        .add_dep(&b.id, &c.id, WorkItemDepType::Blocks)
        .unwrap();

    let err = store
        .add_dep(&c.id, &a.id, WorkItemDepType::Blocks)
        .unwrap_err();
    assert_eq!(err.0, "dependency cycle");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cancelling_cascades_to_grandchildren_but_preserves_terminal_descendants() {
    let (dir, store) = fresh_store();
    let root = store.create_item(&epic("Root")).unwrap();

    let mut child_input = task("Child");
    child_input.parent_id = Some(root.id.clone());
    let child = store.create_item(&child_input).unwrap();

    let mut grandchild_input = task("Grandchild");
    grandchild_input.parent_id = Some(child.id.clone());
    let grandchild = store.create_item(&grandchild_input).unwrap();

    let mut done_descendant_input = task("Done descendant");
    done_descendant_input.parent_id = Some(child.id.clone());
    let done_descendant = store.create_item(&done_descendant_input).unwrap();
    store
        .set_status(&done_descendant.id, WorkItemStatus::Done)
        .unwrap();

    store
        .set_status(&root.id, WorkItemStatus::Cancelled)
        .unwrap();

    assert_eq!(
        store.get_item(&root.id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.get_item(&child.id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.get_item(&grandchild.id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.get_item(&done_descendant.id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ready_predicate_rejects_an_open_item_with_a_cancelled_ancestor() {
    let (dir, store) = fresh_store();
    let root = store.create_item(&epic("Root")).unwrap();

    let mut parent_input = epic("Parent");
    parent_input.parent_id = Some(root.id.clone());
    let parent = store.create_item(&parent_input).unwrap();

    let mut child_input = task("Child");
    child_input.parent_id = Some(parent.id.clone());
    let child = store.create_item(&child_input).unwrap();
    assert!(store.is_ready(&child.id).unwrap());

    // Simulate a stale tree where only an ancestor is cancelled: the child must stay not-ready
    // even before any later cancellation walk repairs the descendants.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status = 'cancelled', updated_at = ?1 WHERE id = ?2",
                params![now_ms(), root.id],
            )?;
            Ok(())
        })
        .unwrap();

    assert!(!store.is_ready(&child.id).unwrap());
    assert!(store
        .list_ready()
        .unwrap()
        .iter()
        .all(|item| item.id != child.id));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn link_execution_rejects_unknown_ids() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("Task")).unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_known".into(),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();

    let err = store.link_execution("wi_nope", "bg_known").unwrap_err();
    assert_eq!(err.0, "unknown work item wi_nope");

    let err = store.link_execution(&item.id, "bg_missing").unwrap_err();
    assert_eq!(err.0, "unknown background task bg_missing");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn set_status_rejects_an_unknown_item() {
    let (dir, store) = fresh_store();
    let err = store
        .set_status("wi_nope", WorkItemStatus::Done)
        .unwrap_err();
    assert_eq!(err.0, "unknown work item wi_nope");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn set_status_refuses_to_resurrect_terminal_items() {
    let (dir, store) = fresh_store();
    let done = store.create_item(&task("Done")).unwrap();
    let cancelled = store.create_item(&task("Cancelled")).unwrap();
    store.set_status(&done.id, WorkItemStatus::Done).unwrap();
    store
        .set_status(&cancelled.id, WorkItemStatus::Cancelled)
        .unwrap();

    for item in [&done, &cancelled] {
        store
            .set_status(&item.id, WorkItemStatus::Open)
            .unwrap_err();
    }
    assert_eq!(
        store.get_item(&done.id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert_eq!(
        store.get_item(&cancelled.id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cancel_closure_names_newly_cancelled_and_already_terminal_members() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_cancel_closure_reply";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let first = format!("wi:{campaign_id}:4:s1");
    let second = format!("wi:{campaign_id}:4:s2");
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='cancelled' WHERE id=?1",
                params![second],
            )
        })
        .unwrap();

    let outcome = store.cancel_campaign_item_closure(&first).unwrap();
    assert!(outcome.cancelled.contains(&first), "{outcome:?}");
    assert!(!outcome.cancelled.contains(&second), "{outcome:?}");
    assert!(outcome.already_terminal.contains(&second), "{outcome:?}");
    assert_eq!(
        store.get_item(&first).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );

    // A repeat walks the same closure: nothing is newly cancelled and every member
    // is reported as already terminal, so a caller can still reach their workers.
    let repeat = store.cancel_campaign_item_closure(&first).unwrap();
    assert!(repeat.cancelled.is_empty(), "{repeat:?}");
    let mut first_closure = outcome
        .cancelled
        .iter()
        .chain(&outcome.already_terminal)
        .cloned()
        .collect::<Vec<_>>();
    first_closure.sort();
    assert_eq!(repeat.already_terminal, first_closure);
    // The trait method keeps answering with the newly cancelled ids only.
    assert!(store.cancel_campaign_item(&first).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn strike_cancelled_requires_a_live_failed_attempt_on_a_cancelled_item() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_strike_cancelled_predicate";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".to_string(),
        })
        .unwrap();
    let set = |sql: &str| {
        store
            .with_conn(|connection| connection.execute(sql, params![slice, intent.intent_id]))
            .unwrap();
    };
    set("UPDATE work_dispatch_intent SET state='failed' WHERE item_id=?1 AND intent_id=?2");
    assert!(
        !store.work_item_strike_cancelled(&slice).unwrap(),
        "an open slice is not strike-cancelled"
    );
    set("UPDATE work_items SET status='cancelled' WHERE id=?1 AND ?2 IS NOT NULL");
    assert!(store.work_item_strike_cancelled(&slice).unwrap());
    set("UPDATE work_dispatch_intent SET superseded_at=1 WHERE item_id=?1 AND intent_id=?2");
    assert!(
        !store.work_item_strike_cancelled(&slice).unwrap(),
        "a superseded strike does not count"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn canceling_a_minted_spec_cascades_open_slices_verifiers_and_epic() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_cancel_minted";
    prepare_spec_dispatch(&store, campaign_id);
    let graph = mint_spec_graph(&store, campaign_id);

    assert_eq!(
        store
            .cancel_spec(
                campaign_id,
                CampaignPhase::Dispatch,
                4,
                "canceled",
                now_ms()
            )
            .unwrap(),
        MutationOutcome::Applied
    );
    let items = store.list_campaign_items(campaign_id).unwrap();
    for item in items.iter().filter(|item| item.item.id != graph.epic_id) {
        assert_eq!(
            item.item.status,
            WorkItemStatus::Cancelled,
            "{} should be cancelled",
            item.item.id
        );
    }
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done,
        "the cancellation-authorized epic close must not leave an open orphan"
    );

    // A second terminalization does not reopen any leaf or duplicate the close.
    assert_eq!(
        store
            .cancel_spec(campaign_id, CampaignPhase::Failed, 5, "canceled", now_ms())
            .unwrap(),
        MutationOutcome::LostGeneration
    );
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cancel_cascade_preserves_a_live_slice_and_only_settles_unreachable_work() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_cancel_live_slice";
    prepare_spec_dispatch(&store, campaign_id);
    let graph = mint_spec_graph(&store, campaign_id);
    let first_slice = format!("wi:{campaign_id}:4:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: first_slice.clone(),
            revision: 4,
            launch_payload_json: "{}".to_string(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("running".to_string()),
                status_snapshot: "running".to_string(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store
        .link_execution(&first_slice, &intent.bg_task_id)
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();

    store
        .cancel_spec(
            campaign_id,
            CampaignPhase::Dispatch,
            4,
            "canceled",
            now_ms(),
        )
        .unwrap();
    assert_eq!(
        store.get_item(&first_slice).unwrap().unwrap().status,
        WorkItemStatus::InProgress
    );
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
            .get_item(&format!("wi:{campaign_id}:4:s2"))
            .unwrap()
            .unwrap()
            .status,
        WorkItemStatus::Cancelled
    );
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Open,
        "an epic must remain open while the live slice has a normal lifecycle"
    );
    assert_eq!(
        store
            .cancel_spec(campaign_id, CampaignPhase::Failed, 5, "canceled", now_ms())
            .unwrap(),
        MutationOutcome::LostGeneration
    );
    assert_eq!(
        store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .unwrap()
            .state,
        DispatchIntentState::Launched,
        "re-terminalizing must not alter the live dispatch"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn consult_phase(store: &AlfonsoCoreStore, campaign_id: &str) -> String {
    store
        .with_conn(|c| {
            c.query_row(
                "SELECT phase FROM consult WHERE consult_id=?1",
                [campaign_id],
                |row| row.get(0),
            )
        })
        .unwrap()
}

/// A campaign whose remaining slices were cancelled had no way to close:
/// closing needed every leaf done, so it sat in dispatch forever with its
/// epic open. An owner cancellation now closes it as partial once the
/// campaign has gone a day without a change, and the owner is told once.
#[test]
fn a_campaign_whose_last_live_slice_is_owner_cancelled_closes_as_partial_with_one_notice() {
    let (dir, store) = fresh_store();
    let campaign = "ct_partial_close";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let graph = mint_spec_graph(&store, campaign);
    let item = |role: &str| format!("wi:{campaign}:4:{role}");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status='done' WHERE id IN (?1,?2)",
                params![item("s1"), item("s1v")],
            )
        })
        .unwrap();
    store.cancel_campaign_item(&item("s2")).unwrap();
    let notices = |prefix: &str| -> Vec<String> {
        store
            .with_conn(|c| {
                let mut statement = c.prepare(
                    "SELECT json_extract(source_json,'$.payload') FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE ?1 || '%' ORDER BY insert_seq",
                )?;
                let rows = statement
                    .query_map([prefix], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .unwrap()
    };

    assert_eq!(
        store
            .spec_graph_projection(campaign, 4)
            .unwrap()
            .unwrap()
            .state,
        SpecGraphState::Closable
    );
    assert_eq!(
        store.list_closable_spec_graph_campaigns(16).unwrap(),
        vec![(campaign.to_string(), 4)]
    );
    // Inside the grace period the owner can still re-arm, so nothing closes.
    let now = now_ms();
    let held = store.settle_closable_spec_graph(campaign, 4, now).unwrap();
    assert!(
        matches!(&held, Some(SettledSpecGraph::GraceHeld { cancelled, .. }) if cancelled == &vec![item("s2"), item("s2v")]),
        "{held:?}"
    );
    assert_eq!(consult_phase(&store, campaign), "dispatch");

    let later = now + SPEC_PARTIAL_CLOSE_GRACE_MS + 1;
    let plan = store
        .plan_spec_partial_close(campaign, 4, later)
        .unwrap()
        .unwrap();
    let closed = store
        .settle_closable_spec_graph_with_saved_work(
            campaign,
            4,
            later,
            Some((
                &plan,
                &[
                    (
                        item("s2"),
                        vec!["refs/alfonso/reclaimed/bg_cancelled".into()],
                    ),
                    (item("s1"), vec!["refs/heads/already-settled".into()]),
                ],
            )),
        )
        .unwrap();
    assert_eq!(
        closed,
        Some(SettledSpecGraph::ClosedPartial {
            cancelled: vec![item("s2"), item("s2v")]
        })
    );
    let (consult_phase, terminal_reason, campaign_phase, outcome, epic_status): (
        String,
        Option<String>,
        String,
        Option<String>,
        String,
    ) = store
        .with_conn(|c| {
            c.query_row(
                "SELECT c.phase,c.terminal_reason,p.phase,p.terminal_outcome,e.status
                 FROM consult c JOIN campaign p ON p.campaign_id=c.consult_id
                 JOIN work_items e ON e.id=?2 WHERE c.consult_id=?1",
                params![campaign, graph.epic_id],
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
        })
        .unwrap();
    assert_eq!(
        (
            consult_phase.as_str(),
            terminal_reason.as_deref(),
            campaign_phase.as_str(),
            outcome.as_deref(),
            epic_status.as_str()
        ),
        ("done", Some("partial"), "done", Some("partial"), "done")
    );
    let sent = notices("notify-spec-closed-partial-");
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        sent[0].contains(&item("s2")) && sent[0].contains("closed as partial"),
        "{}",
        sent[0]
    );
    let payload: serde_json::Value = serde_json::from_str(&sent[0]).unwrap();
    let text = payload["parts"][0]["text"].as_str().unwrap();
    assert!(
        text.contains(&format!("work(action=\"run\", id=\"{}\")", item("s2"))),
        "{text}"
    );
    assert!(
        !text.contains(&format!("work(action=\"run\", id=\"{}\")", item("s2v"))),
        "{text}"
    );
    // A closed campaign can't be refired, so the notice must not recommend it.
    assert!(
        text.contains("To change the plan instead, start a new campaign from a corrected draft with work(action=\"spec\", draft=\"<path>\"): a closed campaign can't be refired."),
        "{text}"
    );
    assert!(
        !text.contains(&format!("work(action=\"spec\", id=\"{campaign}\"")),
        "{text}"
    );
    assert!(
        text.contains("refs/alfonso/reclaimed/bg_cancelled"),
        "{text}"
    );
    assert!(!text.contains("refs/heads/already-settled"), "{text}");
    assert!(text.contains("re-arm starts fresh"), "{text}");
    assert!(text.contains("tell the fresh worker in a prompt"), "{text}");

    // A later pass finds nothing to do and sends nothing more.
    assert_eq!(
        store
            .settle_closable_spec_graph(campaign, 4, later + 1)
            .unwrap(),
        None
    );
    assert!(store
        .list_closable_spec_graph_campaigns(16)
        .unwrap()
        .is_empty());
    assert_eq!(notices("notify-spec-closed-partial-").len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

fn cancelled_partial_spec_fixture(store: &AlfonsoCoreStore, campaign: &str) -> MintGraphResult {
    prepare_spec_dispatch(store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let graph = mint_spec_graph(store, campaign);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status='done',completed_at=1,merged_ref=?2
         WHERE campaign_id=?1 AND campaign_role IN ('s1','s1v')",
                params![campaign, "a".repeat(40)],
            )
        })
        .unwrap();
    store
        .cancel_campaign_item(&format!("wi:{campaign}:4:s2"))
        .unwrap();
    graph
}

fn closed_partial_spec_fixture(store: &AlfonsoCoreStore, campaign: &str) -> MintGraphResult {
    let graph = cancelled_partial_spec_fixture(store, campaign);
    let now = now_ms();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET updated_at=?2 WHERE campaign_id=?1",
                params![campaign, now - SPEC_PARTIAL_CLOSE_GRACE_MS],
            )
        })
        .unwrap();
    assert!(matches!(
        store.settle_closable_spec_graph(campaign, 4, now).unwrap(),
        Some(SettledSpecGraph::ClosedPartial { .. })
    ));
    graph
}

#[test]
fn spec_partial_close_preflight_defers_when_a_rearm_races_it() {
    let (dir, store) = fresh_store();
    let campaign = "ct_rearm_races_partial_close";
    cancelled_partial_spec_fixture(&store, campaign);
    let slice = format!("wi:{campaign}:4:s2");
    let cancelled_at = now_ms();
    let due = cancelled_at + SPEC_PARTIAL_CLOSE_GRACE_MS;
    let set_clock = || {
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE work_items SET updated_at=?2 WHERE campaign_id=?1",
                    params![campaign, cancelled_at],
                )
            })
            .unwrap()
    };
    set_clock();
    let stale = store
        .plan_spec_partial_close(campaign, 4, due)
        .unwrap()
        .unwrap();
    let stale_refs = [(slice.clone(), vec!["refs/heads/stale".into()])];
    let settle_with_stale = || {
        store
            .settle_closable_spec_graph_with_saved_work(
                campaign,
                4,
                due,
                Some((&stale, &stale_refs)),
            )
            .unwrap()
    };
    let notice_count = || {
        store.with_read(|c| c.query_row(
        "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE 'notify-spec-closed-partial-' || ?1 || '%'",
        [campaign], |row| row.get::<_, i64>(0),
    )).unwrap()
    };

    store
        .rearm_slice(&RearmSliceInput {
            item_id: slice.clone(),
            idempotency_key: "race-close-rearm".into(),
            caller_session_id: Some("parent".into()),
        })
        .unwrap();
    assert_eq!(settle_with_stale(), None);
    assert_eq!(consult_phase(&store, campaign), "dispatch");
    assert_eq!(notice_count(), 0);

    store.cancel_campaign_item(&slice).unwrap();
    set_clock();
    assert_eq!(
        settle_with_stale(),
        None,
        "re-cancellation at the same timestamp invalidates the plan"
    );
    assert_eq!(
        store
            .settle_closable_spec_graph_with_saved_work(campaign, 4, due, None)
            .unwrap(),
        None
    );
    assert_eq!(notice_count(), 0);
    let fresh = store
        .plan_spec_partial_close(campaign, 4, due)
        .unwrap()
        .unwrap();
    assert!(matches!(
        store
            .settle_closable_spec_graph_with_saved_work(campaign, 4, due, Some((&fresh, &[])),)
            .unwrap(),
        Some(SettledSpecGraph::ClosedPartial { .. })
    ));
    assert_eq!(notice_count(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn shared_cancellation_restores_only_after_the_last_blocker_leaves() {
    let (dir, store) = fresh_store();
    for (campaign, outside, last_reason) in [
        ("ct_shared_rearm", false, None),
        ("ct_shared_outside", true, None),
        ("ct_shared_legacy", false, Some("legacy")),
    ] {
        prepare_spec_dispatch(&store, campaign);
        let mut mint = mint_input_for_campaign(campaign);
        let slice = mint.slices.remove(0);
        mint.slices = [vec![], vec![], vec![1, 2], vec![3]]
            .into_iter()
            .enumerate()
            .map(|(index, dependencies)| MintSliceInput {
                title: format!("slice {}", index + 1),
                file_fence: vec![format!("slice-{}.rs", index + 1)],
                dependencies,
                ..slice.clone()
            })
            .collect();
        store.mint_graph(&mint).unwrap();
        let id = |role: &str| format!("wi:{campaign}:4:{role}");
        let item = |role: &str| store.get_item(&id(role)).unwrap().unwrap();
        let rearm = |role: &str| {
            store.rearm_slice(&RearmSliceInput {
                item_id: id(role),
                idempotency_key: format!("{campaign}-{role}"),
                caller_session_id: Some("parent".into()),
            })
        };
        store.cancel_campaign_item(&id("s1")).unwrap();
        store.cancel_campaign_item(&id("s2")).unwrap();
        if last_reason.is_some() {
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE work_items SET cancellation_reason=NULL WHERE id IN (?1,?2)",
                        params![id("s2"), id("s2v")],
                    )
                })
                .unwrap();
        }

        let restored = if outside {
            let mut input = settle_input(id("s1"), "done-elsewhere");
            input.execution_generation = None;
            input.expected_state_version =
                store.settlement_context(&id("s1")).unwrap().state_version;
            input.outside_graph = true;
            input.evaluator_session_id = Some("parent".into());
            store.settle_work_item(&input).unwrap().restored_item_ids
        } else {
            rearm("s1").unwrap().restored_item_ids
        };
        assert!(
            !restored.contains(&id("s3")),
            "first blocker restored the shared descendant"
        );
        let expected_reason = item("s2")
            .cancellation_reason
            .unwrap_or_else(|| format!("blocked_by_cancelled:{}", id("s2")));
        for role in ["s3", "s3v", "s4", "s4v"] {
            assert_eq!(item(role).status, WorkItemStatus::Cancelled);
            assert_eq!(
                item(role).cancellation_reason.as_deref(),
                Some(expected_reason.as_str())
            );
        }
        let refused = rearm("s3").expect_err("direct re-arm bypassed a cancelled blocker");
        assert!(
            refused.0.contains(&id("s2")) && refused.0.contains("slice 2"),
            "{refused:?}"
        );
        assert_eq!(item("s3").status, WorkItemStatus::Cancelled);

        let restored = rearm("s2").unwrap().restored_item_ids;
        for role in ["s3", "s3v", "s4", "s4v"] {
            assert!(
                restored.contains(&id(role)),
                "last blocker did not restore {role}"
            );
        }
        assert_eq!(item("s3").status, WorkItemStatus::Open);
        assert_eq!(item("s4v").status, WorkItemStatus::Blocked);
    }
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn spec_close_repairs_pending_cancellation_descendants_from_older_restores() {
    let (dir, store) = fresh_store();
    let campaign = "ct_older_restore";
    prepare_spec_dispatch(&store, campaign);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    let mut mint = mint_input_for_campaign(campaign);
    mint.slices.push(MintSliceInput {
        title: "dependent".into(),
        file_fence: vec!["src/dependent.rs".into()],
        dependencies: vec![1],
        ..mint.slices[0].clone()
    });
    store.mint_graph(&mint).unwrap();
    store
        .cancel_campaign_item(&format!("wi:{campaign}:4:s1"))
        .unwrap();
    store.with_conn(|conn| conn.execute(
        "UPDATE work_items SET status=CASE WHEN requires_merged_ref=1 THEN 'blocked' ELSE 'open' END,
            cancellation_reason=NULL WHERE campaign_id=?1 AND campaign_role IN ('s2','s2v')",
        [campaign],
    )).unwrap();
    let now = now_ms();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
         VALUES ('exec','wi:ct_older_restore:4:s2','bg_live',?1)",
                [now],
            )
        })
        .unwrap();
    assert!(!store
        .list_closable_spec_graph_campaigns(10)
        .unwrap()
        .contains(&(campaign.into(), 4)));
    store
        .settle_closable_spec_graph_with_saved_work(campaign, 4, now, None)
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE work_item_executions SET terminal_state='settled' WHERE id='exec'",
                [],
            )
        })
        .unwrap();
    assert!(store
        .list_closable_spec_graph_campaigns(10)
        .unwrap()
        .contains(&(campaign.into(), 4)));
    store
        .settle_closable_spec_graph_with_saved_work(campaign, 4, now, None)
        .unwrap();
    let get = |role| {
        store
            .get_item(&format!("wi:{campaign}:4:{role}"))
            .unwrap()
            .unwrap()
    };
    let repaired = get("s2");
    assert_eq!(repaired.status, WorkItemStatus::Cancelled);
    assert_eq!(repaired.cancellation_reason, get("s1").cancellation_reason);
    assert_eq!(get("s2v").status, WorkItemStatus::Cancelled);
    store
        .settle_closable_spec_graph_with_saved_work(campaign, 4, now + 1, None)
        .unwrap();
    assert_eq!(get("s2"), repaired);
    assert!(matches!(
        store
            .settle_closable_spec_graph(campaign, 4, now + SPEC_PARTIAL_CLOSE_GRACE_MS + 1)
            .unwrap(),
        Some(SettledSpecGraph::ClosedPartial { .. })
    ));
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn outside_settlement_restores_only_the_cancelled_slice_cascade() {
    let (dir, store) = fresh_store();
    let campaign = "ct_outside_cascade";
    prepare_spec_dispatch(&store, campaign);
    let mut mint = mint_input_for_campaign(campaign);
    let slice = mint.slices.remove(0);
    mint.slices = [vec![], vec![1], vec![2], vec![3], vec![2]]
        .into_iter()
        .enumerate()
        .map(|(index, dependencies)| MintSliceInput {
            title: format!("slice {}", index + 1),
            file_fence: vec![format!("slice-{}.rs", index + 1)],
            dependencies,
            ..slice.clone()
        })
        .collect();
    let graph = store.mint_graph(&mint).unwrap();
    let id = |role: &str| format!("wi:{campaign}:4:{role}");
    let item = |role: &str| store.get_item(&id(role)).unwrap().unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status='done' WHERE campaign_id=?1 AND campaign_role IN ('s1','s1v')",
                [campaign],
            )
        })
        .unwrap();
    store.cancel_campaign_item(&id("s5")).unwrap();
    let separately_cancelled = item("s5");
    let cancelled = store.cancel_campaign_item_closure(&id("s2")).unwrap();
    assert_eq!(
        cancelled.recoverable_downstream_slices,
        [id("s3"), id("s4")]
    );
    assert_eq!(item("s3").status, WorkItemStatus::Cancelled);
    assert_eq!(item("s4").status, WorkItemStatus::Cancelled);
    assert_eq!(consult_phase(&store, campaign), "dispatch");

    let mut input = settle_input(id("s2"), "done-elsewhere");
    input.execution_generation = None;
    input.expected_state_version = store.settlement_context(&id("s2")).unwrap().state_version;
    input.outside_graph = true;
    input.evaluator_session_id = Some("parent".into());
    let settled = store.settle_work_item(&input).unwrap();
    assert_eq!(
        settled.restored_item_ids,
        [id("s3"), id("s3v"), id("s4"), id("s4v")]
    );
    assert_eq!(item("s2").status, WorkItemStatus::Done);
    assert_eq!(item("s2v").status, WorkItemStatus::Open);
    assert_eq!(item("s3").status, WorkItemStatus::Open);
    assert_eq!(item("s4").status, WorkItemStatus::Open);
    assert_eq!(item("s3v").status, WorkItemStatus::Blocked);
    assert_eq!(item("s5"), separately_cancelled);
    assert_eq!(
        store.get_item(&graph.epic_id).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert_eq!(consult_phase(&store, campaign), "dispatch");
    let attempt = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: id("s3"),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    assert_eq!(attempt.ordinal, 1);
    let after_start = [item("s2"), item("s2v"), item("s3"), item("s4")];
    let replay = store.settle_work_item(&input).unwrap();
    assert_eq!(replay.operation_id, settled.operation_id);
    assert!(replay.restored_item_ids.is_empty());
    assert_eq!(
        after_start,
        [item("s2"), item("s2v"), item("s3"), item("s4")]
    );
    let cancelled_from_done = store.cancel_campaign_item_closure(&id("s2")).unwrap();
    assert!(cancelled_from_done.cancelled.contains(&id("s3")));
    assert!(cancelled_from_done.recoverable_downstream_slices.is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn partial_closed_campaign_rearms_only_cancelled_slice_and_preserves_settled_work() {
    use prefrontal_core::consult::ConsultStore;

    let (dir, store) = fresh_store();
    let campaign = "ct_partial_rearm";
    let graph = closed_partial_spec_fixture(&store, campaign);
    let slice = format!("wi:{campaign}:4:s2");
    let settled = [
        format!("wi:{campaign}:4:s1"),
        format!("wi:{campaign}:4:s1v"),
    ];
    let before = settled
        .iter()
        .map(|id| store.get_item(id).unwrap().unwrap())
        .collect::<Vec<_>>();
    let deps = store.deps(&slice).unwrap();
    assert!(!deps.is_empty());
    let input = RearmSliceInput {
        item_id: slice.clone(),
        idempotency_key: "partial-rearm".into(),
        caller_session_id: Some("parent".into()),
    };
    let rearmed = store.rearm_slice(&input).unwrap();
    assert_eq!(
        rearmed.restored_item_ids,
        vec![slice.clone(), format!("wi:{campaign}:4:s2v")]
    );
    assert_eq!(rearmed.continue_bg_task_id, None);
    assert_eq!(store.rearm_slice(&input).unwrap(), rearmed);
    assert_eq!(store.deps(&slice).unwrap(), deps);
    for (id, original) in settled.iter().zip(before) {
        assert_eq!(store.get_item(id).unwrap().unwrap(), original);
    }
    let consult = store.get_consult(campaign).unwrap().unwrap();
    assert_eq!(consult.phase.token(), "dispatch");
    assert_eq!(consult.terminal_reason, None);
    let reopened = store.get_campaign(campaign).unwrap().unwrap();
    assert_eq!(reopened.phase, CampaignPhase::Dispatch);
    assert_eq!(reopened.terminal_outcome, None);
    let epic = store.get_item(&graph.epic_id).unwrap().unwrap();
    assert_eq!(epic.status, WorkItemStatus::Open);
    assert_eq!(epic.completed_at, None);
    assert_eq!(
        store
            .list_ready_for_campaign(campaign, 4)
            .unwrap()
            .iter()
            .filter(|item| item.item_type == WorkItemType::Task)
            .map(|item| item.id.clone())
            .collect::<Vec<_>>(),
        vec![slice.clone()]
    );
    let attempt = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    assert_eq!(attempt.item_id, slice);
    assert_eq!(attempt.ordinal, 1);
    assert!(store
        .list_ready_for_campaign(campaign, 4)
        .unwrap()
        .iter()
        .all(|item| item.item_type != WorkItemType::Task));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn partial_closed_campaign_rearm_refuses_non_owner_done_slice_and_finished_campaign() {
    let (dir, store) = fresh_store();
    let campaign = "ct_partial_rearm_refusals";
    closed_partial_spec_fixture(&store, campaign);
    let mut input = RearmSliceInput {
        item_id: format!("wi:{campaign}:4:s2"),
        idempotency_key: "refused-rearm".into(),
        caller_session_id: Some("other".into()),
    };
    assert!(store
        .rearm_slice(&input)
        .unwrap_err()
        .to_string()
        .contains("rearm_slice_refused:not_owner"));
    input.caller_session_id = Some("parent".into());
    input.item_id = format!("wi:{campaign}:4:s1");
    assert!(store
        .rearm_slice(&input)
        .unwrap_err()
        .to_string()
        .contains("rearm_slice_refused:not_cancelled:done:"));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET terminal_reason=NULL WHERE consult_id=?1",
                [campaign],
            )?;
            c.execute(
                "UPDATE campaign SET terminal_outcome='success' WHERE campaign_id=?1",
                [campaign],
            )
        })
        .unwrap();
    input.item_id = format!("wi:{campaign}:4:s2");
    assert!(store
        .rearm_slice(&input)
        .unwrap_err()
        .to_string()
        .contains("rearm_slice_refused:campaign_closed:"));
    assert_eq!(consult_phase(&store, campaign), "done");
    assert_eq!(
        store.get_item(&input.item_id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled
    );
    let _ = std::fs::remove_dir_all(dir);
}

mod awaiting_verification_rewake_tests;
mod rearm_grace_tests;
mod refused_input_tests;
mod rescore_tests;
mod slice_exhaustion_notice_tests;
mod validation_finished_notice_tests;

#[test]
fn dead_graph_dispatch_consults_are_listed_and_live_graphs_are_spared() {
    let (dir, store) = fresh_store();
    // The helper parks the consult/campaign in dispatch but leaves the campaign's
    // revision counter at its default; the reap adjudicates against the revision the
    // graph was minted at, so align them.
    let align_revision = |campaign_id: &str| {
        store
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE campaign SET spec_rounds_used=4 WHERE campaign_id=?1",
                    params![campaign_id],
                )?;
                Ok(())
            })
            .unwrap();
    };

    // Dead graph: the epic is cancelled and the cascade takes every open slice with it.
    let dead_campaign = "ct_dead_graph_dispatch";
    prepare_spec_dispatch(&store, dead_campaign);
    align_revision(dead_campaign);
    let dead_graph = mint_spec_graph(&store, dead_campaign);
    store.cancel_campaign_item(&dead_graph.epic_id).unwrap();

    // Live graph: freshly minted, every slice still open (mint-grace / worker-slot
    // waits are legitimate pending dispatch, never reap fodder).
    let live_campaign = "ct_live_graph_dispatch";
    prepare_spec_dispatch(&store, live_campaign);
    align_revision(live_campaign);
    mint_spec_graph(&store, live_campaign);

    // Epic cancelled but ONE slice still has a running mason: the terminal cascade
    // preserves live slices, leaving exactly this shape (unreachable work cancelled,
    // in-flight work kept), so the consult is still legitimately pending.
    let mixed_campaign = "ct_mixed_graph_dispatch";
    prepare_spec_dispatch(&store, mixed_campaign);
    align_revision(mixed_campaign);
    mint_spec_graph(&store, mixed_campaign);
    let mixed_slice = format!("wi:{mixed_campaign}:4:s1");
    let mixed_intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: mixed_slice.clone(),
            revision: 4,
            launch_payload_json: "{}".to_string(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: mixed_intent.bg_task_id.clone(),
                task_state: Some("running".to_string()),
                status_snapshot: "running".to_string(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store
        .link_execution(&mixed_slice, &mixed_intent.bg_task_id)
        .unwrap();
    store
        .mark_dispatch_launched(&mixed_intent.intent_id)
        .unwrap();
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items SET status='cancelled'
                 WHERE campaign_id=?1 AND id!=?2 AND status NOT IN ('done','cancelled')",
                params![mixed_campaign, mixed_slice],
            )?;
            Ok(())
        })
        .unwrap();

    // Adjudication is graph-state-driven: only the fully-cancelled graph lists.
    let listed = store.list_dead_graph_dispatch_consults().unwrap();
    assert_eq!(listed, vec![(dead_campaign.to_string(), 4)]);
    assert!(!store.spec_graph_has_live_items(dead_campaign, 4).unwrap());
    assert!(store.spec_graph_has_live_items(live_campaign, 4).unwrap());
    assert!(store.spec_graph_has_live_items(mixed_campaign, 4).unwrap());

    // An all-done graph is equally dead: there is nothing left to dispatch.
    let done_campaign = "ct_done_graph_dispatch";
    prepare_spec_dispatch(&store, done_campaign);
    align_revision(done_campaign);
    let done_graph = mint_spec_graph(&store, done_campaign);
    store
        .with_conn(|connection| {
            for item_id in &done_graph.item_ids {
                connection.execute(
                    "UPDATE work_items SET status='done' WHERE id=?1",
                    params![item_id],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let listed = store.list_dead_graph_dispatch_consults().unwrap();
    assert!(listed.contains(&(dead_campaign.to_string(), 4)));
    assert!(listed.contains(&(done_campaign.to_string(), 4)));
    assert_eq!(listed.len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settle_partial_record_round_trips_and_retries() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("partial settle")).unwrap();
    let task_id = "bg_store_partial";
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_owner".into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            Some(&item.id),
            "work-run-v2:partial",
            100,
        )
        .unwrap();
    record_captured_delivery(&store, task_id, 200);
    let mut input = settle_input(item.id.clone(), "partial-store");
    input.execution_generation = None;
    input.expected_state_version = store.settlement_context(&item.id).unwrap().state_version;
    input.accepted_ref = Some("refs/alfonso/accepted/bg_store_partial".into());
    input.left_out = vec!["investigation.md".into()];
    input.merged_with_changes = vec!["shared.rs".into()];
    input.notes = Some("shared.rs hand merged; investigation intentionally omitted".into());
    input.evaluator_session_id = Some("ses_owner".into());
    let settled = store.settle_work_item(&input).unwrap();
    assert!(settled.integrated);
    assert_eq!(settled.left_out, vec!["investigation.md"]);
    assert_eq!(settled.merged_with_changes, vec!["shared.rs"]);
    assert_eq!(settled.resolved_merged_ref, input.merged_ref);
    assert_eq!(settled.accepted_ref, input.accepted_ref);
    assert_eq!(
        store.latest_settlement(&item.id).unwrap(),
        Some(settled.clone())
    );
    assert_eq!(
        store.completed_settlement(&item.id, None).unwrap(),
        Some(settled.clone())
    );
    assert_eq!(store.settle_work_item(&input).unwrap(), settled);
    let mut correction = RestampWorkItemInput {
        item_id: item.id.clone(),
        idempotency_key: "restamp-partial-omissions".into(),
        expected_state_version: store.settlement_context(&item.id).unwrap().state_version,
        new_ref: Some("c".repeat(40)),
        reason: "correct omitted files".into(),
        caller_session_id: Some("ses_owner".into()),
        left_out: Some(vec!["vectors/".into()]),
        accepted_ref: input.accepted_ref.clone(),
        ..Default::default()
    };
    let corrected = store.restamp_work_item(&correction).unwrap();
    assert_eq!(corrected.correction.left_out, correction.left_out);
    assert_eq!(store.restamp_work_item(&correction).unwrap(), corrected);
    assert_eq!(
        store.list_work_stamp_corrections(&item.id).unwrap(),
        vec![corrected.correction]
    );
    let effective = store.latest_settlement(&item.id).unwrap().unwrap();
    assert_eq!(effective.left_out, ["vectors/"]);
    assert_eq!(effective.merged_with_changes, ["shared.rs"]);
    assert_eq!(effective.operation_id, settled.operation_id);
    assert_eq!(
        store.completed_settlement(&item.id, None).unwrap(),
        Some(effective)
    );
    correction.left_out = Some(Vec::new());
    correction.idempotency_key = "restamp-clear-omissions".into();
    correction.expected_state_version = store.settlement_context(&item.id).unwrap().state_version;
    store.restamp_work_item(&correction).unwrap();
    assert!(store
        .latest_settlement(&item.id)
        .unwrap()
        .unwrap()
        .left_out
        .is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

fn claimed_settlement_fixture(
    key: &str,
) -> (
    PathBuf,
    AlfonsoCoreStore,
    SettleWorkItemInput,
    SettleWorkItemOutcome,
) {
    let (dir, store) = fresh_store();
    let item = store
        .create_item(&task("claimed settlement completion"))
        .unwrap();
    let task_id = "bg_settlement_claim_completion";
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_owner".into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            Some(&item.id),
            "work-run-v2:claim-completion",
            100,
        )
        .unwrap();
    record_captured_delivery(&store, task_id, 200);
    let context = store.settlement_context(&item.id).unwrap();
    let mut input = settle_input(item.id, key);
    input.execution_generation = context.execution_generation;
    input.expected_state_version = context.state_version;
    let recovery = serde_json::json!({"ownerPid": std::process::id()}).to_string();
    let claim = store.claim_work_settlement(&input, &recovery).unwrap();
    assert_eq!(claim.outcome, "settling");
    assert_claim_completion_recorded_no_success(&store, &input);
    (dir, store, input, claim)
}

fn assert_claim_completion_recorded_no_success(
    store: &AlfonsoCoreStore,
    input: &SettleWorkItemInput,
) {
    let context = store.settlement_context(&input.item_id).unwrap();
    assert_ne!(context.status, WorkItemStatus::Done);
    assert_eq!(context.state_version, input.expected_state_version);
    assert!(store.latest_settlement(&context.item_id).unwrap().is_none());
    assert!(store
        .completed_settlement(&context.item_id, context.execution_generation)
        .unwrap()
        .is_none());
    let task_id = context.execution_task_id.as_deref().unwrap();
    assert!(store
        .get_task(task_id)
        .unwrap()
        .unwrap()
        .finalized_at
        .is_none());
    assert!(store.get_evaluation(task_id).unwrap().is_none());
    let successes: i64 = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM work_settlement_saga WHERE item_id=?1 AND outcome='settled'",
                [&context.item_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(successes, 0);
}

fn assert_lost_claim_completion(
    store: &AlfonsoCoreStore,
    input: &SettleWorkItemInput,
    token: &str,
) {
    let error = store
        .complete_work_settlement(input, token)
        .expect_err("a completion without its exact claim must not succeed");
    assert!(
        error.to_string().contains("settlement_claim_lost:"),
        "{error}"
    );
    assert_claim_completion_recorded_no_success(store, input);
}

fn assert_matching_claim_completion(
    store: &AlfonsoCoreStore,
    input: &SettleWorkItemInput,
    token: &str,
) {
    let settled = store.complete_work_settlement(input, token).unwrap();
    assert_eq!(settled.operation_id, token);
    assert_eq!(settled.outcome, "settled");
    assert_eq!(settled.resolved_merged_ref, input.merged_ref);
    assert_eq!(settled.provenance_ref, input.provenance_ref);
    assert_eq!(
        store.latest_settlement(&input.item_id).unwrap(),
        Some(settled)
    );
    assert_eq!(
        store.get_item(&input.item_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert!(store
        .pending_work_settlement(&input.item_id)
        .unwrap()
        .is_none());
}

#[test]
fn settlement_claim_completion_accepts_matching_token_and_inputs() {
    let (dir, store, input, claim) = claimed_settlement_fixture("claim-completion-matching");
    assert_matching_claim_completion(&store, &input, &claim.operation_id);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn settlement_claim_completion_refuses_mismatched_token() {
    let (dir, store, input, claim) = claimed_settlement_fixture("claim-completion-mismatch");
    let pending = store.pending_work_settlement(&input.item_id).unwrap();
    assert_lost_claim_completion(&store, &input, &format!("{}-wrong", claim.operation_id));
    assert_eq!(
        store.pending_work_settlement(&input.item_id).unwrap(),
        pending
    );
    assert_matching_claim_completion(&store, &input, &claim.operation_id);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn settlement_claim_completion_refuses_recovered_claim() {
    let (dir, store, input, claim) = claimed_settlement_fixture("claim-completion-recovered");
    assert!(store
        .fail_work_settlement(&claim.operation_id, "owner exited before completion")
        .unwrap());
    assert!(store
        .pending_work_settlement(&input.item_id)
        .unwrap()
        .is_none());
    assert_lost_claim_completion(&store, &input, &claim.operation_id);
    let archived: String = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT outcome FROM work_settlement_saga WHERE operation_id=?1",
                [&claim.operation_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(archived, "git_effect_incomplete");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn settlement_claim_completion_refuses_deleted_claim() {
    let (dir, store, input, claim) = claimed_settlement_fixture("claim-completion-deleted");
    let deleted = store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM work_settlement_saga WHERE operation_id=?1 AND outcome='settling'",
                [&claim.operation_id],
            )
        })
        .unwrap();
    assert_eq!(deleted, 1);
    assert_lost_claim_completion(&store, &input, &claim.operation_id);
    assert!(store
        .pending_work_settlement(&input.item_id)
        .unwrap()
        .is_none());
    let _ = std::fs::remove_dir_all(dir);
}

fn assert_changed_claim_refs_are_refused(merged: bool) {
    let (dir, store, input, claim) = claimed_settlement_fixture("claim-completion-refs");
    let pending = store.pending_work_settlement(&input.item_id).unwrap();
    let mut changed = input.clone();
    if merged {
        changed.merged_ref = "c".repeat(40);
    } else {
        changed.provenance_ref = "d".repeat(40);
    }
    assert_lost_claim_completion(&store, &changed, &claim.operation_id);
    assert_eq!(
        store.pending_work_settlement(&input.item_id).unwrap(),
        pending
    );
    assert_matching_claim_completion(&store, &input, &claim.operation_id);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn settlement_claim_completion_refuses_changed_merged_ref() {
    assert_changed_claim_refs_are_refused(true);
}

#[test]
fn settlement_claim_completion_refuses_changed_provenance_ref() {
    assert_changed_claim_refs_are_refused(false);
}

#[test]
fn pinned_model_settlement_marks_the_quality_outcome_without_marking_routed_work() {
    for pinned in [false, true] {
        let (dir, store) = fresh_store();
        let item = store.create_item(&task("pin settle")).unwrap();
        let task_id = "bg_pin_settle";
        store
            .record_task_with_operator_launch(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    parent_session_id: Some("ses_owner".into()),
                    parent_directory: Some("/scope/project".into()),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    routing_json: Some(
                        if pinned {
                            r#"{"modelPin":"openai/gpt-5.5:high"}"#
                        } else {
                            r#"{"routeKey":"openai/gpt-5.5"}"#
                        }
                        .into(),
                    ),
                    ..Default::default()
                },
                Some(&item.id),
                "work-run:pin-settle",
                100,
            )
            .unwrap();
        record_captured_delivery(&store, task_id, 200);
        let mut input = settle_input(item.id.clone(), "pin-store");
        input.execution_generation = None;
        input.expected_state_version = store.settlement_context(&item.id).unwrap().state_version;
        store.settle_work_item(&input).unwrap();
        let signals: Option<String> = store
            .with_conn(|connection| {
                connection.query_row(
                    "SELECT signals_json FROM manager_task_evaluation WHERE background_task_id=?1",
                    [task_id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        if pinned {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(signals.as_deref().unwrap()).unwrap()
                    ["modelPinnedByHead"],
                true
            );
        } else {
            assert!(
                signals.is_none(),
                "unpinned outcomes retain their prior bytes"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn settling_a_worker_removes_its_session_scope_in_the_settlement_commit() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("scope settle")).unwrap();
    let task_id = "bg_scope_settle";
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_owner".into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            Some(&item.id),
            "work-run-v2:scope-settle",
            100,
        )
        .unwrap();
    let live = store.session_scope_for_task(task_id).unwrap().unwrap();
    assert_eq!(
        live.removed_at, None,
        "a launched worker holds a live scope"
    );
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE manager_task SET task_state='completed',status_snapshot='completed'
                 WHERE background_task_id=?1",
                params![task_id],
            )?;
            Ok(())
        })
        .unwrap();
    record_captured_delivery(&store, task_id, 200);
    let mut settle = settle_input(item.id.clone(), "settle-scope");
    settle.execution_generation = None;
    settle.expected_state_version = store.settlement_context(&item.id).unwrap().state_version;
    store.settle_work_item(&settle).unwrap();
    let settled = store.session_scope_for_task(task_id).unwrap().unwrap();
    assert!(
        settled.removed_at.is_some(),
        "settling removes the worker's scope"
    );
    assert_eq!(settled.scope_epoch, live.scope_epoch);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settling_relaunch_supersedes_prior_error_atomically_and_stays_in_scope() {
    let (dir, store) = fresh_store();
    let (old_item, new_item, old_task, new_task) =
        create_relaunch_pair(&store, "atomic", "ses_owner", "work-run-v2:atomic");

    let foreign_item = store.create_item(&task("foreign corpse")).unwrap();
    let foreign_task = "bg_atomic_foreign";
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: foreign_task.into(),
                parent_session_id: Some("ses_other_scope".into()),
                parent_directory: Some("/scope/other".into()),
                task_state: Some("error".into()),
                status_snapshot: "error".into(),
                ..Default::default()
            },
            Some(&foreign_item.id),
            "work-run-v2:atomic",
            100,
        )
        .unwrap();

    let mut settle = settle_input(new_item.clone(), "settle-atomic-relaunch");
    settle.execution_generation = None;
    let outcome = store.settle_work_item(&settle).unwrap();
    assert!(outcome.affected_item_ids.contains(&old_item));
    let old = store.get_item(&old_item).unwrap().unwrap();
    assert_eq!(old.status, WorkItemStatus::Cancelled);
    assert_eq!(
        old.cancellation_reason.as_deref(),
        Some(format!("superseded by relaunch settlement {new_item}").as_str())
    );
    assert_eq!(
        store
            .with_conn(|connection| connection.query_row(
                "SELECT terminal_state FROM work_item_executions
                 WHERE background_task_id=?1",
                params![old_task],
                |row| row.get::<_, String>(0),
            ))
            .unwrap(),
        "superseded_by_relaunch"
    );
    assert_eq!(
        store.get_item(&foreign_item.id).unwrap().unwrap().status,
        WorkItemStatus::Open,
        "a matching launch key in another caller scope is unrelated"
    );
    assert!(store
        .get_task(&new_task)
        .unwrap()
        .unwrap()
        .finalized_at
        .is_some());

    let (rollback_old, rollback_new, rollback_old_task, rollback_new_task) =
        create_relaunch_pair(&store, "rollback", "ses_owner", "work-run-v2:rollback");
    store
        .with_conn(|connection| {
            connection.execute_batch(&format!(
                "CREATE TRIGGER inject_relaunch_settle_failure
                 BEFORE UPDATE OF status ON work_items
                 WHEN NEW.id='{}' AND NEW.status='done'
                 BEGIN SELECT RAISE(ABORT,'injected settle failure'); END;",
                rollback_new.replace('\'', "''")
            ))
        })
        .unwrap();
    let mut rollback_settle = settle_input(rollback_new.clone(), "settle-rollback-relaunch");
    rollback_settle.execution_generation = None;
    let failed = store.settle_work_item(&rollback_settle);
    assert!(failed.is_err());
    assert_eq!(
        store.get_item(&rollback_old).unwrap().unwrap().status,
        WorkItemStatus::Open,
        "supersession must roll back with the failed settle"
    );
    assert_eq!(
        store
            .with_conn(|connection| connection.query_row(
                "SELECT terminal_state FROM work_item_executions
                 WHERE background_task_id=?1",
                params![rollback_old_task],
                |row| row.get::<_, Option<String>>(0),
            ))
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .get_task(&rollback_new_task)
            .unwrap()
            .unwrap()
            .finalized_at,
        None,
        "manager finalization must share the rollback boundary"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn error_execution_settlement_records_reviewed_delivery_provenance() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_error_settle_saga";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let verifier = format!("wi:{campaign_id}:4:s1v");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("error".into()),
                status_snapshot: "error".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(&slice, &intent.bg_task_id).unwrap();
    let dead_sibling = "bg_provider_outage_dead_sibling";
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: dead_sibling.into(),
                task_state: Some("error".into()),
                status_snapshot: "error".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(&slice, dead_sibling).unwrap();
    assert!(store
        .list_unsettled_work_executions(None, None)
        .unwrap()
        .iter()
        .any(|execution| execution.background_task_id == dead_sibling));
    let provenance_ref = "b".repeat(40);
    // The newer failed sibling is now the latest attempt. Capture the
    // reviewed original delivery so selection can distinguish it from the
    // sibling's empty provider failure without relying on dispatch priority.
    store.record_terminal_delivery_result(
        &intent.bg_task_id,
        &format!("<alfonso_background_result>{}</alfonso_background_result>", serde_json::json!({
            "status": "completed", "commit_sha": provenance_ref, "changed_files": ["reviewed.txt"]
        })),
        "test-delivery",
        now_ms(),
    ).unwrap();
    let outcome = store
        .settle_work_item(&SettleWorkItemInput {
            scorer_agent_id: None,
            item_id: slice.clone(),
            execution_generation: Some(1),
            idempotency_key: "settle-error-delivery".into(),
            expected_state_version: store.settlement_context(&slice).unwrap().state_version,
            merged_ref: "a".repeat(40),
            provenance_ref: provenance_ref.clone(),
            git_receipt: None,
            outside_graph: false,
            replaced_by: None,
            integrated: true,
            accepted_ref: None,
            left_out: Vec::new(),
            merged_with_changes: Vec::new(),
            candidate_identity:
                prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                    "repo".into(),
                    "base".into(),
                    "base-tree".into(),
                    "campaign-base".into(),
                    "campaign-tree".into(),
                    1,
                    "merged".into(),
                    "merged-tree".into(),
                    "prompt".into(),
                    "criteria".into(),
                    "fence".into(),
                )
                .unwrap(),
            work_quality: Some(91),
            unscored: false,
            notes: Some("reviewed merged error delivery".into()),
            evaluator_session_id: None,
            attested_without_declaration: false,
        })
        .unwrap();
    assert_eq!(outcome.outcome, "settled");
    let stamped_provenance: Option<String> = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT provenance_ref FROM work_items WHERE id=?1",
                params![verifier],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(stamped_provenance.as_deref(), Some(provenance_ref.as_str()));
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    assert!(
        store
            .list_unsettled_work_executions(None, None)
            .unwrap()
            .iter()
            .all(|execution| execution.work_item_id != slice),
        "settlement must not leave a dead sibling generation reviewable"
    );
    let sibling_terminal_state: Option<String> = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT terminal_state FROM work_item_executions
                 WHERE work_item_id=?1 AND background_task_id=?2",
                params![slice, dead_sibling],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        sibling_terminal_state.as_deref(),
        Some("superseded_by_settlement")
    );
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    assert!(task.finalized_at.is_some());
    assert_eq!(
        store
            .get_evaluation(&intent.bg_task_id)
            .unwrap()
            .unwrap()
            .work_quality,
        Some(91)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn captured_delivery_settlement_terminalizes_a_stale_nonterminal_execution_atomically() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_captured_delivery_settlement";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    let stale_at = now_ms() - CAPTURED_DELIVERY_STALE_AFTER_MS - 1;
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                parent_session_id: Some("head".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            stale_at,
        )
        .unwrap();
    store.link_execution(&slice, &intent.bg_task_id).unwrap();
    record_captured_delivery(&store, &intent.bg_task_id, stale_at);
    assert!(store
        .record_task_pause(&intent.bg_task_id, "head", "review", None, stale_at + 1)
        .unwrap());
    let discover_intent = record_discover_orphan_intent(&store, &intent.bg_task_id);

    let mut request = settle_input(slice.clone(), "settle-stale-captured-delivery");
    request.expected_state_version = store.settlement_context(&slice).unwrap().state_version;
    let outcome = store.settle_work_item(&request).unwrap();
    assert_eq!(outcome.outcome, "settled");
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert_eq!(task.status_snapshot, "completed");
    assert_eq!(
        task.terminal_reason.as_deref(),
        Some("settled_from_captured_delivery")
    );
    assert!(task.finalized_at.is_some());
    assert!(!store.is_task_paused(&intent.bg_task_id).unwrap());
    assert_eq!(
        store
            .get_task_pause(&intent.bg_task_id)
            .unwrap()
            .unwrap()
            .resumed_at,
        task.finalized_at
    );
    assert_eq!(
        store.task_pause_events(&intent.bg_task_id).unwrap()[1]["kind"],
        "settled"
    );
    let swept = store.get_intent(&discover_intent).unwrap().unwrap();
    assert_eq!(swept.status, EffectStatus::Superseded);
    assert_eq!(
        swept.terminal_reason.as_deref(),
        Some("task_terminal:completed"),
        "the work-settlement terminal CAS must sweep its dead task effects"
    );
    let (intent_state, execution_terminal_state): (String, Option<String>) = store
        .with_conn(|connection| {
            Ok((
                connection.query_row(
                    "SELECT state FROM work_dispatch_intent WHERE bg_task_id=?1",
                    params![intent.bg_task_id],
                    |row| row.get(0),
                )?,
                connection.query_row(
                    "SELECT terminal_state FROM work_item_executions
                     WHERE work_item_id=?1 AND background_task_id=?2",
                    params![slice, intent.bg_task_id],
                    |row| row.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(intent_state, "settled");
    assert_eq!(execution_terminal_state.as_deref(), Some("settled"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reconciliation_selects_a_stranded_delivery_without_terminalizing() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_reconcile_captured_delivery";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(&slice, &intent.bg_task_id).unwrap();
    record_captured_delivery(&store, &intent.bg_task_id, now_ms());
    let discover_intent = record_discover_orphan_intent(&store, &intent.bg_task_id);

    assert_eq!(
        store.reconcile_stranded_work_executions(1).unwrap().len(),
        1
    );
    let task = store.get_task(&intent.bg_task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert_eq!(task.status_snapshot, "running");
    assert_eq!(task.terminal_reason, None);
    let unswept = store.get_intent(&discover_intent).unwrap().unwrap();
    assert_ne!(unswept.status, EffectStatus::Superseded);
    assert!(store
        .reconcile_stranded_work_executions(1)
        .unwrap()
        .is_empty());
    assert!(store.reconcile_stranded_work_executions(1).unwrap()[0].2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn superseded_dispatch_delivery_review_respects_run_rearm_and_disposition_fences() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_superseded_delivery_review";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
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
            100,
        )
        .unwrap();
    store.link_execution(&slice, &intent.bg_task_id).unwrap();
    store.with_conn(|c| {
        c.execute("UPDATE work_dispatch_intent SET superseded_at=200,state='failed',failure_reason='provider_refused' WHERE intent_id=?1", [&intent.intent_id])?;
        c.execute("UPDATE manager_task SET started_at=100,finalized_at=600000000 WHERE background_task_id=?1", [&intent.bg_task_id])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store.review_execution(&slice, None).unwrap(),
        None,
        "a refused launch alone is not delivery"
    );
    record_captured_delivery(&store, &intent.bg_task_id, 101);
    assert_eq!(
        store.review_execution(&slice, None).unwrap().as_deref(),
        Some(intent.bg_task_id.as_str())
    );
    assert_eq!(
        store
            .review_execution(&slice, Some(&intent.bg_task_id))
            .unwrap()
            .as_deref(),
        Some(intent.bg_task_id.as_str())
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET started_at=102 WHERE background_task_id=?1",
                [&intent.bg_task_id],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.review_execution(&slice, None).unwrap(),
        None,
        "a declaration cannot cross a follow-up run"
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET started_at=100 WHERE background_task_id=?1",
                [&intent.bg_task_id],
            )?;
            c.execute("UPDATE work_items SET rearm_at=102 WHERE id=?1", [&slice])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.review_execution(&slice, None).unwrap(),
        None,
        "a rejected prior era must stay retired"
    );
    store.with_conn(|c| {
        c.execute("UPDATE work_items SET rearm_at=NULL WHERE id=?1", [&slice])?;
        c.execute("UPDATE work_item_executions SET terminal_state='superseded_by_relaunch' WHERE background_task_id=?1", [&intent.bg_task_id])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store.review_execution(&slice, None).unwrap(),
        None,
        "delivery cannot undo owner disposition"
    );
    store.with_conn(|c| {
        c.execute("UPDATE work_item_executions SET terminal_state=NULL,adoption_state='superseded_by_adoption' WHERE background_task_id=?1", [&intent.bg_task_id])?;
        Ok(())
    }).unwrap();
    assert_eq!(store.review_execution(&slice, None).unwrap(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn review_follow_up_old_result_must_not_terminalize_new_run() {
    let (_dir, store) = fresh_store();
    let item = store.create_item(&task("follow-up record scope")).unwrap();
    let id = "bg_review_follow_up";
    let old = now_ms() - 4 * CAPTURED_DELIVERY_STALE_AFTER_MS;
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            old,
        )
        .unwrap();
    store.link_execution(&item.id, id).unwrap();
    record_captured_delivery(&store, id, old + 1);
    let row = store.get_task(id).unwrap().unwrap();
    store
        .set_task_session(id, "ses_review", row.row_version, old + 2)
        .unwrap();
    let row = store.get_task(id).unwrap().unwrap();
    let prompt = prefrontal_core::manager::task_record::FinalizationIntentSpec {
        effect_id: "review-follow-up".into(),
        effect_type: "prompt_session".into(),
        target_session: Some("ses_review".into()),
        owner_provider: "prov".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        next_reconcile_at: old + 100,
        reconcile_deadline: None,
    };
    assert!(matches!(
        store
            .claim_follow_up(id, row.row_version, &prompt, old + 100)
            .unwrap(),
        prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
    ));
    assert!(
        store.get_result(id).unwrap().unwrap().snapshotted_at
            < store.get_task(id).unwrap().unwrap().started_at.unwrap()
    );
    assert!(store
        .reconcile_stranded_work_executions(10)
        .unwrap()
        .is_empty());
    assert_eq!(
        store.get_task(id).unwrap().unwrap().task_state.as_deref(),
        Some("running"),
        "old delivery must not complete the follow-up"
    );
}

#[test]
fn review_plain_progress_is_not_completed_delivery() {
    let (_dir, store) = fresh_store();
    let item = store
        .create_item(&task("progress is not delivery"))
        .unwrap();
    let id = "bg_review_progress";
    let old = now_ms() - 2 * CAPTURED_DELIVERY_STALE_AFTER_MS;
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            old,
        )
        .unwrap();
    store.link_execution(&item.id, id).unwrap();
    store.with_conn(|c| c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id) VALUES (?1,1,'I am still implementing; tests have not run',?2,'ses_review')", params![id,old])).unwrap();
    assert!(store
        .reconcile_stranded_work_executions(10)
        .unwrap()
        .is_empty());
    assert_ne!(
        store.get_task(id).unwrap().unwrap().task_state.as_deref(),
        Some("completed"),
        "progress text cannot establish completed delivery"
    );
}

#[test]
fn review_backfill_must_select_prior_run_declaration() {
    let (_dir, store) = fresh_store();
    let item = store
        .create_item(&task("stale declaration backfill"))
        .unwrap();
    let id = "bg_review_backfill";
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            100,
        )
        .unwrap();
    store.link_execution(&item.id, id).unwrap();
    store.record_terminal_delivery_result(id, "<alfonso_background_result>{\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\"}</alfonso_background_result>", "ses_review", 101).unwrap();
    let task = store.get_task(id).unwrap().unwrap();
    assert!(matches!(
        store
            .update_task_state(
                id,
                &prefrontal_core::manager::TaskStateUpdate {
                    started_at: Some(200),
                    completed_at: Some(300),
                    ..Default::default()
                },
                task.row_version,
                300
            )
            .unwrap(),
        prefrontal_core::manager::TaskCasOutcome::Applied { .. }
    ));
    assert!(
        store
            .list_completed_work_missing_delivery_at(10, 300)
            .unwrap()
            .iter()
            .any(|r| r.background_task_id == id),
        "the current run still has no delivery"
    );
}

/// Every status writer advances `state_version`, so a settlement token read before
/// a cancellation is stale afterwards. Cancellation previously touched only
/// `updated_at`, and a caller holding the pre-cancel counter passed the freshness
/// fence and could settle a cancelled item to done on its observed delivery.
#[test]
fn stale_settlement_token_cannot_overwrite_cancellation() {
    let (_dir, store) = fresh_store();
    let item = store
        .create_item(&task("cancelled with a stale settlement token"))
        .unwrap();
    let id = "bg_stale_token_cancel";
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                parent_directory: Some("/tmp/stale-token-repo".into()),
                ..Default::default()
            },
            100,
        )
        .unwrap();
    store.link_execution(&item.id, id).unwrap();
    store
        .record_terminal_delivery_result(
            id,
            "<alfonso_background_result>{\"status\":\"completed\",\"changed_files\":[\"src/lib.rs\"],\"commit_sha\":\"0123456789abcdef0123456789abcdef01234567\",\"delivery_observed\":true,\"artifacts\":{\"repo_path\":\"/tmp/stale-token-repo\"}}</alfonso_background_result>",
            "ses_current_run",
            101,
        )
        .unwrap();
    let before = store.settlement_context(&item.id).unwrap();
    let mut request = settle_input(item.id.clone(), "settle-with-stale-token");
    request.expected_state_version = before.state_version;
    request.execution_generation = before.execution_generation;

    store
        .set_status(&item.id, WorkItemStatus::Cancelled)
        .unwrap();
    let after_cancel = store.settlement_context(&item.id).unwrap();
    assert!(
        after_cancel.state_version > before.state_version,
        "cancellation must advance the settlement counter"
    );

    let error = store
        .settle_work_item(&request)
        .expect_err("a pre-cancellation token must not settle the cancelled item");
    assert!(
        error.to_string().contains("state version conflict"),
        "{error}"
    );
    assert_eq!(
        store.get_item(&item.id).unwrap().unwrap().status,
        WorkItemStatus::Cancelled,
        "stale settlement overwrote the cancellation"
    );
}

#[test]
fn cancelled_settlement_uses_only_current_run_cleanup_tip_beyond_base() {
    for case in ["committed", "no-commit", "prior-run"] {
        let (_dir, store) = fresh_store();
        let item = store.create_item(&task(case)).unwrap();
        let base = "c".repeat(40);
        let tip = if case == "no-commit" {
            base.clone()
        } else {
            "b".repeat(40)
        };
        let record = serde_json::json!({
            "path": "/tmp/cleanup-tip-worktree",
            "repoRoot": "/tmp/cleanup-tip-repo",
            "branch": "alfonso/task/bg_cleanup_tip_store",
            "baseSha": base,
            "tipSha": tip,
            "tipRunStartedAt": if case == "prior-run" { 50 } else { 100 },
            "tipRecordedAt": 101,
        });
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_cleanup_tip_store".into(),
                    task_state: Some("cancelled".into()),
                    status_snapshot: "cancelled".into(),
                    worktree_json: Some(record.to_string()),
                    ..Default::default()
                },
                100,
            )
            .unwrap();
        store
            .link_execution(&item.id, "bg_cleanup_tip_store")
            .unwrap();
        store
            .set_status(&item.id, WorkItemStatus::Cancelled)
            .unwrap();
        let context = store.settlement_context(&item.id).unwrap();
        let mut request = settle_input(item.id.clone(), case);
        request.expected_state_version = context.state_version;
        request.execution_generation = context.execution_generation;
        let result = store.settle_work_item(&request);
        if case == "committed" {
            assert_eq!(result.unwrap().outcome, "settled");
            assert_eq!(
                store.get_item(&item.id).unwrap().unwrap().status,
                WorkItemStatus::Done
            );
        } else {
            let error = result
                .expect_err("base-only or prior-run cleanup cannot authorize cancelled settlement");
            assert!(
                error.to_string().contains("no captured delivery"),
                "{case}: {error}"
            );
            assert_eq!(
                store.get_item(&item.id).unwrap().unwrap().status,
                WorkItemStatus::Cancelled
            );
        }
    }
}

/// The store-level settle gate must scope its declaration fallback to the
/// current run. The module gate above it already refuses, so this pins the
/// store's own read: a cancelled follow-up run with only the prior run's
/// observed delivery on file has no captured delivery of its own.
#[test]
fn cancelled_follow_up_settlement_ignores_prior_run_declaration_in_store_gate() {
    let (_dir, store) = fresh_store();
    let item = store
        .create_item(&task("cancelled follow-up with prior declaration"))
        .unwrap();
    let id = "bg_cancelled_follow_up_store_gate";
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                parent_directory: Some("/tmp/cancelled-follow-up-repo".into()),
                ..Default::default()
            },
            100,
        )
        .unwrap();
    store.link_execution(&item.id, id).unwrap();
    store
        .record_terminal_delivery_result(
            id,
            "<alfonso_background_result>{\"status\":\"completed\",\"changed_files\":[\"src/lib.rs\"],\"commit_sha\":\"0123456789abcdef0123456789abcdef01234567\",\"delivery_observed\":true,\"artifacts\":{\"repo_path\":\"/tmp/cancelled-follow-up-repo\"}}</alfonso_background_result>",
            "ses_prior_run",
            101,
        )
        .unwrap();
    // The follow-up run starts after that declaration and is cancelled before
    // it declares anything.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET started_at=200,task_state='cancelled',status_snapshot='cancelled' WHERE background_task_id=?1",
                params![id],
            )
        })
        .unwrap();
    store
        .set_status(&item.id, WorkItemStatus::Cancelled)
        .unwrap();
    let state_version = store
        .with_conn(|c| {
            c.query_row(
                "SELECT updated_at FROM work_items WHERE id=?1",
                params![item.id],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    let error = store
        .settle_work_item(&SettleWorkItemInput {
            scorer_agent_id: None,
            item_id: item.id.clone(),
            execution_generation: None,
            idempotency_key: "settle-cancelled-follow-up-store-gate".into(),
            expected_state_version: state_version,
            merged_ref: "a".repeat(40),
            provenance_ref: "b".repeat(40),
            git_receipt: None,
            outside_graph: false,
            replaced_by: None,
            integrated: true,
            accepted_ref: None,
            left_out: Vec::new(),
            merged_with_changes: Vec::new(),
            candidate_identity:
                prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                    "repo".into(),
                    "base".into(),
                    "base-tree".into(),
                    "campaign-base".into(),
                    "campaign-tree".into(),
                    1,
                    "merged".into(),
                    "merged-tree".into(),
                    "prompt".into(),
                    "criteria".into(),
                    "fence".into(),
                )
                .unwrap(),
            work_quality: Some(90),
            unscored: false,
            notes: None,
            evaluator_session_id: None,
            attested_without_declaration: false,
        })
        .expect_err(
            "the prior run's declaration must not stand in for the cancelled run's delivery",
        );
    assert!(
        error.to_string().contains("no captured delivery"),
        "{error}"
    );
}

#[test]
fn reconciliation_never_touches_a_recent_running_execution() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("recent running delivery")).unwrap();
    let task_id = "bg_recent_running_delivery";
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(&item.id, task_id).unwrap();
    record_captured_delivery(&store, task_id, now_ms());

    assert!(store
        .reconcile_stranded_work_executions(1)
        .unwrap()
        .is_empty());
    let task = store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(task.status_snapshot, "running");
    assert_eq!(task.terminal_reason, None);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A rearmed campaign slice restarts at ordinal 1, so its first attempt shares
/// `(item, generation)` with the rejected predecessor. The delivery-snapshot
/// fallback must not read that shared key as proof that the later attempt
/// delivered and settle a still-working worker. Evidence must post-date the
/// attempt it is offered for.
#[test]
fn a_prior_era_snapshot_does_not_prove_the_rearmed_attempt_delivered() {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("rearmed slice settling")).unwrap();
    let now = now_ms();
    let task_id = "bg_rearmed_settlement";
    // The new attempt: quiet past the stale horizon, no result of its own.
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_rearmed".into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now - 2 * CAPTURED_DELIVERY_STALE_AFTER_MS,
        )
        .unwrap();
    store.link_execution(&item.id, task_id).unwrap();
    // The pre-rearm attempt's frozen delivery, under the reused key.
    store
        .insert_delivery_snapshot(&crate::delivery_snapshot::NewDeliverySnapshot {
            work_item_id: item.id.clone(),
            execution_generation: 1,
            base_sha: "b".repeat(40),
            head_sha: "c".repeat(40),
            changed_paths_json: "[]".into(),
            gate_entries_json: "[]".into(),
            skip_reasons_json: "[]".into(),
            hydration_manifest_json: None,
            internal_docs_json: "[]".into(),
            file_fence_json: "[]".into(),
            acceptance_criteria_text: String::new(),
            symbol_outline_json: None,
            policy_digest: "d".repeat(16),
            built_at_ms: now - 4 * CAPTURED_DELIVERY_STALE_AFTER_MS,
        })
        .unwrap();

    let mut settle = settle_input(item.id.clone(), "settle-prior-era-snapshot");
    settle.execution_generation = None;
    let refused = store.settle_work_item(&settle);
    assert!(
        refused.is_err(),
        "a pre-rearm snapshot must not prove this attempt delivered"
    );
    let after = store.get_task(task_id).unwrap().unwrap();
    assert_eq!(after.task_state.as_deref(), Some("running"));
    assert_eq!(after.terminal_reason, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reconciliation_ignores_a_delivery_snapshot_older_than_the_execution() {
    let (dir, store) = fresh_store();
    let item = store
        .create_item(&task("rearmed slice with a prior-era snapshot"))
        .unwrap();
    let task_id = "bg_rearmed_with_prior_era_snapshot";
    let now = now_ms();
    // Quiet since launch, well past the stale horizon.
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now - 2 * CAPTURED_DELIVERY_STALE_AFTER_MS,
        )
        .unwrap();
    store.link_execution(&item.id, task_id).unwrap();
    // The rejected predecessor's snapshot: same item, same generation, built
    // before this execution existed.
    store
        .insert_delivery_snapshot(&crate::delivery_snapshot::NewDeliverySnapshot {
            work_item_id: item.id.clone(),
            execution_generation: 1,
            base_sha: "b".repeat(40),
            head_sha: "c".repeat(40),
            changed_paths_json: "[]".into(),
            gate_entries_json: "[]".into(),
            skip_reasons_json: "[]".into(),
            hydration_manifest_json: None,
            internal_docs_json: "[]".into(),
            file_fence_json: "[]".into(),
            acceptance_criteria_text: String::new(),
            symbol_outline_json: None,
            policy_digest: "d".repeat(16),
            built_at_ms: now - 4 * CAPTURED_DELIVERY_STALE_AFTER_MS,
        })
        .unwrap();

    assert!(store
        .reconcile_stranded_work_executions(1)
        .unwrap()
        .is_empty());
    let task = store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(task.terminal_reason, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reconciliation_sweep_respects_its_batch_limit() {
    let (dir, store) = fresh_store();
    for suffix in ["one", "two"] {
        let item = store
            .create_item(&task(&format!("bounded stranded {suffix}")))
            .unwrap();
        let task_id = format!("bg_bounded_stranded_{suffix}");
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.clone(),
                    task_state: Some("completed".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        store.link_execution(&item.id, &task_id).unwrap();
        record_captured_delivery(&store, &task_id, now_ms());
    }

    assert_eq!(
        store.reconcile_stranded_work_executions(1).unwrap().len(),
        1
    );
    let completed_after_first: i64 = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*) FROM manager_task
                 WHERE background_task_id LIKE 'bg_bounded_stranded_%'
                   AND task_state='completed' AND status_snapshot='completed'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(completed_after_first, 0);
    assert_eq!(
        store.reconcile_stranded_work_executions(1).unwrap().len(),
        1
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mutation_proof_running_execution_settlement_refuses() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_running_settle_saga";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.link_execution(&slice, &intent.bg_task_id).unwrap();
    record_captured_delivery(&store, &intent.bg_task_id, now_ms());
    let error = store
        .settle_work_item(&SettleWorkItemInput {
            scorer_agent_id: None,
            item_id: slice.clone(),
            execution_generation: Some(1),
            idempotency_key: "settle-running-delivery".into(),
            expected_state_version: store.settlement_context(&slice).unwrap().state_version,
            merged_ref: "a".repeat(40),
            provenance_ref: "b".repeat(40),
            git_receipt: None,
            outside_graph: false,
            replaced_by: None,
            integrated: true,
            accepted_ref: None,
            left_out: Vec::new(),
            merged_with_changes: Vec::new(),
            candidate_identity:
                prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                    "repo".into(),
                    "base".into(),
                    "base-tree".into(),
                    "campaign-base".into(),
                    "campaign-tree".into(),
                    1,
                    "merged".into(),
                    "merged-tree".into(),
                    "prompt".into(),
                    "criteria".into(),
                    "fence".into(),
                )
                .unwrap(),
            work_quality: Some(91),
            unscored: false,
            notes: None,
            evaluator_session_id: None,
            attested_without_declaration: false,
        })
        .unwrap_err();
    // The refusal names the execution's state and what resolves it, and does
    // not arrive dressed as a storage-backend failure.
    assert!(
        error.0.starts_with(&format!(
            "settle_execution_not_finished: execution {} is running; its delivery declaration was captured",
            intent.bg_task_id
        )),
        "unexpected settlement refusal: {}",
        error.0
    );
    assert!(
        !error.0.contains("Invalid parameter name") && !error.0.contains("storage backend"),
        "{}",
        error.0
    );
    assert_eq!(
        store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::InProgress
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A standalone item whose worker is still marked running and has no captured
/// delivery, as when the worker's declaration was lost on its way to core. It
/// carries the parent asks core files when a worker goes idle without
/// declaring after repeated finalization reminders (request ids starting
/// "contract-stall-"), one answered and one not, plus an unrelated question.
fn undeclared_running_execution(store: &AlfonsoCoreStore, task_id: &str) -> String {
    let item = store.create_item(&task("undeclared delivery")).unwrap();
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_owner".into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            Some(&item.id),
            &format!("work-run-v2:{task_id}"),
            100,
        )
        .unwrap();
    store
        .with_conn(|connection| {
            for (request_id, answered_at, blocking) in [
                (format!("contract-stall-{task_id}-r100-n200"), None, 1),
                (format!("contract-stall-{task_id}-r100-n100"), Some(150_i64), 1),
                (format!("question-{task_id}"), None, 0),
            ] {
                connection.execute(
                    "INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,blocking,asked_at,answered_at)
                     VALUES (?1,'parent_session',?2,?3,'ses_owner','Should the worker continue?',?5,120,?4)",
                    params![request_id, format!("ses_{task_id}"), task_id, answered_at, blocking],
                )?;
            }
            Ok(())
        })
        .unwrap();
    item.id
}

fn owner_attested_input(store: &AlfonsoCoreStore, item_id: &str, key: &str) -> SettleWorkItemInput {
    let mut input = settle_input(item_id.to_string(), key);
    input.execution_generation = None;
    input.expected_state_version = store.settlement_context(item_id).unwrap().state_version;
    input.notes = Some("reviewed and merged the worker's commits; its declaration was lost".into());
    input.attested_without_declaration = true;
    input
}

#[test]
fn owner_attested_settle_ends_an_undeclared_execution_and_withdraws_its_stall_asks() {
    let (dir, store) = fresh_store();
    let task_id = "bg_owner_attested_store";
    let item_id = undeclared_running_execution(&store, task_id);
    let settled = store
        .settle_work_item(&owner_attested_input(
            &store,
            &item_id,
            "owner-attested-store",
        ))
        .unwrap();
    assert!(settled.owner_attested);
    assert_eq!(settled.outcome, "settled");
    assert_eq!(
        store.get_item(&item_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    let task = store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert_eq!(task.status_snapshot, "completed");
    assert!(task.finalized_at.is_some());
    let terminal_reason: Option<String> = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT terminal_reason FROM manager_task WHERE background_task_id=?1",
                params![task_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        terminal_reason.as_deref(),
        Some("owner_attested_no_declaration")
    );
    assert!(store
        .list_completed_work_missing_delivery_at(32, now_ms())
        .unwrap()
        .iter()
        .any(|candidate| candidate.background_task_id == task_id));
    let canceled = |request_id: String| -> bool {
        store
            .with_conn(|connection| {
                connection.query_row(
                    "SELECT canceled_at IS NOT NULL FROM ask_requests WHERE request_id=?1",
                    params![request_id],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    // Both open stall asks, answered or not, are withdrawn; the worker's
    // unrelated question is left for its own lifecycle.
    assert!(canceled(format!("contract-stall-{task_id}-r100-n200")));
    assert!(canceled(format!("contract-stall-{task_id}-r100-n100")));
    assert!(!canceled(format!("question-{task_id}")));
    // The saga row keeps the attestation for a replayed settle.
    assert!(
        store
            .latest_settlement(&item_id)
            .unwrap()
            .unwrap()
            .owner_attested
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn undeclared_running_execution_refuses_settle_by_name_without_an_attestation() {
    let (dir, store) = fresh_store();
    let task_id = "bg_undeclared_store_refusal";
    let item_id = undeclared_running_execution(&store, task_id);
    let mut plain = owner_attested_input(&store, &item_id, "undeclared-plain");
    plain.attested_without_declaration = false;
    let error = store.settle_work_item(&plain).unwrap_err();
    assert!(
        error.0.starts_with(&format!(
            "settle_execution_not_finished: execution {task_id} is running and recorded no delivery declaration"
        )),
        "{}",
        error.0
    );
    assert!(error.0.contains("work(action=\"cancel\")"), "{}", error.0);
    assert!(!error.0.contains("Invalid parameter name"), "{}", error.0);
    let mut unnoted = owner_attested_input(&store, &item_id, "undeclared-unnoted");
    unnoted.notes = Some("  ".into());
    let error = store.settle_work_item(&unnoted).unwrap_err();
    assert!(
        error.0.starts_with(&format!(
            "owner_attestation_incomplete: execution {task_id} is running and recorded no delivery declaration"
        )),
        "{}",
        error.0
    );
    let task = store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_ne!(
        store.get_item(&item_id).unwrap().unwrap().status,
        WorkItemStatus::Done
    );
    let open_stall_asks: i64 = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*) FROM ask_requests WHERE task_id=?1 AND request_id LIKE 'contract-stall-%' AND canceled_at IS NULL",
                params![task_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(open_stall_asks, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn restamp_refuses_after_a_dependent_slice_has_launched() {
    let (dir, store) = fresh_store();
    let campaign = "ct_restamp_launched_dependent";
    prepare_spec_dispatch(&store, campaign);
    mint_spec_graph(&store, campaign);
    let slice = format!("wi:{campaign}:4:s1");
    let verifier = format!("wi:{campaign}:4:s1v");
    let follower = format!("wi:{campaign}:4:s2");
    let first = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: first.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    let mut settle = settle_input(slice.clone(), "restamp-launched-settle");
    settle.expected_state_version = store.settlement_context(&slice).unwrap().state_version;
    store.settle_work_item(&settle).unwrap();
    store
        .stamp_merged(&prefrontal_core::work_graph::types::StampMergedInput {
            item_id: verifier.clone(),
            merged_ref: "a".repeat(40),
        })
        .unwrap();

    // Restamping remains valid until work gated by the stamp has launched.
    let before_launch = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "restamp-before-launch".into(),
            expected_state_version: store.settlement_context(&verifier).unwrap().state_version,
            new_ref: Some("c".repeat(40)),
            reason: "correct before downstream launch".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        before_launch.affected_item_ids,
        vec![
            verifier.clone(),
            follower.clone(),
            format!("wi:{campaign}:4:s2v")
        ]
    );
    assert_eq!(
        store.list_work_stamp_corrections(&verifier).unwrap().len(),
        1
    );
    let edges: i64 = store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*) FROM work_item_deps WHERE
                 (from_id=?1 AND to_id=?2 AND type='validates') OR
                 (from_id=?2 AND to_id=?3 AND type='blocks')",
                params![verifier, slice, follower],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(edges, 2, "fixture must carry the downstream relationship");
    let second = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: follower.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: second.bg_task_id.clone(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.mark_dispatch_launched(&second.intent_id).unwrap();
    assert_eq!(
        store
            .get_dispatch_intent(&second.intent_id)
            .unwrap()
            .unwrap()
            .state,
        prefrontal_core::work_graph::types::DispatchIntentState::Launched
    );
    assert!(store
        .list_dispatch_attempts(&verifier, 4)
        .unwrap()
        .is_empty());

    let result = store.restamp_work_item(&RestampWorkItemInput {
        item_id: verifier.clone(),
        idempotency_key: "restamp-after-launch".into(),
        expected_state_version: store.settlement_context(&verifier).unwrap().state_version,
        new_ref: Some("d".repeat(40)),
        reason: "must not rewrite provenance under a live follower".into(),
        ..Default::default()
    });
    let after = store
        .settlement_context(&verifier)
        .unwrap()
        .existing_merged_ref;
    let corrections = store.list_work_stamp_corrections(&verifier).unwrap();
    let follower_after = store
        .get_dispatch_intent(&second.intent_id)
        .unwrap()
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(
        after,
        Some("c".repeat(40)),
        "restamp changed a verifier stamp after its dependent launched"
    );
    assert_eq!(corrections.len(), 1, "refusal must append no correction");
    assert!(
        result.is_err(),
        "launched downstream effects must refuse correction"
    );
    assert_eq!(
        follower_after.state,
        prefrontal_core::work_graph::types::DispatchIntentState::Launched
    );
}

#[test]
fn restamp_refuses_when_only_a_transitive_follower_has_launched() {
    let (dir, store) = fresh_store();
    let campaign = "ct_restamp_transitive";
    prepare_spec_dispatch(&store, campaign);
    store
        .mint_graph(&MintGraphInput {
            campaign_id: campaign.into(),
            revision: 4,
            rigor: RigorLevel::R2,
            epic_title: "Transitive restamp graph".into(),
            spec_document_ref: "draft.md".into(),
            slices: vec![
                MintSliceInput {
                    title: "first".into(),
                    acceptance_criteria: vec!["first is complete".into()],
                    dependencies: vec![],
                    file_fence: vec!["src/first.rs".into()],
                    description: None,
                },
                MintSliceInput {
                    title: "second".into(),
                    acceptance_criteria: vec!["second is complete".into()],
                    dependencies: vec![1],
                    file_fence: vec!["src/second.rs".into()],
                    description: None,
                },
                MintSliceInput {
                    title: "third".into(),
                    acceptance_criteria: vec!["third is complete".into()],
                    dependencies: vec![2],
                    file_fence: vec!["src/third.rs".into()],
                    description: None,
                },
            ],
        })
        .unwrap();
    let (_slice, verifier) =
        settle_first_slice_and_stamp_verifier(&store, campaign, "transitive-settle");
    let middle = format!("wi:{campaign}:4:s2");
    let follower = format!("wi:{campaign}:4:s3");
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE work_items
                 SET status='done',state_version=state_version+1,completed_at=?1,updated_at=?1
                 WHERE id=?2",
                params![now_ms(), middle],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(store.list_dispatch_attempts(&middle, 4).unwrap().is_empty());
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: follower.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store.mark_dispatch_launched(&intent.intent_id).unwrap();

    let result = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "transitive-restamp".into(),
            expected_state_version: store.settlement_context(&verifier).unwrap().state_version,
            new_ref: Some("c".repeat(40)),
            reason: "transitive follower already launched".into(),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(result.0, format!("Restamp refused: these items build on this one and are still open: {follower}. Restamp when they are finished. To move all slices of a finished campaign at once, call work(action=\"restamp\") with the campaign's id."));
    assert_eq!(
        store
            .settlement_context(&verifier)
            .unwrap()
            .existing_merged_ref,
        Some("a".repeat(40))
    );
    assert!(store
        .list_work_stamp_corrections(&verifier)
        .unwrap()
        .is_empty());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn restamp_ignores_an_unrelated_campaigns_launched_intent() {
    let (dir, store) = fresh_store();
    let campaign = "ct_restamp_local";
    let unrelated_campaign = "ct_restamp_unrelated";
    prepare_spec_dispatch(&store, campaign);
    mint_spec_graph(&store, campaign);
    let (_slice, verifier) =
        settle_first_slice_and_stamp_verifier(&store, campaign, "local-settle");
    let follower = format!("wi:{campaign}:4:s2");

    prepare_spec_dispatch(&store, unrelated_campaign);
    mint_spec_graph(&store, unrelated_campaign);
    let unrelated = format!("wi:{unrelated_campaign}:4:s1");
    let unrelated_intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: unrelated,
            revision: 4,
            launch_payload_json: "{}".into(),
        })
        .unwrap();
    store
        .mark_dispatch_launched(&unrelated_intent.intent_id)
        .unwrap();

    let correction = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "local-restamp".into(),
            expected_state_version: store.settlement_context(&verifier).unwrap().state_version,
            new_ref: Some("c".repeat(40)),
            reason: "unrelated launches do not gate this correction".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        correction.affected_item_ids,
        vec![verifier, follower, format!("wi:{campaign}:4:s2v")]
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn settlement_retry_returns_saved_phase_and_restamp_audits_the_cas() {
    let (dir, store) = fresh_store();
    let campaign_id = "ct_settle_saga";
    prepare_spec_dispatch(&store, campaign_id);
    mint_spec_graph(&store, campaign_id);
    let slice = format!("wi:{campaign_id}:4:s1");
    let verifier = format!("wi:{campaign_id}:4:s1v");
    let intent = store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 4,
            launch_payload_json: "{}".into(),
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
            now_ms(),
        )
        .unwrap();
    let candidate = prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
        "repo".into(),
        "base".into(),
        "base-tree".into(),
        "campaign-base".into(),
        "campaign-tree".into(),
        1,
        "merged".into(),
        "merged-tree".into(),
        "prompt".into(),
        "criteria".into(),
        "fence".into(),
    )
    .unwrap();
    let live_version = store.settlement_context(&slice).unwrap().state_version;
    let input = SettleWorkItemInput {
        scorer_agent_id: None,
        item_id: slice.clone(),
        execution_generation: Some(1),
        idempotency_key: "settle-retry".into(),
        expected_state_version: live_version,
        merged_ref: "a".repeat(40),
        provenance_ref: "b".repeat(40),
        git_receipt: None,
        outside_graph: false,
        replaced_by: None,
        integrated: true,
        accepted_ref: None,
        left_out: Vec::new(),
        merged_with_changes: Vec::new(),
        candidate_identity: candidate,
        work_quality: Some(91),
        unscored: false,
        notes: Some("reviewed".into()),
        evaluator_session_id: None,
        attested_without_declaration: false,
    };
    let first = store.settle_work_item(&input).unwrap();
    assert_eq!(first.phase, "store_completed");
    let retry = store.settle_work_item(&input).unwrap();
    assert_eq!(retry.operation_id, first.operation_id);
    assert_eq!(retry.phase, first.phase);
    assert_eq!(
        store.completed_settlement(&slice, Some(1)).unwrap(),
        Some(first.clone())
    );
    assert_eq!(store.completed_settlement(&slice, Some(2)).unwrap(), None);
    assert_eq!(
        store.completed_settlement(&verifier, Some(1)).unwrap(),
        None
    );
    // The settle stamped the verifier and advanced its own counter; the restamp
    // names the counter it observed, not an arithmetic guess.
    let verifier_version = store.settlement_context(&verifier).unwrap().state_version;
    let malformed = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "restamp-malformed".into(),
            expected_state_version: verifier_version,
            new_ref: Some("deadbeef".into()),
            reason: "incorrect ref shape".into(),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(malformed.0, "restamp requires a full 40-hex commit sha");
    let restamp = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "restamp-retry".into(),
            expected_state_version: verifier_version,
            new_ref: Some("c".repeat(40)),
            reason: "corrected merge".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(restamp.correction.old_ref, "a".repeat(40));
    assert_eq!(
        store.list_work_stamp_corrections(&verifier).unwrap().len(),
        1
    );
    // The committed restamp advanced the version this identical retry still
    // names; the receipt replays instead of a CAS conflict, and no second
    // correction is appended.
    let retry = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "restamp-retry".into(),
            expected_state_version: verifier_version,
            new_ref: Some("c".repeat(40)),
            reason: "corrected merge".into(),
            ..Default::default()
        })
        .expect("identical committed restamp replays its receipt");
    assert_eq!(retry.operation_id, restamp.operation_id);
    assert_eq!(retry.new_state_version, restamp.new_state_version);
    assert_eq!(
        retry.correction.correction_id,
        restamp.correction.correction_id
    );
    assert_eq!(
        store.list_work_stamp_corrections(&verifier).unwrap().len(),
        1
    );
    // The same key naming a different correction is a foreign reuse, not a replay.
    let foreign = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "restamp-retry".into(),
            expected_state_version: 3,
            new_ref: Some("d".repeat(40)),
            reason: "another".into(),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        foreign
            .0
            .ends_with("idempotency key belongs to another restamp"),
        "{}",
        foreign.0
    );
    // A later correction under a new key names no old stamp: it audits the ref the
    // previous correction wrote, read inside its own transaction.
    let second = store
        .restamp_work_item(&RestampWorkItemInput {
            item_id: verifier.clone(),
            idempotency_key: "restamp-second".into(),
            expected_state_version: store.settlement_context(&verifier).unwrap().state_version,
            new_ref: Some("d".repeat(40)),
            reason: "second correction".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(second.correction.old_ref, "c".repeat(40));
    assert_eq!(second.correction.new_ref, Some("d".repeat(40)));
    let corrections = store.list_work_stamp_corrections(&verifier).unwrap();
    assert_eq!(
        corrections
            .iter()
            .map(|correction| (correction.old_ref.clone(), correction.new_ref.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("a".repeat(40), Some("c".repeat(40))),
            ("c".repeat(40), Some("d".repeat(40))),
        ]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Run state naming the root a worker's last send went to.
fn runner_state(root: &str) -> String {
    serde_json::json!({"last_send": {"send_id": "s1", "request": {}, "project_root": root}})
        .to_string()
}

/// Give `task_id` a runner session (its own id, as Broca workers have) and
/// run state, and finalize it when `finalized_at` is set.
fn make_runner_task(
    store: &AlfonsoCoreStore,
    task_id: &str,
    root: &str,
    finalized_at: Option<i64>,
) {
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE manager_task SET session_id=?1, substrate_run_json=?2, finalized_at=?3
                 WHERE background_task_id=?1",
                params![task_id, runner_state(root), finalized_at],
            )
        })
        .unwrap();
}

fn releases(store: &AlfonsoCoreStore) -> Vec<(String, String, String)> {
    store
        .list_runner_session_releases()
        .unwrap()
        .into_iter()
        .map(|row| (row.project_root, row.session_id, row.reason))
        .collect()
}

pub(crate) fn settle_fixture(bg: &str) -> (PathBuf, AlfonsoCoreStore, SettleWorkItemInput) {
    let (dir, store) = fresh_store();
    let item = store.create_item(&task("release on settle")).unwrap();
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: bg.into(),
                parent_session_id: Some("ses_owner".into()),
                parent_directory: Some("/scope/project".into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            Some(&item.id),
            &format!("work-run-v2:{bg}"),
            100,
        )
        .unwrap();
    record_captured_delivery(&store, bg, 200);
    let mut input = settle_input(item.id.clone(), bg);
    input.execution_generation = None;
    input.expected_state_version = store.settlement_context(&item.id).unwrap().state_version;
    (dir, store, input)
}

#[test]
fn work_settle_review_reads_do_not_read_on_the_writer() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let (_dir, store, input) = settle_fixture("bg_reader_review");
    store.settle_work_item(&input).unwrap();
    let expected_context = format!("{:?}", store.settlement_context(&input.item_id).unwrap());
    let expected_receipt = store.latest_settlement(&input.item_id).unwrap().unwrap();
    store
        .with_conn_mut(|connection| {
            connection.authorizer(Some(|context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "work_items"
                            | "work_item_executions"
                            | "manager_task_result"
                            | "work_settlement_saga",
                        ..
                    }
                ) && context.accessor.is_none()
                {
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }))?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        store
            .review_execution(&input.item_id, None)
            .unwrap()
            .as_deref(),
        Some("bg_reader_review")
    );
    assert_eq!(
        format!("{:?}", store.settlement_context(&input.item_id).unwrap()),
        expected_context
    );
    assert_eq!(
        store.completed_settlement(&input.item_id, None).unwrap(),
        Some(expected_receipt.clone())
    );
    assert_eq!(
        store.latest_settlement(&input.item_id).unwrap(),
        Some(expected_receipt)
    );
}

// A worker's runner session is kept for days after the worker ends, so its
// transcript stays readable from the agent page and work.graph. Ending the
// worker or its work item therefore records no release; the runner deletes
// the session when its policy expires.

#[test]
fn settling_a_work_item_records_no_release_of_its_worker_session() {
    let (dir, store, input) = settle_fixture("bg_keep_settle");
    make_runner_task(&store, "bg_keep_settle", "/scope/worktree", Some(150));
    let settled = store.settle_work_item(&input).unwrap();
    assert_eq!(settled.outcome, "settled");
    // A replayed settlement records none either.
    store.settle_work_item(&input).unwrap();
    assert_eq!(releases(&store), vec![]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settlement_clears_follow_up_failure_even_for_an_already_finalized_execution() {
    let id = "bg_follow_up_failure_settle";
    let (dir, store, input) = settle_fixture(id);
    store
        .record_follow_up_failure(
            id,
            &serde_json::json!({"attempt":"refused-1","reason":"module_warming"}),
            None,
            201,
        )
        .unwrap();
    let rows = store.list_unsettled_work_executions(None, None).unwrap();
    assert_eq!(rows[0].follow_up_failure.as_deref(), Some("module_warming"));
    make_runner_task(&store, id, "/scope/worktree", Some(202));
    assert_eq!(store.settle_work_item(&input).unwrap().outcome, "settled");
    let task = store.get_task(id).unwrap().unwrap();
    let progress: serde_json::Value =
        serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert!(progress.get("follow_up_failure").is_none(), "{progress}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn finalizing_a_later_execution_of_a_settled_item_records_no_release() {
    let (dir, store, input) = settle_fixture("bg_keep_late");
    make_runner_task(&store, "bg_keep_late", "/scope/late", None);
    store.settle_work_item(&input).unwrap();
    // Another execution of the same, now ended, item is finalized later.
    store
        .with_conn(|connection| {
            connection.execute(
                "INSERT INTO manager_task
                   (background_task_id,parent_session_id,parent_directory,session_id,task_state,
                    status_snapshot,recovery_state,completed_at,time_created,time_updated,
                    substrate_run_json)
                 VALUES ('bg_keep_other','ses_owner','/scope/project','bg_keep_other',
                         'completed','completed','terminal',5,1,5,?1)",
                params![runner_state("/scope/other")],
            )?;
            connection.execute(
                "INSERT INTO work_item_executions
                   (id,work_item_id,background_task_id,created_at,origin_directory)
                 VALUES ('wex_keep_other',?1,'bg_keep_other',1,'/scope/project')",
                params![input.item_id],
            )
        })
        .unwrap();
    let latched = store
        .mark_finalized_if_terminal(
            "bg_keep_other",
            prefrontal_core::manager::store::FinalizeDisposition::Discard,
            300,
        )
        .unwrap();
    assert_eq!(
        latched.outcome,
        prefrontal_core::manager::store::FinalizeLatchOutcome::Latched
    );
    assert_eq!(releases(&store), vec![]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settling_rejecting_discarding_or_cancelling_a_standalone_worker_records_no_release() {
    use prefrontal_core::manager::store::{FinalizeDisposition, FinalizeLatchOutcome};
    let (dir, store) = fresh_store();
    let cases = [
        ("bg_sa_accept", FinalizeDisposition::Accept),
        (
            "bg_sa_reject",
            FinalizeDisposition::Reject {
                notes: "no".into(),
                demand: None,
            },
        ),
        ("bg_sa_discard", FinalizeDisposition::Discard),
        ("bg_sa_cancel", FinalizeDisposition::Cancel),
    ];
    for (task_id, disposition) in cases {
        store
            .with_conn(|connection| {
                connection.execute(
                    "INSERT INTO manager_task
                       (background_task_id,parent_session_id,parent_directory,session_id,task_state,
                        status_snapshot,recovery_state,completed_at,time_created,time_updated,
                        substrate_run_json)
                     VALUES (?1,'ses_owner','/root/parent',?1,'completed','completed','terminal',5,1,5,?2)",
                    params![task_id, runner_state("/root/standalone")],
                )
            })
            .unwrap();
        let latched = store
            .mark_finalized_if_terminal(task_id, disposition, 50)
            .unwrap();
        assert_eq!(latched.outcome, FinalizeLatchOutcome::Latched, "{task_id}");
        assert_eq!(releases(&store), vec![], "{task_id}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
