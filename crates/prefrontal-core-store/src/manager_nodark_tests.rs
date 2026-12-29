use crate::{dev_descriptor, AlfonsoCoreStore};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::{RecordTaskEvaluationInput, RecordTaskInput};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};
use serde_json::Value;

#[test]
fn duplicate_run_snapshot_writes_nothing_but_new_activity_advances_the_clock() {
    let store = fresh_store("run-snapshot-cost");
    store
        .with_conn(|conn| {
            conn.execute_batch(
        "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated)
         VALUES('task','running',1,1);"
    )
        })
        .unwrap();
    store
        .set_task_substrate_run_json("task", Some("{\"last_active_status_at\":10}"), 10)
        .unwrap();
    let before = store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    store
        .set_task_substrate_run_json("task", Some("{\"last_active_status_at\":10}"), 20)
        .unwrap();
    assert_eq!(
        store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        before
    );
    assert_eq!(store.get_task("task").unwrap().unwrap().time_updated, 10);
    store
        .set_task_substrate_run_json("task", Some("{\"last_active_status_at\":30}"), 30)
        .unwrap();
    assert_eq!(store.get_task("task").unwrap().unwrap().time_updated, 30);
    store.set_task_substrate_run_json("task", None, 40).unwrap();
    let cleared = store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    store.set_task_substrate_run_json("task", None, 50).unwrap();
    assert_eq!(
        store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        cleared
    );
    assert_eq!(store.get_task("task").unwrap().unwrap().time_updated, 40);
}

fn fresh_store(label: &str) -> AlfonsoCoreStore {
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let path = crate::scratch_root().join(format!(
        "alfonso-manager-nodark-{label}-{}-{nanos}.sqlite",
        std::process::id()
    ));
    crate::open_migrated_for_tests(&dev_descriptor(
        &format!("alfonso-manager-nodark-{label}"),
        path.to_string_lossy(),
    ))
    .unwrap()
}

#[test]
fn finalize_unlaunched_ends_only_the_resultless_unbound_failure_epoch() {
    let store = fresh_store("finalize-unlaunched");
    for id in ["refused", "bound", "active", "wrong-reason"] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some("pending".into()),
                    status_snapshot: "pending".into(),
                    scope_workdir: Some("/launch".into()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        if id != "active" {
            store.with_conn(|c| c.execute(
                "UPDATE manager_task SET task_state='error',status_snapshot='error',terminal_reason='routing_launch_refused' WHERE background_task_id=?1",
                [id])).unwrap();
        }
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET session_id='live-run' WHERE background_task_id='bound'",
                [],
            )
        })
        .unwrap();
    assert!(!store
        .finalize_unlaunched("bound", "routing_launch_refused", 20)
        .unwrap());
    assert!(!store
        .finalize_unlaunched("active", "routing_launch_refused", 20)
        .unwrap());
    assert!(!store
        .finalize_unlaunched("wrong-reason", "another_failure", 20)
        .unwrap());
    let before = store.session_scope_for_task("refused").unwrap().unwrap();
    assert!(before.removed_at.is_none());
    assert!(store
        .finalize_unlaunched("refused", "routing_launch_refused", 20)
        .unwrap());
    assert!(!store
        .finalize_unlaunched("refused", "routing_launch_refused", 30)
        .unwrap());
    let task = store.get_task("refused").unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("error"));
    assert_eq!(task.finalized_at, Some(20));
    assert!(store.get_result("refused").unwrap().is_none());
    let after = store.session_scope_for_task("refused").unwrap().unwrap();
    assert_eq!(after.scope_epoch, before.scope_epoch);
    assert_eq!(after.removed_at, Some(20));
    for id in ["bound", "active", "wrong-reason"] {
        assert!(store.get_task(id).unwrap().unwrap().finalized_at.is_none());
    }
}

#[test]
fn terminal_pool_cache_finds_ordinary_and_verbatim_reservations() {
    let store = fresh_store("terminal-pool-spellings");
    let record = |id: &str, path: &str| {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some("error".into()),
                    status_snapshot: "error".into(),
                    worktree_json: Some(
                        serde_json::json!({"path":path,"repoRoot":"/repo"}).to_string(),
                    ),
                    ..Default::default()
                },
                101,
            )
            .unwrap();
    };
    let mut expected = Vec::new();
    for (id, prefix) in [
        ("ordinary", "/pool/repo-key"),
        ("drive", r"\\?\C:\pool\repo-key"),
        // A name outside this computer can hang or fail in the network instead of just not existing.
        ("network", r"\\?\UNC\localhost\no-such-share\pool\repo-key"),
    ] {
        let slot = store
            .reserve_worktree_pool_slot("/repo", prefix, "test/", id, 100)
            .unwrap();
        let path = std::path::Path::new(&slot.path);
        assert_eq!(path.parent(), Some(std::path::Path::new(prefix)));
        let name = format!("pool-{}", expected.len());
        assert_eq!(path.file_name().unwrap(), name.as_str());
        expected.push(id.to_owned());
        record(id, &slot.path);
    }
    // Exercise both on-disk spellings even on a host that cannot create a Windows path.
    for (id, path) in [
        ("verbatim", r"\\?\C:\pool\repo-key\pool-55"),
        ("unrelated", r"\\?\C:\pool\repo-key\other-55"),
    ] {
        record(id, path);
    }
    expected.push("verbatim".into());
    let mut candidates = store.terminal_pool_worktree_cache_task_ids().unwrap();
    candidates.sort();
    expected.sort();
    assert_eq!(candidates, expected);
}

#[test]
fn terminal_pool_reclaim_owner_lookup_ignores_reclaimed_rows_but_not_live_owners() {
    let store = fresh_store("terminal-pool-reclaim-owners");
    for (id, state) in [("bg_old", "completed"), ("bg_live", "running")] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    worktree_json: Some(
                        r#"{"path":"/pool-9001","branch":"b","baseSha":"s","repoRoot":"/r"}"#
                            .into(),
                    ),
                    ..Default::default()
                },
                1_000,
            )
            .unwrap();
    }
    assert!(store
        .worktree_path_has_other_owner("bg_old", "/pool-9001")
        .unwrap());
    assert!(!store
        .worktree_path_has_other_owner("bg_old", "/pool-9002")
        .unwrap());
    assert!(store
        .terminal_pool_worktree_cache_task_ids()
        .unwrap()
        .contains(&"bg_old".into()));
    assert!(!store
        .terminal_pool_worktree_cache_task_ids()
        .unwrap()
        .contains(&"bg_live".into()));
    let live = store.get_task("bg_live").unwrap().unwrap();
    store
        .mark_worktree_reclaimed("bg_live", live.worktree_version, 2_000)
        .unwrap();
    assert!(!store
        .worktree_path_has_other_owner("bg_old", "/pool-9001")
        .unwrap());
}

#[test]
fn terminal_pool_reclaim_owner_query_preserves_order_without_scanning_history() {
    let store = fresh_store("terminal-pool-owner-query");
    let root = crate::ScratchDir::new("terminal-pool-owner-query");
    let path = root.path().join("pool-9001");
    let nested = path.join("pool-9001");
    std::fs::create_dir_all(&nested).unwrap();
    let canonical = std::fs::canonicalize(&path).unwrap();
    let worktree = |path: &std::path::Path| {
        serde_json::json!({"path":path,"branch":"b","baseSha":"s","repoRoot":"/r"}).to_string()
    };
    let rows = [
        ("old", Some(worktree(&canonical)), 1, None),
        ("live", Some(worktree(&canonical)), 2, None),
        ("same-time-newer", Some(worktree(&path.join("."))), 2, None),
        ("reclaimed", Some(worktree(&path)), 3, Some(4)),
        (
            "different",
            Some(worktree(&root.path().join("pool-9002"))),
            4,
            None,
        ),
        (
            "missing",
            Some(worktree(&root.path().join("gone/pool-9001"))),
            5,
            None,
        ),
        ("null", None, 6, None),
        ("empty", Some(String::new()), 7, None),
        ("malformed", Some("not json".into()), 8, None),
        ("no-path", Some("{}".into()), 9, None),
        ("null-path", Some(r#"{"path":null}"#.into()), 10, None),
        ("number-path", Some(r#"{"path":7}"#.into()), 11, None),
        ("array-path", Some(r#"{"path":[]}"#.into()), 12, None),
        ("bool-path", Some(r#"{"path":true}"#.into()), 13, None),
        ("nested", Some(worktree(&nested)), 14, None),
    ];
    store.with_conn(|c| {
        for (id, tree, created, reclaimed) in rows {
            c.execute(
                "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,worktree_json,time_created,time_updated,worktree_reclaimed_at)
                 VALUES(?1,?2,?2,?3,?4,?5,?6)",
                rusqlite::params![id, if id == "live" { "running" } else { "completed" }, tree, created, 100 - created, reclaimed],
            )?;
        }
        Ok(())
    }).unwrap();
    let old_sql = "SELECT background_task_id, json_extract(worktree_json, '$.path')
         FROM manager_task
         WHERE worktree_json IS NOT NULL AND worktree_json != '' AND worktree_reclaimed_at IS NULL
           AND CASE WHEN json_valid(worktree_json)
                    THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'
         ORDER BY time_created DESC, rowid DESC";
    let old_paths = store
        .with_read(|c| {
            c.prepare(old_sql)?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    for (target, expected) in [
        (&path, &["same-time-newer", "live", "old"][..]),
        (&nested, &["nested"][..]),
    ] {
        let target = std::fs::canonicalize(target).unwrap();
        let old_owners: Vec<_> = old_paths
            .iter()
            .filter(|(_, recorded)| std::fs::canonicalize(recorded).ok().as_ref() == Some(&target))
            .map(|(id, _)| id.as_str())
            .collect();
        assert_eq!(old_owners, expected);
        let owners = store.worktree_reclaim_path_owners(&target).unwrap();
        let ids: Vec<_> = owners
            .iter()
            .map(|owner| owner.background_task_id.as_str())
            .collect();
        assert_eq!(ids, old_owners);
    }
}

#[test]
fn terminal_pool_reclaim_owner_batch_lost_snapshot_marks_neither_row() {
    let store = fresh_store("terminal-pool-reclaim-owner-batch");
    let path = crate::scratch_root().join(format!(
        "pool-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&path).unwrap();
    let worktree =
        serde_json::json!({"path":path,"branch":"b","baseSha":"s","repoRoot":"/r"}).to_string();
    for (id, created) in [("bg_old", 1), ("bg_new", 2)] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    worktree_json: Some(worktree.clone()),
                    ..Default::default()
                },
                created,
            )
            .unwrap();
    }
    for version in ["row_version", "worktree_version"] {
        let owners = store.worktree_reclaim_path_owners(&path).unwrap();
        assert_eq!(owners[0].background_task_id, "bg_new");
        store.with_conn(|c| c.execute(&format!("UPDATE manager_task SET {version}={version}+1 WHERE background_task_id='bg_old'"), [])).unwrap();
        assert!(matches!(
            store.mark_worktree_owners_reclaimed(&owners, 3).unwrap(),
            prefrontal_core::manager::store::WorktreeCasOutcome::Lost { .. }
        ));
        assert!(store.worktree_reclaimed_at("bg_old").unwrap().is_none());
        assert!(store.worktree_reclaimed_at("bg_new").unwrap().is_none());
    }
    let owners = store.worktree_reclaim_path_owners(&path).unwrap();
    store.mark_worktree_owners_reclaimed(&owners, 4).unwrap();
    assert_eq!(store.worktree_reclaimed_at("bg_new").unwrap(), Some(4));
    assert_eq!(store.worktree_reclaimed_at("bg_old").unwrap(), Some(4));
    std::fs::remove_dir(path).unwrap();
}

#[test]
fn terminal_pool_reclaim_marking_seeks_only_matching_owners() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let store = fresh_store("terminal-pool-reclaim-marking-cost");
    store.with_conn(|c| {
        c.execute_batch(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<5000)
             INSERT INTO manager_task(background_task_id,status_snapshot,worktree_json,time_created,time_updated,worktree_reclaimed_at)
             SELECT 'unrelated-'||x,'completed',
               CASE WHEN x%2=0 THEN '{\"path\":\"/pool-1\"}' ELSE '{\"path\":\"/pool-2\"}' END,
               1,1,CASE WHEN x%2=0 THEN 2 END FROM n;
             INSERT INTO manager_task(background_task_id,status_snapshot,worktree_json,time_created,time_updated)
             VALUES('bg_new','completed','{\"path\":\"/pool-1\"}',3,3),
                   ('bg_old','completed','{\"path\":\"/pool-1\"}',2,2),
                   ('malformed','completed','not json',1,1),
                   ('empty','completed','',1,1),
                   ('null','completed',NULL,1,1),
                   ('no-path','completed','{}',1,1),
                   ('null-path','completed','{\"path\":null}',1,1),
                   ('number-path','completed','{\"path\":1}',1,1),
                   ('array-path','completed','{\"path\":[]}',1,1),
                   ('bool-path','completed','{\"path\":true}',1,1);",
        )
    }).unwrap();
    let owners = ["bg_new", "bg_old"].map(|id| store.get_task(id).unwrap().unwrap());
    let steps = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&steps);
    store
        .with_conn_mut(|c| {
            c.progress_handler(
                1,
                Some(move || {
                    counted.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )?;
            Ok(())
        })
        .unwrap();
    let outcome = store.mark_worktree_owners_reclaimed(&owners, 4);
    store
        .with_conn_mut(|c| {
            c.progress_handler(0, None::<fn() -> bool>)?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        outcome.unwrap(),
        prefrontal_core::manager::store::WorktreeCasOutcome::Applied { .. }
    ));
    assert!(
        steps.load(Ordering::Relaxed) < 10_000,
        "marking must seek the owner path, not scan 5000 unrelated tasks: {} steps",
        steps.load(Ordering::Relaxed)
    );
    for owner in owners {
        let marked = store.get_task(&owner.background_task_id).unwrap().unwrap();
        assert_eq!(marked.worktree_version, owner.worktree_version + 1);
        assert_eq!(marked.row_version, owner.row_version);
        assert_eq!(
            store
                .worktree_reclaimed_at(&owner.background_task_id)
                .unwrap(),
            Some(4)
        );
    }
    let marked: i64 = store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM manager_task WHERE worktree_reclaimed_at=4",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(marked, 2, "only the supplied owners may be stamped");
}

#[test]
fn terminal_pool_reclaim_marking_refuses_owner_recorded_after_snapshot() {
    let store = fresh_store("terminal-pool-reclaim-late-owner");
    let tree = r#"{"path":"/pool-1","branch":"b","baseSha":"s","repoRoot":"/r"}"#;
    let record = |id: &str, created| {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    status_snapshot: "completed".into(),
                    worktree_json: Some(tree.into()),
                    ..Default::default()
                },
                created,
            )
            .unwrap();
    };
    record("selected", 2);
    let selected = store.get_task("selected").unwrap().unwrap();
    // A backdated owner inserted after discovery must still invalidate the whole batch.
    record("late", 1);
    assert!(matches!(
        store
            .mark_worktree_owners_reclaimed(&[selected.clone()], 3)
            .unwrap(),
        prefrontal_core::manager::store::WorktreeCasOutcome::Lost { .. }
    ));
    assert_eq!(store.worktree_reclaimed_at("selected").unwrap(), None);
    assert_eq!(store.worktree_reclaimed_at("late").unwrap(), None);
    let late = store.get_task("late").unwrap().unwrap();
    assert!(matches!(
        store
            .mark_worktree_owners_reclaimed(&[selected, late], 4)
            .unwrap(),
        prefrontal_core::manager::store::WorktreeCasOutcome::Applied { .. }
    ));
    assert_eq!(store.worktree_reclaimed_at("selected").unwrap(), Some(4));
    assert_eq!(store.worktree_reclaimed_at("late").unwrap(), Some(4));
}

#[test]
fn candidate_upsert_is_monotonic() {
    let store = fresh_store("stamp");
    let first = store
        .upsert_primary_session_evidence_with_project_identity(
            "ses_primary",
            "/repo",
            &crate::ProjectIdentitySnapshot::new("/repo", "fixture-project", false, None).unwrap(),
            100,
        )
        .unwrap();
    assert_eq!(first.last_activity_ms, 100);
    let second = store
        .upsert_primary_session_evidence_with_project_identity(
            "ses_primary",
            "/repo",
            &crate::ProjectIdentitySnapshot::new("/repo", "fixture-project", false, None).unwrap(),
            90,
        )
        .unwrap();
    assert_eq!(second.last_activity_ms, 100);

    let row = store
        .list_primary_session_evidence()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(row.last_activity_ms, 100);
}

#[test]
fn evaluation_round_trips_the_single_work_quality_score() {
    let store = fresh_store("work-quality");
    let input = RecordTaskEvaluationInput {
        scorer_agent_id: None,
        background_task_id: "bg_wq".into(),
        outcome: "finalized".into(),
        agent: Some("mason".into()),
        model_json: None,
        requirement_json: None,
        signals_json: None,
        work_quality: Some(72),
        // New records leave the legacy correctness/code_quality columns empty;
        // verify record_evaluation does not populate them.
        correctness: None,
        code_quality: None,
        notes: Some("solid, one revision round".into()),
        evaluator_session_id: Some("ses_primary".into()),
        created_at: 1000,
    };
    let saved = store.record_evaluation(&input).unwrap();
    assert_eq!(saved.work_quality, Some(72));
    assert_eq!(saved.correctness, None);
    assert_eq!(saved.code_quality, None);
    assert_eq!(saved.notes.as_deref(), Some("solid, one revision round"));
}

#[test]
fn head_pin_is_recorded_on_item_and_evaluation() {
    let store = fresh_store("head-pin");
    let mut item = prefrontal_core::work_graph::types::CreateWorkItemInput::new(
        prefrontal_core::work_graph::types::WorkItemType::Task,
        "pinned task",
    );
    item.id = Some("wi_pin".into());
    let task = RecordTaskInput {
        background_task_id: "bg_pin".into(),
        parent_session_id: Some("head".into()),
        routing_json: Some(r#"{"modelPin":"openai/gpt-5.5:high"}"#.into()),
        status_snapshot: "pending".into(),
        ..Default::default()
    };
    store
        .record_task_with_operator_launch_item(&task, Some("wi_pin"), Some(&item), "pin-key", 1000)
        .unwrap();
    assert!(store
        .get_item("wi_pin")
        .unwrap()
        .unwrap()
        .model_pin
        .is_none());
    store.retain_operator_launch_model_pin("bg_pin").unwrap();
    assert_eq!(
        store
            .get_item("wi_pin")
            .unwrap()
            .unwrap()
            .model_pin
            .as_deref(),
        Some("openai/gpt-5.5:high")
    );
    let saved = store
        .record_evaluation(&RecordTaskEvaluationInput {
            background_task_id: "bg_pin".into(),
            outcome: "finalized".into(),
            work_quality: Some(88),
            created_at: 2000,
            ..Default::default()
        })
        .unwrap();
    let signals: serde_json::Value =
        serde_json::from_str(saved.signals_json.as_deref().unwrap()).unwrap();
    assert_eq!(signals["modelPinnedByHead"], true);
}

#[test]
fn worktree_identity_accepts_transitional_hints_and_validates_full_triples() {
    assert!(super::worktree_identity::worktree_identity_is_valid(
        r#"{"repoRoot":"/repo","projectIdHint":"hint"}"#
    ));
    assert!(super::worktree_identity::worktree_identity_is_valid(
        r#"{"repoRoot":"/repo","projectId":"id","projectIdProvisional":true,"projectIdProvisionalSince":0,"projectIdHint":"hint"}"#
    ));
    assert!(!super::worktree_identity::worktree_identity_is_valid(
        r#"{"repoRoot":"/repo","projectId":"id","projectIdProvisional":false,"projectIdProvisionalSince":1}"#
    ));
    assert!(!super::worktree_identity::worktree_identity_is_valid(
        r#"{"repoRoot":"/repo","project_id":"id"}"#
    ));
}

#[test]
fn recovered_last_error_clear_is_exact_and_cas_guarded() {
    let store = fresh_store("recovered-last-error");
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg-recovered-error".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    assert!(matches!(
        store
            .update_task_state(
                &task.background_task_id,
                &prefrontal_core::manager::store::TaskStateUpdate {
                    last_error: Some("ws-1006".into()),
                    ..Default::default()
                },
                task.row_version,
                11,
            )
            .unwrap(),
        prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
    ));
    let errored = store.get_task(&task.background_task_id).unwrap().unwrap();
    assert!(matches!(
        store
            .clear_task_last_error(
                &task.background_task_id,
                "different-error",
                errored.row_version,
                12,
            )
            .unwrap(),
        prefrontal_core::manager::store::TaskCasOutcome::Lost
    ));
    assert_eq!(
        store
            .get_task(&task.background_task_id)
            .unwrap()
            .unwrap()
            .last_error
            .as_deref(),
        Some("ws-1006")
    );
    assert!(matches!(
        store
            .clear_task_last_error(&task.background_task_id, "ws-1006", errored.row_version, 13,)
            .unwrap(),
        prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
    ));
    assert!(store
        .get_task(&task.background_task_id)
        .unwrap()
        .unwrap()
        .last_error
        .is_none());
}

#[test]
fn completed_work_missing_delivery_query_is_bounded_and_marker_aware() {
    let store = fresh_store("delivery-backfill-candidates");
    let item = store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "backfill specimen",
        ))
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg-backfill-specimen".into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    store
        .link_execution(&item.id, "bg-backfill-specimen")
        .unwrap();

    let candidates = |now| {
        store
            .list_completed_work_missing_delivery_at(1, now)
            .unwrap()
    };
    assert_eq!(candidates(10)[0].background_task_id, "bg-backfill-specimen");

    store
        .record_terminal_delivery_result(
            "bg-backfill-specimen",
            "summary without a delivery marker",
            "ses-backfill",
            11,
        )
        .unwrap();
    assert_eq!(candidates(11).len(), 1);

    store
        .record_terminal_delivery_result(
            "bg-backfill-specimen",
            "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
            "ses-backfill",
            12,
        )
        .unwrap();
    assert!(candidates(12).is_empty());
}

#[test]
fn completed_delivery_backfill_selects_only_due_work_within_seven_days() {
    use prefrontal_core::manager::{TaskCasOutcome, TaskStateUpdate};

    let store = fresh_store("delivery-backfill-old-work");
    let record = |task_id: &str, completed_at: i64| {
        let item = store
            .create_item(&CreateWorkItemInput::new(
                WorkItemType::Task,
                format!("backfill {task_id}"),
            ))
            .unwrap();
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                completed_at,
            )
            .unwrap();
        assert!(matches!(
            store
                .update_task_state(
                    task_id,
                    &TaskStateUpdate {
                        started_at: Some(completed_at),
                        completed_at: Some(completed_at),
                        ..Default::default()
                    },
                    task.row_version,
                    completed_at
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        store.link_execution(&item.id, task_id).unwrap();
        // A summary the worker wrote when it finished: no tagged delivery block.
        store
            .record_terminal_delivery_result(
                task_id,
                "summary without a delivery marker",
                "ses-backfill-window",
                completed_at + 1,
            )
            .unwrap();
    };
    let newest = 1_700_000_000_000;
    let edge = newest - 7 * 24 * 60 * 60 * 1000;
    record("bg_backfill_recent", newest);
    record("bg_backfill_older", edge);
    record("bg_backfill_expired", edge - 1);
    store
        .defer_completed_delivery_probe("bg_backfill_recent", newest, 0, newest, newest + 1)
        .unwrap();

    let ids = |now| {
        store
            .list_completed_work_missing_delivery_at(32, now)
            .unwrap()
            .into_iter()
            .map(|task| task.background_task_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(newest), vec!["bg_backfill_older"]);
    assert_eq!(
        ids(newest + 1),
        vec!["bg_backfill_recent"],
        "the deferred task becomes eligible at its durable deadline"
    );
}

#[test]
fn stale_completion_sweep_candidates_are_bounded_oldest_first_and_state_scoped() {
    let store = fresh_store("completion-sweep-candidates");
    let record_bound = |task_id: &str, state: &str, created_at: i64, bound_at: i64| {
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                created_at,
            )
            .unwrap();
        store
            .set_task_session(
                task_id,
                &format!("ses-{task_id}"),
                task.row_version,
                bound_at,
            )
            .unwrap();
    };
    record_bound("bg-oldest-starting", "starting", 10, 11);
    record_bound("bg-next-running", "running", 20, 21);
    record_bound("bg-pending", "pending", 1, 2);
    record_bound("bg-recent-running", "running", 300, 301);
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg-running-without-session".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            5,
        )
        .unwrap();

    let first = store
        .list_stale_completion_sweep_candidates(200, 1)
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].background_task_id, "bg-oldest-starting");

    let all = store
        .list_stale_completion_sweep_candidates(200, 10)
        .unwrap();
    assert_eq!(
        all.iter()
            .map(|task| task.background_task_id.as_str())
            .collect::<Vec<_>>(),
        vec!["bg-oldest-starting", "bg-next-running"]
    );
}

#[test]
fn legacy_worktree_cas_preserves_a_staged_durable_identity_triple() {
    let store = fresh_store("worktree-identity-preservation");
    let full = r#"{"repoRoot":"/repo","projectId":"id","projectIdProvisional":true,"projectIdProvisionalSince":3}"#;
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO manager_task(
                   background_task_id, status_snapshot, time_created, time_updated, worktree_json
                 ) VALUES ('bg-worktree', '{}', 1, 1, ?1)",
                [full],
            )?;
            let preserved = super::preserve_worktree_identity(
                conn,
                "bg-worktree",
                r#"{"repoRoot":"/repo","projectIdHint":"legacy-hint"}"#,
            )?;
            let value: Value = serde_json::from_str(&preserved).unwrap();
            assert_eq!(value["projectId"], "id");
            assert_eq!(value["projectIdProvisional"], true);
            assert_eq!(value["projectIdProvisionalSince"], 3);
            assert_eq!(value["projectIdHint"], "legacy-hint");
            Ok(())
        })
        .unwrap();
}
