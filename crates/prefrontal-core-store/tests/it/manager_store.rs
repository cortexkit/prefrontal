//! Manager task-ledger store test-vectors (the background-task ledger).
//! Covers the happy path: record, the CAS-guarded
//! session-bind + state-advance (incl a lost CAS), the result-snapshot idempotency,
//! the finalize evaluation, and the affinity/parent listings.

use prefrontal_core::effects::store::{EffectStore, SettleOutcome};
use prefrontal_core::effects::types::{EffectStatus, IntentOutcome, RecordIntentInput};
use prefrontal_core::manager::store::{
    CompletedDeliveryBackfillDisposition, FinalizeDisposition, FinalizeLatchOutcome,
    ManagerTaskListOrder, ManagerTaskListStatus, ManagerTaskPageQuery, ManagerTaskStore,
    TaskCasOutcome, TaskStateUpdate, WorktreeCasOutcome, WorktreePoolCasOutcome, WorktreePoolState,
    WorktreeReclaimCandidate,
};
use prefrontal_core::manager::task_record::{
    FinalizationIntentSpec, RecordTaskEvaluationInput, RecordTaskInput, SnapshotTaskResultInput,
};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core_store::ScratchDir;
use prefrontal_core_store::HAS_NONTERMINAL_CHILDREN_SQL;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};

fn terminal_work_fixture(finalized: bool) -> (ScratchDir, AlfonsoCoreStore, String) {
    let (dir, store) = fresh_store();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_terminal_work".into(),
                task_state: Some("error".into()),
                status_snapshot: "error".into(),
                parent_directory: Some("/repo/terminal-work".into()),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    let item = store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                prefrontal_core::work_graph::types::WorkItemType::Task,
                "review failed execution",
            ),
        )
        .unwrap();
    store.link_execution(&item.id, "bg_terminal_work").unwrap();
    if finalized {
        store.mark_finalized("bg_terminal_work", 20).unwrap();
    }
    (dir, store, item.id)
}

#[test]
fn terminal_work_close_and_score_roll_back_together_on_evaluation_failure() {
    for finalized in [false, true] {
        let (dir, store, item_id) = terminal_work_fixture(finalized);
        let task_before = store.get_task("bg_terminal_work").unwrap().unwrap();
        let item_before = store.get_item(&item_id).unwrap().unwrap();
        let connection = rusqlite::Connection::open(dir.join("mgr.db")).unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER refuse_review BEFORE INSERT ON manager_task_evaluation
             BEGIN SELECT RAISE(ABORT, 'review unavailable'); END;",
            )
            .unwrap();
        let review = RecordTaskEvaluationInput {
            background_task_id: "bg_terminal_work".into(),
            outcome: "rejected".into(),
            work_quality: Some(23),
            created_at: 30,
            ..Default::default()
        };
        assert!(store
            .close_terminal_work_item(&review, task_before.started_at)
            .unwrap_err()
            .to_string()
            .contains("review unavailable"));
        assert_eq!(store.get_item(&item_id).unwrap().unwrap(), item_before);
        assert_eq!(
            store.get_task("bg_terminal_work").unwrap().unwrap(),
            task_before
        );
        assert!(store.get_evaluation("bg_terminal_work").unwrap().is_none());
        let terminal_state: Option<String> = connection.query_row(
            "SELECT terminal_state FROM work_item_executions WHERE background_task_id='bg_terminal_work'",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(
            terminal_state, None,
            "execution retirement must also roll back"
        );
        connection
            .execute_batch("DROP TRIGGER refuse_review;")
            .unwrap();
        assert_eq!(
            store
                .close_terminal_work_item(&review, task_before.started_at)
                .unwrap(),
            prefrontal_core_store::TerminalWorkItemCloseOutcome::Closed
        );
        assert_eq!(
            store.get_item(&item_id).unwrap().unwrap().status,
            prefrontal_core::work_graph::types::WorkItemStatus::Cancelled
        );
        assert_eq!(
            store
                .get_evaluation("bg_terminal_work")
                .unwrap()
                .unwrap()
                .work_quality,
            Some(23)
        );
        let terminal_state: String = connection.query_row(
            "SELECT terminal_state FROM work_item_executions WHERE background_task_id='bg_terminal_work'",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(terminal_state, "superseded_by_cancellation");
    }
}

#[test]
fn terminal_work_close_refuses_a_live_replacement_execution() {
    let (_dir, store, item_id) = terminal_work_fixture(true);
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_replacement".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            25,
        )
        .unwrap();
    store.link_execution(&item_id, "bg_replacement").unwrap();
    let task_before = store.get_task("bg_terminal_work").unwrap().unwrap();
    let item_before = store.get_item(&item_id).unwrap().unwrap();
    let outcome = store
        .close_terminal_work_item(
            &RecordTaskEvaluationInput {
                background_task_id: "bg_terminal_work".into(),
                outcome: "discarded".into(),
                created_at: 30,
                ..Default::default()
            },
            task_before.started_at,
        )
        .unwrap();
    assert_eq!(
        outcome,
        prefrontal_core_store::TerminalWorkItemCloseOutcome::TaskActive
    );
    assert_eq!(
        store.get_task("bg_terminal_work").unwrap().unwrap(),
        task_before
    );
    assert_eq!(store.get_item(&item_id).unwrap().unwrap(), item_before);
    assert!(store.get_evaluation("bg_terminal_work").unwrap().is_none());
}

fn fresh_store() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("mgr-store");
    let db = dir.join("mgr.db");
    let desc = dev_descriptor("prefrontal-core-mgr-test", db.to_string_lossy().to_string());
    let store =
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store");
    (dir, store)
}

fn fixture_worktree(raw: String) -> String {
    let mut value: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let object = value.as_object_mut().unwrap();
    object
        .entry("repoRoot")
        .or_insert(serde_json::json!("/repo"));
    object
        .entry("projectId")
        .or_insert(serde_json::json!("fixture-project"));
    object
        .entry("projectIdProvisional")
        .or_insert(serde_json::json!(false));
    object
        .entry("projectIdProvisionalSince")
        .or_insert(serde_json::Value::Null);
    value.to_string()
}

fn inject_retained_worktree(db: &std::path::Path, id: &str, raw: &str) {
    // Recovery readers must tolerate already-persisted malformed historical data.
    // Raw SQL constructs the retained corruption without weakening admission.
    rusqlite::Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE manager_task SET worktree_json=?2 WHERE background_task_id=?1",
            rusqlite::params![id, raw],
        )
        .unwrap();
}

fn launch(id: &str, parent: &str, owner: &str) -> RecordTaskInput {
    RecordTaskInput {
        background_task_id: id.into(),
        parent_session_id: Some(parent.into()),
        parent_directory: Some("/p/worktree".into()),
        description: Some("build the thing".into()),
        prompt: Some("do it".into()),
        agent: Some("explore".into()),
        status_snapshot: "pending".into(),
        task_state: Some("pending".into()),
        owner_provider_id: Some(owner.into()),
        ..Default::default()
    }
}

#[test]
fn internal_doc_launch_hashes_are_nullable_durable_and_version_guarded() {
    let (dir, store) = fresh_store();
    let worktree = fixture_worktree("{\"path\":\"/repo/worker\"}".into());
    let mut input = launch("bg_launch_hashes", "parent", "prov");
    input.worktree_json = Some(worktree.clone());
    store.record_task(&input, 1000).unwrap();
    let task = store.get_task("bg_launch_hashes").unwrap().unwrap();
    assert_eq!(task.internal_doc_launch_hashes_json, None);
    let hashes = "{\".cortexkit/internal-docs/design.md\":\"launch-digest\"}";
    assert!(matches!(
        store
            .set_worktree_and_initial_prompt(
                "bg_launch_hashes",
                &worktree,
                None,
                Some(hashes),
                task.worktree_version,
                1001
            )
            .unwrap(),
        WorktreeCasOutcome::Applied { .. }
    ));
    assert!(matches!(
        store
            .set_worktree_and_initial_prompt(
                "bg_launch_hashes",
                &worktree,
                None,
                Some("{}"),
                task.worktree_version,
                1002
            )
            .unwrap(),
        WorktreeCasOutcome::Lost { .. }
    ));
    let current = store.get_task("bg_launch_hashes").unwrap().unwrap();
    assert!(matches!(
        store
            .set_worktree_and_initial_prompt(
                "bg_launch_hashes",
                &worktree,
                None,
                Some("{}"),
                current.worktree_version,
                1003
            )
            .unwrap(),
        WorktreeCasOutcome::Applied { .. }
    ));
    drop(store);
    let desc = dev_descriptor(
        "prefrontal-core-mgr-test",
        dir.join("mgr.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    assert_eq!(
        reopened
            .get_task("bg_launch_hashes")
            .unwrap()
            .unwrap()
            .internal_doc_launch_hashes_json
            .as_deref(),
        Some(hashes)
    );
}

#[test]
fn mutation_proof_reasoning_stop_nudge_cap_survives_store_reopen() {
    const WINDOW_MS: i64 = 60 * 60_000;
    let (dir, store) = fresh_store();
    for index in 1..=3 {
        assert!(store
            .claim_reasoning_stop_nudge(
                "ses_reasoning_restart",
                &format!("msg_reasoning_{index}"),
                index,
                WINDOW_MS,
                3,
            )
            .unwrap());
    }
    drop(store);

    let db = dir.join("mgr.db");
    let descriptor = dev_descriptor("prefrontal-core-mgr-test", db.to_string_lossy().to_string());
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    assert!(!reopened
        .claim_reasoning_stop_nudge("ses_reasoning_restart", "msg_reasoning_4", 4, WINDOW_MS, 3,)
        .unwrap());
    assert!(reopened
        .claim_reasoning_stop_nudge(
            "ses_reasoning_restart",
            "msg_reasoning_4",
            WINDOW_MS + 1,
            WINDOW_MS,
            3,
        )
        .unwrap());
}

#[test]
fn terminal_cache_purge_rechecks_retention_after_lifecycle_movement() {
    let (_dir, store) = fresh_store();
    for (state, window) in [("error", 100), ("interrupt", 100), ("completed", 1_200)] {
        let id = format!("bg_cache_age_{state}");
        let mut input = launch(&id, "ses_parent", "prov_a");
        input.task_state = Some(state.into());
        input.status_snapshot = state.into();
        input.worktree_json = Some(fixture_worktree("{\"path\":\"/tmp/cache-age\"}".into()));
        let task = store.record_task(&input, 1_000).unwrap();
        let purge =
            fixture_worktree("{\"path\":\"/tmp/cache-age\",\"hydrationPending\":true}".into());
        let purge = purge.as_str();
        assert!(matches!(
            store
                .claim_terminal_worktree_cache_purge(
                    &id,
                    purge,
                    task.worktree_version,
                    task.started_at,
                    100,
                    1_200,
                    false,
                    1_000 + window - 1,
                )
                .unwrap(),
            WorktreeCasOutcome::Lost { .. }
        ));
        // Advance completed_at and time_updated so an earlier age check cannot authorize a purge,
        // even though the worktree version has not changed.
        store
            .update_task_state(
                &id,
                &TaskStateUpdate {
                    completed_at: Some(1_000 + window),
                    ..Default::default()
                },
                task.row_version,
                1_000 + window,
            )
            .unwrap();
        assert_eq!(
            store.get_task(&id).unwrap().unwrap().worktree_version,
            task.worktree_version
        );
        assert!(
            matches!(
                store
                    .claim_terminal_worktree_cache_purge(
                        &id,
                        purge,
                        task.worktree_version,
                        task.started_at,
                        100,
                        1_200,
                        false,
                        1_000 + window,
                    )
                    .unwrap(),
                WorktreeCasOutcome::Lost { .. }
            ),
            "fresh lifecycle must invalidate the stale age check"
        );
        assert_eq!(
            store.get_task(&id).unwrap().unwrap().worktree_json,
            input.worktree_json
        );
        assert!(
            matches!(
                store
                    .claim_terminal_worktree_cache_purge(
                        &id,
                        purge,
                        task.worktree_version,
                        task.started_at,
                        0,
                        1_200,
                        false,
                        1_000 + 2 * window,
                    )
                    .unwrap(),
                WorktreeCasOutcome::Lost { .. }
            ),
            "nonpositive inactivity timeout disables the backstop"
        );
        assert!(
            matches!(
                store
                    .claim_terminal_worktree_cache_purge(
                        &id,
                        purge,
                        task.worktree_version,
                        task.started_at,
                        100,
                        1_200,
                        false,
                        1_000 + 2 * window,
                    )
                    .unwrap(),
                WorktreeCasOutcome::Applied { .. }
            ),
            "expired {state} cache becomes reclaimable"
        );
    }
}

#[test]
fn terminal_cache_owner_pages_include_finalized_and_reclaim_deferred_rows() {
    let (_dir, store) = fresh_store();
    for (index, state) in ["error", "cancelled", "interrupt", "completed", "running"]
        .into_iter()
        .enumerate()
    {
        let id = format!("bg_cache_page_{index}");
        let mut input = launch(&id, "ses_parent", "prov_a");
        input.task_state = Some(state.into());
        input.status_snapshot = state.into();
        let path = if index == 1 {
            "{\"path\":456}"
        } else {
            "{\"path\":\"/tmp/pool-456\"}"
        };
        input.worktree_json = Some(fixture_worktree(path.into()));
        store.record_task(&input, 1_000).unwrap();
        if index == 3 {
            store
                .mark_finalized_if_terminal(&id, FinalizeDisposition::Discard, 1_001)
                .unwrap();
            let row = store.get_task(&id).unwrap().unwrap();
            store
                .mark_worktree_reclaimed(&id, row.worktree_version, 1_002)
                .unwrap();
        }
    }
    let writers_before = store.writer_access_call_count();
    let first = store.terminal_worktree_cache_page("", 2).unwrap();
    let pool_path = Some("/tmp/pool-456".to_string());
    assert_eq!(
        first,
        [
            ("bg_cache_page_0".to_owned(), pool_path.clone()),
            ("bg_cache_page_1".to_owned(), None),
        ]
    );
    let second = store
        .terminal_worktree_cache_page(&first.last().unwrap().0, 2)
        .unwrap();
    assert_eq!(
        second,
        [
            ("bg_cache_page_2".to_owned(), pool_path.clone()),
            ("bg_cache_page_3".to_owned(), pool_path),
        ]
    );
    assert!(store
        .terminal_worktree_cache_page(&second.last().unwrap().0, 2)
        .unwrap()
        .is_empty());
    assert_eq!(store.writer_access_call_count(), writers_before);
    let row = store.get_task("bg_cache_page_3").unwrap().unwrap();
    assert!(
        matches!(
            store
                .claim_terminal_worktree_cache_purge(
                    &row.background_task_id,
                    &fixture_worktree(
                        "{\"path\":\"/tmp/pool-456\",\"hydrationPending\":true}".into()
                    ),
                    row.worktree_version,
                    row.started_at,
                    100,
                    100,
                    false,
                    2_000,
                )
                .unwrap(),
            WorktreeCasOutcome::Applied { .. }
        ),
        "cache-only cleanup remains allowed when checkout reclamation was deferred"
    );
}

#[test]
fn carried_interrupt_cache_claim_bypasses_only_age_not_lifecycle_fences() {
    let (_dir, store) = fresh_store();
    for state in ["running", "error", "completed", "interrupt"] {
        let id = format!("bg_carried_cache_{state}");
        let mut input = launch(&id, "ses_parent", "prov_a");
        input.task_state = Some(state.into());
        input.status_snapshot = state.into();
        input.worktree_json = Some(fixture_worktree("{\"path\":\"/tmp/carried-cache\"}".into()));
        let task = store.record_task(&input, 1_000).unwrap();
        let purge =
            fixture_worktree("{\"path\":\"/tmp/carried-cache\",\"hydrationPending\":true}".into());
        let purge = purge.as_str();
        for (version, timeout) in [(task.worktree_version - 1, 100), (task.worktree_version, 0)] {
            assert!(
                matches!(
                    store
                        .claim_terminal_worktree_cache_purge(
                            &id,
                            purge,
                            version,
                            task.started_at,
                            timeout,
                            1_200,
                            true,
                            1_000,
                        )
                        .unwrap(),
                    WorktreeCasOutcome::Lost { .. }
                ),
                "version and opt-out fences still apply to {state}"
            );
        }
        let result = store
            .claim_terminal_worktree_cache_purge(
                &id,
                purge,
                task.worktree_version,
                task.started_at,
                100,
                1_200,
                true,
                1_000,
            )
            .unwrap();
        assert_eq!(
            matches!(result, WorktreeCasOutcome::Applied { .. }),
            state == "interrupt",
            "only an interrupted attempt with carrying evidence may bypass inactivity: {state}"
        );
    }
}

#[test]
fn terminal_cache_purge_refuses_a_new_run_even_if_it_completed_again() {
    let (_dir, store) = fresh_store();
    let mut input = launch("bg_cache_generation", "ses_parent", "prov_a");
    input.task_state = Some("completed".into());
    input.status_snapshot = "completed".into();
    input.worktree_json = Some(fixture_worktree(
        "{\"path\":\"/tmp/cache-generation\"}".into(),
    ));
    let task = store.record_task(&input, 1_000).unwrap();
    store
        .update_task_state(
            &task.background_task_id,
            &TaskStateUpdate {
                started_at: Some(1_001),
                completed_at: Some(1_002),
                ..Default::default()
            },
            task.row_version,
            1_002,
        )
        .unwrap();
    for carried_interrupt in [false, true] {
        assert!(
            matches!(
                store
                    .claim_terminal_worktree_cache_purge(
                        &task.background_task_id,
                        &fixture_worktree(
                            "{\"path\":\"/tmp/cache-generation\",\"hydrationPending\":true}".into()
                        ),
                        task.worktree_version,
                        task.started_at,
                        100,
                        0,
                        carried_interrupt,
                        2_000,
                    )
                    .unwrap(),
                WorktreeCasOutcome::Lost { .. }
            ),
            "the old generation cannot delete a later run's target"
        );
    }
}

#[test]
fn terminal_pool_cache_candidate_ids_include_only_terminal_pool_paths() {
    let (_dir, store) = fresh_store();
    for (id, state, worktree) in [
        (
            "bg_completed_pool",
            "completed",
            "{\"path\":\"/worktrees/pool-1\"}",
        ),
        (
            "bg_running_pool",
            "running",
            "{\"path\":\"/worktrees/pool-2\"}",
        ),
        (
            "bg_completed_task",
            "completed",
            "{\"path\":\"/worktrees/bg_completed_task\"}",
        ),
    ] {
        let mut input = launch(id, "ses_parent", "prov_a");
        input.task_state = Some(state.into());
        input.status_snapshot = state.into();
        input.worktree_json = Some(fixture_worktree(worktree.into()));
        store.record_task(&input, 1_000).unwrap();
    }
    assert_eq!(
        store.terminal_pool_worktree_cache_task_ids().unwrap(),
        vec!["bg_completed_pool".to_string()]
    );
    store
        .mark_finalized_if_terminal("bg_completed_pool", FinalizeDisposition::Accept, 1_001)
        .unwrap();
    assert!(store
        .terminal_pool_worktree_cache_task_ids()
        .unwrap()
        .is_empty());
}

#[test]
fn record_then_get_round_trips_with_live_defaults() {
    let (_d, s) = fresh_store();
    let rec = s
        .record_task(&launch("bg_1", "ses_parent", "prov_a"), 1000)
        .unwrap();
    assert_eq!(rec.background_task_id, "bg_1");
    assert_eq!(rec.status_snapshot, "pending");
    assert_eq!(rec.recovery_state, "live"); // the default for a new row
    assert_eq!(rec.row_version, 1);
    assert_eq!(rec.session_id, None); // pre-create
    assert_eq!(rec.owner_provider_id.as_deref(), Some("prov_a"));
    assert_eq!(rec.parent_provider_id, None); // not set by this launch helper
    assert!(!rec.resume_allowed);
    assert_eq!(rec.time_created, 1000);

    let got = s.get_task("bg_1").unwrap().unwrap();
    assert_eq!(got, rec);
    assert!(s.get_task("bg_missing").unwrap().is_none());
}

#[test]
fn task_routing_decisions_extract_project_and_decisions_and_skip_unusable_records() {
    let (_dir, store) = fresh_store();
    for (id, routing) in [
        (
            "bg_full",
            Some(
                serde_json::json!({
                    "project_id": "pj-one", "decisionID": "dec_a",
                    "selectionDecisionID": "dec_b", "requirements": {"iq": 70}
                })
                .to_string(),
            ),
        ),
        (
            "bg_no_project",
            Some(serde_json::json!({"decisionID": "dec_c", "project_id": 7}).to_string()),
        ),
        ("bg_invalid", Some("{not json".to_owned())),
        ("bg_none", None),
    ] {
        let mut input = launch(id, "ses_parent", "prov_a");
        input.routing_json = routing;
        store.record_task(&input, 1000).unwrap();
    }
    let mut rows = store.task_routing_decisions().unwrap();
    rows.sort_by(|a, b| a.task_id.cmp(&b.task_id));
    assert_eq!(
        rows,
        vec![
            prefrontal_core_store::TaskRoutingDecisions {
                task_id: "bg_full".into(),
                project_id: Some("pj-one".into()),
                decision_id: Some("dec_a".into()),
                selection_decision_id: Some("dec_b".into()),
            },
            // A non-string project id is treated as absent.
            prefrontal_core_store::TaskRoutingDecisions {
                task_id: "bg_no_project".into(),
                project_id: None,
                decision_id: Some("dec_c".into()),
                selection_decision_id: None,
            },
        ]
    );
    assert_eq!(
        store.task_routing_project("bg_full").unwrap().as_deref(),
        Some("pj-one")
    );
    for id in ["bg_no_project", "bg_invalid", "bg_none", "bg_missing"] {
        assert_eq!(store.task_routing_project(id).unwrap(), None, "{id}");
    }
}

#[test]
fn launch_routing_demand_round_trips_per_execution_without_defaults() {
    let (_dir, store) = fresh_store();
    for (id, demand) in [
        ("bg_first", Some(serde_json::json!({"iq":70,"eq":0}))),
        ("bg_retry", Some(serde_json::json!({"iq":80,"eq":40}))),
        ("bg_old", None),
    ] {
        let mut input = launch(id, "ses_parent", "prov_a");
        input.routing_json = demand.as_ref().map(|requirements| {
            serde_json::json!({
                "requirements": requirements, "decisionID": format!("decision-{id}")
            })
            .to_string()
        });
        store.record_task(&input, 1000).unwrap();
        let stored = store.get_task(id).unwrap().unwrap();
        let routing = stored
            .routing_json
            .as_deref()
            .map(|raw| serde_json::from_str::<serde_json::Value>(raw).unwrap());
        assert_eq!(
            routing
                .as_ref()
                .and_then(|routing| routing.get("requirements")),
            demand.as_ref(),
            "{id}"
        );
        assert_eq!(stored.routing_json, input.routing_json);
    }
}

#[test]
fn same_operator_launch_key_adopts_live_task_and_keeps_exactly_one_manager_row() {
    let (dir, store) = fresh_store();
    let (first, adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_operator_first", "ses_parent", "prov_a"),
            None,
            "retry-key",
            1_000,
        )
        .unwrap();
    assert!(!adopted);

    let (retried, adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_operator_retry", "ses_parent", "prov_a"),
            None,
            "retry-key",
            1_001,
        )
        .unwrap();
    assert!(adopted);
    assert_eq!(retried.background_task_id, first.background_task_id);

    let connection = rusqlite::Connection::open(dir.join("mgr.db")).unwrap();
    let rows: i64 = connection
        .query_row("SELECT COUNT(*) FROM manager_task", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 1, "removing the key lookup must mint a second row");
}

#[test]
fn different_operator_launch_keys_mint_fresh_tasks_in_both_orders() {
    for (suffix, first_key, second_key) in [("ab", "key-a", "key-b"), ("ba", "key-b", "key-a")] {
        let (_dir, store) = fresh_store();
        let (first, first_adopted) = store
            .record_task_with_operator_launch(
                &launch(&format!("bg_{suffix}_first"), "ses_parent", "prov_a"),
                None,
                first_key,
                1_000,
            )
            .unwrap();
        let (second, second_adopted) = store
            .record_task_with_operator_launch(
                &launch(&format!("bg_{suffix}_second"), "ses_parent", "prov_a"),
                None,
                second_key,
                1_001,
            )
            .unwrap();
        assert!(!first_adopted && !second_adopted);
        assert_ne!(first.background_task_id, second.background_task_id);
    }
}

#[test]
fn same_operator_launch_key_is_isolated_between_caller_sessions() {
    let (_dir, store) = fresh_store();
    let (first, first_adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_session_a", "ses_a", "prov_a"),
            None,
            "shared-key",
            1_000,
        )
        .unwrap();
    let (second, second_adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_session_b", "ses_b", "prov_a"),
            None,
            "shared-key",
            1_001,
        )
        .unwrap();
    assert!(!first_adopted && !second_adopted);
    assert_ne!(first.background_task_id, second.background_task_id);
}

#[test]
fn terminal_unreviewed_operator_launch_adopts_but_finalized_launch_mints_fresh() {
    let (_dir, store) = fresh_store();
    let mut completed = launch("bg_unreviewed", "ses_parent", "prov_a");
    completed.task_state = Some("completed".into());
    completed.status_snapshot = "completed".into();
    let (first, adopted) = store
        .record_task_with_operator_launch(&completed, None, "repeatable-key", 1_000)
        .unwrap();
    assert!(!adopted);
    assert!(store
        .record_terminal_delivery_result(
            &first.background_task_id,
            "completed delivery",
            "ses_worker",
            1_000
        )
        .unwrap());

    let (unreviewed_retry, adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_before_review", "ses_parent", "prov_a"),
            None,
            "repeatable-key",
            1_001,
        )
        .unwrap();
    assert!(adopted);
    assert_eq!(
        unreviewed_retry.background_task_id,
        first.background_task_id
    );

    assert_eq!(
        store
            .mark_finalized_if_terminal(
                &first.background_task_id,
                FinalizeDisposition::Accept,
                1_002,
            )
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );
    assert!(store
        .adopt_operator_launch("ses_parent", "repeatable-key")
        .unwrap()
        .is_none());

    let (deliberate_repeat, adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_after_review", "ses_parent", "prov_a"),
            None,
            "repeatable-key",
            1_003,
        )
        .unwrap();
    assert!(!adopted);
    assert_eq!(deliberate_repeat.background_task_id, "bg_after_review");
}

#[test]
fn terminal_error_without_delivery_releases_operator_launch_key_for_a_fresh_attempt() {
    let (dir, store) = fresh_store();
    let mut failed = launch("bg_dead", "ses_parent", "prov_a");
    failed.task_state = Some("error".into());
    failed.status_snapshot = "error".into();
    let (first, adopted) = store
        .record_task_with_operator_launch(&failed, None, "retry-after-death", 1_000)
        .unwrap();
    assert!(!adopted);
    assert!(!first.resume_allowed);

    let (fresh, adopted) = store
        .record_task_with_operator_launch(
            &launch("bg_fresh", "ses_parent", "prov_a"),
            None,
            "retry-after-death",
            1_001,
        )
        .unwrap();
    assert!(
        !adopted,
        "removing the terminal exclusion must adopt the dead task"
    );
    assert_eq!(fresh.background_task_id, "bg_fresh");

    let connection = rusqlite::Connection::open(dir.join("mgr.db")).unwrap();
    let rows: i64 = connection
        .query_row("SELECT COUNT(*) FROM manager_task", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 2);
    assert!(store
        .adopt_operator_launch("ses_parent", "retry-after-death")
        .unwrap()
        .is_some());
}

#[test]
fn worktree_writes_stamp_cleanup_markers_and_reset_fresh_checkout_ownership() {
    for with_prompt in [false, true] {
        let (_directory, store) = fresh_store();
        let id = format!("bg_cleanup_stamp_{with_prompt}");
        let mut input = launch(&id, "ses_parent", "prov_a");
        input.worktree_json = Some(fixture_worktree(
            serde_json::json!({"path": "/tmp/original"}).to_string(),
        ));
        let original = store.record_task(&input, 1000).unwrap();
        let write = |json: &str, version: i64, now: i64| {
            if with_prompt {
                store.set_worktree_and_initial_prompt(
                    &id,
                    json,
                    Some("{\"parts\":[]}"),
                    None,
                    version,
                    now,
                )
            } else {
                store.set_worktree(&id, json, version, now)
            }
            .unwrap()
        };
        for (index, (marker, expected)) in [
            (Some(serde_json::json!(123)), Some(123)),
            (Some(serde_json::json!(0)), Some(0)),
            (Some(serde_json::json!(-1)), Some(-1)),
            (None, None),
            (Some(serde_json::Value::Null), None),
            (Some(serde_json::json!("123")), None),
            (Some(serde_json::json!(true)), None),
            (Some(serde_json::json!(1.5)), None),
        ]
        .into_iter()
        .enumerate()
        {
            let path = format!("/tmp/worktree-cleanup-{with_prompt}-{index}");
            let mut value = serde_json::json!({"path": path});
            if let Some(marker) = marker {
                value["cleanupCompletedAt"] = marker;
            }
            let json = fixture_worktree(value.to_string());
            let version = store.get_task(&id).unwrap().unwrap().worktree_version;
            let now = 2000 + index as i64 * 2;
            assert_eq!(
                store
                    .mark_worktree_reclaimed(&id, version, now - 1)
                    .unwrap(),
                WorktreeCasOutcome::Applied {
                    new_version: version + 1
                }
            );
            assert_eq!(
                write(&json, version + 1, now),
                WorktreeCasOutcome::Applied {
                    new_version: version + 2
                }
            );
            assert_eq!(store.worktree_reclaimed_at(&id).unwrap(), expected);
            assert_eq!(
                store.list_worktree_task_paths().unwrap().contains(&path),
                expected.is_none(),
                "only metadata without an integer completion marker owns the path"
            );
            let row = store.get_task(&id).unwrap().unwrap();
            assert_eq!(row.worktree_json.as_deref(), Some(json.as_str()));
            assert_eq!(row.row_version, original.row_version);
            assert_eq!(row.time_updated, now);
            assert_eq!(
                write(
                    &fixture_worktree("{\"path\":\"/tmp/stale\"}".into()),
                    version + 1,
                    now + 1
                ),
                WorktreeCasOutcome::Lost {
                    current: version + 2
                }
            );
            assert_eq!(store.worktree_reclaimed_at(&id).unwrap(), expected);
            assert_eq!(
                store.get_task(&id).unwrap().unwrap().worktree_json,
                row.worktree_json
            );
        }
    }
}

#[test]
fn worktree_writes_use_the_dedicated_version_and_ignore_healthy_transitions() {
    let (_d, s) = fresh_store();
    let mut input = launch("bg_wt", "ses_parent", "prov_a");
    input.worktree_json = Some(fixture_worktree(
        serde_json::json!({
            "path": "/tmp/wt-old",
            "branch": "alfonso/task/bg_wt",
            "baseSha": "base",
            "repoRoot": "/tmp"
        })
        .to_string(),
    ));
    let rec = s.record_task(&input, 1000).unwrap();
    assert_eq!(rec.worktree_version, 1);

    // A stale captured version cannot overwrite the current worktree record.
    assert_eq!(
        s.set_worktree(
            "bg_wt",
            &fixture_worktree("{\"path\":\"/tmp/stale\"}".into()),
            99,
            1001
        )
        .unwrap(),
        WorktreeCasOutcome::Lost { current: 1 }
    );
    assert_eq!(
        s.get_task("bg_wt").unwrap().unwrap().worktree_json,
        input.worktree_json
    );

    // Healthy session/state transitions move row_version but leave the worktree version usable.
    assert_eq!(
        s.set_task_session("bg_wt", "ses_child", 1, 1002).unwrap(),
        TaskCasOutcome::Applied { row_version: 2 }
    );
    assert_eq!(
        s.update_task_state(
            "bg_wt",
            &TaskStateUpdate {
                task_state: Some("running".into()),
                status_snapshot: Some("running".into()),
                ..Default::default()
            },
            2,
            1003,
        )
        .unwrap(),
        TaskCasOutcome::Applied { row_version: 3 }
    );

    assert_eq!(
        s.set_worktree(
            "bg_wt",
            &fixture_worktree("{\"path\":\"/tmp/new\"}".into()),
            1,
            1004
        )
        .unwrap(),
        WorktreeCasOutcome::Applied { new_version: 2 }
    );
    assert_eq!(s.get_task("bg_wt").unwrap().unwrap().row_version, 3);
    assert_eq!(
        s.set_worktree(
            "bg_wt",
            &fixture_worktree("{\"path\":\"/tmp/loser\"}".into()),
            1,
            1005
        )
        .unwrap(),
        WorktreeCasOutcome::Lost { current: 2 }
    );

    assert_eq!(
        s.set_worktree_and_initial_prompt(
            "bg_wt",
            &fixture_worktree("{\"path\":\"/tmp/materialized\"}".into()),
            Some("{\"parts\":[]}"),
            Some("{\".cortexkit/internal-docs/design.md\":\"digest\"}"),
            2,
            1006,
        )
        .unwrap(),
        WorktreeCasOutcome::Applied { new_version: 3 }
    );
    assert_eq!(
        s.get_task("bg_wt").unwrap().unwrap().initial_prompt_json,
        Some("{\"parts\":[]}".into())
    );
    assert_eq!(
        s.get_task("bg_wt")
            .unwrap()
            .unwrap()
            .internal_doc_launch_hashes_json
            .as_deref(),
        Some("{\".cortexkit/internal-docs/design.md\":\"digest\"}")
    );

    // Reclaim also participates in the same predicate: a stale reclaim cannot mark a newer tree.
    assert_eq!(
        s.mark_worktree_reclaimed("bg_wt", 2, 1007).unwrap(),
        WorktreeCasOutcome::Lost { current: 3 }
    );
    assert_eq!(s.list_unfinalized_worktree_tasks().unwrap().len(), 1);
    assert_eq!(
        s.mark_worktree_reclaimed("bg_wt", 3, 1008).unwrap(),
        WorktreeCasOutcome::Applied { new_version: 4 }
    );
    assert!(s.list_unfinalized_worktree_tasks().unwrap().is_empty());
}

#[test]
fn settled_reclaim_rows_leave_the_finalized_admission_query_until_finalization_reopens_them() {
    let (_d, s) = fresh_store();
    let mut task = launch("bg_settled_reclaim", "ses_parent", "prov_a");
    task.status_snapshot = "completed".into();
    task.task_state = Some("completed".into());
    task.worktree_json = Some(fixture_worktree(
        serde_json::json!({
            "path": "/tmp/bg_settled_reclaim",
            "branch": "alfonso/task/bg_settled_reclaim",
            "baseSha": "base",
            "repoRoot": "/tmp"
        })
        .to_string(),
    ));
    s.record_task(&task, 1_000).unwrap();

    // Mark the stale worktree row as reclaimed so future admission queries exclude it.
    // Finalization later clears that marker when it performs the associated branch cleanup.
    assert_eq!(
        s.mark_worktree_reclaimed("bg_settled_reclaim", 1, 1_001)
            .unwrap(),
        WorktreeCasOutcome::Applied { new_version: 2 }
    );
    assert!(s.list_unfinalized_worktree_tasks().unwrap().is_empty());
    assert_eq!(
        s.mark_finalized_if_terminal("bg_settled_reclaim", FinalizeDisposition::Accept, 1_002,)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );
    assert_eq!(
        s.get_task("bg_settled_reclaim")
            .unwrap()
            .unwrap()
            .worktree_version,
        2,
        "finalization reopens the existing worktree record without replacing it"
    );
    assert_eq!(s.list_finalized_worktree_tasks().unwrap().len(), 1);

    assert_eq!(
        s.mark_worktree_reclaimed("bg_settled_reclaim", 2, 1_003)
            .unwrap(),
        WorktreeCasOutcome::Applied { new_version: 3 }
    );
    assert!(
        s.list_finalized_worktree_tasks().unwrap().is_empty(),
        "a settled finalizer row must leave the next reclaim admission query"
    );
}

#[test]
fn worktree_task_paths_are_slim_and_match_pool_ownership() {
    let (_d, s) = fresh_store();

    let mut active = launch("bg_path_active", "ses_parent", "prov_a");
    active.worktree_json = Some(fixture_worktree(
        serde_json::json!({ "path": "/tmp/wt-active" }).to_string(),
    ));
    s.record_task(&active, 1_000).unwrap();

    let mut finalized = launch("bg_path_finalized", "ses_parent", "prov_a");
    finalized.task_state = Some("completed".into());
    finalized.status_snapshot = "completed".into();
    finalized.worktree_json = Some(fixture_worktree(
        serde_json::json!({ "path": "/tmp/wt-finalized" }).to_string(),
    ));
    s.record_task(&finalized, 1_001).unwrap();
    assert_eq!(
        s.mark_finalized_if_terminal("bg_path_finalized", FinalizeDisposition::Accept, 1_002,)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );

    let mut reclaimed = launch("bg_path_reclaimed", "ses_parent", "prov_a");
    reclaimed.worktree_json = Some(fixture_worktree(
        serde_json::json!({ "path": "/tmp/wt-reclaimed" }).to_string(),
    ));
    s.record_task(&reclaimed, 1_003).unwrap();
    assert_eq!(
        s.mark_worktree_reclaimed("bg_path_reclaimed", 1, 1_004)
            .unwrap(),
        WorktreeCasOutcome::Applied { new_version: 2 }
    );

    let mut malformed = launch("bg_path_malformed", "ses_parent", "prov_a");
    malformed.worktree_json = None;
    s.record_task(&malformed, 1_005).unwrap();
    inject_retained_worktree(&_d.join("mgr.db"), "bg_path_malformed", "{");

    // A finalized worktree whose directory and branch cleanup completed owns nothing; keeping
    // its path in the protected set would quarantine any pool slot later created there.
    let mut finalized_reclaimed = launch("bg_path_finalized_reclaimed", "ses_parent", "prov_a");
    finalized_reclaimed.task_state = Some("completed".into());
    finalized_reclaimed.status_snapshot = "completed".into();
    finalized_reclaimed.worktree_json = Some(fixture_worktree(
        serde_json::json!({ "path": "/tmp/wt-finalized-reclaimed" }).to_string(),
    ));
    s.record_task(&finalized_reclaimed, 1_006).unwrap();
    assert_eq!(
        s.mark_finalized_if_terminal(
            "bg_path_finalized_reclaimed",
            FinalizeDisposition::Accept,
            1_007,
        )
        .unwrap()
        .outcome,
        FinalizeLatchOutcome::Latched
    );
    assert_eq!(
        s.mark_worktree_reclaimed("bg_path_finalized_reclaimed", 1, 1_008)
            .unwrap(),
        WorktreeCasOutcome::Applied { new_version: 2 }
    );

    let mut paths = s.list_worktree_task_paths().unwrap();
    paths.sort();
    assert_eq!(paths, vec!["/tmp/wt-active", "/tmp/wt-finalized"]);
}

#[test]
fn substrate_and_run_json_round_trip_across_reopen() {
    let (dir, s) = fresh_store();
    let mut input = launch("bg_broca", "ses_parent", "substrate:broca");
    input.substrate = Some("broca".into());
    let rec = s.record_task(&input, 1000).unwrap();
    assert_eq!(rec.substrate.as_deref(), Some("broca"));
    s.set_task_substrate_run_json("bg_broca", Some(r#"{"active_run_id":"run-1"}"#), 1010)
        .unwrap();
    drop(s);

    let desc = dev_descriptor(
        "prefrontal-core-mgr-test",
        dir.join("mgr.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&desc).expect("reopen store");
    let got = reopened.get_task("bg_broca").unwrap().unwrap();
    assert_eq!(got.substrate.as_deref(), Some("broca"));
    assert_eq!(got.owner_provider_id.as_deref(), Some("substrate:broca"));
    assert_eq!(
        got.substrate_run_json.as_deref(),
        Some(r#"{"active_run_id":"run-1"}"#)
    );
}

#[test]
fn parent_provider_id_round_trips() {
    let (_d, s) = fresh_store();
    let mut input = launch("bg_pp", "ses_parent", "prov_child");
    input.parent_provider_id = Some("prov_parent".into());
    input.parent_tool_call_id = Some("call_child".into());
    let rec = s.record_task(&input, 1000).unwrap();
    assert_eq!(rec.parent_provider_id.as_deref(), Some("prov_parent"));
    assert_eq!(rec.parent_tool_call_id.as_deref(), Some("call_child"));
    assert_eq!(rec.owner_provider_id.as_deref(), Some("prov_child"));
    let got = s.get_task("bg_pp").unwrap().unwrap();
    assert_eq!(got.parent_provider_id.as_deref(), Some("prov_parent"));
    assert_eq!(got.parent_tool_call_id.as_deref(), Some("call_child"));
}

#[test]
fn mark_finalized_is_first_writer_wins() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_f", "ses_parent", "prov_a"), 1000)
        .unwrap();
    assert!(s.get_task("bg_f").unwrap().unwrap().finalized_at.is_none());

    // First finalize latches the column and returns true.
    assert!(
        s.mark_finalized("bg_f", 2000).unwrap(),
        "first finalize wins"
    );
    assert_eq!(
        s.get_task("bg_f").unwrap().unwrap().finalized_at,
        Some(2000)
    );

    // A second finalize sees a non-NULL column → returns false and does NOT overwrite the stamp
    // (so a concurrent discard does not re-schedule a worktree teardown).
    assert!(
        !s.mark_finalized("bg_f", 3000).unwrap(),
        "second finalize loses"
    );
    assert_eq!(
        s.get_task("bg_f").unwrap().unwrap().finalized_at,
        Some(2000)
    );
}

#[test]
fn set_session_is_cas_guarded_and_binds_the_host_minted_id() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();

    // Wrong expected version → Lost, no rebind.
    let lost = s.set_task_session("bg_1", "ses_host", 99, 1001).unwrap();
    assert_eq!(lost, TaskCasOutcome::Lost);
    assert_eq!(s.get_task("bg_1").unwrap().unwrap().session_id, None);

    // Correct version → applied, row_version bumps, session bound + findable.
    let ok = s.set_task_session("bg_1", "ses_host", 1, 1002).unwrap();
    assert_eq!(ok, TaskCasOutcome::Applied { row_version: 2 });
    let by_session = s.get_task_by_session("ses_host").unwrap().unwrap();
    assert_eq!(by_session.background_task_id, "bg_1");
    assert_eq!(by_session.row_version, 2);
}

#[test]
fn update_task_state_is_partial_and_cas_guarded() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();

    // Advance live→running: only the set fields change; recovery_state stays 'live'.
    let upd = TaskStateUpdate {
        task_state: Some("running".into()),
        status_snapshot: Some("running".into()),
        started_at: Some(1100),
        ..Default::default()
    };
    let r = s.update_task_state("bg_1", &upd, 1, 1100).unwrap();
    assert_eq!(r, TaskCasOutcome::Applied { row_version: 2 });
    let t = s.get_task("bg_1").unwrap().unwrap();
    assert_eq!(t.task_state.as_deref(), Some("running"));
    assert_eq!(t.status_snapshot, "running");
    assert_eq!(t.started_at, Some(1100));
    assert_eq!(t.recovery_state, "live"); // untouched (COALESCE keeps it)
    assert_eq!(t.terminal_reason, None);

    // A stale-version update loses.
    let stale = s.update_task_state("bg_1", &upd, 1, 1200).unwrap();
    assert_eq!(stale, TaskCasOutcome::Lost);

    // Terminalize: recovery_state→terminal, completed_at + terminal_reason set.
    let done = TaskStateUpdate {
        task_state: Some("completing".into()),
        status_snapshot: Some("completed".into()),
        recovery_state: Some("terminal".into()),
        completed_at: Some(1300),
        ..Default::default()
    };
    let r2 = s.update_task_state("bg_1", &done, 2, 1300).unwrap();
    assert_eq!(r2, TaskCasOutcome::Applied { row_version: 3 });
    let t2 = s.get_task("bg_1").unwrap().unwrap();
    assert_eq!(t2.recovery_state, "terminal");
    assert_eq!(t2.completed_at, Some(1300));
    assert_eq!(t2.started_at, Some(1100)); // preserved across the partial update
}

#[test]
fn retry_effort_and_budget_change_atomically_and_survive_reopen() {
    let (dir, store) = fresh_store();
    store
        .record_task(&launch("bg_effort", "ses_p", "prov_a"), 1000)
        .unwrap();
    let update = TaskStateUpdate {
        model_json: Some(
            r#"{"providerID":"openai","modelID":"gpt-6.1-sol","variant":"high"}"#.into(),
        ),
        progress_json: Some(r#"{"sessionErrorAutoResume":{"streamCutAutoResumes":1}}"#.into()),
        ..Default::default()
    };
    assert_eq!(
        store
            .update_task_state("bg_effort", &update, 0, 1100)
            .unwrap(),
        TaskCasOutcome::Lost
    );
    let before = store.get_task("bg_effort").unwrap().unwrap();
    assert_ne!(before.model_json, update.model_json);
    assert_ne!(before.progress_json, update.progress_json);
    assert_eq!(
        store
            .update_task_state("bg_effort", &update, before.row_version, 1200)
            .unwrap(),
        TaskCasOutcome::Applied {
            row_version: before.row_version + 1
        }
    );
    drop(store);
    let desc = dev_descriptor(
        "prefrontal-core-mgr-test",
        dir.join("mgr.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let after = reopened.get_task("bg_effort").unwrap().unwrap();
    assert_eq!(after.model_json, update.model_json);
    assert_eq!(after.progress_json, update.progress_json);
    reopened
        .update_task_state(
            "bg_effort",
            &TaskStateUpdate {
                last_error: Some("later error".into()),
                ..Default::default()
            },
            after.row_version,
            1300,
        )
        .unwrap();
    assert_eq!(
        reopened.get_task("bg_effort").unwrap().unwrap().model_json,
        update.model_json
    );
}

#[test]
fn snapshot_is_rejected_once_the_task_leaves_completing() {
    // The result snapshot only writes while `completing`. A slow live finalizer that tries to
    // snapshot AFTER recovery already terminalized the task must NOT write a result onto a
    // now-error task (which would be a failed task with a successful result row).
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    // Move it straight to a terminal `error` (recovery already gave up).
    s.update_task_state(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("error".into()),
            recovery_state: Some("terminal".into()),
            ..Default::default()
        },
        1,
        1001,
    )
    .unwrap();
    let snap = s.snapshot_result(&SnapshotTaskResultInput {
        background_task_id: "bg_1".into(),
        result_text: Some("late".into()),
        snapshotted_at: 1200,
        source_session_id: "ses_host".into(),
        ..Default::default()
    });
    // The conditional insert wrote nothing AND no prior row exists → Ok(None) (a benign SKIP, NOT
    // an Err): the task was not `completing`. The caller yields to the winner instead of retrying.
    assert!(
        matches!(snap, Ok(None)),
        "snapshot on a non-completing task is a clean skip, not an error"
    );
    assert!(
        s.get_result("bg_1").unwrap().is_none(),
        "no result row exists for the failed task"
    );
}

#[test]
fn snapshot_failed_terminal_loses_to_an_existing_result() {
    // The SnapshotFailed recovery give-up must LOSE if a real result row exists (a slow live
    // finalizer beat it). forbid_if_result=true makes the terminal CAS require NOT EXISTS result.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    let rv = to_completing(&s, "bg_1");
    // A live finalizer wrote a real result while completing.
    s.snapshot_result(&SnapshotTaskResultInput {
        background_task_id: "bg_1".into(),
        result_text: Some("the answer".into()),
        snapshotted_at: 1100,
        source_session_id: "ses_host".into(),
        ..Default::default()
    })
    .unwrap();
    // Recovery's SnapshotFailed give-up (forbid_if_result=true) must LOSE.
    let out = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                recovery_state: Some("terminal".into()),
                terminal_reason: Some("snapshot_failed".into()),
                ..Default::default()
            },
            rv,
            &[],
            false,
            true,
            1200,
        )
        .unwrap();
    assert_eq!(
        out,
        TaskCasOutcome::Lost,
        "SnapshotFailed loses to an existing result"
    );
    assert_eq!(
        s.get_task("bg_1").unwrap().unwrap().task_state.as_deref(),
        Some("completing"),
        "still completing for the live finalizer to commit"
    );
}

#[test]
fn claim_completing_is_blocked_atomically_by_an_active_ask() {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    // claim_completing only applies from `running` (the state predicate): move it there first.
    s.update_task_state(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("running".into()),
            ..Default::default()
        },
        1,
        1010,
    )
    .unwrap();
    let to_completing = TaskStateUpdate {
        task_state: Some("completing".into()),
        status_snapshot: Some("completed".into()),
        completed_at: Some(1100),
        ..Default::default()
    };

    // An active (unanswered) ask blocks the claim in the SAME CAS: even at the right
    // row_version. This is the atomic TOCTOU close (no read-then-CAS window).
    let ask = RecordAskInput {
        request_id: Some("ask_1".into()),
        recipient_kind: AskRecipientKind::ParentSession,
        asker_session_id: "ses_child".into(),
        task_id: Some("bg_1".into()),
        parent_session_id: Some("ses_p".into()),
        owner_instance_id: None,
        question: "go?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(true),
        asked_at: Some(1050),
    };
    AskStore::record(&s, &ask).unwrap();
    assert_eq!(
        s.claim_completing("bg_1", &to_completing, 2, i64::MAX, 1100)
            .unwrap(),
        TaskCasOutcome::Lost,
        "an active ask blocks the completing claim atomically"
    );
    assert_eq!(
        s.get_task("bg_1").unwrap().unwrap().task_state.as_deref(),
        Some("running"),
        "state unchanged"
    );

    // Answer the ask at 1200. A claim whose decision watermark is BEFORE the answer (1150) must
    // still be blocked: the child has not produced its post-answer turn (the resolved-ask
    // watermark guard, atomic with the CAS).
    s.persist_answer("ask_1", "yes", 1200).unwrap();
    assert_eq!(
        s.claim_completing("bg_1", &to_completing, 2, 1150, 1250)
            .unwrap(),
        TaskCasOutcome::Lost,
        "an ask resolved after the decision watermark blocks the claim"
    );
    // Once the decision transcript is post-answer (watermark 1300 > 1200), the claim applies.
    assert!(
        matches!(
            s.claim_completing("bg_1", &to_completing, 2, 1300, 1350)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ),
        "with no active ask and a post-answer transcript the claim applies"
    );
    assert_eq!(
        s.get_task("bg_1").unwrap().unwrap().task_state.as_deref(),
        Some("completing")
    );
}

#[test]
fn terminalize_applies_when_a_required_orphan_abort_intent_is_already_completed() {
    use prefrontal_core::effects::types::RecordIntentInput;
    use prefrontal_core::manager::task_record::FinalizationIntentSpec;
    // #3 regression (GLM vs Composer): the orphan-abort intent `abort-orphan-{task}-{landed}` is
    // settled `completed` by the REAPER while the task is still non-terminal. A later recovery
    // re-terminalize of the unbound-with-landed-session row rebuilds that SAME effect_id inside
    // terminalize_with_intents. An earlier strict `= sent_pending` read-back found the
    // already-`completed` row, the upsert refused to re-arm it, armed==0 → the WHOLE terminal txn
    // aborted → the task STRANDED non-terminal holding its slot. Post-upsert a `completed` intent is
    // SAFE (the abort already fired), so the terminal MUST commit.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_o2", "ses_p", "prov_a"), 1000)
        .unwrap();
    // The reaper already aborted the orphan: record + settle the abort-orphan intent `completed`.
    let abort = RecordIntentInput {
        effect_id: "abort-orphan-bg_o2-ses_orphan".into(),
        task_id: Some("bg_o2".into()),
        effect_type: "abort_session".into(),
        target_session: Some("ses_orphan".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    s.record_intent(&abort, 1010).unwrap();
    s.settle_intent(
        "abort-orphan-bg_o2-ses_orphan",
        0,
        &IntentOutcome::Completed {
            result_json: "{}".into(),
        },
        1020,
    )
    .unwrap();

    // The recovery re-terminalize rebuilds that same orphan-abort intent in the terminal txn.
    let spec = FinalizationIntentSpec {
        effect_id: "abort-orphan-bg_o2-ses_orphan".into(),
        effect_type: "abort_session".into(),
        target_session: Some("ses_orphan".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        next_reconcile_at: 2000,
        reconcile_deadline: None,
    };
    let out = s
        .terminalize_with_intents(
            "bg_o2",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            1,
            std::slice::from_ref(&spec),
            true, /* require_unbound */
            false,
            1030,
        )
        .unwrap();
    assert!(
        matches!(out, TaskCasOutcome::Applied { .. }),
        "terminal must commit even though the orphan-abort intent is already completed"
    );
    assert_eq!(
        s.get_task("bg_o2").unwrap().unwrap().task_state.as_deref(),
        Some("error"),
        "task reached terminal (not stranded)"
    );
    // The already-completed intent is untouched (still completed: its abort already fired).
    assert_eq!(
        s.get_intent("abort-orphan-bg_o2-ses_orphan")
            .unwrap()
            .unwrap()
            .status,
        EffectStatus::Completed
    );
}

#[test]
fn orphan_abort_guard_skips_when_another_live_task_owns_the_session() {
    use prefrontal_core::effects::store::{EffectStore, OrphanAbortGuard, RecordOutcome};
    use prefrontal_core::effects::types::RecordIntentInput;
    let (_d, s) = fresh_store();
    // Task B has legitimately bound ses_x (a concurrent title-token adoption) and is running.
    s.record_task(&launch("bg_b", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_b", "ses_x", 1, 1010).unwrap();
    let mk = || RecordIntentInput {
        effect_id: "abort-orphan-bg_a-ses_x".into(),
        task_id: Some("bg_a".into()),
        effect_type: "abort_session".into(),
        target_session: Some("ses_x".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    // Task A tries to abort ses_x as an orphan, but B owns it live → guard skips, records nothing.
    assert_eq!(
        s.record_orphan_abort_if_unowned(&mk(), "ses_x", "bg_a", 1100)
            .unwrap(),
        OrphanAbortGuard::OwnedElsewhere,
        "a live different-task owner blocks the orphan abort"
    );
    assert!(
        s.get_intent("abort-orphan-bg_a-ses_x").unwrap().is_none(),
        "no abort intent recorded"
    );

    // Once B terminalizes, ses_x is a genuine orphan → the guard records the abort.
    s.terminalize_with_intents(
        "bg_b",
        &TaskStateUpdate {
            task_state: Some("cancelled".into()),
            recovery_state: Some("terminal".into()),
            ..Default::default()
        },
        2,
        &[],
        false,
        false,
        1200,
    )
    .unwrap();
    assert!(
        matches!(
            s.record_orphan_abort_if_unowned(&mk(), "ses_x", "bg_a", 1300)
                .unwrap(),
            OrphanAbortGuard::Recorded(RecordOutcome::Armed(_))
        ),
        "with B terminal the orphan abort is recorded"
    );
    assert!(s.get_intent("abort-orphan-bg_a-ses_x").unwrap().is_some());
}

#[test]
fn orphan_abort_guard_skips_when_the_same_task_owns_the_session_live() {
    use prefrontal_core::effects::store::{EffectStore, OrphanAbortGuard};
    use prefrontal_core::effects::types::RecordIntentInput;
    let (_d, s) = fresh_store();
    // bg_a itself is RUNNING and bound to ses_x (a concurrent start_task_body just adopted it). The
    // conflict loop's own_now re-read is fail-open; if it errored it would try to abort ses_x. The
    // atomic guard must REFUSE because bg_a's OWN session is live; never kill the task's own runner.
    s.record_task(&launch("bg_a", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_a", "ses_x", 1, 1010).unwrap();
    let abort = RecordIntentInput {
        effect_id: "abort-orphan-bg_a-ses_x".into(),
        task_id: Some("bg_a".into()),
        effect_type: "abort_session".into(),
        target_session: Some("ses_x".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    assert_eq!(
        s.record_orphan_abort_if_unowned(&abort, "ses_x", "bg_a", 1100)
            .unwrap(),
        OrphanAbortGuard::OwnedElsewhere,
        "the SAME live task owning the session blocks the orphan abort (fail-open re-read safety)"
    );
    assert!(
        s.get_intent("abort-orphan-bg_a-ses_x").unwrap().is_none(),
        "no abort recorded for an own live session"
    );
}

#[test]
fn unbound_terminal_loses_if_a_create_landed_without_an_orphan_abort() {
    use prefrontal_core::effects::types::RecordIntentInput;
    let (_d, s) = fresh_store();
    // A `starting` UNBOUND task. Its caller (finalize_terminal) read "no completed create" and so
    // built NO abort-orphan intent, but BEFORE the terminal CAS commits, the create_session intent
    // settles WITH a sessionId (the crash-window race). The unbound terminal must LOSE (return Lost)
    // so the caller re-reads + includes the orphan-abort atomically, never committing a terminal that
    // leaves a live landed runner with no abort intent.
    s.record_task(&launch("bg_race", "ses_unbound", "prov_a"), 1000)
        .unwrap(); // unbound (no session)
    let create = RecordIntentInput {
        effect_id: "create-bg_race-tok".into(),
        task_id: Some("bg_race".into()),
        effect_type: "create_session".into(),
        target_session: None,
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    s.record_intent(&create, 1000).unwrap();
    s.settle_intent(
        "create-bg_race-tok",
        0,
        &IntentOutcome::Completed {
            result_json: "{\"sessionId\":\"ses_landed\"}".into(),
        },
        1010,
    )
    .unwrap();

    let rv = s.get_task("bg_race").unwrap().unwrap().row_version;
    // Terminalize UNBOUND with NO orphan-abort intent → guard fires → LOST.
    let lost = s
        .terminalize_with_intents(
            "bg_race",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            rv,
            &[],
            true, /*require_unbound*/
            false,
            1020,
        )
        .unwrap();
    assert_eq!(
        lost,
        TaskCasOutcome::Lost,
        "unbound terminal LOSES when a create landed but no orphan-abort was built"
    );
    assert_eq!(
        s.get_task("bg_race")
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("pending"),
        "row stays pre-terminal for the retry"
    );

    // The caller's RETRY now includes the orphan-abort intent → guard is disabled → APPLIES.
    let abort = FinalizationIntentSpec {
        effect_id: "abort-orphan-bg_race-ses_landed".into(),
        effect_type: "abort_session".into(),
        target_session: Some("ses_landed".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        next_reconcile_at: 1030,
        reconcile_deadline: None,
    };
    let applied = s
        .terminalize_with_intents(
            "bg_race",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            rv,
            std::slice::from_ref(&abort),
            true,
            false,
            1030,
        )
        .unwrap();
    assert!(
        matches!(applied, TaskCasOutcome::Applied { .. }),
        "with the orphan-abort built, the unbound terminal APPLIES"
    );
    assert!(
        s.get_intent("abort-orphan-bg_race-ses_landed")
            .unwrap()
            .is_some(),
        "orphan-abort intent committed atomically"
    );
}

#[test]
fn corrupt_create_result_json_does_not_poison_reaper_or_prune() {
    use prefrontal_core::effects::types::RecordIntentInput;
    let (_d, s) = fresh_store();
    // A completed create_session intent whose result_json is CORRUPT (not valid JSON). SQLite's
    // json_extract RAISES on malformed JSON, so without json_valid guards this single row would abort
    // the WHOLE reaper + prune query every pass: a global GC poison. Plus a healthy orphan row.
    s.record_task(&launch("bg_bad", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.terminalize_with_intents(
        "bg_bad",
        &TaskStateUpdate {
            task_state: Some("error".into()),
            recovery_state: Some("terminal".into()),
            ..Default::default()
        },
        1,
        &[],
        false,
        false,
        1010,
    )
    .unwrap();
    let bad = RecordIntentInput {
        effect_id: "create-bg_bad-tok".into(),
        task_id: Some("bg_bad".into()),
        effect_type: "create_session".into(),
        target_session: None,
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    s.record_intent(&bad, 1000).unwrap();
    s.settle_intent(
        "create-bg_bad-tok",
        0,
        &IntentOutcome::Completed {
            result_json: "{not valid json".into(),
        },
        1020,
    )
    .unwrap();

    s.record_task(&launch("bg_ok", "ses_p2", "prov_a"), 1000)
        .unwrap();
    s.terminalize_with_intents(
        "bg_ok",
        &TaskStateUpdate {
            task_state: Some("error".into()),
            recovery_state: Some("terminal".into()),
            ..Default::default()
        },
        1,
        &[],
        false,
        false,
        1010,
    )
    .unwrap();
    let okc = RecordIntentInput {
        effect_id: "create-bg_ok-tok".into(),
        task_id: Some("bg_ok".into()),
        effect_type: "create_session".into(),
        target_session: None,
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    s.record_intent(&okc, 1000).unwrap();
    s.settle_intent(
        "create-bg_ok-tok",
        0,
        &IntentOutcome::Completed {
            result_json: "{\"sessionId\":\"ses_orphan\"}".into(),
        },
        1020,
    )
    .unwrap();

    // The reaper must NOT error, must SKIP the corrupt row, and must still list the healthy orphan.
    let orphans = s.list_terminal_unbound_create_orphans(64).unwrap();
    assert!(
        orphans
            .iter()
            .any(|(t, sess, _)| t == "bg_ok" && sess == "ses_orphan"),
        "healthy orphan still reapable"
    );
    assert!(
        !orphans.iter().any(|(t, _, _)| t == "bg_bad"),
        "corrupt-result row is skipped, not listed"
    );
    // Prune must NOT error either (the corrupt row would otherwise raise mid-query). It is fine for
    // the corrupt create row itself to be pruned: the module emits an INDEPENDENT discover_orphan
    // intent (carrying the title token in its own payload) BEFORE terminalizing, so that intent: not
    // this unreadable create row: is the durable orphan-reclaim source. The load-bearing guarantee
    // is that prune COMPLETES (no malformed-JSON poison), not that this row survives.
    s.prune_settled_intents(9_000_000).unwrap();
}

#[test]
fn prune_keeps_a_create_intent_whose_orphan_abort_has_not_settled() {
    use prefrontal_core::effects::types::RecordIntentInput;
    let (_d, s) = fresh_store();
    // A TERMINAL task that never bound its landed session (session_id NULL) → the landed session is
    // an ORPHAN the reaper must abort. Its create intent is the ONLY durable record of that session.
    s.record_task(&launch("bg_o", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.terminalize_with_intents(
        "bg_o",
        &TaskStateUpdate {
            task_state: Some("error".into()),
            recovery_state: Some("terminal".into()),
            ..Default::default()
        },
        1,
        &[],
        false,
        false,
        1010,
    )
    .unwrap();
    // The completed create_session intent carrying the landed (unbound) sessionId.
    let create = RecordIntentInput {
        effect_id: "create-bg_o-tok".into(),
        task_id: Some("bg_o".into()),
        effect_type: "create_session".into(),
        target_session: None,
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    s.record_intent(&create, 1000).unwrap();
    s.settle_intent(
        "create-bg_o-tok",
        0,
        &IntentOutcome::Completed {
            result_json: "{\"sessionId\":\"ses_orphan\"}".into(),
        },
        1020,
    )
    .unwrap();

    // Prune well after retention: the create intent MUST survive: its orphan abort has NOT settled,
    // so it is still the reaper's only evidence of the leaked session.
    s.prune_settled_intents(9_000_000).unwrap();
    assert!(
        s.get_intent("create-bg_o-tok").unwrap().is_some(),
        "create intent kept while orphan abort unsettled"
    );
    // It must also be listed as a reapable orphan.
    let orphans = s.list_terminal_unbound_create_orphans(64).unwrap();
    assert!(
        orphans
            .iter()
            .any(|(t, sess, _)| t == "bg_o" && sess == "ses_orphan"),
        "orphan is reapable"
    );

    // Once the orphan abort settles, the orphan drops out of the reaper set AND the create intent
    // becomes prunable.
    let abort = RecordIntentInput {
        effect_id: "abort-orphan-bg_o-ses_orphan".into(),
        task_id: Some("bg_o".into()),
        effect_type: "abort_session".into(),
        target_session: Some("ses_orphan".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    };
    s.record_intent(&abort, 1100).unwrap();
    s.settle_intent(
        "abort-orphan-bg_o-ses_orphan",
        0,
        &IntentOutcome::Completed {
            result_json: "{}".into(),
        },
        1120,
    )
    .unwrap();
    assert!(
        s.list_terminal_unbound_create_orphans(64)
            .unwrap()
            .is_empty(),
        "aborted orphan drops out of the reaper set"
    );
    s.prune_settled_intents(9_000_000).unwrap();
    assert!(
        s.get_intent("create-bg_o-tok").unwrap().is_none(),
        "create intent prunable once its orphan abort settled"
    );
}

#[test]
fn session_deleted_tombstone_roundtrips_for_crash_durable_cascade() {
    let (_d, s) = fresh_store();
    assert!(s.list_session_deleted_tombstones().unwrap().is_empty());
    // record is idempotent on the PK (a re-delivered delete event must not duplicate).
    s.record_session_deleted_tombstone("ses_gone", 1000)
        .unwrap();
    s.record_session_deleted_tombstone("ses_gone", 1001)
        .unwrap();
    s.record_session_deleted_tombstone("ses_gone2", 1002)
        .unwrap();
    let mut pending = s.list_session_deleted_tombstones().unwrap();
    pending.sort();
    assert_eq!(
        pending,
        vec!["ses_gone".to_string(), "ses_gone2".to_string()],
        "outstanding cascades survive for the boot redrive"
    );
    // clear after the (idempotent) cascade finished.
    s.clear_session_deleted_tombstone("ses_gone").unwrap();
    assert_eq!(
        s.list_session_deleted_tombstones().unwrap(),
        vec!["ses_gone2".to_string()]
    );
}

fn bind_session(s: &AlfonsoCoreStore, task_id: &str, session_id: &str, at: i64) {
    let version = s.get_task(task_id).unwrap().unwrap().row_version;
    assert!(matches!(
        s.set_task_session(task_id, session_id, version, at)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

fn terminalize_cancelled(s: &AlfonsoCoreStore, task_id: &str, at: i64) {
    let version = s.get_task(task_id).unwrap().unwrap().row_version;
    assert!(matches!(
        s.terminalize_with_intents(
            task_id,
            &TaskStateUpdate {
                task_state: Some("cancelled".into()),
                status_snapshot: Some("cancelled".into()),
                recovery_state: Some("terminal".into()),
                terminal_reason: Some("cancelled".into()),
                ..Default::default()
            },
            version,
            &[],
            false,
            false,
            at,
        )
        .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

#[test]
fn record_task_refuses_a_terminal_managed_parent_and_allows_a_primary_session() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_parent", "ses_root", "prov_a"), 1000)
        .unwrap();
    bind_session(&s, "bg_parent", "ses_managed_parent", 1010);
    terminalize_cancelled(&s, "bg_parent", 1100);

    let err = s
        .record_task(&launch("bg_late", "ses_managed_parent", "prov_a"), 1200)
        .unwrap_err();
    assert!(
        err.is_parent_terminal(),
        "terminal managed parent must refuse insertion: {err}"
    );
    assert!(s.get_task("bg_late").unwrap().is_none());

    let primary = s
        .record_task(
            &launch("bg_primary_child", "ses_primary_root", "prov_a"),
            1300,
        )
        .unwrap();
    assert_eq!(primary.background_task_id, "bg_primary_child");
}

#[test]
fn record_task_admits_a_child_of_a_live_managed_parent() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_live_parent", "ses_root", "prov_a"), 1000)
        .unwrap();
    bind_session(&s, "bg_live_parent", "ses_live_parent", 1010);
    let child = s
        .record_task(&launch("bg_live_child", "ses_live_parent", "prov_a"), 1100)
        .unwrap();
    assert_eq!(child.parent_session_id.as_deref(), Some("ses_live_parent"));
}

#[test]
fn operator_launch_adopts_an_existing_child_even_if_the_parent_is_now_terminal() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_op_parent", "ses_root", "prov_a"), 1000)
        .unwrap();
    bind_session(&s, "bg_op_parent", "ses_op_parent", 1010);
    let (first, adopted) = s
        .record_task_with_operator_launch(
            &launch("bg_op_child", "ses_op_parent", "prov_a"),
            None,
            "retry-key",
            1100,
        )
        .unwrap();
    assert!(!adopted);
    terminalize_cancelled(&s, "bg_op_parent", 1200);

    let (retried, adopted) = s
        .record_task_with_operator_launch(
            &launch("bg_op_child_retry", "ses_op_parent", "prov_a"),
            None,
            "retry-key",
            1300,
        )
        .unwrap();
    assert!(adopted);
    assert_eq!(retried.background_task_id, first.background_task_id);

    let err = s
        .record_task_with_operator_launch(
            &launch("bg_op_fresh", "ses_op_parent", "prov_a"),
            None,
            "other-key",
            1400,
        )
        .unwrap_err();
    assert!(err.is_parent_terminal(), "fresh insert must refuse: {err}");
}

#[test]
fn parent_terminal_cas_records_a_cascade_cleared_only_without_live_children() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_cascade_parent", "ses_root", "prov_a"), 1000)
        .unwrap();
    bind_session(&s, "bg_cascade_parent", "ses_cascade_parent", 1010);
    s.record_task(
        &launch("bg_cascade_child", "ses_cascade_parent", "prov_a"),
        1100,
    )
    .unwrap();

    terminalize_cancelled(&s, "bg_cascade_parent", 1200);
    let row = s
        .get_terminal_child_cascade("bg_cascade_parent")
        .unwrap()
        .expect("terminal CAS must record the cascade outbox");
    assert_eq!(row.parent_session_id, "ses_cascade_parent");
    assert!(
        !s.try_clear_terminal_child_cascade("bg_cascade_parent")
            .unwrap(),
        "must not clear while a non-terminal child remains"
    );
    assert!(s
        .get_terminal_child_cascade("bg_cascade_parent")
        .unwrap()
        .is_some());

    terminalize_cancelled(&s, "bg_cascade_child", 1300);
    assert!(s
        .try_clear_terminal_child_cascade("bg_cascade_parent")
        .unwrap());
    assert!(s
        .get_terminal_child_cascade("bg_cascade_parent")
        .unwrap()
        .is_none());
}

#[test]
fn prior_run_cascade_is_fenced_from_follow_up_children() {
    let (_d, store) = fresh_store();
    store
        .record_task(&launch("bg_prior_parent", "ses_root", "prov_a"), 50)
        .unwrap();
    bind_session(&store, "bg_prior_parent", "ses_prior_parent", 75);
    store
        .record_task(&launch("bg_prior_child", "ses_prior_parent", "prov_a"), 100)
        .unwrap();

    let parent_version = store
        .get_task("bg_prior_parent")
        .unwrap()
        .unwrap()
        .row_version;
    assert!(matches!(
        store
            .terminalize_with_intents(
                "bg_prior_parent",
                &TaskStateUpdate {
                    task_state: Some("error".into()),
                    status_snapshot: Some("error".into()),
                    recovery_state: Some("terminal".into()),
                    terminal_reason: Some("session_error".into()),
                    ..Default::default()
                },
                parent_version,
                &[],
                false,
                false,
                150,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let cascade = store
        .get_terminal_child_cascade("bg_prior_parent")
        .unwrap()
        .expect("terminal parent must record a cascade");
    assert_eq!(cascade.created_at, 150);

    let terminal_version = store
        .get_task("bg_prior_parent")
        .unwrap()
        .unwrap()
        .row_version;
    assert!(matches!(
        store
            .claim_follow_up(
                "bg_prior_parent",
                terminal_version,
                &prompt_intent("bg_prior_parent"),
                200,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    store
        .record_task(
            &launch("bg_follow_up_child", "ses_prior_parent", "prov_a"),
            250,
        )
        .unwrap();

    let admitted = store
        .list_children_admitted_before(&cascade.parent_session_id, cascade.created_at)
        .unwrap();
    assert_eq!(admitted.len(), 1, "only the prior run's child is eligible");
    assert_eq!(admitted[0].background_task_id, "bg_prior_child");
    assert_eq!(admitted[0].task_state.as_deref(), Some("pending"));
    assert_eq!(admitted[0].status_snapshot, "pending");
    assert_eq!(admitted[0].time_created, 100);

    terminalize_cancelled(&store, "bg_prior_child", 300);
    assert!(
        store
            .try_clear_terminal_child_cascade("bg_prior_parent")
            .unwrap(),
        "the follow-up child must not keep the prior run's cascade outstanding"
    );
    assert_eq!(
        store
            .get_task("bg_follow_up_child")
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("pending")
    );
}

#[test]
fn claim_completing_watermark_folds_auto_proceeded_and_ignores_non_blocking_asks() {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
    let (_d, s) = fresh_store();
    let mk_ask = |rid: &str, kind: AskRecipientKind, blocking: bool, at: i64| RecordAskInput {
        request_id: Some(rid.into()),
        recipient_kind: kind,
        asker_session_id: "ses_child".into(),
        task_id: Some("bg_1".into()),
        parent_session_id: Some("ses_p".into()),
        owner_instance_id: None,
        question: "go?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(blocking),
        asked_at: Some(at),
    };

    // CASE A: AUTO-PROCEEDED blocking ask: its proceed time is a resolution boundary too (the
    // default decision was delivered to the child like an answer), so a claim whose decision
    // transcript predates the proceed MUST be blocked. The watermark CAS must fold auto_proceeded_at
    // (it was previously omitted, letting the task complete on the stale pre-proceed stop).
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.update_task_state(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("running".into()),
            ..Default::default()
        },
        1,
        1010,
    )
    .unwrap();
    AskStore::record(
        &s,
        &mk_ask("ask_p", AskRecipientKind::ParentSession, true, 1050),
    )
    .unwrap();
    assert!(s.mark_auto_proceeded("ask_p", 1200).unwrap());
    let to_completing = TaskStateUpdate {
        task_state: Some("completing".into()),
        status_snapshot: Some("completed".into()),
        completed_at: Some(1100),
        ..Default::default()
    };
    assert_eq!(
        s.claim_completing("bg_1", &to_completing, 2, 1150, 1250)
            .unwrap(),
        TaskCasOutcome::Lost,
        "an auto-proceeded blocking ask resolved after the watermark blocks the claim"
    );
    // Post-proceed transcript (watermark 1300 > 1200 proceed) → the claim applies.
    assert!(
        matches!(
            s.claim_completing("bg_1", &to_completing, 2, 1300, 1350)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ),
        "a post-proceed transcript completes"
    );

    // CASE B: a resolved NON-BLOCKING (user) ask must NOT make the watermark CAS lose: it never
    // blocked completion, so its resolution time is not a completion boundary. Before the fix the
    // blocking/parent filter was missing → a resolved user ask at the watermark stranded the task
    // `running` forever.
    let (_d2, s2) = fresh_store();
    s2.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s2.update_task_state(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("running".into()),
            ..Default::default()
        },
        1,
        1010,
    )
    .unwrap();
    AskStore::record(&s2, &mk_ask("ask_u", AskRecipientKind::User, false, 1050)).unwrap();
    s2.persist_answer("ask_u", "noted", 9_000).unwrap(); // resolved FAR after any plausible watermark
    assert!(
        matches!(
            s2.claim_completing("bg_1", &to_completing, 2, 1100, 1250)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ),
        "a resolved non-blocking user ask does not block completion"
    );
}

#[test]
fn list_by_owner_and_parent_filter_correctly() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p1", "prov_a"), 1000)
        .unwrap();
    s.record_task(&launch("bg_2", "ses_p1", "prov_b"), 1001)
        .unwrap();
    s.record_task(&launch("bg_3", "ses_p2", "prov_a"), 1002)
        .unwrap();

    let by_owner_a: Vec<_> = s
        .list_tasks_by_owner("prov_a")
        .unwrap()
        .into_iter()
        .map(|t| t.background_task_id)
        .collect();
    assert_eq!(by_owner_a, vec!["bg_1", "bg_3"]);
    let by_parent_1: Vec<_> = s
        .list_tasks_by_parent("ses_p1")
        .unwrap()
        .into_iter()
        .map(|t| t.background_task_id)
        .collect();
    assert_eq!(by_parent_1, vec!["bg_1", "bg_2"]);

    let page = s
        .list_tasks_by_parent_page(
            "ses_p1",
            ManagerTaskPageQuery {
                status: ManagerTaskListStatus::Active,
                order: ManagerTaskListOrder::Newest,
                limit: 1,
                offset: 1,
            },
        )
        .unwrap();
    assert_eq!(page.total_count, 2);
    assert_eq!(page.limit, 1);
    assert_eq!(page.offset, 1);
    assert_eq!(page.tasks.len(), 1);
    assert_eq!(page.tasks[0].background_task_id, "bg_1");
}

#[test]
fn nodark_child_projection_matches_the_full_history_terminal_filter() {
    let (_directory, store) = fresh_store();
    let parent = "ses_nodark_projection";

    let mut recovery_terminal = launch("bg_recovery_terminal", parent, "prov");
    recovery_terminal.task_state = Some("running".into());
    let recovery_terminal = store.record_task(&recovery_terminal, 1_000).unwrap();
    store
        .update_task_state(
            "bg_recovery_terminal",
            &TaskStateUpdate {
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            recovery_terminal.row_version,
            1_001,
        )
        .unwrap();

    for (index, terminal_state) in ["completed", "error", "cancelled", "interrupt"]
        .into_iter()
        .enumerate()
    {
        let mut input = launch(&format!("bg_task_state_{terminal_state}"), parent, "prov");
        input.task_state = Some(terminal_state.into());
        store.record_task(&input, 1_010 + index as i64).unwrap();
    }

    let mut null_state = launch("bg_null_state", parent, "prov");
    null_state.task_state = None;
    null_state.agent = Some("null-agent".into());
    store.record_task(&null_state, 1_020).unwrap();

    let mut active = launch("bg_active", parent, "prov");
    active.task_state = Some("running".into());
    active.agent = Some("active-agent".into());
    store.record_task(&active, 1_021).unwrap();

    store
        .record_task(&launch("bg_other_parent", "ses_other", "prov"), 1_022)
        .unwrap();

    let expected = store
        .list_tasks_by_parent(parent)
        .unwrap()
        .into_iter()
        .filter(|task| {
            task.recovery_state != "terminal"
                && !task.task_state.as_deref().is_some_and(|state| {
                    matches!(state, "completed" | "error" | "cancelled" | "interrupt")
                })
        })
        .map(|task| task.background_task_id)
        .collect::<Vec<_>>();
    let actual = store
        .list_nonterminal_children(parent)
        .unwrap()
        .into_iter()
        .map(|task| task.background_task_id)
        .collect::<Vec<_>>();

    assert_eq!(actual, expected);
    assert_eq!(actual, vec!["bg_null_state", "bg_active"]);
}

#[test]
fn list_non_terminal_excludes_terminal_tasks() {
    let (_d, s) = fresh_store();
    // bg_1 running, bg_2 pending, bg_3 will be terminalized.
    s.record_task(&launch("bg_1", "ses_p", "prov"), 1000)
        .unwrap();
    s.record_task(&launch("bg_2", "ses_p", "prov"), 1001)
        .unwrap();
    s.record_task(&launch("bg_3", "ses_p", "prov"), 1002)
        .unwrap();
    s.update_task_state(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("running".into()),
            status_snapshot: Some("running".into()),
            ..Default::default()
        },
        1,
        1100,
    )
    .unwrap();
    // Terminalize bg_3 (recovery_state→terminal + a terminal task_state).
    s.update_task_state(
        "bg_3",
        &TaskStateUpdate {
            task_state: Some("completed".into()),
            status_snapshot: Some("completed".into()),
            recovery_state: Some("terminal".into()),
            completed_at: Some(1200),
            ..Default::default()
        },
        1,
        1200,
    )
    .unwrap();

    let recoverable: Vec<_> = s
        .list_non_terminal_tasks()
        .unwrap()
        .into_iter()
        .map(|t| t.background_task_id)
        .collect();
    assert_eq!(
        recoverable,
        vec!["bg_1", "bg_2"],
        "the terminal task is excluded from rehydration"
    );
}

#[test]
fn irreparable_delivery_backfill_row_is_not_reselected_mutation_proof() {
    let (_d, s) = fresh_store();
    let item = s
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                prefrontal_core::work_graph::types::WorkItemType::Task,
                "irreparable delivery",
            ),
        )
        .unwrap();
    s.record_task(
        &RecordTaskInput {
            background_task_id: "bg_irreparable_delivery".into(),
            task_state: Some("completed".into()),
            status_snapshot: "completed".into(),
            ..Default::default()
        },
        1,
    )
    .unwrap();
    s.link_execution(&item.id, "bg_irreparable_delivery")
        .unwrap();
    assert_eq!(
        s.list_completed_work_missing_delivery_at(32, 1)
            .unwrap()
            .len(),
        1
    );
    s.record_completed_delivery_backfill_irreparable("bg_irreparable_delivery", 2)
        .unwrap();
    assert!(
        s.list_completed_work_missing_delivery_at(32, 2)
            .unwrap()
            .is_empty(),
        "removing the durable negative disposition must reselect the irreparable row"
    );
}

#[test]
fn pruned_owner_absent_worktree_backfill_row_is_not_reselected_mutation_proof() {
    let (_d, s) = fresh_store();
    let item = s
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                prefrontal_core::work_graph::types::WorkItemType::Task,
                "pruned owner delivery",
            ),
        )
        .unwrap();
    s.record_task(
        &RecordTaskInput {
            background_task_id: "bg_pruned_owner_delivery".into(),
            task_state: Some("completed".into()),
            status_snapshot: "completed".into(),
            owner_provider_id: Some("prov_pruned".into()),
            ..Default::default()
        },
        1,
    )
    .unwrap();
    s.link_execution(&item.id, "bg_pruned_owner_delivery")
        .unwrap();
    assert_eq!(
        s.list_completed_work_missing_delivery_at(32, 1)
            .unwrap()
            .len(),
        1
    );
    s.record_completed_delivery_backfill_disposition(
        "bg_pruned_owner_delivery",
        CompletedDeliveryBackfillDisposition::OwnerPrunedIrreparable,
        2,
    )
    .unwrap();
    assert!(
        s.list_completed_work_missing_delivery_at(32, 2)
            .unwrap()
            .is_empty(),
        "dropping the owner_pruned_irreparable write must reselect this pruned-owner row"
    );
}

#[test]
fn snapshot_result_is_write_once() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    // The snapshot only writes while the task is `completing` (the claim state): move it there.
    let rv = to_completing(&s, "bg_1");
    let _ = rv;

    let first = s
        .snapshot_result(&SnapshotTaskResultInput {
            background_task_id: "bg_1".into(),
            result_text: Some("partial".into()),
            snapshotted_at: 1200,
            source_session_id: "ses_host".into(),
            ..Default::default()
        })
        .unwrap()
        .expect("written while completing");
    assert_eq!(first.result_text.as_deref(), Some("partial"));

    // Write-once: a second snapshot does NOT overwrite the committed result (so a recovery
    // re-snapshot can never clobber what the original finalizer wrote). The returned row and
    // the stored row both stay the FIRST result.
    let second = s
        .snapshot_result(&SnapshotTaskResultInput {
            background_task_id: "bg_1".into(),
            result_text: Some("clobbered".into()),
            result_summary: Some("nope".into()),
            snapshotted_at: 1300,
            source_session_id: "ses_other".into(),
            ..Default::default()
        })
        .unwrap()
        .expect("row present (write-once returns the existing result)");
    assert_eq!(
        second.result_text.as_deref(),
        Some("partial"),
        "write-once: not overwritten"
    );
    assert_eq!(
        s.get_result("bg_1")
            .unwrap()
            .unwrap()
            .result_text
            .as_deref(),
        Some("partial")
    );
    assert_eq!(s.get_result("bg_1").unwrap().unwrap().result_summary, None);
}

// ── terminalize_with_intents ─────────────────────────────────────────────────
// Proves the durable-finalization mechanism against the REAL store APIs: the terminal
// CAS + intent inserts are ONE transaction, the intents are born reconcilable
// (next_reconcile_at NOT NULL), a recovery re-terminalize is idempotent, and a lost CAS
// writes NO intents.

fn notify_intent(effect_id: &str, owner: &str, due: i64) -> FinalizationIntentSpec {
    FinalizationIntentSpec {
        effect_id: effect_id.into(),
        effect_type: "notify_parent".into(),
        target_session: Some("ses_p".into()),
        owner_provider: owner.into(),
        intent_epoch: 7,
        transport: Some("in_process".into()),
        payload_json: "{\"wake\":true}".into(),
        next_reconcile_at: due,
        reconcile_deadline: Some(due + 60_000),
    }
}

fn to_completing(s: &AlfonsoCoreStore, id: &str) -> i64 {
    // running → completing claim, returning the row_version the terminal CAS must match.
    s.update_task_state(
        id,
        &TaskStateUpdate {
            task_state: Some("running".into()),
            status_snapshot: Some("running".into()),
            ..Default::default()
        },
        1,
        1001,
    )
    .unwrap();
    match s
        .update_task_state(
            id,
            &TaskStateUpdate {
                task_state: Some("completing".into()),
                ..Default::default()
            },
            2,
            1002,
        )
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        TaskCasOutcome::Lost => panic!("claim lost"),
    }
}

fn open_task_intent(task_id: &str, effect_id: &str, effect_type: &str) -> RecordIntentInput {
    RecordIntentInput {
        effect_id: effect_id.into(),
        task_id: Some(task_id.into()),
        effect_type: effect_type.into(),
        target_session: None,
        owner_provider: "prov_a".into(),
        intent_epoch: 1,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        reconcile_deadline: None,
    }
}

#[test]
fn terminal_error_sweeps_discover_orphan_intent_in_the_winning_transaction_mutation_proof() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_terminal_sweep", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.record_intent(
        &open_task_intent(
            "bg_terminal_sweep",
            "discover-orphan-bg_terminal_sweep",
            "discover_orphan",
        ),
        1001,
    )
    .unwrap();
    assert_eq!(s.count_unsettled_intents().unwrap().sent_pending, 1);

    let lost = s
        .terminalize_with_intents(
            "bg_terminal_sweep",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            99,
            &[],
            false,
            false,
            1002,
        )
        .unwrap();
    assert_eq!(lost, TaskCasOutcome::Lost);
    assert_eq!(
        s.get_intent("discover-orphan-bg_terminal_sweep")
            .unwrap()
            .unwrap()
            .status,
        EffectStatus::SentPending,
        "a lost terminal CAS must not settle effects owned by the winning writer"
    );

    let applied = s
        .terminalize_with_intents(
            "bg_terminal_sweep",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            1,
            &[],
            false,
            false,
            1003,
        )
        .unwrap();
    assert!(matches!(applied, TaskCasOutcome::Applied { .. }));
    let swept = s
        .get_intent("discover-orphan-bg_terminal_sweep")
        .unwrap()
        .unwrap();
    assert_eq!(swept.status, EffectStatus::Superseded);
    assert_eq!(swept.settled_at, Some(1003));
    assert_eq!(
        swept.terminal_reason.as_deref(),
        Some("task_terminal:error")
    );
    assert_eq!(
        s.count_unsettled_intents().unwrap().sent_pending,
        0,
        "the health snapshot source must stop counting the terminal task's dead intent"
    );
}

#[test]
fn direct_cancel_transition_sweeps_dead_session_prompt_mutation_proof() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_cancel_sweep", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.record_intent(
        &open_task_intent(
            "bg_cancel_sweep",
            "stall-nudge-bg_cancel_sweep",
            "prompt_session",
        ),
        1001,
    )
    .unwrap();

    let outcome = s
        .update_task_state(
            "bg_cancel_sweep",
            &TaskStateUpdate {
                task_state: Some("cancelled".into()),
                status_snapshot: Some("cancelled".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            1,
            1002,
        )
        .unwrap();
    assert!(matches!(outcome, TaskCasOutcome::Applied { .. }));
    let swept = s
        .get_intent("stall-nudge-bg_cancel_sweep")
        .unwrap()
        .unwrap();
    assert_eq!(swept.status, EffectStatus::Superseded);
    assert_eq!(
        swept.terminal_reason.as_deref(),
        Some("task_terminal:cancelled")
    );
}

#[test]
fn completed_task_preserves_pending_parent_notification_mutation_proof() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_notify_survives", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.record_intent(
        &open_task_intent(
            "bg_notify_survives",
            "notify-bg_notify_survives-r1",
            "notify_parent",
        ),
        1001,
    )
    .unwrap();

    let outcome = s
        .terminalize_with_intents(
            "bg_notify_survives",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            1,
            &[],
            false,
            false,
            1002,
        )
        .unwrap();
    assert!(matches!(outcome, TaskCasOutcome::Applied { .. }));
    let notify = s
        .get_intent("notify-bg_notify_survives-r1")
        .unwrap()
        .unwrap();
    assert_eq!(notify.status, EffectStatus::SentPending);
    assert_eq!(notify.settled_at, None);
    assert_eq!(notify.terminal_reason, None);
}

#[test]
fn terminalize_with_intents_commits_terminal_and_intents_atomically() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    let rv = to_completing(&s, "bg_1");

    let out = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                recovery_state: Some("terminal".into()),
                terminal_reason: Some("completed".into()),
                completed_at: Some(1003),
                ..Default::default()
            },
            rv,
            &[notify_intent("notify-bg_1", "prov_a", 1010)],
            false,
            false,
            1003,
        )
        .unwrap();
    assert!(
        matches!(out, TaskCasOutcome::Applied { .. }),
        "terminal CAS applied"
    );

    // Task is terminal.
    let t = s.get_task("bg_1").unwrap().unwrap();
    assert_eq!(t.task_state.as_deref(), Some("completed"));
    assert_eq!(t.recovery_state, "terminal");

    // AND the notify intent durably exists, born reconcilable (next_reconcile_at NOT NULL:
    // the exact gap the dispatch-path record_intent left).
    let intent = s
        .get_intent("notify-bg_1")
        .unwrap()
        .expect("intent persisted");
    assert_eq!(intent.status, EffectStatus::SentPending);
    assert_eq!(
        intent.next_reconcile_at,
        Some(1010),
        "born due for the finalization reconciler"
    );
    assert_eq!(intent.task_id.as_deref(), Some("bg_1"));

    // And the finalization reconciler's due-query actually returns it (the v3 #1 fix: the
    // current list_intents_due_for_reconcile filters next_reconcile_at IS NOT NULL).
    let due = s.list_intents_due_for_reconcile(2000, 50).unwrap();
    assert!(
        due.iter().any(|i| i.effect_id == "notify-bg_1"),
        "reconciler sees the intent"
    );
}

#[test]
fn terminalize_with_intents_lost_cas_writes_no_intents() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    to_completing(&s, "bg_1");

    // Stale expected_row_version → Lost. The intents must NOT be inserted (side effects belong
    // to whoever won the terminal transition); the whole txn rolls back.
    let out = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                ..Default::default()
            },
            1, // stale (real rv is 3 after to_completing)
            &[notify_intent("notify-bg_1", "prov_a", 1010)],
            false,
            false,
            1003,
        )
        .unwrap();
    assert_eq!(out, TaskCasOutcome::Lost);
    assert!(
        s.get_intent("notify-bg_1").unwrap().is_none(),
        "lost CAS inserted no intent"
    );
    assert_eq!(
        s.get_task("bg_1").unwrap().unwrap().task_state.as_deref(),
        Some("completing")
    );
}

#[test]
fn terminalize_with_intents_is_idempotent_on_reterminalize() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    let rv = to_completing(&s, "bg_1");

    let intents = [notify_intent("notify-bg_1", "prov_a", 1010)];
    let first = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            rv,
            &intents,
            false,
            false,
            1003,
        )
        .unwrap();
    assert!(matches!(first, TaskCasOutcome::Applied { .. }));

    // A recovery pass re-runs terminalize for an ALREADY-terminal row: the terminal CAS loses
    // (row_version moved), so it returns Lost, the whole txn rolls back, and the existing intent
    // is untouched (no duplicate, no clobber). [The intent upsert is a conditional ON CONFLICT DO
    // UPDATE that re-arms only retired rows; it never runs here because the CAS lost first.]
    let again = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                ..Default::default()
            },
            rv,
            &intents,
            false,
            false,
            1004,
        )
        .unwrap();
    assert_eq!(
        again,
        TaskCasOutcome::Lost,
        "re-terminalize at the old rv loses"
    );
    let intent = s.get_intent("notify-bg_1").unwrap().unwrap();
    assert_eq!(
        intent.created_at, 1003,
        "original intent untouched, not duplicated/clobbered"
    );
}

#[test]
fn terminalize_readback_requires_freshly_armed_intent_not_a_stale_completed_row() {
    // SPIKE proving the terminalize read-back reachability + the tightened invariant. The concern: a fresh
    // terminal commits while a STALE `completed` notify-{task_id} intent (same deterministic id)
    // exists, so eager dispatch reads the completed row and never re-wakes the parent. We construct
    // the adversarial precondition DIRECTLY (a completed intent of the id) and prove the invariant:
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    let rv = to_completing(&s, "bg_1");
    let intents = [notify_intent("notify-bg_1", "prov_a", 1010)];

    // (1) HAPPY PATH: a fresh terminal leaves the intent freshly-armed `sent_pending` (the upsert
    // inserts it), so the read-back passes and the terminal commits.
    let out = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                recovery_state: Some("terminal".into()),
                ..Default::default()
            },
            rv,
            &intents,
            false,
            false,
            1003,
        )
        .unwrap();
    assert!(matches!(out, TaskCasOutcome::Applied { .. }));
    assert_eq!(
        s.get_intent("notify-bg_1").unwrap().unwrap().status,
        EffectStatus::SentPending,
        "fresh terminal arms the intent"
    );

    // (2) REACHABILITY: settle that intent `completed` (as an eager dispatch would), then prove a
    // SECOND terminal at the SAME stale rv LOSES the CAS (the task is already terminal) BEFORE the
    // intent loop, so the stale `completed` row can never be committed-over. The intent stays
    // `completed`, untouched (no re-arm, no spurious sent_pending).
    s.settle_intent(
        "notify-bg_1",
        7,
        &IntentOutcome::Completed {
            result_json: "{}".into(),
        },
        1005,
    )
    .unwrap();
    let again = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                ..Default::default()
            },
            rv,
            &intents,
            false,
            false,
            1006,
        )
        .unwrap();
    assert_eq!(
        again,
        TaskCasOutcome::Lost,
        "a second terminal over a completed-intent task LOSES the CAS first"
    );
    assert_eq!(
        s.get_intent("notify-bg_1").unwrap().unwrap().status,
        EffectStatus::Completed,
        "the completed intent is untouched (CAS lost before the intent loop)"
    );
}

#[test]
fn terminalize_with_intents_inserts_multiple_intents() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    let rv = to_completing(&s, "bg_1");

    // A failure terminal carries BOTH an abort (may-leave-live-runner) and a notify (Failed).
    let abort = FinalizationIntentSpec {
        effect_type: "abort_session".into(),
        ..notify_intent("abort-bg_1", "prov_a", 1010)
    };
    let notify = notify_intent("notify-bg_1", "prov_a", 1010);
    s.terminalize_with_intents(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("error".into()),
            recovery_state: Some("terminal".into()),
            ..Default::default()
        },
        rv,
        &[abort, notify],
        false,
        false,
        1003,
    )
    .unwrap();

    assert_eq!(
        s.get_intent("abort-bg_1").unwrap().unwrap().effect_type,
        "abort_session"
    );
    assert_eq!(
        s.get_intent("notify-bg_1").unwrap().unwrap().effect_type,
        "notify_parent"
    );
    let due = s.list_intents_due_for_reconcile(2000, 50).unwrap();
    assert_eq!(
        due.iter()
            .filter(|i| i.task_id.as_deref() == Some("bg_1"))
            .count(),
        2
    );
}

#[test]
fn record_evaluation_round_trips() {
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();

    let ev = s
        .record_evaluation(&RecordTaskEvaluationInput {
            background_task_id: "bg_1".into(),
            outcome: "accept".into(),
            agent: Some("explore".into()),
            correctness: Some(92),
            code_quality: Some(88),
            notes: Some("clean".into()),
            created_at: 1400,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(ev.outcome, "accept");
    assert_eq!(ev.correctness, Some(92));
    assert_eq!(
        s.get_evaluation("bg_1").unwrap().unwrap().code_quality,
        Some(88)
    );
}

// ── prompt-claim store methods: tests that reproduce their races ──

fn prompt_intent(task: &str) -> FinalizationIntentSpec {
    FinalizationIntentSpec {
        effect_id: format!("steer-{task}-m1"),
        effect_type: "prompt_session".into(),
        target_session: Some("ses_host".into()),
        owner_provider: "prov_a".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{\"parts\":[]}".into(),
        next_reconcile_at: 9_000,
        reconcile_deadline: None,
    }
}

/// Drive a task to a TERMINAL (error) state WITH a bound session and a written result, returning the
/// current row_version: the precondition for a follow-up.
fn to_terminal_with_result(s: &AlfonsoCoreStore, id: &str) -> i64 {
    let rv = to_completing(s, id);
    s.snapshot_result(&SnapshotTaskResultInput {
        background_task_id: id.into(),
        result_text: Some("first run output".into()),
        snapshotted_at: 1200,
        source_session_id: "ses_host".into(),
        ..Default::default()
    })
    .unwrap();
    match s
        .update_task_state(
            id,
            &TaskStateUpdate {
                task_state: Some("error".into()),
                recovery_state: Some("terminal".into()),
                terminal_reason: Some("crashed".into()),
                completed_at: Some(1200),
                ..Default::default()
            },
            rv,
            1201,
        )
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        TaskCasOutcome::Lost => panic!("to-terminal CAS lost"),
    }
}

#[test]
fn running_session_replacement_atomically_resets_state_records_prompt_and_fences_old_sends() {
    let (_d, s) = fresh_store();
    s.record_task(
        &RecordTaskInput {
            background_task_id: "bg_context".into(),
            task_state: Some("running".into()),
            status_snapshot: "running".into(),
            substrate: Some("broca".into()),
            ..Default::default()
        },
        1000,
    )
    .unwrap();
    let task = s.get_task("bg_context").unwrap().unwrap();
    s.set_task_session("bg_context", "old-session", task.row_version, 1001)
        .unwrap();
    s.set_task_substrate_run_json(
        "bg_context",
        Some("{\"latest_run_id\":\"overflowed-run\"}"),
        1002,
    )
    .unwrap();
    s.record_intent(
        &RecordIntentInput {
            effect_id: "old-prompt".into(),
            task_id: Some("bg_context".into()),
            effect_type: "prompt_session".into(),
            target_session: Some("old-session".into()),
            owner_provider: "broca".into(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: "{}".into(),
            reconcile_deadline: None,
        },
        1003,
    )
    .unwrap();
    for (id, outcome) in [
        ("old-not-sent", IntentOutcome::NotSent),
        ("old-unknown", IntentOutcome::OutcomeUnknown),
        (
            "old-waiting",
            IntentOutcome::WaitingOnRun {
                run_id: "overflowed-run".into(),
            },
        ),
    ] {
        s.record_intent(
            &RecordIntentInput {
                effect_id: id.into(),
                task_id: Some("bg_context".into()),
                effect_type: "prompt_session".into(),
                target_session: Some("old-session".into()),
                owner_provider: "broca".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            1003,
        )
        .unwrap();
        s.settle_intent(id, 0, &outcome, 1004).unwrap();
    }
    let spec = FinalizationIntentSpec {
        effect_id: "fresh-context-prompt".into(),
        target_session: Some("new-session".into()),
        ..prompt_intent("bg_context")
    };
    let task = s.get_task("bg_context").unwrap().unwrap();
    for (version, old) in [
        (task.row_version - 1, "old-session"),
        (task.row_version, "wrong-session"),
    ] {
        assert_eq!(
            s.replace_running_task_session(
                "bg_context",
                version,
                old,
                "{}",
                "{\"handoff\":true}",
                &spec,
                2000
            )
            .unwrap(),
            TaskCasOutcome::Lost
        );
        assert_eq!(s.get_task("bg_context").unwrap().unwrap(), task);
        assert!(s.get_intent("fresh-context-prompt").unwrap().is_none());
        assert_eq!(
            s.get_intent("old-prompt").unwrap().unwrap().status,
            EffectStatus::SentPending
        );
    }
    assert!(matches!(
        s.replace_running_task_session(
            "bg_context",
            task.row_version,
            "old-session",
            "{}",
            "{\"handoff\":true}",
            &spec,
            2000
        )
        .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let replaced = s.get_task("bg_context").unwrap().unwrap();
    assert_eq!(replaced.session_id.as_deref(), Some("new-session"));
    // The new run starts empty apart from the replaced session's history,
    // which keeps each session's runs listed separately on the work row.
    assert_eq!(
        replaced.substrate_run_json.as_deref(),
        Some(
            r#"{"session_executions":[{"raw_session":"old-session","run_ids":["overflowed-run"]}]}"#
        )
    );
    assert_eq!(
        replaced.progress_json.as_deref(),
        Some("{\"handoff\":true}")
    );
    assert_eq!(replaced.started_at, Some(2000));
    assert!(s.get_task_by_session("old-session").unwrap().is_none());
    for id in ["old-prompt", "old-not-sent", "old-unknown", "old-waiting"] {
        assert_eq!(
            s.get_intent(id).unwrap().unwrap().status,
            EffectStatus::Superseded,
            "retire {id}"
        );
    }
    assert_eq!(
        s.get_intent("fresh-context-prompt")
            .unwrap()
            .unwrap()
            .target_session,
        spec.target_session
    );
    assert_eq!(
        s.replace_running_task_session(
            "bg_context",
            replaced.row_version,
            "old-session",
            "{}",
            "{}",
            &spec,
            2001
        )
        .unwrap(),
        TaskCasOutcome::Lost
    );
    s.update_task_state(
        "bg_context",
        &TaskStateUpdate {
            task_state: Some("error".into()),
            ..Default::default()
        },
        replaced.row_version,
        2002,
    )
    .unwrap();
    let terminal = s.get_task("bg_context").unwrap().unwrap();
    let third = FinalizationIntentSpec {
        effect_id: "third-prompt".into(),
        target_session: Some("third-session".into()),
        ..spec
    };
    assert_eq!(
        s.replace_running_task_session(
            "bg_context",
            terminal.row_version,
            "new-session",
            "{}",
            "{}",
            &third,
            2003
        )
        .unwrap(),
        TaskCasOutcome::Lost
    );
    assert!(s.get_intent("third-prompt").unwrap().is_none());
}

#[test]
fn work_graph_first_start_tracks_direct_and_queued_store_launches() {
    let (d, s) = fresh_store();
    let clock = rusqlite::Connection::open_with_flags(
        d.join("mgr.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let first_start = |id: &str| -> Option<i64> {
        clock
            .query_row(
                "SELECT first_started_at FROM manager_task WHERE background_task_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    };
    for id in ["bg_direct", "bg_queued"] {
        let input = RecordTaskInput {
            queued_at: Some(1000),
            ..launch(id, "ses_p", "prov_a")
        };
        let task = s.record_task(&input, 1000).unwrap();
        assert_eq!(task.started_at, None);
        assert_eq!(first_start(id), None);
    }

    // Queued launches remain pending in the store. Drive the start writes
    // immediately for one launch and later for the other; runtime slot
    // acquisition is outside this store test.
    for (id, started) in [("bg_direct", 1100), ("bg_queued", 2100)] {
        let task = s.get_task(id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("pending"));
        assert_eq!(task.started_at, None);
        assert_eq!(first_start(id), None);
        let update = |update: &TaskStateUpdate, at: i64| {
            let version = s.get_task(id).unwrap().unwrap().row_version;
            assert!(matches!(
                s.update_task_state(id, update, version, at).unwrap(),
                TaskCasOutcome::Applied { .. }
            ));
        };
        update(
            &TaskStateUpdate {
                task_state: Some("starting".into()),
                status_snapshot: Some("pending".into()),
                ..Default::default()
            },
            started - 10,
        );
        bind_session(&s, id, &format!("ses_host_{id}"), started - 5);
        update(
            &TaskStateUpdate {
                task_state: Some("running".into()),
                status_snapshot: Some("running".into()),
                started_at: Some(started),
                ..Default::default()
            },
            started,
        );
        let task = s.get_task(id).unwrap().unwrap();
        assert_eq!(task.started_at, Some(started));
        assert_eq!(first_start(id), task.started_at);

        update(
            &TaskStateUpdate {
                task_state: Some("completing".into()),
                ..Default::default()
            },
            started + 100,
        );
        update(
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                recovery_state: Some("terminal".into()),
                completed_at: Some(started + 200),
                ..Default::default()
            },
            started + 200,
        );
    }
    for (id, started, revived) in [("bg_direct", 1100, 3000), ("bg_queued", 2100, 4000)] {
        let task = s.get_task(id).unwrap().unwrap();
        let prompt = FinalizationIntentSpec {
            target_session: task.session_id.clone(),
            ..prompt_intent(id)
        };
        assert!(matches!(
            s.claim_follow_up(id, task.row_version, &prompt, revived)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert_eq!(s.get_task(id).unwrap().unwrap().started_at, Some(revived));
        assert_eq!(
            first_start(id),
            Some(started),
            "{id}: revival must preserve the first start"
        );
    }
}

#[test]
fn claim_follow_up_clears_terminal_fields_and_preserves_delivery_history() {
    // A follow-up flips terminal→running, and because update_task_state is all COALESCE it cannot
    // clear terminal fields: claim_follow_up must hard-set them to NULL. The prior declaration stays
    // readable while the revision is in flight and the next completion appends a new declaration.
    let (d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_1", "ses_host", 1, 1001).unwrap();
    let clock = rusqlite::Connection::open(d.join("mgr.db")).unwrap();
    clock.execute("UPDATE manager_task SET task_state='running',started_at=1001 WHERE background_task_id='bg_1'", []).unwrap();
    let rv = to_terminal_with_result(&s, "bg_1");
    assert!(
        s.get_result("bg_1").unwrap().is_some(),
        "first run wrote a result"
    );

    let out = s
        .claim_follow_up("bg_1", rv, &prompt_intent("bg_1"), 2000)
        .unwrap();
    let follow_up_row_version = match out {
        TaskCasOutcome::Applied { row_version } => row_version,
        TaskCasOutcome::Lost => panic!("follow-up claim must win"),
    };

    let t = s.get_task("bg_1").unwrap().unwrap();
    assert_eq!(t.task_state.as_deref(), Some("running"), "back to running");
    assert_eq!(t.recovery_state, "live");
    assert_eq!(
        t.completed_at, None,
        "completed_at HARD-cleared (COALESCE could not)"
    );
    assert_eq!(t.terminal_reason, None, "terminal_reason HARD-cleared");
    assert_eq!(t.last_error, None, "last_error HARD-cleared");
    assert_eq!(t.started_at, Some(2000), "started_at reset to the new run");
    let first_start: Option<i64> = clock
        .query_row(
            "SELECT first_started_at FROM manager_task WHERE background_task_id='bg_1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        first_start,
        Some(1001),
        "follow-up preserves the first execution start"
    );
    assert_eq!(
        s.get_result("bg_1")
            .unwrap()
            .unwrap()
            .result_text
            .as_deref(),
        Some("first run output"),
        "the prior delivery remains visible until its replacement lands"
    );

    let completing_version = match s
        .update_task_state(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completing".into()),
                status_snapshot: Some("completing".into()),
                ..Default::default()
            },
            follow_up_row_version,
            2_001,
        )
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        TaskCasOutcome::Lost => panic!("follow-up completion claim must win"),
    };
    s.snapshot_result(&SnapshotTaskResultInput {
        background_task_id: "bg_1".into(),
        result_text: Some("second run output".into()),
        snapshotted_at: 2_002,
        source_session_id: "ses_host".into(),
        ..Default::default()
    })
    .unwrap();
    let declarations = s.list_task_result_declarations("bg_1").unwrap();
    assert_eq!(declarations.len(), 2, "both declarations remain readable");
    assert_eq!(
        declarations[0].result_text.as_deref(),
        Some("first run output")
    );
    assert_eq!(
        declarations[1].result_text.as_deref(),
        Some("second run output")
    );
    assert_eq!(
        s.get_result("bg_1").unwrap().unwrap(),
        declarations[1],
        "the ordinary result read projects the newest declaration"
    );
    let _ = completing_version;

    // The prompt intent was inserted in the same tx and is armed for delivery.
    assert_eq!(
        s.count_unsettled_intents().unwrap().sent_pending,
        1,
        "the prompt_session intent is armed"
    );
}

#[test]
fn follow_up_retire_never_reaches_another_tasks_finalization_intents() {
    // `_` is a LIKE wildcard and the run pattern is open-ended, so the id patterns
    // for task bg_1 also match ids minted for task bgX1 (and any id that merely
    // starts with notify-bg_1-r). The retire must be fenced on task_id.
    let (_d, s) = fresh_store();
    for (task, provider) in [("bg_1", "prov_a"), ("bgX1", "prov_b")] {
        s.record_task(&launch(task, "ses_p", provider), 1000)
            .unwrap();
        s.set_task_session(task, &format!("ses_{task}"), 1, 1001)
            .unwrap();
        let t = s.get_task(task).unwrap().unwrap();
        let out = s
            .terminalize_with_intents(
                task,
                &TaskStateUpdate {
                    task_state: Some("completed".into()),
                    status_snapshot: Some("completed".into()),
                    recovery_state: Some("terminal".into()),
                    terminal_reason: Some("completed".into()),
                    completed_at: Some(1200),
                    ..Default::default()
                },
                t.row_version,
                &[
                    notify_intent(&format!("notify-{task}-r1000"), provider, 1210),
                    notify_intent(&format!("abort-{task}-r1000"), provider, 1210),
                ],
                false,
                false,
                1200,
            )
            .unwrap();
        assert!(
            matches!(out, TaskCasOutcome::Applied { .. }),
            "{task} terminal"
        );
    }
    let rv = s.get_task("bg_1").unwrap().unwrap().row_version;
    assert!(matches!(
        s.claim_follow_up("bg_1", rv, &prompt_intent("bg_1"), 2000)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert_eq!(
        s.get_intent("abort-bg_1-r1000").unwrap().unwrap().status,
        EffectStatus::Superseded,
        "the revived task's own stale side effect is retired"
    );
    for id in ["notify-bgX1-r1000", "abort-bgX1-r1000"] {
        assert_eq!(
            s.get_intent(id).unwrap().unwrap().status,
            EffectStatus::SentPending,
            "{id} belongs to another task and must stay pending"
        );
    }
}

#[test]
fn follow_up_run_gets_a_fresh_armed_notify_and_stale_unsettled_intents_are_retired() {
    // The follow-up-no-notification bug, both layers: run 1's terminal settles its notify
    // `completed`: in the module intent log AND in the plugin's durable effect dedup, both keyed
    // by effect_id. A run-STABLE id made run 2's wake a no-op at both layers (intent upsert
    // re-arms only retired rows; the plugin dedup replay-serves an executed id without host I/O).
    // The fix is RUN-SCOPED ids (notify-{task}-r{started_at}); claim_follow_up's remaining duty is
    // retiring stale UNSETTLED old-run intents (a pending run-1 wake must not fire for a task the
    // parent just revived) while leaving settled history untouched.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_1", "ses_host", 1, 1001).unwrap();
    // Run 1 terminalizes with its run-scoped notify; the wake DELIVERS (settles completed at the
    // matching epoch). Also leave an UNSETTLED run-scoped abort (an undelivered side effect).
    let rv = {
        let t = s.get_task("bg_1").unwrap().unwrap();
        let out = s
            .terminalize_with_intents(
                "bg_1",
                &TaskStateUpdate {
                    task_state: Some("completed".into()),
                    status_snapshot: Some("completed".into()),
                    recovery_state: Some("terminal".into()),
                    terminal_reason: Some("completed".into()),
                    completed_at: Some(1200),
                    ..Default::default()
                },
                t.row_version,
                &[
                    notify_intent("notify-bg_1-r1000", "prov_a", 1210),
                    notify_intent("abort-bg_1-r1000", "prov_a", 1210),
                ],
                false,
                false,
                1200,
            )
            .unwrap();
        match out {
            TaskCasOutcome::Applied { row_version } => row_version,
            _ => panic!("terminal lost"),
        }
    };
    // intent_epoch is 7 in the helper: settle at the SAME epoch so the settle actually applies.
    let settled = s
        .settle_intent(
            "notify-bg_1-r1000",
            7,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            1300,
        )
        .unwrap();
    assert!(
        matches!(settled, SettleOutcome::Applied),
        "run 1's notify settle applied: {settled:?}"
    );

    // Follow-up claim: retires the UNSETTLED old-run abort; PRESERVES the completed notify history.
    let rv2 = match s
        .claim_follow_up("bg_1", rv, &prompt_intent("bg_1"), 2000)
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        other => panic!("follow-up claim lost: {other:?}"),
    };
    assert_eq!(
        s.get_intent("abort-bg_1-r1000").unwrap().unwrap().status,
        EffectStatus::Superseded,
        "unsettled old-run side effect is retired (must not fire post-revive)"
    );
    assert_eq!(
        s.get_intent("notify-bg_1-r1000").unwrap().unwrap().status,
        EffectStatus::Completed,
        "delivered old-run notify stays completed (history preserved)"
    );

    // Run 2 terminalizes with a FRESH run-scoped id → inserts armed, no dedup collision possible.
    let rv3 = match s
        .update_task_state(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completing".into()),
                ..Default::default()
            },
            rv2,
            2100,
        )
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        _ => panic!("to completing lost"),
    };
    let out = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                recovery_state: Some("terminal".into()),
                terminal_reason: Some("completed".into()),
                completed_at: Some(2200),
                ..Default::default()
            },
            rv3,
            &[notify_intent("notify-bg_1-r2000", "prov_a", 2210)],
            false,
            false,
            2200,
        )
        .unwrap();
    assert!(
        matches!(out, TaskCasOutcome::Applied { .. }),
        "run 2 terminal applied"
    );
    let intent = s.get_intent("notify-bg_1-r2000").unwrap().unwrap();
    assert_eq!(
        intent.status,
        EffectStatus::SentPending,
        "run 2's fresh notify is ARMED"
    );
    assert_eq!(
        intent.next_reconcile_at,
        Some(2210),
        "born due → the parent gets the follow-up wake"
    );
}

/// Reviving a task retires its old run's unsettled notify, except one the Pi plugin has
/// reported as held in Pi's own queue: that one will be printed when the running turn ends
/// whatever core decides, so it stays pending for its acknowledgement to settle.
#[test]
fn claim_follow_up_keeps_a_notify_pi_holds_in_its_queue() {
    let (_d, s) = fresh_store();
    for task in ["bg_1", "bg_2"] {
        s.record_task(&launch(task, "ses_p", "prov_a"), 1000)
            .unwrap();
        s.set_task_session(task, &format!("ses_{task}"), 1, 1001)
            .unwrap();
        let t = s.get_task(task).unwrap().unwrap();
        let out = s
            .terminalize_with_intents(
                task,
                &TaskStateUpdate {
                    task_state: Some("error".into()),
                    status_snapshot: Some("error".into()),
                    recovery_state: Some("terminal".into()),
                    terminal_reason: Some("crashed".into()),
                    completed_at: Some(1200),
                    ..Default::default()
                },
                t.row_version,
                &[notify_intent(
                    &format!("notify-{task}-r1000"),
                    "pi-plugin:ses_p",
                    1210,
                )],
                false,
                false,
                1200,
            )
            .unwrap();
        assert!(matches!(out, TaskCasOutcome::Applied { .. }), "{task}");
    }
    s.seed_legacy_host_queued_intent("notify-bg_1-r1000", 1500)
        .unwrap();
    for task in ["bg_1", "bg_2"] {
        let rv = s.get_task(task).unwrap().unwrap().row_version;
        assert!(matches!(
            s.claim_follow_up(task, rv, &prompt_intent(task), 2000)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
    }
    assert_eq!(
        s.get_intent("notify-bg_1-r1000").unwrap().unwrap().status,
        EffectStatus::SentPending,
        "a notify Pi holds in its queue stays pending across the revival"
    );
    assert_eq!(
        s.get_intent("notify-bg_2-r1000").unwrap().unwrap().status,
        EffectStatus::Superseded,
        "a notify Pi never reported queued is still retired"
    );
}

#[test]
fn claim_follow_up_is_lost_on_a_finalized_task() {
    // finalized_at present → not promptable; the CAS requires finalized_at IS NULL.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_1", "ses_host", 1, 1001).unwrap();
    let rv = to_terminal_with_result(&s, "bg_1");
    assert!(s.mark_finalized("bg_1", 1300).unwrap(), "finalized");
    let out = s
        .claim_follow_up("bg_1", rv, &prompt_intent("bg_1"), 2000)
        .unwrap();
    assert!(
        matches!(out, TaskCasOutcome::Lost),
        "a finalized task cannot be followed up: {out:?}"
    );
    assert_eq!(
        s.count_unsettled_intents().unwrap().sent_pending,
        0,
        "no intent written on a lost claim"
    );
}

#[test]
fn mark_finalized_if_terminal_loses_to_a_concurrent_follow_up() {
    // The race: finalize_precondition reads terminal, then a follow-up flips the task to
    // running BEFORE the latch. mark_finalized_if_terminal must LOSE (TaskActive), not finalize a
    // live revived task. Simulate by doing the follow-up first, then the latch.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_1", "ses_host", 1, 1001).unwrap();
    let rv = to_terminal_with_result(&s, "bg_1");

    // Follow-up wins the race (task is now running).
    assert!(matches!(
        s.claim_follow_up("bg_1", rv, &prompt_intent("bg_1"), 2000)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));

    // The finalize latch now sees a non-terminal task → TaskActive (does NOT finalize).
    assert_eq!(
        s.mark_finalized_if_terminal("bg_1", FinalizeDisposition::Accept, 2100)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::TaskActive
    );
    assert_eq!(
        s.get_task("bg_1").unwrap().unwrap().finalized_at,
        None,
        "a revived task is NOT finalized"
    );

    // On a genuinely terminal task it latches; a second call is AlreadyFinalized.
    s.record_task(&launch("bg_2", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_2", "ses_host2", 1, 1001).unwrap();
    to_terminal_with_result(&s, "bg_2");
    assert_eq!(
        s.mark_finalized_if_terminal("bg_2", FinalizeDisposition::Accept, 2200)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );
    assert_eq!(
        s.mark_finalized_if_terminal("bg_2", FinalizeDisposition::Accept, 2300)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::AlreadyFinalized
    );
}

#[test]
fn claim_resume_revives_a_detached_session_with_a_prompt_intent() {
    // A detached task with a live bound session → running, prompt intent inserted atomically.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_1", "ses_host", 1, 1001).unwrap();
    s.update_task_state(
        "bg_1",
        &TaskStateUpdate {
            task_state: Some("running".into()),
            status_snapshot: Some("running".into()),
            ..Default::default()
        },
        2,
        1002,
    )
    .unwrap();
    let rv = match s
        .update_task_state(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("detached_running".into()),
                ..Default::default()
            },
            3,
            1003,
        )
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        TaskCasOutcome::Lost => panic!("detach CAS lost"),
    };

    let out = s
        .claim_resume("bg_1", rv, &prompt_intent("bg_1"), 2000)
        .unwrap();
    assert!(
        matches!(out, TaskCasOutcome::Applied { .. }),
        "resume claim wins: {out:?}"
    );
    let t = s.get_task("bg_1").unwrap().unwrap();
    assert_eq!(t.task_state.as_deref(), Some("running"));
    assert_eq!(t.started_at, Some(2000));
    assert_eq!(
        s.count_unsettled_intents().unwrap().sent_pending,
        1,
        "prompt intent armed"
    );

    // A stale row_version loses and writes nothing.
    assert!(matches!(
        s.claim_resume("bg_1", rv, &prompt_intent("bg_1"), 2100)
            .unwrap(),
        TaskCasOutcome::Lost
    ));
}

#[test]
fn module_config_round_trips_and_upserts() {
    let (_dir, s) = fresh_store();

    // Absent key reads as None (boot with nothing pushed yet).
    assert_eq!(s.load_module_config("concurrency").unwrap(), None);

    s.save_module_config("concurrency", r#"{"providers":{"openai":25}}"#, 1000)
        .unwrap();
    assert_eq!(
        s.load_module_config("concurrency").unwrap().as_deref(),
        Some(r#"{"providers":{"openai":25}}"#)
    );

    // A re-push replaces the stored payload (last-write-wins upsert).
    s.save_module_config("concurrency", r#"{"providers":{"openai":10}}"#, 2000)
        .unwrap();
    assert_eq!(
        s.load_module_config("concurrency").unwrap().as_deref(),
        Some(r#"{"providers":{"openai":10}}"#)
    );

    // Keys are independent.
    s.save_module_config("worktrees", r#"{"inactiveTimeoutMs":0}"#, 3000)
        .unwrap();
    assert_eq!(
        s.load_module_config("worktrees").unwrap().as_deref(),
        Some(r#"{"inactiveTimeoutMs":0}"#)
    );
    assert_eq!(
        s.load_module_config("concurrency").unwrap().as_deref(),
        Some(r#"{"providers":{"openai":10}}"#)
    );
}

#[test]
fn pool_reservation_allocates_monotonic_names_and_cas_states() {
    let (_d, s) = fresh_store();
    let first = s
        .reserve_worktree_pool_slot("/repo", "/pool/repo-key", "alfonso/pool/", "fill-1", 1000)
        .unwrap();
    assert_eq!(first.path, "/pool/repo-key/pool-0");
    assert_eq!(first.branch, "alfonso/pool/0");
    assert_eq!(
        s.transition_worktree_pool(
            first.pool_id,
            first.row_version,
            prefrontal_core::manager::store::WorktreePoolState::Reserved,
            prefrontal_core::manager::store::WorktreePoolState::Filling,
            1001,
        )
        .unwrap(),
        prefrontal_core::manager::store::WorktreePoolCasOutcome::Applied { row_version: 2 }
    );
    let second = s
        .reserve_worktree_pool_slot("/repo", "/pool/repo-key", "alfonso/pool/", "fill-2", 1002)
        .unwrap();
    assert_eq!(second.path, "/pool/repo-key/pool-1");
    assert_eq!(second.branch, "alfonso/pool/1");
    assert_eq!(
        s.transition_worktree_pool(
            first.pool_id,
            1,
            prefrontal_core::manager::store::WorktreePoolState::Reserved,
            prefrontal_core::manager::store::WorktreePoolState::Ready,
            1003,
        )
        .unwrap(),
        prefrontal_core::manager::store::WorktreePoolCasOutcome::Lost { current: Some(2) }
    );
}

#[test]
fn a_new_pool_slot_skips_a_number_whose_folder_exists() {
    let (_d, s) = fresh_store();
    let folders = ScratchDir::new("pool-taken-number");
    // A worker took over `pool-0` after the backup that this store came from.
    std::fs::create_dir(folders.join("pool-0")).unwrap();
    let prefix = folders.path().to_str().unwrap();
    let reserve = |token| {
        s.reserve_worktree_pool_slot("/repo", prefix, "alfonso/pool/", token, 1000)
            .unwrap()
            .branch
    };
    assert_eq!(reserve("fill-1"), "alfonso/pool/1");
    assert_eq!(reserve("fill-2"), "alfonso/pool/2");
}

#[test]
fn a_pool_prefix_that_is_a_file_does_not_consume_a_slot() {
    let (_d, s) = fresh_store();
    let folders = ScratchDir::new("pool-invalid-prefix");
    let blocked = folders.join("repo-key");
    std::fs::write(&blocked, b"not a pool folder").unwrap();
    let prefix = blocked.to_str().unwrap();
    let reserve = || s.reserve_worktree_pool_slot("/repo", prefix, "alfonso/pool/", "fill", 1000);
    assert!(reserve().is_err());
    std::fs::remove_file(&blocked).unwrap();
    assert_eq!(reserve().unwrap().branch, "alfonso/pool/0");
}

#[test]
fn pool_reservation_persists_project_root_ownership_and_binding() {
    let (_d, s) = fresh_store();
    let binding = r#"{"projectId":"project","root":"/root-b","registrationEpoch":"epoch"}"#;
    let a = s
        .reserve_owned_worktree_pool_slot(
            "/root-a",
            Some("project"),
            None,
            "/pool/a",
            "alfonso/pool/",
            "a",
            1000,
        )
        .unwrap();
    let b = s
        .reserve_owned_worktree_pool_slot(
            "/root-b",
            Some("project"),
            Some(binding),
            "/pool/b",
            "alfonso/pool/",
            "b",
            1000,
        )
        .unwrap();
    let root_a = s.list_worktree_pool_slots(Some("/root-a")).unwrap();
    let root_b = s.list_worktree_pool_slots(Some("/root-b")).unwrap();
    assert_eq!(root_a.len(), 1);
    assert_eq!(root_b.len(), 1);
    assert_eq!(root_a[0].pool_id, a.pool_id);
    assert_eq!(root_b[0].pool_id, b.pool_id);
    assert_eq!(root_b[0].project_id.as_deref(), Some("project"));
    assert_eq!(root_b[0].execution_binding_json.as_deref(), Some(binding));
    assert_eq!(
        s.get_worktree_pool_slot(b.pool_id).unwrap().unwrap(),
        root_b[0]
    );
}

#[test]
fn pool_adoption_commits_full_task_record_and_pool_consumption_atomically() {
    let (_d, s) = fresh_store();
    let mut input = launch("bg_adopt", "ses_parent", "prov_a");
    input.task_state = Some("starting".into());
    input.worktree_json = Some(fixture_worktree(
        serde_json::json!({
            "path": "/cold/bg_adopt",
            "branch": "alfonso/task/bg_adopt-build",
            "baseSha": "base",
            "repoRoot": "/repo",
            "pendingCreate": true,
            "hydrationPending": true
        })
        .to_string(),
    ));
    let task = s.record_task(&input, 1000).unwrap();
    let slot = s
        .reserve_worktree_pool_slot("/repo", "/pool/repo-key", "alfonso/pool/", "fill", 1000)
        .unwrap();
    s.transition_worktree_pool(
        slot.pool_id,
        slot.row_version,
        prefrontal_core::manager::store::WorktreePoolState::Reserved,
        prefrontal_core::manager::store::WorktreePoolState::Filling,
        1001,
    )
    .unwrap();
    s.publish_worktree_pool_ready(slot.pool_id, 2, "fill", "pool-sha", "digest", 1002)
        .unwrap();
    s.claim_worktree_pool_acquire(slot.pool_id, 3, r#"{"task_id":"bg_adopt"}"#, 1003)
        .unwrap();

    let materialized = serde_json::json!({
        "path": slot.path,
        "branch": "alfonso/task/bg_adopt-build",
        "baseSha": "base",
        "repoRoot": "/repo",
        "pendingCreate": false,
        "hydrationPending": false,
        "hydratedPaths": ["node_modules"],
        "hydrationErrors": []
    })
    .to_string();
    assert_eq!(
        s.adopt_worktree_pool_slot(
            "bg_adopt",
            task.worktree_version,
            "/cold/bg_adopt",
            &materialized,
            slot.pool_id,
            4,
            1004,
        )
        .unwrap(),
        prefrontal_core::manager::store::WorktreePoolAdoptionOutcome::Applied {
            task_worktree_version: 2,
            pool_row_version: 5,
        }
    );
    let adopted = s.get_task("bg_adopt").unwrap().unwrap();
    let adopted: serde_json::Value =
        serde_json::from_str(adopted.worktree_json.as_deref().unwrap()).unwrap();
    let planned: serde_json::Value =
        serde_json::from_str(input.worktree_json.as_deref().unwrap()).unwrap();
    assert_eq!(adopted["projectId"], planned["projectId"]);
    assert_eq!(adopted["projectIdProvisional"], false);
    assert_eq!(
        adopted["projectIdProvisionalSince"],
        serde_json::Value::Null
    );
    let mut expected: serde_json::Value = serde_json::from_str(&materialized).unwrap();
    for field in [
        "projectId",
        "projectIdProvisional",
        "projectIdProvisionalSince",
    ] {
        expected[field] = planned[field].clone();
    }
    assert_eq!(adopted, expected);
    assert_eq!(
        s.get_worktree_pool_slot(slot.pool_id)
            .unwrap()
            .unwrap()
            .state,
        prefrontal_core::manager::store::WorktreePoolState::Consumed
    );
}

#[test]
fn pool_adoption_starts_the_next_epoch_of_the_live_worker_scope() {
    // The daemon fixes a scope's folder per epoch, so a worker scope already
    // published with the planned checkout can only name the adopted pool slot
    // under a higher epoch of the same ref.
    let (_d, s) = fresh_store();
    let mut input = launch("bg_adopt_epoch", "ses_parent", "prov_a");
    input.task_state = Some("starting".into());
    input.scope_workdir = Some("/cold/bg_adopt_epoch".into());
    input.worktree_json = Some(fixture_worktree(
        serde_json::json!({
            "path": "/cold/bg_adopt_epoch",
            "branch": "alfonso/task/bg_adopt_epoch-build",
            "baseSha": "base",
            "repoRoot": "/repo",
            "pendingCreate": true
        })
        .to_string(),
    ));
    let task = s.record_task(&input, 1000).unwrap();
    let before = s.session_scope_for_task("bg_adopt_epoch").unwrap().unwrap();
    let slot = s
        .reserve_worktree_pool_slot("/repo", "/pool/repo-key", "alfonso/pool/", "fill", 1000)
        .unwrap();
    s.transition_worktree_pool(
        slot.pool_id,
        slot.row_version,
        prefrontal_core::manager::store::WorktreePoolState::Reserved,
        prefrontal_core::manager::store::WorktreePoolState::Filling,
        1001,
    )
    .unwrap();
    s.publish_worktree_pool_ready(slot.pool_id, 2, "fill", "pool-sha", "digest", 1002)
        .unwrap();
    s.claim_worktree_pool_acquire(slot.pool_id, 3, "{}", 1003)
        .unwrap();
    let materialized = serde_json::json!({
        "path": slot.path,
        "branch": "alfonso/task/bg_adopt_epoch-build",
        "baseSha": "base",
        "repoRoot": "/repo",
        "pendingCreate": false
    })
    .to_string();
    assert!(matches!(
        s.adopt_worktree_pool_slot(
            "bg_adopt_epoch",
            task.worktree_version,
            "/cold/bg_adopt_epoch",
            &materialized,
            slot.pool_id,
            4,
            1004,
        )
        .unwrap(),
        prefrontal_core::manager::store::WorktreePoolAdoptionOutcome::Applied { .. }
    ));
    let after = s.session_scope_for_task("bg_adopt_epoch").unwrap().unwrap();
    assert_eq!(after.scope_ref, before.scope_ref);
    assert_eq!(after.scope_epoch, before.scope_epoch + 1);
    assert_eq!(after.removed_at, None);
    assert_eq!(
        (after.kind, after.harness, after.bound_session, after.parent),
        (
            before.kind,
            before.harness,
            before.bound_session,
            before.parent
        )
    );
}

#[test]
fn pool_adoption_cas_loss_leaves_both_rows_unchanged() {
    let (_d, s) = fresh_store();
    let mut input = launch("bg_adopt_loss", "ses_parent", "prov_a");
    input.task_state = Some("starting".into());
    input.worktree_json = Some(fixture_worktree(
        serde_json::json!({
            "path": "/cold/bg_adopt_loss",
            "branch": "alfonso/task/bg_adopt_loss-build",
            "baseSha": "base",
            "repoRoot": "/repo",
            "pendingCreate": true
        })
        .to_string(),
    ));
    let task = s.record_task(&input, 1000).unwrap();
    let slot = s
        .reserve_worktree_pool_slot("/repo", "/pool/repo-key", "alfonso/pool/", "fill", 1000)
        .unwrap();
    s.transition_worktree_pool(
        slot.pool_id,
        1,
        prefrontal_core::manager::store::WorktreePoolState::Reserved,
        prefrontal_core::manager::store::WorktreePoolState::Filling,
        1001,
    )
    .unwrap();
    s.publish_worktree_pool_ready(slot.pool_id, 2, "fill", "pool-sha", "digest", 1002)
        .unwrap();
    s.claim_worktree_pool_acquire(slot.pool_id, 3, "{}", 1003)
        .unwrap();
    let before = s.get_task("bg_adopt_loss").unwrap().unwrap();
    let result = s
        .adopt_worktree_pool_slot(
            "bg_adopt_loss",
            task.worktree_version,
            "/wrong-planned-path",
            r#"{"path":"/pool/repo-key/pool-0","repoRoot":"/repo","branch":"alfonso/task/bg_adopt_loss-build","baseSha":"base","pendingCreate":false}"#,
            slot.pool_id,
            4,
            1004,
        )
        .unwrap();
    assert!(matches!(
        result,
        prefrontal_core::manager::store::WorktreePoolAdoptionOutcome::Lost { .. }
    ));
    assert_eq!(s.get_task("bg_adopt_loss").unwrap().unwrap(), before);
    assert_eq!(
        s.get_worktree_pool_slot(slot.pool_id)
            .unwrap()
            .unwrap()
            .state,
        prefrontal_core::manager::store::WorktreePoolState::Acquiring
    );
}

#[test]
fn pool_acquire_claim_stamps_last_verified_at_as_the_escalation_anchor() {
    // The recovery pass measures hung-guard escalation from last_verified_at.
    // A warm slot is by design much older than the escalation window when a
    // launch claims it; if the claim did not restamp last_verified_at, every
    // pool acquire of a >10-minute-old slot would be judged instantly hung and
    // have its claim ripped mid-conversion without this restamp.
    let (_d, store) = fresh_store();
    let minted_at = 1_000_000;
    let slot = store
        .reserve_worktree_pool_slot("/repo", "/pool-prefix", "alfonso/pool/", "tok", minted_at)
        .unwrap();
    let ready = store
        .transition_worktree_pool(
            slot.pool_id,
            slot.row_version,
            WorktreePoolState::Reserved,
            WorktreePoolState::Filling,
            minted_at,
        )
        .unwrap();
    let WorktreePoolCasOutcome::Applied { row_version } = ready else {
        panic!("filling transition applies");
    };
    let published = store
        .publish_worktree_pool_ready(slot.pool_id, row_version, "tok", "sha", "digest", minted_at)
        .unwrap();
    let WorktreePoolCasOutcome::Applied { row_version } = published else {
        panic!("publish applies");
    };
    let claim_time = minted_at + 3_600_000;
    let claimed = store
        .claim_worktree_pool_acquire(slot.pool_id, row_version, "{}", claim_time)
        .unwrap();
    assert!(matches!(claimed, WorktreePoolCasOutcome::Applied { .. }));
    let row = store
        .get_worktree_pool_slot(slot.pool_id)
        .unwrap()
        .expect("row exists");
    assert_eq!(
        row.last_verified_at,
        Some(claim_time),
        "claim restamps last_verified_at so escalation measures from the claim, not the mint"
    );
    assert_eq!(row.created_at, minted_at, "created_at stays the mint time");
}

#[test]
fn pool_adoption_accepts_the_serializer_real_json_shape() {
    // TaskWorktree serializes pending_create with skip_serializing_if(is_false): a
    // materialized (adopted) record carries NO pendingCreate key. The guard must treat
    // absent as false: requiring an explicit false would reject every real adoption
    // while hand-written test JSON passes.
    let (_d, store) = fresh_store();
    let planned_path = "/wt/bg_red";
    let planned_json = format!(
        r#"{{"path":"{planned_path}","branch":"alfonso/task/bg_red-x","baseSha":"base","repoRoot":"/repo","pendingCreate":true}}"#
    );
    let mut input = launch("bg_red", "parent", "prov");
    input.task_state = Some("starting".into());
    input.worktree_json = Some(fixture_worktree(planned_json));
    store.record_task(&input, 0).unwrap();
    let slot = store
        .reserve_worktree_pool_slot("/repo", "/pool", "alfonso/pool/", "tok", 1)
        .unwrap();
    let filling = store
        .transition_worktree_pool(
            slot.pool_id,
            slot.row_version,
            WorktreePoolState::Reserved,
            WorktreePoolState::Filling,
            2,
        )
        .unwrap();
    let WorktreePoolCasOutcome::Applied { row_version } = filling else {
        panic!()
    };
    let ready = store
        .publish_worktree_pool_ready(slot.pool_id, row_version, "tok", "poolsha", "digest", 3)
        .unwrap();
    let WorktreePoolCasOutcome::Applied { row_version } = ready else {
        panic!()
    };
    let claimed = store
        .claim_worktree_pool_acquire(slot.pool_id, row_version, "{}", 4)
        .unwrap();
    let WorktreePoolCasOutcome::Applied { row_version } = claimed else {
        panic!()
    };
    // EXACTLY what serde emits for the adopted record: no pendingCreate key.
    let adopted_json = format!(
        r#"{{"path":"{}","branch":"alfonso/task/bg_red-x","baseSha":"base","repoRoot":"/repo"}}"#,
        slot.path
    );
    let outcome = store
        .adopt_worktree_pool_slot(
            "bg_red",
            1,
            planned_path,
            &adopted_json,
            slot.pool_id,
            row_version,
            5,
        )
        .expect("guard accepts absent pendingCreate (serde-real shape)");
    assert!(
        matches!(
            outcome,
            prefrontal_core::manager::store::WorktreePoolAdoptionOutcome::Applied { .. }
        ),
        "adoption applies: {outcome:?}"
    );
    // An explicitly still-pending record is the thing the guard exists to reject.
    let still_pending =
        r#"{"path":"/p","branch":"b","baseSha":"s","repoRoot":"/repo","pendingCreate":true}"#;
    assert!(store
        .adopt_worktree_pool_slot(
            "bg_red",
            2,
            planned_path,
            still_pending,
            slot.pool_id,
            row_version + 1,
            6
        )
        .is_err());
}

// ── board enforcement clocks ─────────────────────────────────────────────────

#[test]
fn board_idle_transitions_measure_turns_from_the_busy_flip() {
    let (_d, store) = fresh_store();
    assert!(store
        .observe_board_idle("ses_board", false, 1_000)
        .unwrap()
        .is_none());
    // The busy flip at 1_000 predates the sampler's first row write, so the first
    // idle transition carries no anchor and cannot be measured as a turn.
    let first_transition = store
        .observe_board_idle("ses_board", true, 121_000)
        .unwrap()
        .unwrap();
    assert_eq!(first_transition.previous_idle_at, None);
    let transition = store
        .observe_board_idle("ses_board", false, 122_000)
        .unwrap();
    assert!(transition.is_none());
    let transition = store
        .observe_board_idle("ses_board", true, 242_000)
        .unwrap()
        .unwrap();
    // The turn is anchored on the busy flip (122_000), NOT the previous idle flip
    // (121_000): a long quiet stretch between two idle observations is not a turn, and
    // measuring idle-to-idle would send a staleness reminder after any quiet night.
    assert_eq!(transition.previous_idle_at, Some(122_000));
    assert_eq!(transition.idle_at, 242_000);
}

fn worktree_repo_root(worktree_json: Option<&str>) -> Option<String> {
    let raw = worktree_json?;
    serde_json::from_str::<serde_json::Value>(raw)
        .ok()?
        .get("repoRoot")?
        .as_str()
        .map(str::to_string)
}

fn oracle_candidate_repo_roots(store: &AlfonsoCoreStore) -> Vec<String> {
    let mut tasks = store.list_unfinalized_worktree_tasks().unwrap();
    tasks.extend(store.list_finalized_worktree_tasks().unwrap());
    let mut seen = std::collections::HashSet::new();
    let mut repos = Vec::new();
    for task in &tasks {
        if let Some(root) = worktree_repo_root(task.worktree_json.as_deref()) {
            if seen.insert(root.clone()) {
                repos.push(root);
            }
        }
    }
    repos
}

fn seed_worktree_task(
    store: &AlfonsoCoreStore,
    id: &str,
    repo_root: &str,
    now: i64,
    finalized: bool,
) {
    let mut task = launch(id, "ses_parent", "prov_a");
    task.worktree_json = Some(fixture_worktree(
        serde_json::json!({
            "path": format!("/tmp/{id}"),
            "branch": format!("alfonso/task/{id}"),
            "baseSha": "base",
            "repoRoot": repo_root,
        })
        .to_string(),
    ));
    if finalized {
        task.status_snapshot = "completed".into();
        task.task_state = Some("completed".into());
    }
    store.record_task(&task, now).unwrap();
    if finalized {
        assert_eq!(
            store
                .mark_finalized_if_terminal(id, FinalizeDisposition::Accept, now)
                .unwrap()
                .outcome,
            FinalizeLatchOutcome::Latched
        );
    }
}

#[test]
fn pool_candidate_repos_match_full_row_unfinalized_first_order() {
    let (_d, store) = fresh_store();
    // Five repos with interleaved times. Unfinalized-first must beat an earlier finalized
    // timestamp, and first-seen must ignore later rows of a repo already chosen.
    seed_worktree_task(&store, "bg_a_final", "/repos/a", 5, true);
    seed_worktree_task(&store, "bg_d_final", "/repos/d", 10, true);
    seed_worktree_task(&store, "bg_c_live", "/repos/c", 25, false);
    seed_worktree_task(&store, "bg_b_final", "/repos/b", 50, true);
    seed_worktree_task(&store, "bg_a_live", "/repos/a", 100, false);
    seed_worktree_task(&store, "bg_e_live", "/repos/e", 200, false);
    seed_worktree_task(&store, "bg_b_live", "/repos/b", 300, false);
    seed_worktree_task(&store, "bg_c_later", "/repos/c", 400, false);

    let oracle = oracle_candidate_repo_roots(&store);
    let projected: Vec<String> = store
        .list_worktree_pool_candidate_repos()
        .unwrap()
        .into_iter()
        .map(|row| row.repo_root)
        .collect();
    assert_eq!(
        projected, oracle,
        "projection order must match walking unfinalized then finalized full rows"
    );
    assert_eq!(
        projected,
        vec![
            "/repos/c".to_string(),
            "/repos/a".to_string(),
            "/repos/e".to_string(),
            "/repos/b".to_string(),
            "/repos/d".to_string(),
        ]
    );
}

#[test]
fn pool_recent_launch_repos_rank_by_newest_launch_and_count_reclaimed_tasks() {
    let (_d, store) = fresh_store();
    seed_worktree_task(&store, "bg_old_only", "/repos/old", 10, true);
    seed_worktree_task(&store, "bg_a_first", "/repos/a", 100, true);
    seed_worktree_task(&store, "bg_b", "/repos/b", 200, false);
    seed_worktree_task(&store, "bg_a_latest", "/repos/a", 300, true);
    // A reclaimed task still shows that its repository is in use.
    let version = store
        .get_task("bg_a_latest")
        .unwrap()
        .unwrap()
        .worktree_version;
    store
        .mark_worktree_reclaimed("bg_a_latest", version, 301)
        .unwrap();

    let recent: Vec<(String, i64)> = store
        .list_worktree_pool_recent_launch_repos(50)
        .unwrap()
        .into_iter()
        .map(|row| (row.repo_root, row.last_launched_at))
        .collect();
    assert_eq!(
        recent,
        vec![("/repos/a".to_string(), 300), ("/repos/b".to_string(), 200)],
        "launches before the cutoff are excluded and the newest launch ranks first"
    );
}

fn rust_worktree_cleanup_completed(worktree_json: Option<&str>) -> bool {
    worktree_json
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| value.get("cleanupCompletedAt").cloned())
        .and_then(|value| value.as_i64())
        .is_some()
}

fn reclaim_projection_key(
    id: &str,
    session_id: Option<&str>,
    task_state: Option<&str>,
    status_snapshot: &str,
    terminal_reason: Option<&str>,
    worktree_json: Option<&str>,
    worktree_version: i64,
    finalized_at: Option<i64>,
    time_updated: i64,
    completed_at: Option<i64>,
) -> (
    String,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    i64,
    Option<i64>,
    i64,
    Option<i64>,
) {
    (
        id.to_string(),
        session_id.map(str::to_string),
        task_state.map(str::to_string),
        status_snapshot.to_string(),
        terminal_reason.map(str::to_string),
        worktree_json.map(str::to_string),
        worktree_version,
        finalized_at,
        time_updated,
        completed_at,
    )
}

fn seed_reclaim_row(
    store: &AlfonsoCoreStore,
    db: &std::path::Path,
    id: &str,
    worktree_json: &str,
    task_state: &str,
    terminal_reason: Option<&str>,
    session_id: Option<&str>,
    completed_at: Option<i64>,
    finalize_at: Option<i64>,
    reclaim_at: Option<i64>,
) {
    let mut input = launch(id, "ses_parent", "prov_a");
    input.worktree_json = None;
    input.task_state = Some(task_state.into());
    input.status_snapshot = task_state.into();
    let mut row = store.record_task(&input, 1).unwrap();
    inject_retained_worktree(db, id, worktree_json);
    if let Some(session) = session_id {
        assert!(matches!(
            store
                .set_task_session(id, session, row.row_version, 2)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        row = store.get_task(id).unwrap().unwrap();
    }
    if terminal_reason.is_some() || completed_at.is_some() {
        assert!(matches!(
            store
                .update_task_state(
                    id,
                    &TaskStateUpdate {
                        terminal_reason: terminal_reason.map(str::to_string),
                        completed_at,
                        ..Default::default()
                    },
                    row.row_version,
                    3,
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        row = store.get_task(id).unwrap().unwrap();
    }
    if let Some(at) = finalize_at {
        assert_eq!(
            store
                .mark_finalized_if_terminal(id, FinalizeDisposition::Accept, at)
                .unwrap()
                .outcome,
            FinalizeLatchOutcome::Latched
        );
        row = store.get_task(id).unwrap().unwrap();
    }
    if let Some(at) = reclaim_at {
        assert!(matches!(
            store
                .mark_worktree_reclaimed(id, row.worktree_version, at)
                .unwrap(),
            WorktreeCasOutcome::Applied { .. }
        ));
    } else {
        let _ = row;
    }
}

#[test]
fn worktree_reclaim_candidates_match_full_row_oracle_including_malformed_json() {
    let (_d, store) = fresh_store();
    let valid = |cleanup: Option<&str>| match cleanup {
        Some(value) => {
            format!(r#"{{"path":"/tmp/x","branch":"b","baseSha":"s","repoRoot":"/tmp",{value}}}"#)
        }
        None => r#"{"path":"/tmp/x","branch":"b","baseSha":"s","repoRoot":"/tmp"}"#.to_string(),
    };

    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_unfinalized",
        &valid(None),
        "pending",
        None,
        None,
        None,
        None,
        None,
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_cleanup_int",
        &valid(Some(r#""cleanupCompletedAt": 111"#)),
        "completed",
        None,
        None,
        Some(100),
        Some(10),
        None,
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_absent",
        &valid(None),
        "completed",
        None,
        None,
        Some(200),
        Some(20),
        None,
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_malformed",
        "{not json",
        "completed",
        None,
        None,
        None,
        Some(30),
        None,
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_non_integer",
        &valid(Some(r#""cleanupCompletedAt": "done""#)),
        "completed",
        None,
        None,
        Some(300),
        Some(40),
        None,
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_reclaimed",
        &valid(None),
        "completed",
        None,
        None,
        Some(400),
        Some(50),
        Some(51),
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_cancelled",
        &valid(None),
        "cancelled",
        Some("cancelled"),
        Some("ses_cancelled"),
        Some(500),
        Some(60),
        None,
    );
    seed_reclaim_row(
        &store,
        &_d.join("mgr.db"),
        "bg_real",
        &valid(Some(r#""cleanupCompletedAt": 1.5"#)),
        "completed",
        None,
        None,
        Some(600),
        Some(70),
        None,
    );

    let oracle: Vec<_> = store
        .list_finalized_worktree_tasks()
        .unwrap()
        .into_iter()
        .filter(|task| !rust_worktree_cleanup_completed(task.worktree_json.as_deref()))
        .map(|task| {
            reclaim_projection_key(
                &task.background_task_id,
                task.session_id.as_deref(),
                task.task_state.as_deref(),
                &task.status_snapshot,
                task.terminal_reason.as_deref(),
                task.worktree_json.as_deref(),
                task.worktree_version,
                task.finalized_at,
                task.time_updated,
                task.completed_at,
            )
        })
        .collect();
    let projected: Vec<_> = store
        .list_worktree_reclaim_candidates()
        .unwrap()
        .into_iter()
        .map(|row: WorktreeReclaimCandidate| {
            reclaim_projection_key(
                &row.background_task_id,
                row.session_id.as_deref(),
                row.task_state.as_deref(),
                &row.status_snapshot,
                row.terminal_reason.as_deref(),
                row.worktree_json.as_deref(),
                row.worktree_version,
                row.finalized_at,
                row.time_updated,
                row.completed_at,
            )
        })
        .collect();
    assert_eq!(
        projected, oracle,
        "reclaim projection identity and order must match the full-row list after the Rust cleanupCompletedAt skip"
    );
    let ids: Vec<_> = projected.iter().map(|(id, ..)| id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "bg_absent",
            "bg_malformed",
            "bg_non_integer",
            "bg_cancelled",
            "bg_real",
        ]
    );
    assert!(
        ids.contains(&"bg_malformed"),
        "malformed worktree_json must stay a reclaim candidate, matching serde parse failure"
    );
    assert!(!ids.contains(&"bg_cleanup_int"));
    assert!(!ids.contains(&"bg_unfinalized"));
    assert!(!ids.contains(&"bg_reclaimed"));
    let cancelled = store
        .list_worktree_reclaim_candidates()
        .unwrap()
        .into_iter()
        .find(|row| row.background_task_id == "bg_cancelled")
        .unwrap();
    assert_eq!(cancelled.session_id.as_deref(), Some("ses_cancelled"));
    assert_eq!(cancelled.terminal_reason.as_deref(), Some("cancelled"));
    assert_eq!(cancelled.completed_at, Some(500));
}

#[test]
fn cancel_after_follow_up_is_not_blocked_by_the_prior_runs_result() {
    // claim_follow_up keeps the first run's declaration for review; the cancel CAS's
    // result guard must read only the current run (snapshotted since started_at), or
    // the revived worker can never be cancelled while it works on the revision.
    let (_d, s) = fresh_store();
    s.record_task(&launch("bg_1", "ses_p", "prov_a"), 1000)
        .unwrap();
    s.set_task_session("bg_1", "ses_host", 1, 1001).unwrap();
    let rv = to_terminal_with_result(&s, "bg_1");
    let rv = match s
        .claim_follow_up("bg_1", rv, &prompt_intent("bg_1"), 2000)
        .unwrap()
    {
        TaskCasOutcome::Applied { row_version } => row_version,
        TaskCasOutcome::Lost => panic!("follow-up claim must win"),
    };
    let out = s
        .terminalize_with_intents(
            "bg_1",
            &TaskStateUpdate {
                task_state: Some("cancelled".into()),
                recovery_state: Some("terminal".into()),
                terminal_reason: Some("cancelled".into()),
                completed_at: Some(2100),
                ..Default::default()
            },
            rv,
            &[],
            false,
            true,
            2100,
        )
        .unwrap();
    assert!(
        matches!(out, TaskCasOutcome::Applied { .. }),
        "the prior run's result must not block cancelling the revived run"
    );
    assert_eq!(
        s.get_task("bg_1").unwrap().unwrap().task_state.as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        s.get_result("bg_1")
            .unwrap()
            .unwrap()
            .result_text
            .as_deref(),
        Some("first run output"),
        "the prior declaration survives for review"
    );
}

#[test]
fn has_nonterminal_children_matches_the_materialised_predicate_and_runs_the_shipped_sql() {
    // The board idle work-clear gate used to decode every historical child to learn one boolean.
    // The existence probe must answer exactly what that predicate answered: live when
    // recovery_state is not terminal AND task_state is NULL or non-terminal; terminal by
    // either dimension alone counts as terminal.
    let (dir, store) = fresh_store();
    let parent = "ses_probe_parent";
    for (id, task_state, recovery_state) in [
        ("bg_recovery_terminal", Some("running"), "terminal"),
        ("bg_state_terminal", Some("completed"), "active"),
        ("bg_state_interrupt", Some("interrupt"), "active"),
    ] {
        store.record_task(&launch(id, parent, "prov"), 100).unwrap();
        let connection = rusqlite::Connection::open(dir.join("mgr.db")).unwrap();
        connection
            .execute(
                "UPDATE manager_task SET task_state=?2, recovery_state=?3 WHERE background_task_id=?1",
                rusqlite::params![id, task_state, recovery_state],
            )
            .unwrap();
    }
    let materialised = |store: &AlfonsoCoreStore| {
        store
            .list_tasks_by_parent(parent)
            .unwrap()
            .iter()
            .any(|task| {
                task.recovery_state != "terminal"
                    && !task.task_state.as_deref().is_some_and(|state| {
                        matches!(state, "completed" | "error" | "cancelled" | "interrupt")
                    })
            })
    };
    assert!(!materialised(&store));
    assert!(
        !store.has_nonterminal_children(parent).unwrap(),
        "every child is terminal by one dimension"
    );
    assert!(!store.has_nonterminal_children("ses_no_children").unwrap());

    // A NULL task_state with a live recovery_state is live (the materialised arm treated
    // None as non-terminal).
    store
        .record_task(&launch("bg_null_state", parent, "prov"), 101)
        .unwrap();
    let connection = rusqlite::Connection::open(dir.join("mgr.db")).unwrap();
    connection
        .execute(
            "UPDATE manager_task SET task_state=NULL, recovery_state='active' WHERE background_task_id='bg_null_state'",
            [],
        )
        .unwrap();
    assert!(materialised(&store));
    assert!(store.has_nonterminal_children(parent).unwrap());

    // The store must run the shipped statement: it uses the parent index, never a scan.
    let plan: Vec<String> = connection
        .prepare(&format!(
            "EXPLAIN QUERY PLAN {HAS_NONTERMINAL_CHILDREN_SQL}"
        ))
        .unwrap()
        .query_map(rusqlite::params![parent], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("USING INDEX") || line.contains("COVERING INDEX")),
        "existence probe must be index-backed: {plan:?}"
    );
}
