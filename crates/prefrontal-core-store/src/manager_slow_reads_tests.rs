use super::*;
use prefrontal_core::manager::store::WorktreeOwner;
use std::sync::{mpsc, Arc};
use std::time::Duration;

#[test]
fn worktree_owner_projection_matches_full_rows_without_the_writer() {
    let scratch = crate::ScratchDir::new("worktree-owner-reads");
    let store = Arc::new(
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "worktree-owner-reads",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    for (id, worktree, finalized, reclaimed, updated) in [
        (
            "bg_active",
            Some(r#"{"path":"/active","hydrationPending":true}"#),
            None,
            None,
            20,
        ),
        (
            "bg_finalized",
            Some(r#"{"path":"/done","cleanupCompletedAt":7}"#),
            Some(1),
            None,
            10,
        ),
        ("bg_invalid", Some("{invalid"), Some(1), None, 10),
        (
            "bg_reclaimed",
            Some(r#"{"path":"/reclaimed"}"#),
            Some(1),
            Some(2),
            30,
        ),
        ("bg_empty", Some(""), None, None, 0),
        ("bg_absent", None, None, None, 0),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(
                        if finalized.is_some() {
                            "completed"
                        } else {
                            "running"
                        }
                        .into(),
                    ),
                    status_snapshot: if finalized.is_some() {
                        "completed"
                    } else {
                        "running"
                    }
                    .into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store.with_conn(|c| c.execute(
            "UPDATE manager_task SET worktree_json=?2,finalized_at=?3,worktree_reclaimed_at=?4,time_updated=?5 WHERE background_task_id=?1",
            params![id,worktree,finalized,reclaimed,updated],
        )).unwrap();
    }
    let unfinalized = store.list_unfinalized_worktree_tasks().unwrap();
    let finalized = store.list_finalized_worktree_tasks().unwrap();
    let oracle = unfinalized
        .iter()
        .chain(&finalized)
        .map(|task| WorktreeOwner {
            background_task_id: task.background_task_id.clone(),
            task_state: task.task_state.clone(),
            status_snapshot: task.status_snapshot.clone(),
            worktree_json: task.worktree_json.clone(),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        oracle
            .iter()
            .map(|o| o.background_task_id.as_str())
            .collect::<Vec<_>>(),
        ["bg_active", "bg_finalized", "bg_invalid"]
    );
    store.reset_worktree_list_call_counts();
    assert_eq!(store.list_worktree_owners().unwrap(), oracle);
    assert_eq!(store.full_row_worktree_list_call_count(), 0);

    let held = store.write_ledger_gate.lock().unwrap();
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let reader = Arc::clone(&store);
        scope.spawn(move || {
            send.send((
                reader.list_unfinalized_worktree_tasks(),
                reader.list_finalized_worktree_tasks(),
                reader.list_worktree_owners(),
            ))
            .unwrap();
        });
        let result = receive.recv_timeout(Duration::from_secs(2));
        drop(held);
        let (actual_unfinalized, actual_finalized, actual_owners) =
            result.expect("pure worktree reads must not wait for the writer");
        assert_eq!(
            format!("{:?}", actual_unfinalized.unwrap()),
            format!("{unfinalized:?}")
        );
        assert_eq!(
            format!("{:?}", actual_finalized.unwrap()),
            format!("{finalized:?}")
        );
        assert_eq!(actual_owners.unwrap(), oracle);
    });
}

fn maintenance_store() -> (crate::ScratchDir, Arc<AlfonsoCoreStore>) {
    let scratch = crate::ScratchDir::new("worktree-maintenance-reads");
    let store = Arc::new(
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "worktree-maintenance-reads",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    for (id, worktree, finalized, reclaimed, time) in [
        (
            "bg_active",
            r#"{"path":"/active","repoRoot":"/repo-a"}"#,
            None,
            None,
            10,
        ),
        (
            "bg_pending",
            r#"{"path":"/pending","repoRoot":"/repo-a"}"#,
            Some(1),
            None,
            20,
        ),
        (
            "bg_cleaned",
            r#"{"path":"/cleaned","repoRoot":"/repo-b","cleanupCompletedAt":7}"#,
            Some(1),
            None,
            30,
        ),
        ("bg_invalid", "{invalid", Some(1), None, 40),
        (
            "bg_reclaimed",
            r#"{"path":"/reclaimed","repoRoot":"/repo-c"}"#,
            Some(1),
            Some(2),
            50,
        ),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(
                        if finalized.is_some() {
                            "completed"
                        } else {
                            "running"
                        }
                        .into(),
                    ),
                    status_snapshot: if finalized.is_some() {
                        "completed"
                    } else {
                        "running"
                    }
                    .into(),
                    ..Default::default()
                },
                time,
            )
            .unwrap();
        store.with_conn(|c| c.execute(
            "UPDATE manager_task SET worktree_json=?2,finalized_at=?3,worktree_reclaimed_at=?4 WHERE background_task_id=?1",
            params![id, worktree, finalized, reclaimed],
        )).unwrap();
    }
    (scratch, store)
}

fn without_writer<T: Send>(
    store: &Arc<AlfonsoCoreStore>,
    read: impl FnOnce(&AlfonsoCoreStore) -> T + Send,
) -> T {
    let held = store.write_ledger_gate.lock().unwrap();
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        scope.spawn(move || {
            let _ = send.send(read(store));
        });
        let result = receive.recv_timeout(Duration::from_secs(2));
        // Release before asserting so a regression cannot strand the scoped thread on the writer.
        drop(held);
        result.expect("pure SELECT must finish while the writer is held")
    })
}

#[test]
fn worktree_maintenance_paths_use_reader() {
    let (_scratch, store) = maintenance_store();
    let mut paths = without_writer(&store, |s| s.list_worktree_task_paths()).unwrap();
    paths.sort();
    assert_eq!(paths, ["/active", "/cleaned", "/pending"]);
}

#[test]
fn worktree_maintenance_reclaim_candidates_use_reader() {
    let (_scratch, store) = maintenance_store();
    let candidates = without_writer(&store, |s| s.list_worktree_reclaim_candidates()).unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|c| c.background_task_id.as_str())
            .collect::<Vec<_>>(),
        ["bg_pending", "bg_invalid"]
    );
}

#[test]
fn worktree_maintenance_recent_launch_repos_use_reader() {
    let (_scratch, store) = maintenance_store();
    let repos = without_writer(&store, |s| s.list_worktree_pool_recent_launch_repos(25)).unwrap();
    assert_eq!(
        repos
            .iter()
            .map(|r| (r.repo_root.as_str(), r.last_launched_at))
            .collect::<Vec<_>>(),
        [("/repo-c", 50), ("/repo-b", 30)]
    );
}

#[test]
fn worktree_maintenance_recent_launches_never_read_task_payloads() {
    let (_scratch, store) = maintenance_store();
    let bytecode = store
        .with_read(|c| {
            c.prepare(&format!(
                "EXPLAIN {}",
                super::WORKTREE_POOL_RECENT_LAUNCH_REPOS_SQL
            ))?
            .query_map([25], |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    let task_root = store
        .with_read(|c| {
            c.query_row(
                "SELECT rootpage FROM sqlite_master WHERE name='manager_task' AND type='table'",
                [],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    let task_cursors = bytecode
        .iter()
        .filter_map(|(op, cursor, root, _)| {
            (op == "OpenRead" && *root == task_root).then_some(*cursor)
        })
        .collect::<Vec<_>>();
    assert!(
        bytecode
            .iter()
            .all(|(op, cursor, _, _)| { op != "Column" || !task_cursors.contains(cursor) }),
        "recent launches must use indexed text, not task payload pages: {bytecode:?}"
    );
    assert!(
        bytecode.iter().all(|(_, _, _, function)| {
            !function
                .as_deref()
                .is_some_and(|name| name.starts_with("json_"))
        }),
        "recent launches must not parse task JSON: {bytecode:?}"
    );
}

#[test]
fn drains_nodark_children_use_reader() {
    let (_scratch, store) = maintenance_store();
    let rows = without_writer(&store, |store| {
        store.list_nonterminal_children("parent").unwrap()
    });
    assert!(rows.is_empty());
}

#[test]
fn drains_child_existence_uses_reader() {
    let (_scratch, store) = maintenance_store();
    assert!(!without_writer(&store, |store| {
        store.has_nonterminal_children("parent").unwrap()
    }));
}

#[test]
fn drains_unreviewed_deliveries_use_reader() {
    use prefrontal_core::manager::store::UnreviewedDeliveryStore;
    let (_scratch, store) = maintenance_store();
    assert!(without_writer(&store, |store| {
        store.list_unreviewed_deliveries("/repo", 0, 100).unwrap()
    })
    .is_empty());
}

#[test]
fn drains_answered_asks_use_reader() {
    use prefrontal_core::ask::store::AskStore;
    let (_scratch, store) = maintenance_store();
    assert!(without_writer(&store, |store| {
        store.list_answered_unconsumed(None).unwrap()
    })
    .is_empty());
}

#[test]
fn drains_answered_substrate_asks_use_reader() {
    use prefrontal_core::ask::store::AskStore;
    let (_scratch, store) = maintenance_store();
    assert!(without_writer(&store, |store| {
        store.list_answered_substrate_parent_asks(200).unwrap()
    })
    .is_empty());
}

#[test]
fn drains_pending_proceed_asks_use_reader() {
    use prefrontal_core::ask::store::AskStore;
    let (_scratch, store) = maintenance_store();
    assert!(without_writer(&store, |store| {
        store.list_pending_user_asks_for_proceed(None).unwrap()
    })
    .is_empty());
}

#[test]
fn live_child_existence_uses_the_partial_index_and_keeps_null_states() {
    let (_scratch, store) = maintenance_store();
    for (id, state, recovery, created) in [
        ("live", Some("running"), "live", 20),
        ("unknown", None, "live", 10),
        ("terminal", Some("completed"), "live", 1),
        ("recovered", Some("running"), "terminal", 2),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some("parent".into()),
                    task_state: state.map(str::to_owned),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                created,
            )
            .unwrap();
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET task_state=?2,recovery_state=?3 WHERE background_task_id=?1",
                params![id,state,recovery])?;
            Ok(())
        }).unwrap();
    }
    assert!(store.has_nonterminal_children("parent").unwrap());
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET recovery_state='terminal' WHERE background_task_id='live'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(store.has_nonterminal_children("parent").unwrap());
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET recovery_state='terminal' WHERE background_task_id='unknown'", [])?;
        Ok(())
    }).unwrap();
    assert!(!store.has_nonterminal_children("parent").unwrap());
    let sql = super::HAS_NONTERMINAL_CHILDREN_SQL;
    let plan = store
        .with_read(|c| {
            c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(["parent"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .join("\n");
    assert!(
        plan.contains("manager_task_nodark_live_children_idx"),
        "{plan}"
    );
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}

#[test]
fn launch_config_read_uses_reader() {
    let (_scratch, store) = maintenance_store();
    store.save_module_config("launch-reader", "{}", 1).unwrap();
    assert_eq!(
        without_writer(&store, |store| store.load_module_config("launch-reader")).unwrap(),
        Some("{}".into())
    );
}

#[test]
fn launch_head_scope_read_uses_reader() {
    let (_scratch, store) = maintenance_store();
    store.with_conn(|conn| conn.execute(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at)
         VALUES('1234567890abcdef1234567890abcdef','head',1,'broca','launch-head',1,1)", [],
    )).unwrap();
    let head = without_writer(&store, |store| store.session_scope_for_agent("launch-head"))
        .unwrap()
        .unwrap();
    assert_eq!(head.scope_ref, "1234567890abcdef1234567890abcdef");
}

#[test]
fn launch_campaign_read_uses_reader() {
    let (_scratch, store) = maintenance_store();
    assert!(
        without_writer(&store, |store| store.work_item_campaign("missing-item"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn launch_execution_unsettled_read_uses_reader() {
    let (_scratch, store) = maintenance_store();
    assert!(!without_writer(&store, |store| store
        .work_execution_is_unsettled("missing-item", "bg_active"))
    .unwrap());
}

#[test]
fn launch_execution_item_read_uses_reader() {
    use prefrontal_core::work_graph::store::WorkGraphStore;
    let (_scratch, store) = maintenance_store();
    assert!(
        without_writer(&store, |store| store.work_item_for_execution("bg_active"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn launch_effect_read_uses_reader() {
    use prefrontal_core::effects::store::EffectStore;
    let (_scratch, store) = maintenance_store();
    assert!(
        without_writer(&store, |store| store.get_intent("missing-create-intent"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn launch_task_scope_leaf_and_execution_commit_and_adopt_together() {
    let (_scratch, store) = maintenance_store();
    let input = RecordTaskInput {
        background_task_id: "bg_atomic_launch".into(),
        parent_session_id: Some("launch-head".into()),
        task_state: Some("pending".into()),
        status_snapshot: "pending".into(),
        scope_workdir: Some("/launch".into()),
        ..Default::default()
    };
    let item = serde_json::from_value(serde_json::json!({
        "id": "launch-leaf", "type": "task", "title": "Launch fixture", "createdBy": "launch-head"
    }))
    .unwrap();
    let (created, adopted) = store
        .record_task_with_operator_launch_item(
            &input,
            Some("launch-leaf"),
            Some(&item),
            "launch-key",
            100,
        )
        .unwrap();
    assert!(!adopted);
    let (again, adopted) = store
        .record_task_with_operator_launch_item(
            &RecordTaskInput {
                background_task_id: "bg_duplicate_proposal".into(),
                ..input.clone()
            },
            Some("launch-leaf"),
            Some(&item),
            "launch-key",
            200,
        )
        .unwrap();
    assert!(adopted);
    assert_eq!(
        serde_json::to_value(created).unwrap(),
        serde_json::to_value(again).unwrap()
    );
    store.with_read(|c| {
        let scope: (i64, String) = c.query_row(
            "SELECT scope_epoch,workdir FROM session_scope WHERE task_id='bg_atomic_launch'",
            [], |r| Ok((r.get(0)?,r.get(1)?)),
        )?;
        assert_eq!(scope, (1,"/launch".into()));
        let links: i64 = c.query_row("SELECT count(*) FROM work_item_executions WHERE work_item_id='launch-leaf' AND background_task_id='bg_atomic_launch'", [], |r| r.get(0))?;
        assert_eq!(links,1);
        Ok(())
    }).unwrap();
    let refused = RecordTaskInput {
        background_task_id: "bg_rolled_back_launch".into(),
        ..input
    };
    assert!(store
        .record_task_with_operator_launch_item(
            &refused,
            Some("missing-leaf"),
            None,
            "different-key",
            300,
        )
        .is_err());
    assert!(store.get_task("bg_rolled_back_launch").unwrap().is_none());
    assert!(store.get_task("bg_duplicate_proposal").unwrap().is_none());
    let scopes: i64 = store.with_read(|c| c.query_row(
        "SELECT count(*) FROM session_scope WHERE task_id IN ('bg_rolled_back_launch','bg_duplicate_proposal')",
        [], |r| r.get(0),
    )).unwrap();
    assert_eq!(scopes, 0);
}

/// A launch first asks whether its key already owns a task, and a timed-out
/// launch reads its receipt. These reads change nothing, so neither waits for
/// a write in progress.
#[test]
fn launch_adoption_reads_do_not_wait_for_the_writer() {
    let scratch = crate::ScratchDir::new("launch-adoption-reads");
    let store = Arc::new(
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "launch-adoption-reads",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .record_task_with_operator_launch(
            &RecordTaskInput {
                background_task_id: "bg_adopt".into(),
                parent_session_id: Some("parent".into()),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            None,
            "adopt-key",
            1,
        )
        .unwrap();
    let held = store.hold_writer_for_test("launch-adoption-reads");
    let (sent, received) = mpsc::channel();
    let reader = Arc::clone(&store);
    let thread = std::thread::spawn(move || {
        let adopted = reader
            .adopt_operator_launch("parent", "adopt-key")
            .unwrap()
            .map(|task| task.background_task_id);
        let dead = reader
            .dead_operator_launch("parent", "adopt-key")
            .unwrap()
            .is_some();
        let receipt = reader
            .operator_launch_receipt("parent", "adopt-key")
            .unwrap()
            .map(|task| task.background_task_id);
        sent.send((adopted, dead, receipt)).unwrap();
    });
    let result = received.recv_timeout(Duration::from_secs(2));
    drop(held);
    thread.join().unwrap();
    assert_eq!(
        result.expect("a launch adoption read waited for the writer"),
        (
            Some("bg_adopt".to_owned()),
            false,
            Some("bg_adopt".to_owned())
        )
    );
}

/// `task_retirement_by_sessions` (read every recovery pass to release the
/// persona pins of retired worker sessions) gives the same retirement columns
/// the full task projection did, for every task on the given sessions, and
/// reads no other task column.
#[test]
fn task_retirement_by_sessions_matches_the_full_projection_and_reads_four_columns() {
    let scratch = crate::ScratchDir::new("task-retirement-by-sessions");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "task-retirement-by-sessions",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let run = serde_json::json!({"text": "r".repeat(40_000)}).to_string();
    for (id, session, state, recovery, reason, finalized) in [
        (
            "bg_running",
            Some("ses_running"),
            "running",
            "live",
            None,
            None,
        ),
        (
            "bg_resumable",
            Some("ses_resumable"),
            "completed",
            "terminal",
            Some("completed"),
            None,
        ),
        (
            "bg_cancelled",
            Some("ses_cancelled"),
            "cancelled",
            "terminal",
            Some("cancelled"),
            None,
        ),
        (
            "bg_deleted",
            Some("ses_deleted"),
            "error",
            "terminal",
            Some("session_deleted"),
            None,
        ),
        (
            "bg_finalized",
            Some("ses_finalized"),
            "completed",
            "terminal",
            Some("completed"),
            Some(2_000_i64),
        ),
        (
            "bg_not_pinned",
            Some("ses_not_pinned"),
            "running",
            "live",
            None,
            None,
        ),
        ("bg_unbound", None, "pending", "live", None, None),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET session_id=?2, recovery_state=?3, terminal_reason=?4,
                         finalized_at=?5, substrate_run_json=?6 WHERE background_task_id=?1",
                    params![id, session, recovery, reason, finalized, run],
                )
            })
            .unwrap();
    }
    let sessions: Vec<String> = [
        "ses_running",
        "ses_resumable",
        "ses_cancelled",
        "ses_deleted",
        "ses_finalized",
        "ses_head_only",
    ]
    .map(String::from)
    .to_vec();
    let mut full = store
        .live_task_projections_by_sessions(&sessions)
        .unwrap()
        .into_iter()
        .map(|task| SessionTaskRetirement {
            session_id: task.session_id.unwrap(),
            finalized_at: task.finalized_at,
            recovery_state: task.recovery_state,
            terminal_reason: task.terminal_reason,
        })
        .collect::<Vec<_>>();
    let mut narrow = store.task_retirement_by_sessions(&sessions).unwrap();
    full.sort_by_key(|task| format!("{task:?}"));
    narrow.sort_by_key(|task| format!("{task:?}"));
    assert_eq!(narrow.len(), 5);
    assert_eq!(narrow, full);
    assert!(store.task_retirement_by_sessions(&[]).unwrap().is_empty());

    store
        .with_read(|c| {
            let columns = c
                .prepare("PRAGMA table_info(manager_task)")?
                .query_map([], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let position = |name: &str| columns.iter().find(|(_, n)| n == name).unwrap().0;
            let wanted = [
                "session_id",
                "finalized_at",
                "recovery_state",
                "terminal_reason",
            ]
            .map(position);
            for payload in ["substrate_run_json", "initial_prompt_json"] {
                assert!(
                    wanted.iter().all(|&column| column < position(payload)),
                    "{payload} is stored ahead of a retirement column"
                );
            }
            let task_root: i64 = c.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='manager_task' AND type='table'",
                [],
                |row| row.get(0),
            )?;
            let program = c
                .prepare(&format!(
                    "EXPLAIN {}",
                    super::narrow_task_reads::TASK_RETIREMENT_BY_SESSIONS_SQL
                ))?
                .query_map(["[]"], |row| {
                    Ok((
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let task_cursors = program
                .iter()
                .filter_map(|(op, cursor, root)| {
                    (op == "OpenRead" && *root == task_root).then_some(*cursor)
                })
                .collect::<Vec<_>>();
            let read = program
                .iter()
                .filter(|(op, cursor, _)| op == "Column" && task_cursors.contains(cursor))
                .map(|(_, _, column)| *column)
                .collect::<Vec<_>>();
            assert!(!read.is_empty(), "{program:?}");
            assert!(
                read.iter().all(|column| wanted.contains(column)),
                "the read takes task columns {read:?}, not only {wanted:?}"
            );
            Ok(())
        })
        .unwrap();
}

/// `task_slot_states` (read every recovery pass for the in-memory slot guards)
/// gives the recovery state and session `get_task` gives, leaves out tasks with no
/// row, and reads no other task column.
#[test]
fn task_slot_states_match_full_task_reads_and_read_two_columns() {
    let scratch = crate::ScratchDir::new("task-slot-states");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "task-slot-states",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let run = serde_json::json!({"text": "r".repeat(40_000)}).to_string();
    for (id, session, state, recovery) in [
        ("bg_running", Some("ses_running"), "running", "live"),
        (
            "bg_completing",
            Some("ses_completing"),
            "completing",
            "live",
        ),
        ("bg_terminal", Some("ses_terminal"), "completed", "terminal"),
        ("bg_unbound", None, "error", "terminal"),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET session_id=?2, recovery_state=?3, substrate_run_json=?4
                     WHERE background_task_id=?1",
                    params![id, session, recovery, run],
                )
            })
            .unwrap();
    }
    let ids: Vec<String> = [
        "bg_running",
        "bg_completing",
        "bg_terminal",
        "bg_unbound",
        "bg_gone",
    ]
    .map(String::from)
    .to_vec();
    let narrow = store.task_slot_states(&ids).unwrap();
    for id in &ids {
        let full = store.get_task(id).unwrap().map(|task| TaskSlotState {
            recovery_state: task.recovery_state,
            session_id: task.session_id,
        });
        assert_eq!(narrow.get(id).cloned(), full, "{id}");
    }
    assert_eq!(narrow.len(), 4);
    assert!(store.task_slot_states(&[]).unwrap().is_empty());

    store
        .with_read(|c| {
            let columns = c
                .prepare("PRAGMA table_info(manager_task)")?
                .query_map([], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let position = |name: &str| columns.iter().find(|(_, n)| n == name).unwrap().0;
            let wanted = ["background_task_id", "recovery_state", "session_id"].map(position);
            let task_root: i64 = c.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='manager_task' AND type='table'",
                [],
                |row| row.get(0),
            )?;
            let program = c
                .prepare(&format!(
                    "EXPLAIN {}",
                    super::narrow_task_reads::TASK_SLOT_STATES_SQL
                ))?
                .query_map(["[]"], |row| {
                    Ok((
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let task_cursors = program
                .iter()
                .filter_map(|(op, cursor, root)| {
                    (op == "OpenRead" && *root == task_root).then_some(*cursor)
                })
                .collect::<Vec<_>>();
            let read = program
                .iter()
                .filter(|(op, cursor, _)| op == "Column" && task_cursors.contains(cursor))
                .map(|(_, _, column)| *column)
                .collect::<Vec<_>>();
            assert!(!read.is_empty(), "{program:?}");
            assert!(
                read.iter().all(|column| wanted.contains(column)),
                "the read takes task columns {read:?}, not only {wanted:?}"
            );
            Ok(())
        })
        .unwrap();
}
