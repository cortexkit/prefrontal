use crate::AlfonsoCoreStore;
use prefrontal_core::manager::{ManagerTaskRecord, ManagerTaskStore};
use serde_json::{json, Value};

fn store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("run-observation");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "run-observation",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn seed(store: &AlfonsoCoreStore, raw: &Value) {
    store.with_conn(|c| c.execute(
        "INSERT INTO manager_task(background_task_id,session_id,parent_session_id,owner_provider_id,
           launch_idempotency_key,substrate,agent,status_snapshot,task_state,recovery_state,
           time_created,time_updated,started_at,progress_json,worktree_json,substrate_run_json)
         VALUES('task','session','parent','broca','launch','broca','mason','running','running','live',
           1,2,1,'{\"slot_prompt\":{},\"first\":\"a\",\"second\":\"b\"}','{}',?1)",
        [raw.to_string()],
    ).map(|_| ())).unwrap();
}

fn persist(store: &AlfonsoCoreStore, raw: &Value, at: i64) {
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), at)
        .unwrap();
}

fn state(task: &ManagerTaskRecord) -> Value {
    serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap()
}

fn wide(store: &AlfonsoCoreStore) -> (String, i64, i64) {
    store.with_read(|c| c.query_row(
        "SELECT substrate_run_json,row_version,time_updated FROM manager_task WHERE background_task_id='task'",
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    )).unwrap()
}

fn assert_structure(store: &AlfonsoCoreStore, raw: Option<&str>) {
    let digest: String = store
        .with_read(|c| {
            c.query_row(
        "SELECT structural_sha256 FROM manager_task_run_structure WHERE background_task_id='task'",
        [], |r| r.get(0),
    )
        })
        .unwrap();
    assert_eq!(digest, crate::task_run_observation::structural_digest(raw));
}

#[test]
fn structural_digest_is_canonical_and_excludes_only_narrow_fields() {
    use crate::task_run_observation::structural_digest as digest;
    assert_eq!(
        digest(Some(
            r#"{"b":{"z":2,"a":1},"a":[],"active_run_id":"old","last_control_event_at":1,"last_active_status_at":2,"mason_report_retries":{"old":{}}}"#
        )),
        digest(Some(
            r#"{ "a": [], "b": {"a":1,"z":2}, "usage":{"input":100} }"#
        ))
    );
    for changed in [
        r#"{"a":[],"b":{"a":1,"z":3}}"#,
        r#"{"a":[],"b":{"a":1.0,"z":2}}"#,
    ] {
        assert_ne!(
            digest(Some(changed)),
            digest(Some(r#"{"a":[],"b":{"a":1,"z":2}}"#))
        );
    }
    assert_eq!(digest(Some("[1, 2]")), digest(Some("[1,2]")));
    assert_ne!(digest(None), digest(Some("null")));
    assert_ne!(digest(Some("not-json")), digest(Some(" not-json")));
}

#[test]
fn decoded_run_noops_skip_connections_and_hashes_and_hot_updates_write_once() {
    let store = store();
    let before =
        json!({"retained": "x".repeat(100_000), "active_run_id":"run", "last_control_event_at":10});
    seed(&store, &before);
    store
        .set_task_run_value("task", before.clone(), 10)
        .unwrap();
    let wide_before = wide(&store);
    let connections = store.connection_access_call_count();
    let writers = store.writer_access_call_count();
    crate::task_run_observation::STRUCTURAL_HASHES.with(|count| count.set(0));
    store
        .set_task_run_value_if_changed("task", before.clone(), before.clone(), 20)
        .unwrap();
    assert_eq!(store.connection_access_call_count(), connections);
    assert_eq!(store.writer_access_call_count(), writers);
    crate::task_run_observation::STRUCTURAL_HASHES.with(|count| assert_eq!(count.get(), 0));
    let changes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    let writers = store.writer_access_call_count();
    let mut after = before.clone();
    after["last_control_event_at"] = json!(30);
    after["control_tool_calls"] = json!(["call"]);
    store
        .set_task_run_value_if_changed("task", before, after.clone(), 30)
        .unwrap();
    assert_eq!(store.writer_access_call_count() - writers, 1);
    crate::task_run_observation::STRUCTURAL_HASHES.with(|count| assert_eq!(count.get(), 0));
    assert_eq!(
        store.with_conn(|c| Ok(c.total_changes())).unwrap() - changes,
        1
    );
    assert_eq!(wide(&store), wide_before);
    assert_eq!(state(&store.get_task("task").unwrap().unwrap()), after);
}

#[test]
fn decoded_clock_update_preserves_an_observation_changed_after_comparison() {
    let store = store();
    let before = json!({"retained":"payload", "active_run_id":"run", "last_control_event_at":10});
    seed(&store, &before);
    store
        .set_task_run_value("task", before.clone(), 10)
        .unwrap();
    crate::task_run_heartbeat::AFTER_RUN_COMPARE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|store| {
            store.with_conn(|c| c.execute(
                "UPDATE manager_task_run_heartbeat SET run_observation_json='{\"active_run_id\":\"newer-run\"}' WHERE background_task_id='task'", []
            ).map(|_| ())).unwrap();
        }));
    });
    let mut after = before.clone();
    after["last_control_event_at"] = json!(20);
    store
        .set_task_run_value_if_changed("task", before, after, 20)
        .unwrap();
    let fresh = state(&store.get_task("task").unwrap().unwrap());
    assert_eq!(fresh["active_run_id"], "newer-run");
    assert_eq!(fresh["last_control_event_at"], 20);
}

#[test]
fn overlay_clock_refresh_does_not_claim_observations_changed_after_comparison() {
    use crate::task_read::{TaskRead, TaskReadKey};

    let store = store();
    let before = json!({"retained":"payload", "active_run_id":"run", "last_control_event_at":10});
    seed(&store, &before);
    persist(&store, &before, 10);
    let TaskRead::Changed(prior) = store
        .task_read_if_changed(TaskReadKey::Id("task"), None)
        .unwrap()
    else {
        panic!("expected a task snapshot");
    };
    crate::task_run_heartbeat::AFTER_RUN_COMPARE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|store| {
            store.with_conn(|c| c.execute(
                r#"UPDATE manager_task_run_heartbeat SET run_observation_json='{"active_run_id":"newer-run"}' WHERE background_task_id='task'"#, []
            ).map(|_| ())).unwrap();
        }));
    });
    let snapshot = store
        .set_task_run_overlay_and_refresh(
            &prior.revision,
            &prior.task,
            json!({"active_run_id":"run", "last_control_event_at":20}),
            20,
        )
        .unwrap();
    assert!(snapshot.is_none());
    let fresh = state(&store.get_task("task").unwrap().unwrap());
    assert_eq!(fresh["active_run_id"], "newer-run");
    assert_eq!(fresh["last_control_event_at"], 20);
}

#[test]
fn hot_only_observation_never_reads_wide_column_on_any_connection() {
    unsafe extern "C" fn deny_wide(
        _: *mut std::ffi::c_void,
        action: i32,
        table: *const std::ffi::c_char,
        column: *const std::ffi::c_char,
        _: *const std::ffi::c_char,
        _: *const std::ffi::c_char,
    ) -> i32 {
        if action == rusqlite::ffi::SQLITE_READ
            && !table.is_null()
            && !column.is_null()
            && unsafe { std::ffi::CStr::from_ptr(table) }.to_bytes() == b"manager_task"
            && unsafe { std::ffi::CStr::from_ptr(column) }.to_bytes() == b"substrate_run_json"
        {
            rusqlite::ffi::SQLITE_DENY
        } else {
            rusqlite::ffi::SQLITE_OK
        }
    }
    for archived in [false, true] {
        let (store, mut raw) = if archived {
            archived_fixture(true)
        } else {
            let store = store();
            let raw = json!({"plan":{"baseline":"x".repeat(600_000)},"active_run_id":"run"});
            seed(&store, &raw);
            persist(&store, &raw, 3);
            (store, raw)
        };
        assert_structure(&store, Some(&raw.to_string()));
        // Route both the reader comparison and writer through the guarded handle;
        // otherwise a writer-only authorizer would miss reads from the read pool.
        store
            .legacy_reads_for_measurement
            .store(true, std::sync::atomic::Ordering::Relaxed);
        store
            .with_conn(|c| {
                c.flush_prepared_statement_cache();
                assert_eq!(
                    unsafe {
                        rusqlite::ffi::sqlite3_set_authorizer(
                            c.handle(),
                            Some(deny_wide),
                            std::ptr::null_mut(),
                        )
                    },
                    rusqlite::ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();
        raw["control_step_cursor"] = json!({"wal_seq":11});
        raw["control_tool_calls"] = json!(["new-call"]);
        raw.as_object_mut().unwrap().remove("active_run_id");
        raw["last_control_event_at"] = json!(20);
        let result = store.set_task_run_observation("task", Some(&raw.to_string()), None, 20);
        store
            .with_conn(|c| {
                assert_eq!(
                    unsafe {
                        rusqlite::ffi::sqlite3_set_authorizer(
                            c.handle(),
                            None,
                            std::ptr::null_mut(),
                        )
                    },
                    rusqlite::ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();
        result.unwrap();
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
    }
}

#[test]
fn legacy_digest_initializes_without_rewriting_and_raw_replacement_invalidates_it() {
    let store = store();
    let raw = json!({"plan":{"baseline":"legacy"},"active_run_id":"run"});
    seed(&store, &raw);
    let count = || {
        store
            .with_read(|c| {
                c.query_row("SELECT count(*) FROM manager_task_run_structure WHERE structural_sha256 IS NOT NULL", [], |r| {
                    r.get::<_, i64>(0)
                })
            })
            .unwrap()
    };
    assert_eq!(count(), 0);
    let before = wide(&store);
    persist(&store, &raw, 3);
    assert_structure(&store, Some(&raw.to_string()));
    assert_eq!(wide(&store), before);
    store.with_conn(|c| c.execute("UPDATE manager_task SET substrate_run_json='not-json' WHERE background_task_id='task'", []).map(|_| ())).unwrap();
    assert_eq!(count(), 0);
    store
        .set_task_run_observation("task", Some("not-json"), None, 4)
        .unwrap();
    assert_structure(&store, Some("not-json"));
    store
        .set_task_run_observation("task", None, None, 5)
        .unwrap();
    assert_structure(&store, None);
}

#[test]
fn hot_cursor_tool_add_and_active_clear_use_at_most_three_wal_frames() {
    let store = store();
    let mut raw = json!({"plan":{"baseline":"x".repeat(600_000)},
        "active_run_id":"run-a","latest_run_id":"run-a",
        "control_step_cursor":{"epoch":"worker","wal_seq":10},"control_tool_calls":[]});
    seed(&store, &raw);
    persist(&store, &raw, 3);
    let before = wide(&store);
    assert!(before.0.len() >= 500_000);
    for (step, at) in [("cursor", 4), ("tool-add", 5), ("active-clear", 6)] {
        match step {
            "cursor" => raw["control_step_cursor"]["wal_seq"] = json!(11),
            "tool-add" => {
                raw["control_tool_calls"] = json!(["call-00000000000000000000000000000000000001"])
            }
            _ => {
                raw.as_object_mut().unwrap().remove("active_run_id");
            }
        }
        raw["last_control_event_at"] = json!(at);
        let raw_json = raw.to_string();
        let frames = crate::write_ledger::wal_frames_written(
            || store.writer_wal_frames_for_test(),
            || store.set_task_substrate_run_json("task", Some(&raw_json), at),
        )
        .unwrap();
        assert!(
            (1..=3).contains(&frames),
            "{step} wrote {frames} WAL frames"
        );
        assert_eq!(wide(&store), before, "{step} rewrote the semantic task row");
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
    }
}

#[test]
fn authoritative_overlay_clears_legacy_keys_and_structural_writes_strip_them() {
    let store = store();
    let mut raw = json!({"plan":{"baseline":"retained"},"active_run_id":"legacy",
        "latest_run_id":"legacy","abort_initiated":true,"usage":{"input":10},
        "last_terminal_probe_at":9,"ended_run":{"runId":"legacy","sinceMs":1},
        "control_started_runs":["legacy"],"control_step_cursor":{"wal_seq":5},
        "control_tool_run_id":"legacy","control_terminal_run_id":"old",
        "control_tool_calls":["call"],"control_tool_results":["result"]});
    seed(&store, &raw);
    let before = wide(&store);
    raw = json!({"plan":{"baseline":"retained"}});
    persist(&store, &raw, 10);
    assert_eq!(
        wide(&store),
        before,
        "lazy initialization must retain the wide bytes"
    );
    assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
    let projected: (Option<String>,Option<String>,Option<bool>) = store.with_read(|c| c.query_row(
        "SELECT active_run_id,latest_run_id,abort_initiated FROM manager_task_run_observation WHERE background_task_id='task'",
        [],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    )).unwrap();
    assert_eq!(projected, (None, None, None));
    raw["plan"]["baseline"] = json!("replacement");
    raw["active_run_id"] = json!("new");
    persist(&store, &raw, 11);
    let retained: Value = serde_json::from_str(&wide(&store).0).unwrap();
    assert_eq!(retained, json!({"plan":{"baseline":"replacement"}}));
    assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
    for opaque in [Some("not-json"), Some("[1,2]"), None] {
        store
            .set_task_substrate_run_json("task", opaque, 12)
            .unwrap();
        assert_eq!(
            store
                .get_task("task")
                .unwrap()
                .unwrap()
                .substrate_run_json
                .as_deref(),
            opaque
        );
    }
    persist(
        &store,
        &json!({"active_run_id":null,"abort_initiated":false}),
        13,
    );
    assert_eq!(
        state(&store.get_task("task").unwrap().unwrap()),
        json!({"active_run_id":null,"abort_initiated":false})
    );
}

#[test]
fn full_and_incremental_readers_merge_observations_before_returning_tasks() {
    let store = store();
    let mut raw = json!({"plan":{"baseline":"old"},"active_run_id":"old","latest_run_id":"old"});
    seed(&store, &raw);
    raw["active_run_id"] = Value::Null;
    raw["latest_run_id"] = json!("new");
    raw["ended_run"] = json!({"runId":"new","state":"completed","sinceMs":10});
    raw["usage"] = json!({"input":123});
    persist(&store, &raw, 10);
    let worktree = crate::ScratchDir::new("observation-owner");
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET worktree_json=?1 WHERE background_task_id='task'",
                [json!({"path":worktree.path()}).to_string()],
            )
            .map(|_| ())
        })
        .unwrap();
    let mut tasks = vec![
        store.get_task("task").unwrap().unwrap(),
        store.get_task_by_session("session").unwrap().unwrap(),
        store
            .operator_launch_receipt("parent", "launch")
            .unwrap()
            .unwrap(),
        store
            .adopt_operator_launch("parent", "launch")
            .unwrap()
            .unwrap(),
        store
            .find_running_broca_task_by_progress(("$.first", "a"), ("$.second", "b"))
            .unwrap()
            .unwrap(),
    ];
    tasks.extend(store.list_tasks_by_ids(&["task".into()]).unwrap());
    tasks.extend(
        store
            .list_tasks_by_session_ids(&["session".into()])
            .unwrap(),
    );
    tasks.extend(store.list_tasks_updated_since(10).unwrap());
    tasks.extend(store.list_tasks_by_owner("broca").unwrap());
    tasks.extend(store.list_tasks_by_parent("parent").unwrap());
    tasks.extend(store.list_non_terminal_tasks().unwrap());
    tasks.extend(store.list_unfinalized_worktree_tasks().unwrap());
    tasks.extend(store.list_slot_prompt_tasks().unwrap());
    tasks.extend(
        store
            .list_stale_completion_sweep_candidates(10, 10)
            .unwrap(),
    );
    tasks.extend(store.worktree_reclaim_path_owners(worktree.path()).unwrap());
    assert_eq!(tasks.len(), 15);
    for task in tasks {
        assert_eq!(state(&task), raw);
        assert_eq!(task.time_updated, 10);
    }
    assert!(store.list_tasks_updated_since(11).unwrap().is_empty());
    assert!(store
        .list_stale_completion_sweep_candidates(9, 10)
        .unwrap()
        .is_empty());
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET task_state='completed' WHERE background_task_id='task'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(
        state(
            &store
                .dead_operator_launch("parent", "launch")
                .unwrap()
                .unwrap()
        ),
        raw
    );
    assert!(store.mark_finalized("task", 12).unwrap());
    let finalized: Vec<_> = store
        .list_finalized_worktree_tasks()
        .unwrap()
        .into_iter()
        .chain(store.entorhinal_end_candidates(20, 10).unwrap())
        .collect();
    assert_eq!(finalized.len(), 2);
    for task in finalized {
        assert_eq!(state(&task), raw);
    }
}

#[test]
fn model_output_fencing_and_mason_projection_use_narrow_run_ids() {
    let store = store();
    let mut raw = json!({"active_run_id":"old","latest_run_id":"old","abort_initiated":true,
        "run_sends":{"old":{"request":{"structured_output":{"mode":"none"}}},
                     "new":{"request":{"structured_output":{"mode":"submit_tool"}}}}});
    seed(&store, &raw);
    store.record_worker_model_content("task", "old", 3).unwrap();
    assert_eq!(store.worker_model_content_at("task").unwrap(), Some(3));
    raw["active_run_id"] = Value::Null;
    raw["latest_run_id"] = json!("new");
    raw["abort_initiated"] = json!(false);
    persist(&store, &raw, 4);
    assert_eq!(store.worker_model_content_at("task").unwrap(), None);
    store.record_worker_model_content("task", "old", 5).unwrap();
    assert_eq!(store.worker_model_content_at("task").unwrap(), None);
    store.record_worker_model_content("task", "new", 6).unwrap();
    assert_eq!(store.worker_model_content_at("task").unwrap(), Some(6));
    let projected = store.list_mason_report_recovery_tasks().unwrap();
    assert_eq!(projected.len(), 1);
    let projected = state(&projected[0]);
    assert_eq!(projected["active_run_id"], Value::Null);
    assert_eq!(projected["latest_run_id"], "new");
    assert_eq!(projected["abort_initiated"], false);
    assert_eq!(
        projected["mason_submit_tool"], true,
        "the admitting-send lookup must use the narrow latest ID"
    );
    raw.as_object_mut().unwrap().remove("latest_run_id");
    persist(&store, &raw, 7);
    assert_eq!(store.worker_model_content_at("task").unwrap(), None);
    store.record_worker_model_content("task", "new", 8).unwrap();
    assert_eq!(store.worker_model_content_at("task").unwrap(), None);
}

#[test]
fn observation_writes_credit_hot_and_structural_labels_with_parent_scope() {
    use prefrontal_core::write_ledger::{current_store_label, with_store_label};
    let isolated = crate::write_ledger::IsolatedRegistry::install();
    let store = store();
    let mut raw = json!({"active_run_id":"a","plan":"retained"});
    seed(&store, &raw);
    with_store_label("event", || {
        raw["active_run_id"] = json!("b");
        persist(&store, &raw, 3);
        assert_eq!(current_store_label().as_deref(), Some("event"));
        raw["plan"] = json!("changed");
        persist(&store, &raw, 4);
    });
    assert_eq!(current_store_label(), None);
    raw["active_run_id"] = json!("c");
    persist(&store, &raw, 5);
    let rows = isolated.registry.pending();
    for domain in [
        "store:event:task_run_observation.hot",
        "store:event:task_run_observation.structural",
        "store:task_run_observation.hot",
    ] {
        assert!(
            rows.iter()
                .any(|row| row.domain == domain && row.physical_bytes > 0),
            "missing {domain}: {rows:?}"
        );
    }
}

#[test]
fn session_replacements_reset_hot_state_and_keep_old_execution_run_ids() {
    use prefrontal_core::manager::store::TaskCasOutcome;
    use prefrontal_core::manager::task_record::FinalizationIntentSpec;
    for follow_up in [false, true] {
        let store = store();
        let old = json!({"active_run_id":"old","latest_run_id":"old",
            "control_tool_calls":["old-tool"],"last_control_event_at":9,"last_active_status_at":8});
        seed(&store, &old);
        persist(&store, &old, 10);
        let fresh = json!({"active_run_id":"new","latest_run_id":"new","last_control_event_at":20});
        let intent = FinalizationIntentSpec {
            effect_id: "new-prompt".into(),
            effect_type: "prompt_session".into(),
            target_session: Some("new-session".into()),
            owner_provider: "broca".into(),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: "{\"parts\":[]}".into(),
            next_reconcile_at: 30,
            reconcile_deadline: None,
        };
        if follow_up {
            store.with_conn(|c|c.execute("UPDATE manager_task SET task_state='error',recovery_state='terminal',terminal_reason='crashed' WHERE background_task_id='task'",[]).map(|_|())).unwrap();
        }
        let task = store.get_task("task").unwrap().unwrap();
        let apply = |version| {
            if follow_up {
                store.claim_follow_up_in_fresh_session(
                    "task",
                    version,
                    &crate::manager::FreshSessionFollowUp {
                        session_id: "new-session",
                        substrate_run_json: &fresh.to_string(),
                        progress_json: "{}",
                    },
                    &intent,
                    20,
                )
            } else {
                store.replace_running_task_session(
                    "task",
                    version,
                    "session",
                    &fresh.to_string(),
                    "{}",
                    &intent,
                    20,
                )
            }
        };
        assert_eq!(apply(task.row_version - 1).unwrap(), TaskCasOutcome::Lost);
        assert_eq!(store.get_task("task").unwrap().unwrap(), task);
        assert!(matches!(
            apply(task.row_version).unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        let task = store.get_task("task").unwrap().unwrap();
        let current = state(&task);
        assert_structure(&store, task.substrate_run_json.as_deref());
        assert_eq!(task.session_id.as_deref(), Some("new-session"));
        assert_eq!(current["active_run_id"], "new");
        assert_eq!(current["last_control_event_at"], 20);
        assert!(current.get("control_tool_calls").is_none());
        assert!(current.get("last_active_status_at").is_none());
        if !follow_up {
            assert_eq!(current["session_executions"][0]["run_ids"], json!(["old"]));
        }
        let retained: Value = serde_json::from_str(&wide(&store).0).unwrap();
        for key in crate::task_run_observation::KEYS {
            assert!(retained.get(*key).is_none(), "{key}");
        }
    }
}

#[test]
fn agent_execution_batch_uses_overlay_before_extracting_run_ids() {
    let store = store();
    let mut raw = json!({"active_run_id":"legacy","latest_run_id":"legacy",
        "session_executions":[{"raw_session":"previous","run_ids":["previous-run"]}]});
    seed(&store, &raw);
    raw["active_run_id"] = Value::Null;
    raw["latest_run_id"] = json!("current");
    persist(&store, &raw, 3);
    let row = crate::agent_details::WorkRow {
        kind: "task".into(),
        id: "task".into(),
        title: "task".into(),
        status: "running".into(),
        model_json: None,
        started_at_ms: None,
        ended_at_ms: None,
        score: None,
        task_id: Some("task".into()),
        broca_session: Some("session".into()),
        sort_at: 1,
        given_title: None,
        prompt: None,
        source: "task".into(),
        paused_at_ms: None,
        paused_reason: None,
    };
    let executions = store.agent_details_executions(&[row]).unwrap();
    assert_eq!(executions.len(), 1);
    assert_eq!(executions[0].len(), 2);
    assert_eq!(executions[0][0].raw_session, "previous");
    assert_eq!(executions[0][0].run_ids, vec!["previous-run"]);
    assert_eq!(executions[0][1].raw_session, "session");
    assert_eq!(executions[0][1].run_ids, vec!["current"]);
}

#[test]
fn all_observation_fields_change_without_replacing_structural_content() {
    let store = store();
    seed(&store, &json!({"plan":{"baseline":"retained"}}));
    let before = wide(&store);
    let raw = json!({"plan":{"baseline":"retained"},
        "active_run_id":"active","latest_run_id":"latest","last_terminal_probe_at":12,
        "ended_run":{"runId":"ended","state":"completed","sinceMs":3,"heldSinceMs":4,"holdReason":"pending delivery"},
        "control_started_runs":["started"],"control_step_cursor":{"wal_seq":5},
        "control_terminal_run_id":"terminal","control_tool_run_id":"tool-run",
        "control_tool_calls":["call"],"control_tool_results":["result"],
        "abort_initiated":true,"usage":{"input":10},
        "last_active_status_at":13,"last_control_event_at":14});
    persist(&store, &raw, 15);
    assert_eq!(wide(&store), before);
    assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
}

#[test]
fn refused_send_anchor_edit_strips_legacy_observations_and_preserves_overlay() {
    use crate::inbox::{ReceiptOutcome, ReturnCause};
    for archived in [false, true] {
        let store = store();
        let mut raw = json!({"plan":{"baseline":"retained"},"active_run_id":"legacy",
        "mason_send_anchors":{"refused-send":1,"other-send":2}});
        seed(&store, &raw);
        raw["active_run_id"] = json!("current");
        persist(&store, &raw, 3);
        assert_eq!(
            serde_json::from_str::<Value>(&wide(&store).0).unwrap()["active_run_id"],
            "legacy"
        );
        if archived {
            store.with_conn(|c|c.execute("UPDATE manager_task SET finalized_at=4,task_state='completed' WHERE background_task_id='task'",[]).map(|_|())).unwrap();
            archive_task(&store);
            assert!(archive_reference(&store).1.is_some());
        }
        store.with_conn(|c|c.execute_batch("INSERT INTO inbox_attempt
        (attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
        VALUES('inbox-refused','refused-send','worker','task','wake','broca','{}',0,'steer','sending',4)")).unwrap();
        store
            .inbox_receipt(
                "inbox-refused",
                &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                5,
            )
            .unwrap();
        raw["mason_send_anchors"]
            .as_object_mut()
            .unwrap()
            .remove("refused-send");
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
        let retained: Value = serde_json::from_str(&wide(&store).0).unwrap();
        assert_structure(&store, Some(&raw.to_string()));
        assert_eq!(
            retained,
            json!({"plan":{"baseline":"retained"},"mason_send_anchors":{"other-send":2}})
        );
        assert!(archive_reference(&store).1.is_none());
    }
}

fn archive_task(store: &AlfonsoCoreStore) {
    let report = store
        .with_conn(|c| crate::payload_archive::move_batch(c, 10, 8 * 1024 * 1024))
        .unwrap();
    assert_eq!((report.moved, report.quarantined), (1, 0));
}

fn archived_fixture(authoritative: bool) -> (AlfonsoCoreStore, Value) {
    let store = store();
    let mut raw = json!({"active_run_id":"legacy","latest_run_id":"legacy","abort_initiated":true,
        "control_step_cursor":{"wal_seq":10},"control_tool_calls":[],
        "plan":{"baseline":"retained"},"report":{"body":"z".repeat(600_000)},
        "send_requests":{"send":{"request":{"text":"immutable send"}}},
        "session_executions":[{"raw_session":"previous","run_ids":["previous-run"]}]});
    seed(&store, &raw);
    if authoritative {
        raw["active_run_id"] = json!("current");
        raw["latest_run_id"] = json!("current");
        raw["abort_initiated"] = json!(false);
        persist(&store, &raw, 3);
    }
    store.with_conn(|c|c.execute("UPDATE manager_task SET task_state='completed',recovery_state='terminal',finalized_at=4 WHERE background_task_id='task'",[]).map(|_|())).unwrap();
    archive_task(&store);
    assert_structure(&store, Some(&raw.to_string()));
    (store, raw)
}

#[test]
fn archived_digest_tracks_full_body_through_materialization_and_raw_replacement() {
    for materialize in [false, true] {
        let (store, raw) = archived_fixture(true);
        if materialize {
            store
                .with_conn(|c| crate::payload_archive::materialize_run_tx(c, "task"))
                .unwrap();
            assert_structure(&store, Some(&raw.to_string()));
        }
        store.with_conn(|c| c.execute("UPDATE manager_task SET substrate_run_json='new body' WHERE background_task_id='task'", []).map(|_| ())).unwrap();
        let count: i64 = store
            .with_read(|c| {
                c.query_row("SELECT count(*) FROM manager_task_run_structure WHERE structural_sha256 IS NOT NULL", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(count, 0);
        assert!(archive_reference(&store).1.is_none());
        store
            .set_task_run_observation("task", Some("new body"), None, 10)
            .unwrap();
        assert_structure(&store, Some("new body"));
        store
            .with_conn(|c| {
                c.execute(
                    "DELETE FROM manager_task WHERE background_task_id='task'",
                    [],
                )
                .map(|_| ())
            })
            .unwrap();
        let count: i64 = store
            .with_read(|c| {
                c.query_row("SELECT count(*) FROM manager_task_run_structure", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(count, 0);
    }
}

fn archive_reference(
    store: &AlfonsoCoreStore,
) -> (String, Option<String>, Option<String>, i64, i64) {
    store.with_read(|c|c.query_row("SELECT substrate_run_json,substrate_run_archive_sha256,substrate_run_scan_json,row_version,time_updated FROM manager_task WHERE background_task_id='task'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))).unwrap()
}

fn archive_blobs(store: &AlfonsoCoreStore) -> Vec<(String, Vec<u8>)> {
    let path = store
        .with_read(crate::payload_archive::archive_path)
        .unwrap();
    let archive =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let blobs = archive
        .prepare("SELECT sha256,bytes FROM blob ORDER BY sha256")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    blobs
}

#[test]
fn archived_observations_hydrate_after_payload_and_never_rewrite_projection_or_blob() {
    for authoritative in [false, true] {
        let (store, mut raw) = archived_fixture(authoritative);
        let retained = archive_reference(&store);
        assert!(retained.1.is_some());
        assert_eq!(
            serde_json::from_str::<Value>(&retained.0).unwrap()["_core_archive_projection"],
            1
        );
        let blobs = archive_blobs(&store);
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
        assert_eq!(
            state(&store.list_tasks_by_ids(&["task".into()]).unwrap()[0]),
            raw
        );
        let routing = store
            .task_run_projection_by_session("session")
            .unwrap()
            .unwrap();
        assert_eq!(routing.run_id.as_deref(), raw["active_run_id"].as_str());
        assert_eq!(
            routing.abort_initiated,
            raw["abort_initiated"].as_bool().unwrap()
        );
        store.with_conn(|c|c.execute_batch("CREATE TRIGGER forbid_archived_hot_write BEFORE UPDATE OF substrate_run_json ON manager_task BEGIN SELECT RAISE(ABORT,'hot observation wrote archived projection'); END")).unwrap();
        // First use can allocate the heartbeat table's index pages. Measure
        // subsequent observations separately from that one-time initialization.
        persist(&store, &raw, 5);
        assert_eq!(archive_reference(&store), retained);
        assert_eq!(archive_blobs(&store), blobs);
        for (step, at) in [("cursor", 10), ("tool-add", 11), ("active-clear", 12)] {
            match step {
                "cursor" => raw["control_step_cursor"]["wal_seq"] = json!(11),
                "tool-add" => raw["control_tool_calls"] = json!(["new-tool"]),
                _ => {
                    raw.as_object_mut().unwrap().remove("active_run_id");
                    raw.as_object_mut().unwrap().remove("latest_run_id");
                    raw["abort_initiated"] = json!(false);
                }
            }
            raw["last_control_event_at"] = json!(at);
            let raw_json = raw.to_string();
            let frames = crate::write_ledger::wal_frames_written(
                || store.writer_wal_frames_for_test(),
                || store.set_task_substrate_run_json("task", Some(&raw_json), at),
            )
            .unwrap();
            assert!(
                (1..=3).contains(&frames),
                "archived {step} wrote {frames} frames"
            );
            assert_eq!(
                archive_reference(&store),
                retained,
                "{step} changed the archive projection/reference"
            );
            assert_eq!(
                archive_blobs(&store),
                blobs,
                "{step} changed the archive contents"
            );
            assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
        }
        let projection = store
            .live_task_projections_by_ids(&["task".into()])
            .unwrap();
        let projection = state(&projection[0]);
        assert_eq!(projection["_core_archive_projection"], 1);
        assert!(projection.get("active_run_id").is_none());
        assert!(projection.get("latest_run_id").is_none());
        assert_eq!(projection["abort_initiated"], false);
        assert!(store
            .set_task_substrate_run_json("task", Some(&projection.to_string()), 13)
            .is_err());
        let routing = store
            .task_run_projection_by_session("session")
            .unwrap()
            .unwrap();
        assert_eq!(routing.run_id, None);
        assert!(!routing.abort_initiated);
        let retry = crate::mason_report_retry::MasonReportRetry {
            started_at: 1,
            last_attempt_at: 13,
            failures: 1,
            ..Default::default()
        };
        assert!(store
            .set_mason_report_retry("task", "retry-run", 1, &retry, 13)
            .unwrap());
        let full = state(&store.get_task("task").unwrap().unwrap());
        assert_eq!(full["report"], raw["report"]);
        assert_eq!(full["control_tool_calls"], json!(["new-tool"]));
        assert_eq!(full["mason_report_retries"]["retry-run"]["failures"], 1);
        assert_eq!(archive_reference(&store), retained);
        assert_eq!(archive_blobs(&store), blobs);
        store
            .with_conn(|c| {
                c.execute(
                    "DELETE FROM manager_task WHERE background_task_id='task'",
                    [],
                )
                .map(|_| ())
            })
            .unwrap();
        assert!(store.get_task("task").unwrap().is_none());
        assert!(store.task_run_heartbeat("task").unwrap().is_none());
        assert_eq!(archive_blobs(&store), blobs);
    }
}

#[test]
fn archived_structural_update_is_atomic_and_stores_only_structural_fields() {
    for authoritative in [false, true] {
        let (store, mut raw) = archived_fixture(authoritative);
        let before = archive_reference(&store);
        let blobs = archive_blobs(&store);
        let initial = raw.clone();
        raw["plan"]["baseline"] = json!("replacement");
        raw["send_requests"]["new-send"] = json!({"request":{"text":"new immutable send"}});
        raw["session_executions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"raw_session":"another","run_ids":["another-run"]}));
        raw["active_run_id"] = json!("replacement-run");
        store.with_conn(|c|c.execute_batch("CREATE TRIGGER reject_structural_observation BEFORE UPDATE OF substrate_run_json ON manager_task BEGIN SELECT RAISE(ABORT,'injected structural failure'); END")).unwrap();
        assert!(store
            .set_task_substrate_run_json("task", Some(&raw.to_string()), 10)
            .is_err());
        assert_eq!(archive_reference(&store), before);
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), initial);
        store
            .with_conn(|c| c.execute_batch("DROP TRIGGER reject_structural_observation"))
            .unwrap();
        persist(&store, &raw, 11);
        assert_structure(&store, Some(&raw.to_string()));
        let after = archive_reference(&store);
        assert_eq!((after.1, after.2), (None, None));
        let stored: Value = serde_json::from_str(&after.0).unwrap();
        assert!(stored.get("active_run_id").is_none());
        assert!(stored.get("latest_run_id").is_none());
        assert!(stored.get("control_step_cursor").is_none());
        assert_eq!(stored["plan"], raw["plan"]);
        assert_eq!(stored["send_requests"], raw["send_requests"]);
        assert_eq!(stored["session_executions"], raw["session_executions"]);
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
        assert_eq!(
            archive_blobs(&store),
            blobs,
            "structural replacement must not modify the old archive blob"
        );
        archive_task(&store);
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
        assert!(archive_reference(&store).1.is_some());
        assert_eq!(
            store
                .task_run_projection_by_session("session")
                .unwrap()
                .unwrap()
                .run_id
                .as_deref(),
            Some("replacement-run")
        );
    }
}

#[test]
fn archived_fresh_session_revival_resets_overlay_and_delete_cascades_it() {
    use prefrontal_core::manager::{store::TaskCasOutcome, task_record::FinalizationIntentSpec};
    let (store, raw) = archived_fixture(true);
    let original_archive = archive_blobs(&store);
    // Payload archival selects finalized tasks, which ordinarily cannot revive.
    // Clear this fixture's finalization while retaining its archive reference
    // to exercise replacement of archived state by a fresh-session revival.
    store.with_conn(|c|c.execute("UPDATE manager_task SET finalized_at=NULL,task_state='error',terminal_reason='crashed' WHERE background_task_id='task'",[]).map(|_|())).unwrap();
    let task = store.get_task("task").unwrap().unwrap();
    let fresh =
        json!({"active_run_id":"revived","latest_run_id":"revived","plan":{"baseline":"fresh"}});
    let intent = FinalizationIntentSpec {
        effect_id: "revive-prompt".into(),
        effect_type: "prompt_session".into(),
        target_session: Some("revived-session".into()),
        owner_provider: "broca".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{\"parts\":[]}".into(),
        next_reconcile_at: 20,
        reconcile_deadline: None,
    };
    assert!(matches!(
        store
            .claim_follow_up_in_fresh_session(
                "task",
                task.row_version,
                &crate::manager::FreshSessionFollowUp {
                    session_id: "revived-session",
                    substrate_run_json: &fresh.to_string(),
                    progress_json: "{}",
                },
                &intent,
                10
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let revived = store.get_task("task").unwrap().unwrap();
    assert_eq!(revived.session_id.as_deref(), Some("revived-session"));
    assert_eq!(state(&revived), fresh);
    assert!(archive_reference(&store).1.is_none());
    assert_eq!(archive_blobs(&store), original_archive);
    assert!(raw["report"]["body"].as_str().unwrap().len() > 500_000);
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM manager_task WHERE background_task_id='task'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert!(store.get_task("task").unwrap().is_none());
    assert!(store.task_run_heartbeat("task").unwrap().is_none());
    assert_eq!(
        archive_blobs(&store),
        original_archive,
        "deleting the task must not alter retained archive blobs"
    );
}

#[test]
fn structural_writes_trust_a_stored_digest_and_compare_only_rows_without_one() {
    let store = store();
    let raw = json!({"plan":{"baseline":"x".repeat(50_000)},"active_run_id":"run","payload":0});
    seed(&store, &raw);
    persist(&store, &raw, 3);
    assert_structure(&store, Some(&raw.to_string()));
    let hashes = || crate::task_run_observation::STRUCTURAL_HASHES.with(|count| count.get());

    // An unchanged write is still a no-op: the digests match and the writer is
    // never entered.
    let wide_before = wide(&store);
    let writers = store.writer_access_call_count();
    let start = hashes();
    persist(&store, &raw, 4);
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(hashes() - start, 1, "only the incoming document is hashed");
    assert_eq!(wide(&store), wide_before);

    // A changed write hashes only the incoming document. The stored digest
    // differs, which already proves the change, so the stored body is neither
    // read back nor hashed again.
    let mut changed = raw.clone();
    changed["payload"] = json!(1);
    let start = hashes();
    persist(&store, &changed, 5);
    assert_eq!(hashes() - start, 1, "the stored body was hashed again");
    assert_structure(&store, Some(&changed.to_string()));
    assert_eq!(
        state(&store.get_task("task").unwrap().unwrap())["payload"],
        1
    );

    // A row without a digest still compares the stored body: the same document
    // is not rewritten, and the comparison stores its digest.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task_run_structure SET structural_sha256=NULL WHERE background_task_id='task'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    let wide_before = wide(&store);
    let start = hashes();
    persist(&store, &changed, 6);
    assert_eq!(
        hashes() - start,
        2,
        "a row without a digest compares and hashes the stored body"
    );
    assert_eq!(wide(&store), wide_before);
    assert_structure(&store, Some(&changed.to_string()));
}

#[test]
fn a_repeated_poll_and_movement_write_compile_nothing_while_holding_the_writer() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::cell::Cell;
    thread_local! {
        static COMPILED: Cell<usize> = const { Cell::new(0) };
    }
    let store = store();
    let mut raw = json!({"plan":"retained","active_run_id":"run","latest_run_id":"run"});
    seed(&store, &raw);
    // SQLite asks the authorizer about each table while it compiles a
    // statement, not when a cached one runs again.
    store
        .with_conn_mut(|c| {
            c.authorizer(Some(|context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Read { .. } | AuthAction::Insert { .. } | AuthAction::Update { .. }
                ) {
                    COMPILED.set(COMPILED.get() + 1);
                }
                Authorization::Allow
            }))
        })
        .unwrap();
    let mut poll = |at: i64| {
        let previous = raw.clone();
        raw["last_active_status_at"] = json!(at);
        raw["last_control_event_at"] = json!(at);
        raw["control_tool_calls"] = json!([format!("call-{at}")]);
        store
            .set_task_run_poll_value("task", previous, raw.clone(), Some(("run", at)), at)
            .unwrap();
        store
            .record_owned_execution_movement("session", "session", at, "tool_call")
            .unwrap();
        assert_eq!(state(&store.get_task("task").unwrap().unwrap()), raw);
    };
    poll(60_000);
    assert!(COMPILED.get() > 0, "the first poll compiles its statements");
    poll(120_000);
    COMPILED.set(0);
    let writers = store.writer_access_call_count();
    poll(180_000);
    assert_eq!(
        store.writer_access_call_count() - writers,
        2,
        "one poll write and one movement write"
    );
    assert_eq!(COMPILED.get(), 0);
}
