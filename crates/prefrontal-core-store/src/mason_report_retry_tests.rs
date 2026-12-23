use crate::{mason_report_retry::MasonReportRetry, AlfonsoCoreStore};
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

fn store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("mason-report-retry");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "mason-report-retry",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn seed(store: &AlfonsoCoreStore) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "task".into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                prompt: Some("retained launch".repeat(40_000)),
                ..Default::default()
            },
            100,
        )
        .unwrap();
}

fn deny_writer_run_reads(store: &AlfonsoCoreStore) {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    store
        .with_conn_mut(|c| {
            c.flush_prepared_statement_cache();
            c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "manager_task",
                    column_name: "substrate_run_json" | "substrate_run_scan_json" | "progress_json",
                    ..
                } if ctx.accessor.is_none() => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn recovery_projection_prepares_cold_and_invalidated_bodies_off_writer() {
    let store = store();
    seed(&store);
    let raw = json!({"retained":"x".repeat(600_000),"mason_run_anchors":{"run":100},"mason_submit_tool":true});
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), 101)
        .unwrap();
    deny_writer_run_reads(&store);
    for expected in ["run", "replacement"] {
        if expected == "replacement" {
            // Raw SQL invalidation leaves no published digest; the revision must
            // still stop an older prepared summary from being installed.
            store.with_conn(|c| {
                c.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'", [json!({"mason_run_anchors":{"replacement":100},"mason_submit_tool":true}).to_string()])?;
                Ok(())
            }).unwrap();
        }
        let tasks = store
            .list_mason_report_recovery_tasks()
            .expect("retained bodies are read only by pooled readers");
        let run: Value =
            serde_json::from_str(tasks[0].substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(run["mason_run_anchors"][expected], 100);
        let before = store.writer_access_call_count();
        assert_eq!(store.list_mason_report_recovery_tasks().unwrap(), tasks);
        assert_eq!(
            store.writer_access_call_count(),
            before,
            "warm cache is read-only"
        );
    }
}

#[test]
fn recovery_projection_retries_changed_reader_snapshot_before_publishing() {
    let store = store();
    seed(&store);
    store
        .set_task_substrate_run_json("task", Some(r#"{"mason_run_anchors":{"old":100}}"#), 101)
        .unwrap();
    crate::mason_report_retry::AFTER_RECOVERY_PREPARE.with(|hook| *hook.borrow_mut() = Some(Box::new(|store| {
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'", [r#"{"mason_run_anchors":{"new":100}}"#])?;
            Ok(())
        }).unwrap();
    })));
    let task = store.list_mason_report_recovery_tasks().unwrap().remove(0);
    let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(run["mason_run_anchors"], json!({"new":100}));
}

#[test]
fn recovery_projection_preserves_raced_metadata_without_a_revision_write() {
    let store = store();
    seed(&store);
    store
        .set_task_substrate_run_json("task", Some(r#"{"mason_run_anchors":{"run":100}}"#), 101)
        .unwrap();
    let revision = store
        .with_read(|c| crate::task_run_observation::run_revision(c, "task"))
        .unwrap();
    crate::mason_report_retry::AFTER_RECOVERY_PREPARE.with(|hook| *hook.borrow_mut() = Some(Box::new(|store| {
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET started_at=200,progress_json=?1 WHERE background_task_id='task'", [r#"{"brocaProviderRetry":{"retry_at_ms":300}}"#])?;
            Ok(())
        }).unwrap();
    })));
    let task = store.list_mason_report_recovery_tasks().unwrap().remove(0);
    assert_eq!(task.started_at, Some(200));
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(progress["brocaProviderRetry"], json!({"retry_at_ms":300}));
    assert_eq!(
        store
            .with_read(|c| crate::task_run_observation::run_revision(c, "task"))
            .unwrap(),
        revision
    );
}

#[test]
fn recovery_projection_does_not_restore_a_raced_terminal_task() {
    let store = store();
    seed(&store);
    crate::mason_report_retry::AFTER_RECOVERY_PREPARE.with(|hook| *hook.borrow_mut() = Some(Box::new(|store| {
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET task_state='completed',recovery_state='terminal' WHERE background_task_id='task'", [])?;
            Ok(())
        }).unwrap();
    })));
    assert!(store.list_mason_report_recovery_tasks().unwrap().is_empty());
    let cached: i64 = store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM manager_task_mason_recovery WHERE background_task_id='task'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(cached, 0);
}

#[test]
fn progress_and_state_updates_never_write_the_run_revision_page() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let store = store();
    seed(&store);
    let revision = store
        .with_read(|c| crate::task_run_observation::run_revision(c, "task"))
        .unwrap();
    store.with_conn_mut(|c| {
        c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Insert { table_name: "manager_task_run_structure" }
            | AuthAction::Update { table_name: "manager_task_run_structure", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }))?;
        c.execute("UPDATE manager_task SET progress_json='{}',task_state='starting',time_updated=102 WHERE background_task_id='task'", [])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store
            .with_read(|c| crate::task_run_observation::run_revision(c, "task"))
            .unwrap(),
        revision
    );
}

#[test]
fn structural_report_writes_never_compare_retained_bodies_on_writer() {
    let store = store();
    seed(&store);
    store
        .set_task_substrate_run_json(
            "task",
            Some(&json!({"retained":"x".repeat(600_000)}).to_string()),
            101,
        )
        .unwrap();
    deny_writer_run_reads(&store);
    for raw in [
        Some(json!({"mason_run_anchors":{"run":100}}).to_string()),
        Some("opaque-run".into()),
        None,
    ] {
        store
            .set_task_substrate_run_json("task", raw.as_deref(), 102)
            .expect("semantic comparison stays on reader");
        assert_eq!(
            store.get_task("task").unwrap().unwrap().substrate_run_json,
            raw
        );
    }
}

#[test]
fn legacy_digest_initialization_does_not_restore_raced_run_payload() {
    let store = store();
    seed(&store);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'",
                [r#"{"retained":"old"}"#],
            )?;
            Ok(())
        })
        .unwrap();
    crate::task_run_heartbeat::AFTER_RUN_COMPARE.with(|hook| *hook.borrow_mut() = Some(Box::new(|store| {
        // The timestamp is deliberately unchanged; it cannot detect a competing payload update.
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'", [r#"{"retained":"new"}"#])?;
            Ok(())
        }).unwrap();
    })));
    store
        .set_task_substrate_run_json("task", Some(r#"{"retained":"old"}"#), 102)
        .unwrap();
    let run: Value = serde_json::from_str(
        store
            .get_task("task")
            .unwrap()
            .unwrap()
            .substrate_run_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(run["retained"], "new");
    let digest: String = store.with_read(|c| c.query_row("SELECT structural_sha256 FROM manager_task_run_structure WHERE background_task_id='task'", [], |r| r.get(0))).unwrap();
    assert_eq!(
        digest,
        crate::task_run_observation::structural_digest(Some(r#"{"retained":"new"}"#))
    );
}

#[test]
fn mason_anchor_cursor_seeks_past_retained_bodies_and_survives_reopen() {
    use prefrontal_core::write_ledger::with_store_label;

    let registry = crate::write_ledger::IsolatedRegistry::install();
    let dir = crate::ScratchDir::new("mason-anchor-cursor");
    let descriptor = crate::dev_descriptor(
        "mason-anchor-cursor",
        dir.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    seed(&store);
    store.with_conn(|c| {
        c.execute_batch("UPDATE manager_task SET session_id='session', started_at=100 WHERE background_task_id='task';
            WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<300)
            INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms,bytes,wire_request_json)
            SELECT 'inbox-legacy-'||i,'legacy-'||i,'worker','task','wake','broca','{\"session\":\"session\"}',
                1,'automatic','sending',100,101,zeroblob(6000),json_object('body',hex(zeroblob(6000))) FROM n;")
    }).unwrap();
    assert!(!store.mason_anchor_index_ready());
    assert_eq!(
        store
            .inbox_mason_anchor_attempts("task", 100, -1)
            .unwrap()
            .len(),
        300
    );
    let pending = |store: &AlfonsoCoreStore| {
        let task = store.list_mason_report_recovery_tasks().unwrap().remove(0);
        let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        run["_mason_anchor_repair_pending"].as_bool().unwrap()
    };
    assert!(pending(&store));
    store.prepare_mason_anchor_index().unwrap();
    store.with_conn(|c| c.execute_batch(
        r#"UPDATE manager_task SET substrate_run_json='{"mason_anchor_repaired_through":{"session":"session","started_at":100,"sequence":0}}' WHERE background_task_id='task';
         INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated) VALUES('task','{}',102)
         ON CONFLICT(background_task_id) DO UPDATE SET run_observation_json='{}';"#
    )).unwrap();
    let task = store.get_task("task").unwrap().unwrap();
    let legacy: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(legacy["mason_anchor_repaired_through"]["sequence"], 0);
    assert!(with_store_label("anchor-cursor:steady", || store
        .inbox_mason_anchor_attempts("task", 100, 0))
    .unwrap()
    .is_empty());
    let read = registry
        .registry
        .pending()
        .into_iter()
        .find(|row| row.domain == "store:anchor-cursor:steady")
        .unwrap();
    assert!(
        read.read_bytes < 20 * 4096,
        "no attempt body should be fetched: {read:?}"
    );
    assert!(!pending(&store));

    // Both attempts were prepared before the watermark and are sent with the
    // same wall-clock time. Each gets a new sequence when it becomes eligible.
    store.with_conn(|c| {
        c.execute_batch("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
            residence_epoch,delivery_mode,phase,created_at_ms) VALUES
            ('inbox-newer','newer','worker','task','wake','broca','{\"session\":\"session\"}',1,'automatic','ready',101),
            ('inbox-late','late','worker','task','wake','broca','{\"session\":\"session\"}',1,'automatic','ready',100)")
    }).unwrap();
    assert!(store.inbox_mark_sending("inbox-newer", 101).unwrap());
    let attempts = store.inbox_mason_anchor_attempts("task", 100, 0).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].send_id, "newer");
    assert_eq!(attempts[0].sequence, 1);
    store.advance_mason_anchor_repair_cursor(&task, 1).unwrap();
    store.record_mason_initial_started_at(&task).unwrap();
    store
        .set_task_run_overlay("task", json!({"latest_run_id":"new-run"}), 103)
        .unwrap();
    let view: Value = serde_json::from_str(
        store
            .get_task("task")
            .unwrap()
            .unwrap()
            .substrate_run_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(view["mason_anchor_repaired_through"]["sequence"], 1);
    assert_eq!(view["mason_initial_started_at"], 100);
    assert_eq!(view["latest_run_id"], "new-run");
    assert!(!pending(&store));
    drop(store);

    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    assert!(!pending(&store));
    assert!(store.inbox_mark_sending("inbox-late", 101).unwrap());
    assert!(pending(&store));
    store.prepare_mason_anchor_index().unwrap();
    let attempts = store.inbox_mason_anchor_attempts("task", 100, 1).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].send_id, "late");
    assert_eq!(attempts[0].session.as_deref(), Some("session"));
    assert_eq!(attempts[0].sequence, 2);
}

#[test]
fn sent_attempt_history_is_a_reader_even_when_writer_is_held() {
    let store = std::sync::Arc::new(store());
    seed(&store);
    let held = store.hold_writer_for_test("sent-attempt-history");
    let before = store.writer_access_call_count();
    assert!(store
        .inbox_worker_sent_attempts_since("task", 100)
        .unwrap()
        .is_empty());
    assert_eq!(store.writer_access_call_count(), before);
    drop(held);
}

#[test]
fn full_task_reads_parse_run_once_and_share_authoritative_overlays() {
    use crate::task_run_heartbeat::RUN_PARSES;
    let store = store();
    seed(&store);
    let mut legacy = json!({"retained":"x".repeat(600_000),"mason_report_retries":{"stale":{"failures":4}},
        "last_active_status_at":1,"last_control_event_at":2});
    for key in crate::task_run_observation::replaced_keys() {
        legacy[key] = json!("stale");
    }
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET substrate_run_json=?1,session_id='session' WHERE background_task_id='task'", [legacy.to_string()])?;
        c.execute("INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated) VALUES('task','{}',200)
            ON CONFLICT(background_task_id) DO UPDATE SET run_observation_json='{}',last_active_status_at=NULL,last_control_event_at=NULL,time_updated=200", [])?;
        Ok(())
    }).unwrap();
    for by_session in [false, true] {
        RUN_PARSES.with(|n| n.set(0));
        let task = if by_session {
            store.get_task_by_session("session")
        } else {
            store.get_task("task")
        }
        .unwrap()
        .unwrap();
        RUN_PARSES.with(|n| assert_eq!(n.get(), 1, "one parse per full read"));
        let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(run, json!({"retained":"x".repeat(600_000)}));
        assert_eq!(task.time_updated, 200);
    }
    RUN_PARSES.with(|n| n.set(0));
    let (_, run) = store.task_with_run_value("task").unwrap().unwrap();
    RUN_PARSES.with(|n| assert_eq!(n.get(), 1));
    assert_eq!(run.unwrap(), json!({"retained":"x".repeat(600_000)}));
    for raw in [None, Some("not JSON"), Some(" [1, 2] "), Some("null")] {
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'",
                    [raw],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store
                .get_task("task")
                .unwrap()
                .unwrap()
                .substrate_run_json
                .as_deref(),
            raw
        );
    }
}

#[test]
fn parsed_run_operation_merges_once_and_persists_the_same_fenced_state() {
    let store = store();
    seed(&store);
    let raw = json!({"active_run_id":"run","latest_run_id":"run", "plan":{"bulk":"x".repeat(600_000)},
        "last_control_event_at":150,"mason_report_retries":{"run":{"started_at":100,"last_attempt_at":150,
        "first_failure_at":null,"failures":0,"fallback_at":null,"nudged_at":null}}});
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), 150)
        .unwrap();
    let expected = store.get_task("task").unwrap().unwrap();
    crate::task_run_heartbeat::RUN_PARSES.with(|n| n.set(0));
    let (task, run) = store.task_with_run_value("task").unwrap().unwrap();
    crate::task_run_heartbeat::RUN_PARSES.with(|n| assert_eq!(n.get(), 1));
    assert_eq!(run.as_ref().unwrap(), &raw);
    assert_eq!(task.row_version, expected.row_version);
    assert_eq!(task.started_at, expected.started_at);
    assert_eq!(task.time_updated, expected.time_updated);
    // The separate value carries effective observations; no intermediate full
    // compatibility string was generated for the locked operation.
    let retained: Value =
        serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    assert!(retained.get("latest_run_id").is_none());
    let mut changed = run.unwrap();
    changed["control_tool_calls"] = json!(["call"]);
    changed["last_control_event_at"] = json!(200);
    store
        .set_task_run_value("task", changed.clone(), 200)
        .unwrap();
    let fresh = store.get_task("task").unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(fresh.substrate_run_json.as_deref().unwrap()).unwrap(),
        changed
    );
    assert_eq!(fresh.row_version, expected.row_version);
    assert_eq!(
        store
            .mason_report_retry("task", "run")
            .unwrap()
            .unwrap()
            .1
            .last_attempt_at,
        150
    );
}

#[test]
fn recovery_decision_rows_avoid_wide_reads_and_follow_invalidations() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let store = store();
    seed(&store);
    let raw = json!({"latest_run_id":"one","mason_run_anchors":{"one":100},
        "run_sends":{"two":{"request":{"prompt":"x".repeat(600_000),"structured_output":{"mode":"submit_tool"}}}}});
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), 100)
        .unwrap();
    assert_eq!(store.list_mason_report_recovery_tasks().unwrap().len(), 1);
    store
        .legacy_reads_for_measurement
        .store(true, std::sync::atomic::Ordering::Relaxed);
    store
        .with_conn_mut(|c| {
            c.flush_prepared_statement_cache();
            c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "manager_task",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    let result = store.list_mason_report_recovery_tasks();
    store
        .with_conn_mut(|c| {
            c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();
    let task = result.unwrap().remove(0);
    let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(run["latest_run_id"], "one");
    assert_eq!(run["mason_submit_tool"], false);
    assert!(task.substrate_run_json.unwrap().len() < 2_000);
    // Changing only the authoritative run must resolve the per-run submit-tool
    // fact without reparsing or invalidating the retained body.
    store.with_conn(|c| {
        c.execute("UPDATE manager_task_run_heartbeat SET run_observation_json=?1 WHERE background_task_id='task'", [json!({"latest_run_id":"two"}).to_string()])?;
        c.execute("UPDATE manager_task SET session_id='new-session',started_at=200,progress_json='{}' WHERE background_task_id='task'", [])?;
        Ok(())
    }).unwrap();
    let task = store.list_mason_report_recovery_tasks().unwrap().remove(0);
    assert_eq!(task.session_id.as_deref(), Some("new-session"));
    assert_eq!(task.started_at, Some(200));
    let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(run["latest_run_id"], "two");
    assert_eq!(run["mason_submit_tool"], true);
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'", [json!({"mason_run_anchors":{"new":200}}).to_string()])?;
        assert!(c.query_row("SELECT run_json IS NULL FROM manager_task_mason_recovery WHERE background_task_id='task'", [], |r| r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
    let task = store.list_mason_report_recovery_tasks().unwrap().remove(0);
    let run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(run["mason_run_anchors"], json!({"new":200}));
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM manager_task WHERE background_task_id='task'",
                [],
            )?;
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM manager_task_mason_recovery",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn recovery_metadata_ignores_heartbeat_and_unrelated_progress_writes() {
    let store = store();
    seed(&store);
    store.list_mason_report_recovery_tasks().unwrap();
    store.with_conn(|c| {
        c.execute_batch("CREATE TEMP TABLE recovery_updates(n INTEGER);
            CREATE TEMP TRIGGER count_recovery_updates AFTER UPDATE ON main.manager_task_mason_recovery
            BEGIN INSERT INTO recovery_updates VALUES(1); END;")?;
        Ok(())
    }).unwrap();
    assert!(store
        .persist_task_active_run("task", Some(&json!({"runId":"run","at":101})), 101)
        .unwrap());
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.unrelated',?1),task_state=task_state,session_id=session_id WHERE background_task_id='task'", ["large".repeat(100_000)])?;
        assert_eq!(c.query_row("SELECT count(*) FROM recovery_updates", [], |r| r.get::<_,i64>(0))?, 0);
        let progress: String = c.query_row("SELECT progress_json FROM manager_task_mason_recovery WHERE background_task_id='task'", [], |r| r.get(0))?;
        assert_eq!(serde_json::from_str::<Value>(&progress).unwrap(), json!({"brocaProviderRetry":null,"brocaInterruptResume":null}));
        let retry = json!({"attempts":2,"pending":null,"malformedSibling":{"kept":true}});
        c.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.brocaProviderRetry',json(?1)) WHERE background_task_id='task'", [retry.to_string()])?;
        assert_eq!(c.query_row("SELECT count(*) FROM recovery_updates", [], |r| r.get::<_,i64>(0))?, 1);
        let progress: String = c.query_row("SELECT progress_json FROM manager_task_mason_recovery WHERE background_task_id='task'", [], |r| r.get(0))?;
        assert_eq!(serde_json::from_str::<Value>(&progress).unwrap(), json!({"brocaProviderRetry":retry,"brocaInterruptResume":null}));
        c.execute("UPDATE manager_task SET task_state='completing' WHERE background_task_id='task'", [])?;
        assert_eq!(c.query_row("SELECT count(*) FROM manager_task_mason_recovery", [], |r| r.get::<_,i64>(0))?, 0);
        c.execute("UPDATE manager_task SET task_state='running' WHERE background_task_id='task'", [])?;
        assert!(c.query_row("SELECT run_json IS NULL FROM manager_task_mason_recovery WHERE background_task_id='task'", [], |r| r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
    assert_eq!(store.list_mason_report_recovery_tasks().unwrap().len(), 1);
}

#[test]
fn retry_compatibility_view_clears_captured_runs_and_never_resurrects_legacy_state() {
    let store = store();
    seed(&store);
    let mut raw = json!({"latest_run_id":"run-a","retained":"x".repeat(100_000),"mason_report_retries":{
        "run-a":{"started_at":100,"last_attempt_at":110,"failures":4,"fallback_at":120},
        "run-b":{"started_at":100,"last_attempt_at":115,"failures":1}
    }});
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), 120)
        .unwrap();
    let task = store.get_task("task").unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(task.substrate_run_json.as_deref().unwrap()).unwrap()
            ["mason_report_retries"]["run-a"]["failures"],
        4
    );
    let (_, mut retry) = store.mason_report_retry("task", "run-b").unwrap().unwrap();
    retry.failure_reason = Some("terminal_report_missing".into());
    assert!(store
        .set_mason_report_retry("task", "run-b", 100, &retry, 125)
        .unwrap());
    let changed = store.list_tasks_updated_since(125).unwrap();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].time_updated, 125);
    assert!(store.list_tasks_updated_since(126).unwrap().is_empty());
    // A contract reader writes the older JSON shape, which has no failure_reason.
    raw["mason_report_retries"]
        .as_object_mut()
        .unwrap()
        .remove("run-a");
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), 130)
        .unwrap();
    assert_eq!(
        store
            .mason_report_retry("task", "run-a")
            .unwrap()
            .unwrap()
            .1
            .failures,
        0
    );
    assert_eq!(
        store
            .mason_report_retry("task", "run-b")
            .unwrap()
            .unwrap()
            .1
            .failure_reason
            .as_deref(),
        Some("terminal_report_missing")
    );
    // Explicitly removed retry rows are not restored from retained legacy JSON.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task'",
                [raw.to_string()],
            )
            .map(|_| ())
        })
        .unwrap();
    store
        .with_conn(|c| {
            c.execute("DELETE FROM manager_task_mason_report_retry", [])
                .map(|_| ())
        })
        .unwrap();
    let task = store.get_task("task").unwrap().unwrap();
    assert!(
        serde_json::from_str::<Value>(task.substrate_run_json.as_deref().unwrap())
            .unwrap()
            .get("mason_report_retries")
            .is_none()
    );
}

#[test]
fn retry_updates_fence_revivals_and_reset_only_the_requested_run() {
    let store = store();
    seed(&store);
    let retry = MasonReportRetry {
        started_at: 100,
        last_attempt_at: 110,
        first_failure_at: Some(105),
        failures: 5,
        fallback_at: Some(110),
        nudged_at: Some(115),
        failure_reason: Some("unavailable".into()),
    };
    for run in ["run-a", "run-b"] {
        assert!(store
            .set_mason_report_retry("task", run, 100, &retry, 115)
            .unwrap());
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET started_at=200 WHERE background_task_id='task'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert!(!store
        .set_mason_report_retry("task", "run-a", 100, &retry, 210)
        .unwrap());
    let (start, reset) = store.mason_report_retry("task", "run-a").unwrap().unwrap();
    assert_eq!(start, 200);
    assert_eq!(
        reset,
        MasonReportRetry {
            started_at: 200,
            ..Default::default()
        }
    );
    assert!(store
        .set_mason_report_retry("task", "run-a", 200, &reset, 220)
        .unwrap());
    store
        .with_read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT failures FROM manager_task_mason_report_retry WHERE run_id='run-b'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                5
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn recovery_projection_omits_launch_and_admitting_request_payloads() {
    let store = store();
    seed(&store);
    let raw = json!({"active_run_id":"run","queued_send_ids":["send"],"mason_run_anchors":{"run":100},"mason_submit_tool":null,
        "mason_initial_run_id":"run","mason_initial_started_at":100,
        "run_sends":{"run":{"request":{"prompt":"x".repeat(500_000),"structured_output":{"mode":"submit_tool"}}}},
        "mason_submissions":{"older":{"run_id":"older","started_at":100,"snapshotted_at":120,"report":{"validation":"absent"}}}});
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), 120)
        .unwrap();
    let retry = MasonReportRetry {
        started_at: 100,
        last_attempt_at: 130,
        ..Default::default()
    };
    store
        .set_mason_report_retry("task", "run", 100, &retry, 130)
        .unwrap();
    let projected = store.list_mason_report_recovery_tasks().unwrap();
    assert_eq!(projected.len(), 1);
    assert!(projected[0].prompt.is_none());
    let view: Value =
        serde_json::from_str(projected[0].substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(view["mason_submit_tool"], true);
    assert_eq!(view["mason_run_anchors"], raw["mason_run_anchors"]);
    assert_eq!(view["mason_submissions"], raw["mason_submissions"]);
    assert_eq!(view["mason_report_retries"]["run"]["last_attempt_at"], 130);
    assert!(view.get("run_sends").is_none());
    assert!(view.to_string().len() < 2_000);
    {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        let path = store
            .with_read(|c| Ok(c.path().unwrap().to_owned()))
            .unwrap();
        let mut c =
            rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name: "manager_task",
                column_name:
                    "prompt"
                    | "routing_json"
                    | "initial_prompt_json"
                    | "model_json"
                    | "system_content",
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
        assert!(c.prepare("SELECT * FROM manager_task").is_err());
        let rows = c
            .prepare(&crate::mason_report_retry::recovery_sql(&c).unwrap())
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows, ["task"]);
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET recovery_state='terminal' WHERE background_task_id=?1",
                params!["task"],
            )
            .map(|_| ())
        })
        .unwrap();
    assert!(store.list_mason_report_recovery_tasks().unwrap().is_empty());
}

#[test]
fn retry_table_presence_is_cached_per_connection_including_absence() {
    use prefrontal_core::manager::ManagerTaskRecord;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    for present in [false, true] {
        let mut c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE manager_task(background_task_id TEXT PRIMARY KEY,substrate_run_json TEXT,time_updated INTEGER); INSERT INTO manager_task VALUES('task','{}',1);").unwrap();
        if present {
            c.execute_batch(&crate::baseline::objects_sql(&[
                "manager_task_mason_report_retry",
                "manager_task_mason_report_retry_updated_idx",
            ]))
            .unwrap();
        }
        let task = ManagerTaskRecord {
            background_task_id: "task".into(),
            substrate_run_json: Some(
                r#"{"mason_report_retries":{"run":{"started_at":1,"failures":2}}}"#.into(),
            ),
            ..Default::default()
        };
        let first = crate::mason_report_retry::hydrate(&c, task.clone()).unwrap();
        if !present {
            assert_eq!(first, task);
        }
        c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name: "sqlite_master" | "sqlite_schema",
                ..
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
        assert!(c
            .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r
                .get::<_, i64>(0))
            .is_err());
        assert_eq!(
            crate::mason_report_retry::updated_since_union(&c)
                .unwrap()
                .is_empty(),
            !present
        );
        assert_eq!(
            crate::mason_report_retry::hydrate(&c, task.clone()).unwrap(),
            first
        );
        assert_eq!(
            crate::mason_report_retry::hydrate_many(&c, vec![task]).unwrap(),
            vec![first]
        );
        c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .unwrap();
    }
}

#[test]
fn recovery_preparation_visits_only_the_live_task_set() {
    // Count scan steps so terminal history cannot inflate each recovery pass.
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE manager_task(background_task_id TEXT PRIMARY KEY, substrate TEXT,
            agent TEXT, task_state TEXT, recovery_state TEXT, started_at INTEGER,
            time_created INTEGER, session_id TEXT, progress_json TEXT,
            substrate_run_archive_sha256 TEXT, substrate_run_scan_json TEXT, substrate_run_json TEXT);
         CREATE TABLE manager_task_mason_recovery(background_task_id TEXT PRIMARY KEY,run_json TEXT);
         CREATE TABLE manager_task_run_structure(background_task_id TEXT PRIMARY KEY,revision BLOB);
         WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<1000)
         INSERT INTO manager_task(background_task_id,agent,task_state,recovery_state,time_created)
         SELECT 'finished-'||n,'mason','completed','live',n FROM history;
         INSERT INTO manager_task(background_task_id,agent,task_state,recovery_state,time_created)
         VALUES('running','mason','running','live',1001),
               ('starting','mason','starting','live',1002),
               ('cached','mason','running','live',1003),
               ('other-role','alfonso','running','live',1004),
               ('terminal-recovery','mason','running','terminal',1005);
         INSERT INTO manager_task_mason_recovery VALUES('cached','{}');",
    )
    .unwrap();
    let live_index_sql = crate::baseline::objects_sql(&["manager_task_live_set_idx"]);
    let live_index = live_index_sql.split_once(';').unwrap().0;
    c.execute_batch(live_index).unwrap();
    let mut statement = c
        .prepare(&crate::mason_report_retry::prepare_recovery_rows_sql())
        .unwrap();
    let mut ids = statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    ids.sort();
    assert_eq!(ids, ["running", "starting"]);
    let visited = statement.get_status(rusqlite::StatementStatus::FullscanStep);
    assert!(
        visited <= 4,
        "only the four live tasks may be scanned, visited {visited} rows"
    );
}
