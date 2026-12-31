use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;

mod orphan_retention;

pub(super) fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
    let store = open_migrated_for_tests(&dev_descriptor(
        "archive-test",
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(ensure_indexes).unwrap();
    store
}

pub(super) fn seed(store: &AlfonsoCoreStore, id: &str, finalized: bool) {
    store.with_conn(|c| {
        c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,owner_provider_id,task_state,status_snapshot,time_created,time_updated,finalized_at,substrate_run_json,routing_json,initial_prompt_json) VALUES (?1,'parent',?2,'owner','completed','completed',1,1,?3,?4,?5,?6)", params![id,format!("session-{id}"),finalized.then_some(2),
            r#"{"active_run_id":null,"latest_run_id":"run-1","report":{"body":"retained run body"}}"#,
            r#"{ "project_id":"project", "decisionID":"decision", "selectionDecisionID":"selection", "modelPin":"pin", "bulk":"retained routing body" }"#,
            " {\"parts\":[\"prompt bytes\"]} "])?;
        Ok(())
    }).unwrap();
}

fn seed_docs(store: &AlfonsoCoreStore, id: &str, status: &str) -> String {
    let raw=json!([
        {"path":".cortexkit/internal-docs/a.md","size":4,"content_base64":STANDARD.encode([0,255,13,10]),"future_inventory_field":"keep"},
        {"path":".cortexkit/scripts/a.sh","size":4,"content_base64":STANDARD.encode([0,255,13,10]),"executable":true},
        {"path":"ignored","size":999,"uncarried":true,"skipped":"inventory only"}
    ]).to_string();
    store.with_conn(|c| {
        c.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES (?1,'task','archive',?2,1,1)",params![id,status])?;
        c.execute("INSERT INTO delivery_snapshot(work_item_id,execution_generation,base_sha,head_sha,changed_paths_json,gate_entries_json,skip_reasons_json,file_fence_json,acceptance_criteria_text,policy_digest,built_at_ms,internal_docs_json) VALUES (?1,1,'base','head','[]','[]','[]','[]','','digest',1,?2)",params![id,raw])?;
        Ok(())
    }).unwrap();
    raw
}

fn drain(store: &AlfonsoCoreStore) -> BatchReport {
    // Multi-row fixture assertions exercise error isolation independently of
    // the smaller budget used by the serving mover.
    store
        .with_conn(|c| move_batch(c, 16, 16 * 1024 * 1024))
        .unwrap()
}

#[test]
fn serving_archive_batch_bounds_rows_and_bytes_and_skips_empty_writers() {
    let scratch = ScratchDir::new("archive-serving-budget");
    let store = store(&scratch);
    store.prepare_archive_payload_indexes().unwrap();
    for n in 0..6 {
        seed(&store, &format!("task-{n}"), true);
    }
    let batch = store.archive_payload_batch().unwrap();
    assert_eq!(
        batch.selected, 4,
        "one serving hold must publish at most four rows"
    );
    assert_eq!(batch.moved, 4);
    let batch = store.archive_payload_batch().unwrap();
    assert_eq!(batch.moved, 2);
    let writers = store.writer_access_call_count();
    assert_eq!(store.archive_payload_batch().unwrap().selected, 0);
    assert_eq!(store.writer_access_call_count(), writers);

    for n in 0..2 {
        let id = format!("oversized-{n}");
        seed(&store, &id, true);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET initial_prompt_json=?2 WHERE background_task_id=?1",
                    params![id, "x".repeat(1024 * 1024 + 1)],
                )
                .map(|_| ())
            })
            .unwrap();
    }
    let batch = store
        .with_read(|c| prepare_batch(c, BATCH_ROWS, BATCH_BYTES))
        .unwrap();
    assert_eq!(
        batch.report.selected, 1,
        "one oversized row must exhaust the byte budget"
    );
    let hashes = crate::task_run_observation::STRUCTURAL_HASHES.with(|count| count.get());
    assert_eq!(
        store.with_conn(|c| publish_batch(c, batch)).unwrap().moved,
        1
    );
    crate::task_run_observation::STRUCTURAL_HASHES.with(|count| {
        assert_eq!(
            count.get(),
            hashes,
            "publication must not hash payloads on the writer"
        )
    });
}

#[test]
fn idle_archive_selection_does_not_visit_finished_work_history() {
    let scratch = ScratchDir::new("archive-idle-selection");
    let store = store(&scratch);
    seed_docs(&store, "pending-open", "open");
    store
        .with_conn(|c| {
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
            INSERT INTO work_items(id,type,title,status,created_at,updated_at)
            SELECT 'finished-'||i,'task','old','done',1,1 FROM n;",
            )?;
            let mut stmt = c.prepare(DOC_CANDIDATES_SQL)?;
            assert!(stmt.query([BATCH_ROWS as i64])?.next()?.is_none());
            assert!(
                stmt.get_status(rusqlite::StatementStatus::VmStep) < 1000,
                "an idle archive pass must visit pending snapshots, not all finished work"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(drain(&store).selected, 0);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE work_items SET status='done' WHERE id='pending-open'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(drain(&store).moved, 1);
}

// Checks Unix owner-only mode bits on the database and its SQLite sidecars.
#[cfg(unix)]
#[test]
fn archive_files_are_owner_only_on_creation_and_reopen() {
    use std::os::unix::fs::PermissionsExt;

    let scratch = ScratchDir::new("archive-private-files");
    let store = store(&scratch);
    let paths =
        ["archive.db", "archive.db-wal", "archive.db-shm"].map(|name| scratch.path().join(name));
    let assert_private = || {
        for path in &paths {
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600,
                "archive file must be owner-only: {}",
                path.display()
            );
        }
    };
    assert_private();
    for writable in [true, false] {
        for path in &paths {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        store
            .with_read(|c| open_archive(c, writable).map(|_| ()))
            .unwrap();
        assert_private();
    }
}

#[test]
fn closed_payloads_move_deduplicate_and_rehydrate() {
    let scratch = ScratchDir::new("archive-roundtrip");
    let store = store(&scratch);
    seed(&store, "closed", true);
    seed(&store, "live", false);
    let before = store.get_task("closed").unwrap().unwrap();
    let docs = seed_docs(&store, "closed-work", "done");
    seed_docs(&store, "open-work", "open");
    seed_docs(&store, "discarded-work", "cancelled");
    let report = drain(&store);
    assert_eq!(report.moved, 3);
    assert_eq!(report.verified_blobs, 7);
    assert_eq!(store.get_task("closed").unwrap().unwrap(), before);
    assert_eq!(
        store
            .get_task_by_session("session-closed")
            .unwrap()
            .unwrap(),
        before
    );
    assert_eq!(
        store
            .list_tasks_by_parent("parent")
            .unwrap()
            .into_iter()
            .find(|t| t.background_task_id == "closed")
            .unwrap(),
        before
    );
    let snapshot = store
        .get_delivery_snapshot("closed-work", 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        parse(&snapshot.internal_docs_json).unwrap(),
        parse(&docs).unwrap()
    );
    store.with_read(|c| {
        let columns:(Option<String>,Option<String>,Option<String>,Option<String>)=c.query_row("SELECT substrate_run_json,routing_json,initial_prompt_json,substrate_run_archive_sha256 FROM manager_task WHERE background_task_id='closed'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        let slim=parse(columns.0.as_deref().unwrap())?;
        assert_eq!(slim,json!({"_core_archive_projection":1,"active_run_id":null,"latest_run_id":"run-1"}));
        assert_eq!((columns.1,columns.2),(None,None));
        assert!(columns.3.is_some());
        assert_eq!(c.query_row("SELECT internal_docs_json FROM delivery_snapshot WHERE work_item_id='closed-work'",[],|r|r.get::<_,String>(0))?,"[]");
        let archive=open_archive(c,false)?;
        assert_eq!(archive.query_row("SELECT COUNT(*) FROM blob",[],|r|crate::sql_int::get::<usize>(r, 0))?,4);
        assert_eq!(archive.query_row("SELECT bytes FROM blob WHERE sha256=?1",[digest(&[0,255,13,10])],|r|r.get::<_,Vec<u8>>(0))?,vec![0,255,13,10]);
        Ok(())
    }).unwrap();
    assert_eq!(drain(&store).selected, 0);
    drop(store);
    let reopened = self::store(&scratch);
    assert_eq!(reopened.get_task("closed").unwrap().unwrap(), before);
    assert_eq!(
        parse(
            &reopened
                .get_delivery_snapshot("closed-work", 1)
                .unwrap()
                .unwrap()
                .internal_docs_json
        )
        .unwrap(),
        parse(&docs).unwrap()
    );
}

#[test]
fn settle_archived_internal_docs_are_read_without_holding_writer() {
    let scratch = ScratchDir::new("settle-archive-writer");
    let store = std::sync::Arc::new(store(&scratch));
    let docs = seed_docs(&store, "settle-archive-docs", "done");
    assert_eq!(drain(&store).moved, 1);
    store.with_read(|conn| {
        assert!(conn.query_row("SELECT internal_docs_archive_json IS NOT NULL FROM delivery_snapshot WHERE work_item_id='settle-archive-docs'", [], |row| row.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
    let calls = std::rc::Rc::new(std::cell::Cell::new(0));
    let observed = calls.clone();
    let probe = store.clone();
    ARCHIVE_READ_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            assert!(!probe.writer_is_held_for_test());
            observed.set(observed.get() + 1);
        }))
    });
    let snapshot = store
        .get_delivery_snapshot("settle-archive-docs", 1)
        .unwrap()
        .unwrap();
    ARCHIVE_READ_HOOK.with(|hook| hook.borrow_mut().take());
    assert_eq!(calls.get(), 1);
    assert_eq!(
        parse(&snapshot.internal_docs_json).unwrap(),
        parse(&docs).unwrap()
    );
}

#[test]
fn enabled_mover_requires_index_preparation_before_selecting_rows() {
    let scratch = ScratchDir::new("archive-unprepared");
    let store = store(&scratch);
    seed(&store, "closed", true);
    assert!(MOVEMENT_ENABLED);
    BLOB_READS.with(|n| n.set(0));
    assert!(store.archive_payload_batch().is_err());
    assert_eq!(BLOB_READS.with(|n| n.get()), 0);
    store.with_read(|c| {
        assert!(c.query_row("SELECT substrate_run_json IS NOT NULL FROM manager_task WHERE background_task_id='closed'",[],|r|r.get::<_,bool>(0))?);
        assert_eq!(open_archive(c,false)?.query_row("SELECT COUNT(*) FROM blob",[],|r|crate::sql_int::get::<usize>(r, 0))?,0);
        Ok(())
    }).unwrap();
    store.prepare_archive_payload_indexes().unwrap();
    assert_eq!(store.archive_payload_batch().unwrap().moved, 1);
}

#[test]
fn unpublished_archive_failures_do_not_block_boot_or_breaker_reads() {
    for state in ["missing", "empty", "corrupt", "directory"] {
        let scratch = ScratchDir::new("archive-unpublished-boot");
        let descriptor = dev_descriptor(
            "archive-boot",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = open_migrated_for_tests(&descriptor).unwrap();
        seed(&store, "inline", false);
        let expected = store.get_task("inline").unwrap().unwrap();
        drop(store);
        for name in ["archive.db", "archive.db-wal", "archive.db-shm"] {
            let path = scratch.path().join(name);
            if path.exists() {
                std::fs::remove_file(path).unwrap();
            }
        }
        let path = scratch.path().join("archive.db");
        match state {
            "empty" => std::fs::write(&path, []).unwrap(),
            "corrupt" => std::fs::write(&path, b"not a sqlite database").unwrap(),
            "directory" => std::fs::create_dir(&path).unwrap(),
            _ => {}
        }
        let readonly = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
        assert!(readonly._archive_keeper.is_none(), "{state}");
        assert_eq!(readonly.get_task("inline").unwrap().unwrap(), expected);
        drop(readonly);
        let reopened = open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(reopened.get_task("inline").unwrap().unwrap(), expected);
        if matches!(state, "corrupt" | "directory") {
            assert!(reopened._archive_keeper.is_none());
        }
    }
}

#[test]
fn a_newer_archive_cannot_be_opened_for_writes_even_without_live_references() {
    let scratch = ScratchDir::new("archive-newer-format");
    drop(store(&scratch));
    let path = scratch.path().join("archive.db");
    let version = ARCHIVE_FORMAT_VERSION + 1;
    let archive = Connection::open(&path).unwrap();
    archive
        .pragma_update(None, "user_version", version)
        .unwrap();
    drop(archive);

    let descriptor = dev_descriptor(
        "archive-test",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let error = open_migrated_for_tests(&descriptor)
        .err()
        .expect("writable open accepted a newer archive");
    assert!(error.to_string().contains("store_ahead:"), "{error}");
    let archive = Connection::open(path).unwrap();
    assert_eq!(
        archive
            .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
            .unwrap(),
        version
    );
}

#[test]
fn published_archive_failure_is_deferred_to_payload_reads_in_breaker_mode() {
    let scratch = ScratchDir::new("archive-published-breaker");
    let store = store(&scratch);
    seed(&store, "archived", true);
    drain(&store);
    drop(store);
    for name in ["archive.db", "archive.db-wal", "archive.db-shm"] {
        let path = scratch.path().join(name);
        if path.exists() {
            std::fs::remove_file(path).unwrap();
        }
    }
    let descriptor = dev_descriptor(
        "archive-breaker",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let readonly = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
    let error = readonly.get_task("archived").unwrap_err().to_string();
    assert!(
        error.contains("archive_open_failed") && error.contains("task=archived"),
        "{error}"
    );
    assert_eq!(
        readonly
            .live_task_projections_by_parent("parent")
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn pre_archive_breaker_lists_return_101_inline_tasks() {
    let scratch = ScratchDir::new("archive-pre489-list");
    let store = store(&scratch);
    for n in 0..101 {
        seed(&store, &format!("task-{n:03}"), false);
    }
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET agent='mason',substrate='broca',task_state='running',recovery_state='live',started_at=1,substrate_run_json=json_set(substrate_run_json,'$.mason_report_retries',json('{\"run\":{\"started_at\":1,\"failures\":2}}')) WHERE background_task_id='task-000'", [])?;
        let triggers = c.prepare("SELECT name FROM sqlite_schema WHERE type='trigger' AND (name LIKE '%archive%' OR name='worker_prompt_deleted_with_instructions')")?.query_map([], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        for trigger in triggers { c.execute_batch(&format!("DROP TRIGGER {trigger}"))?; }
        c.execute_batch("DROP TRIGGER work_score_insert; DROP TRIGGER work_score_update; DROP TRIGGER work_score_delete;
            DROP VIEW work_score_source;
            DROP TRIGGER manager_task_run_structure_invalidate; DROP TRIGGER manager_task_run_structure_insert; DROP TABLE manager_task_run_structure;
            DROP TRIGGER manager_task_mason_recovery_insert; DROP TRIGGER manager_task_mason_recovery_metadata;
            DROP TRIGGER manager_task_mason_recovery_invalidate; DROP TABLE manager_task_mason_recovery;
            DROP TABLE manager_task_mason_recovery_state;
             DROP INDEX manager_task_archive_quiet_pending; DROP INDEX manager_task_archive_present; DROP INDEX delivery_snapshot_archive_pending; DROP INDEX delivery_snapshot_archive_present;
            ALTER TABLE manager_task DROP COLUMN substrate_run_archive_sha256;
            ALTER TABLE manager_task DROP COLUMN routing_archive_sha256;
            ALTER TABLE manager_task DROP COLUMN initial_prompt_archive_sha256;
            ALTER TABLE manager_task DROP COLUMN substrate_run_scan_json;
            ALTER TABLE manager_task DROP COLUMN routing_scan_json;
            ALTER TABLE delivery_snapshot DROP COLUMN internal_docs_archive_json;
            DROP TABLE payload_archive_state; DROP TABLE payload_archive_quarantine;
            DROP TABLE manager_task_mason_report_retry;")?;
        Ok(())
    }).unwrap();
    drop(store);
    let descriptor = dev_descriptor(
        "archive-pre489",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let readonly = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
    let recovery = readonly.list_mason_report_recovery_tasks().unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(
        parse(recovery[0].substrate_run_json.as_deref().unwrap()).unwrap()["mason_report_retries"]
            ["run"]["failures"],
        2
    );
    let legacy = readonly.get_task("task-000").unwrap().unwrap();
    assert_eq!(
        parse(legacy.substrate_run_json.as_deref().unwrap()).unwrap()["mason_report_retries"]
            ["run"]["failures"],
        2
    );
    for tasks in [
        readonly.list_tasks_by_owner("owner").unwrap(),
        readonly.list_tasks_updated_since(0).unwrap(),
    ] {
        assert_eq!(tasks.len(), 101);
        assert!(tasks.iter().all(|task| task
            .substrate_run_json
            .as_deref()
            .unwrap()
            .contains("retained run body")));
    }
}

#[test]
fn malformed_docs_and_abort_trigger_quarantine_only_the_failing_candidates() {
    let scratch = ScratchDir::new("archive-quarantine");
    let store = store(&scratch);
    seed(&store, "a-poison", true);
    seed(&store, "b-good", true);
    for (id, raw) in [("a-doc", "{}"), ("b-doc", r#"[{"content_base64":"!"}]"#)] {
        seed_docs(&store, id, "done");
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE delivery_snapshot SET internal_docs_json=?2 WHERE work_item_id=?1",
                    params![id, raw],
                )?;
                Ok(())
            })
            .unwrap();
    }
    seed_docs(&store, "c-good-doc", "done");
    store.with_conn(|c| c.execute_batch("CREATE TRIGGER fail_one BEFORE UPDATE ON manager_task WHEN NEW.background_task_id='a-poison' BEGIN SELECT RAISE(ABORT,'poison trigger'); END;")).unwrap();
    let report = drain(&store);
    assert_eq!(
        (report.selected, report.moved, report.quarantined),
        (5, 2, 3)
    );
    assert_eq!(drain(&store).selected, 0);
    store.with_read(|c| {
        assert_eq!(c.query_row("SELECT count(*) FROM payload_archive_quarantine WHERE reason!=''",[],|r|crate::sql_int::get::<usize>(r, 0))?,3);
        assert!(c.query_row("SELECT substrate_run_archive_sha256 IS NULL FROM manager_task WHERE background_task_id='a-poison'",[],|r|r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
    assert!(store
        .get_task("b-good")
        .unwrap()
        .unwrap()
        .substrate_run_json
        .unwrap()
        .contains("retained run body"));
}

#[test]
fn publication_between_materialization_and_removal_cannot_resurrect_run() {
    let scratch = ScratchDir::new("archive-removal-race");
    let store = store(&scratch);
    seed(&store, "closed", true);
    drain(&store);
    store
        .with_conn(|c| materialize_run_tx(c, "closed"))
        .unwrap();
    assert_eq!(drain(&store).moved, 1);
    store
        .set_task_run_observation("closed", None, None, 10)
        .unwrap();
    assert_eq!(
        store
            .get_task("closed")
            .unwrap()
            .unwrap()
            .substrate_run_json,
        None
    );
    store.with_read(|c| {
        assert!(c.query_row("SELECT substrate_run_json IS NULL AND substrate_run_archive_sha256 IS NULL AND substrate_run_scan_json IS NULL FROM manager_task WHERE background_task_id='closed'",[],|r|r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
}

#[test]
fn scan_projection_writeback_is_refused_without_losing_archive_body() {
    let scratch = ScratchDir::new("archive-projection-write");
    let store = store(&scratch);
    seed(&store, "closed", true);
    let before = store.get_task("closed").unwrap().unwrap();
    drain(&store);
    let projection = store
        .live_task_projections_by_parent("parent")
        .unwrap()
        .remove(0)
        .substrate_run_json
        .unwrap();
    assert_eq!(parse(&projection).unwrap()["_core_archive_projection"], 1);
    assert!(store
        .set_task_substrate_run_json("closed", Some(&projection), 10)
        .is_err());
    assert!(store
        .with_conn(|c| c
            .execute(
                "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='closed'",
                [&projection]
            )
            .map(|_| ()))
        .is_err());
    assert_eq!(store.get_task("closed").unwrap().unwrap(), before);
}

#[test]
fn rearchiving_routing_keeps_the_existing_run_reference() {
    let scratch = ScratchDir::new("archive-routing-replacement");
    let store = store(&scratch);
    seed(&store, "closed", true);
    let run = store
        .get_task("closed")
        .unwrap()
        .unwrap()
        .substrate_run_json;
    drain(&store);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET routing_json=?1 WHERE background_task_id='closed'",
                [r#"{"decisionID":"replacement","availableModels":["model"]}"#],
            )?;
            Ok(())
        })
        .unwrap();
    let report = drain(&store);
    assert_eq!((report.moved, report.quarantined), (1, 0));
    let after = store.get_task("closed").unwrap().unwrap();
    assert_eq!(after.substrate_run_json, run);
    assert!(after.routing_json.unwrap().contains("availableModels"));
}

#[test]
fn archived_recovery_scan_preserves_selection_and_narrow_retry_state_without_blob_reads() {
    use crate::mason_report_retry::MasonReportRetry;
    let scratch = ScratchDir::new("archive-report-recovery");
    let store = store(&scratch);
    seed(&store, "closed", true);
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET agent='mason',substrate='broca',task_state='running',recovery_state='live',started_at=100 WHERE background_task_id='closed'", [])?;
        Ok(())
    }).unwrap();
    let raw = json!({"active_run_id":null,"latest_run_id":"run","queued_send_ids":["queued"],
        "mason_initial_run_id":"run","mason_initial_started_at":100,"mason_run_anchors":{"run":100},
        "abort_initiated":false,"mason_submissions":{"older":{"started_at":90}},"mason_submit_tool":null,
        "run_sends":{"run":{"request":{"prompt":"bulk".repeat(100_000),"structured_output":{"mode":"submit_tool"}}}}});
    store
        .set_task_substrate_run_json("closed", Some(&raw.to_string()), 100)
        .unwrap();
    let mut retry = MasonReportRetry {
        started_at: 100,
        last_attempt_at: 110,
        first_failure_at: Some(110),
        failures: 2,
        failure_reason: Some("unreadable".into()),
        ..Default::default()
    };
    for run in ["run", "older"] {
        assert!(store
            .set_mason_report_retry("closed", run, 100, &retry, 110)
            .unwrap());
    }
    let before = store.list_mason_report_recovery_tasks().unwrap().remove(0);
    assert_eq!(drain(&store).moved, 1);
    BLOB_READS.with(|n| n.set(0));
    ARCHIVE_OPENS.with(|n| n.set(0));
    let after = store.list_mason_report_recovery_tasks().unwrap().remove(0);
    assert_eq!(after, before);
    let view = parse(after.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(view["_core_archive_projection"], 1);
    assert_eq!(view["mason_submit_tool"], true);
    assert_eq!(view["mason_initial_started_at"], 100);
    assert_eq!(view["mason_submissions"], raw["mason_submissions"]);
    assert!(view.get("run_sends").is_none());
    assert!(view.to_string().len() < 2_000);
    retry.failures = 3;
    assert!(store
        .set_mason_report_retry("closed", "run", 100, &retry, 120)
        .unwrap());
    let recent = store.live_task_projections_updated_since(115).unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(
        parse(recent[0].substrate_run_json.as_deref().unwrap()).unwrap()["mason_report_retries"]
            ["run"]["failures"],
        3
    );
    assert!(store
        .set_task_run_observation("closed", after.substrate_run_json.as_deref(), None, 130)
        .is_err());
    assert_eq!(
        store
            .mason_report_retry("closed", "run")
            .unwrap()
            .unwrap()
            .1,
        retry
    );
    assert_eq!(
        store
            .mason_report_retry("closed", "older")
            .unwrap()
            .unwrap()
            .1
            .failures,
        2
    );
    store.with_read(|c| {
        assert_eq!(c.query_row("SELECT count(*) FROM manager_task_mason_report_retry WHERE background_task_id='closed'",[],|r|crate::sql_int::get::<usize>(r, 0))?,2);
        assert!(c.query_row("SELECT substrate_run_archive_sha256 IS NOT NULL FROM manager_task WHERE background_task_id='closed'",[],|r|r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
    assert_eq!(BLOB_READS.with(|n| n.get()), 0);
    assert_eq!(ARCHIVE_OPENS.with(|n| n.get()), 0);
}

#[test]
fn interrupted_index_build_is_not_ready_and_retries_after_reopen() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let scratch = ScratchDir::new("archive-index-retry");
    let descriptor = dev_descriptor(
        "archive-index-retry",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    seed(&store, "closed", true);
    let before = store.get_task("closed").unwrap().unwrap();
    store.with_conn_mut(|c| {
        c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::CreateIndex { index_name: "delivery_snapshot_archive_pending", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }))?;
        let result = prepare_indexes(c);
        c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
        assert!(result.is_err());
        assert_eq!(c.query_row("SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='manager_task_archive_quiet_pending'", [], |r| crate::sql_int::get::<usize>(r, 0))?, 0);
        Ok(())
    }).unwrap();
    assert!(!store.archive_payload_indexes_ready().unwrap());
    assert_eq!(store.get_task("closed").unwrap().unwrap(), before);
    drop(store);

    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert!(!store.archive_payload_indexes_ready().unwrap());
    store.prepare_archive_payload_indexes().unwrap();
    store.prepare_archive_payload_indexes().unwrap();
    assert!(store.archive_payload_indexes_ready().unwrap());
    store
        .with_conn(|c| c.execute_batch("DROP INDEX manager_task_archive_present"))
        .unwrap();
    assert!(!store.archive_payload_indexes_ready().unwrap());
    store.prepare_archive_payload_indexes().unwrap();
    assert_eq!(store.archive_payload_batch().unwrap().moved, 1);
    assert_eq!(store.get_task("closed").unwrap().unwrap(), before);
}

#[test]
#[cfg(feature = "test-support")]
fn idle_archive_mover_only_reads_candidates_after_preparation() {
    let scratch = ScratchDir::new("archive-idle-mover");
    let store = Arc::new(store(&scratch));
    let mover = PayloadArchiveMover::new(Arc::clone(&store));
    let waiting = mover.run().unwrap();
    assert!(waiting.maintenance_pending);
    assert!(
        !store.archive_payload_indexes_ready().unwrap(),
        "the mover must leave preparation to the startup builder"
    );
    store.prepare_archive_payload_indexes().unwrap();
    while mover.run().unwrap().maintenance_pending {}
    let reads = store.connection_access_call_count();
    // The mover's one-second cadence, for one minute after preparation.
    for _ in 0..60 {
        assert_eq!(mover.run().unwrap().selected, 0);
    }
    assert_eq!(store.connection_access_call_count() - reads, 60);
}

#[test]
fn archive_connections_enable_fullfsync_and_index_preparation_is_explicit() {
    let scratch = ScratchDir::new("archive-durability");
    let descriptor = dev_descriptor(
        "archive-durability",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert!(!store.archive_payload_indexes_ready().unwrap());
    store.with_conn(|c| c.execute_batch("CREATE TRIGGER fail_index_receipt BEFORE UPDATE ON payload_archive_state BEGIN SELECT RAISE(ABORT,'receipt failure'); END;")).unwrap();
    assert!(store.prepare_archive_payload_indexes().is_err());
    assert!(!store.archive_payload_indexes_ready().unwrap());
    store.with_conn(|c| {
        assert_eq!(c.query_row("SELECT count(*) FROM sqlite_schema WHERE type='index' AND name IN ('manager_task_archive_quiet_pending','delivery_snapshot_archive_pending','manager_task_archive_present','delivery_snapshot_archive_present')",[],|r|crate::sql_int::get::<usize>(r, 0))?,4);
        c.execute_batch("DROP TRIGGER fail_index_receipt;")
    }).unwrap();
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert!(!store.archive_payload_indexes_ready().unwrap());
    store.prepare_archive_payload_indexes().unwrap();
    assert!(store.archive_payload_indexes_ready().unwrap());
    store
        .with_read(|c| {
            assert!(c.query_row("SELECT indexes_prepared_at_ms>0 AND index_preparation_duration_ms>=index_preparation_writer_hold_ms AND index_preparation_writer_hold_ms>=0 FROM payload_archive_state WHERE singleton=1", [], |r| r.get::<_,bool>(0))?);
            let archive = open_archive(c, true)?;
            for pragma in ["fullfsync", "checkpoint_fullfsync", "secure_delete"] {
                assert!(archive.pragma_query_value(None, pragma, |r| r.get::<_, bool>(0))?);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn bulk_hydration_reuses_original_rows_and_one_archive_connection() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let scratch = ScratchDir::new("archive-bulk-reads");
    let store = store(&scratch);
    seed(&store, "a", true);
    seed(&store, "b", true);
    for archived in [false, true] {
        if archived {
            drain(&store);
        }
        let mut c = Connection::open_with_flags(
            scratch.path().join("store.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let tasks = c
            .prepare("SELECT * FROM manager_task ORDER BY background_task_id")
            .unwrap()
            .query_map([], TaskPayload::from_row)
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name: "manager_task",
                ..
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
        ARCHIVE_OPENS.with(|n| n.set(0));
        BLOB_READS.with(|n| n.set(0));
        let tasks = hydrate_many(&c, tasks).unwrap();
        assert_eq!(tasks.len(), 2);
        assert!(tasks.iter().all(|task| task
            .substrate_run_json
            .as_deref()
            .unwrap()
            .contains("retained run body")));
        assert_eq!(ARCHIVE_OPENS.with(|n| n.get()), usize::from(archived));
        assert_eq!(BLOB_READS.with(|n| n.get()), if archived { 6 } else { 0 });
    }
}

#[test]
fn bounded_batches_commit_archive_before_live_and_survive_failed_publication() {
    let scratch = ScratchDir::new("archive-bounds");
    let store = store(&scratch);
    seed(&store, "a", true);
    seed(&store, "b", true);
    store.with_conn(|c| {
        let batch=prepare_batch(c,1,1)?;
        assert_eq!(batch.report.selected,1);
        assert!(batch.report.selected_bytes>1);
        assert_eq!(batch.report.verified_blobs,3);
        assert!(c.query_row("SELECT substrate_run_json IS NOT NULL FROM manager_task WHERE background_task_id='a'",[],|r|r.get::<_,bool>(0))?);
        assert_eq!(open_archive(c,false)?.query_row("SELECT COUNT(*) FROM blob",[],|r|crate::sql_int::get::<usize>(r, 0))?,3);
        c.execute_batch("CREATE TRIGGER fail_publication BEFORE UPDATE ON manager_task BEGIN SELECT RAISE(ABORT,'injected publication failure'); END;")?;
        let failed=publish_batch(c,batch)?;
        assert_eq!((failed.moved,failed.quarantined),(0,1));
        assert!(c.query_row("SELECT reason FROM payload_archive_quarantine WHERE owner='a'",[],|r|r.get::<_,String>(0))?.contains("injected publication failure"));
        c.execute_batch("DROP TRIGGER fail_publication;")?;
        c.execute("DELETE FROM payload_archive_quarantine WHERE owner='a'",[])?;
        let report=move_batch(c,1,1)?;
        assert_eq!((report.selected,report.moved),(1,1));
        assert_eq!(open_archive(c,false)?.query_row("SELECT COUNT(*) FROM blob",[],|r|crate::sql_int::get::<usize>(r, 0))?,3);
        assert!(c.query_row("SELECT substrate_run_json IS NOT NULL FROM manager_task WHERE background_task_id='b'",[],|r|r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
}

macro_rules! full_read_test {
    ($name:ident, $read:expr) => {
        #[test]
        fn $name() {
            let scratch = ScratchDir::new(stringify!($name));
            let store = store(&scratch);
            seed(&store, "closed", true);
            let before = store.get_task("closed").unwrap().unwrap();
            drain(&store);
            let after = ($read)(&store);
            assert_eq!(after.substrate_run_json, before.substrate_run_json);
            assert_eq!(after.routing_json, before.routing_json);
            assert_eq!(after.initial_prompt_json, before.initial_prompt_json);
            assert!(after
                .substrate_run_json
                .unwrap()
                .contains("retained run body"));
        }
    };
}

full_read_test!(task_getter_never_returns_slim, |s: &AlfonsoCoreStore| s
    .get_task("closed")
    .unwrap()
    .unwrap());
full_read_test!(session_getter_never_returns_slim, |s: &AlfonsoCoreStore| s
    .get_task_by_session("session-closed")
    .unwrap()
    .unwrap());
full_read_test!(parent_list_never_returns_slim, |s: &AlfonsoCoreStore| s
    .list_tasks_by_parent("parent")
    .unwrap()
    .remove(0));
full_read_test!(parent_page_never_returns_slim, |s: &AlfonsoCoreStore| s
    .list_tasks_by_parent_page(
        "parent",
        prefrontal_core::manager::ManagerTaskPageQuery {
            status: prefrontal_core::manager::ManagerTaskListStatus::All,
            order: prefrontal_core::manager::ManagerTaskListOrder::Oldest,
            limit: 1,
            offset: 0
        }
    )
    .unwrap()
    .tasks
    .remove(0));
full_read_test!(id_list_never_returns_slim, |s: &AlfonsoCoreStore| s
    .list_tasks_by_ids(&["closed".into()])
    .unwrap()
    .remove(0));
full_read_test!(session_list_never_returns_slim, |s: &AlfonsoCoreStore| s
    .list_tasks_by_session_ids(&["session-closed".into()])
    .unwrap()
    .remove(0));
full_read_test!(owner_list_never_returns_slim, |s: &AlfonsoCoreStore| s
    .list_tasks_by_owner("owner")
    .unwrap()
    .remove(0));
full_read_test!(updated_list_never_returns_slim, |s: &AlfonsoCoreStore| s
    .list_tasks_updated_since(0)
    .unwrap()
    .remove(0));
full_read_test!(
    conn_aware_decoder_never_returns_slim,
    |s: &AlfonsoCoreStore| s
        .with_read(|c| c.query_row(
            "SELECT * FROM manager_task WHERE background_task_id='closed'",
            [],
            |row| crate::manager::row_to_task(c, row)
        ))
        .unwrap()
);
full_read_test!(
    transaction_getter_never_returns_slim,
    |s: &AlfonsoCoreStore| s
        .with_conn(|c| crate::manager::task_record_tx(c, "closed"))
        .unwrap()
        .unwrap()
);

#[test]
fn live_scan_projections_and_routing_restore_do_not_read_archive() {
    let scratch = ScratchDir::new("archive-scan-reads");
    let store = store(&scratch);
    seed(&store, "closed", true);
    drain(&store);
    BLOB_READS.with(|n| n.set(0));
    let ids = store.task_routing_decisions().unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(ids[0].decision_id.as_deref(), Some("decision"));
    assert_eq!(ids[0].selection_decision_id.as_deref(), Some("selection"));
    for rows in [
        store.live_task_projections_by_parent("parent").unwrap(),
        store
            .live_task_projections_by_ids(&["closed".into()])
            .unwrap(),
        store
            .live_task_projections_by_sessions(&["session-closed".into()])
            .unwrap(),
        store.live_task_projections_updated_since(0).unwrap(),
    ] {
        assert_eq!(rows.len(), 1);
        let run = parse(rows[0].substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(run["latest_run_id"], "run-1");
        assert!(run.get("report").is_none());
    }
    assert_eq!(BLOB_READS.with(|n| n.get()), 0);
}

#[test]
fn missing_and_corrupt_archive_entries_are_named_not_empty() {
    let scratch = ScratchDir::new("archive-missing");
    let store = store(&scratch);
    seed(&store, "closed", true);
    seed_docs(&store, "work", "done");
    drain(&store);
    store
        .with_conn(|c| {
            let archive = open_archive(c, true)?;
            archive.execute(
                "DELETE FROM blob WHERE sha256=?1",
                [digest(&[0, 255, 13, 10])],
            )?;
            Ok(())
        })
        .unwrap();
    let error = store
        .get_delivery_snapshot("work", 1)
        .unwrap_err()
        .to_string();
    assert!(error.contains("archive_blob_missing"), "{error}");
    assert!(error.contains("snapshot=work"), "{error}");
    store.with_conn(|c| {
        let hash:String=c.query_row("SELECT substrate_run_archive_sha256 FROM manager_task WHERE background_task_id='closed'",[],|r|r.get(0))?;
        open_archive(c,true)?.execute("UPDATE blob SET bytes=x'00' WHERE sha256=?1",[hash])?;
        let errors=check_sample(c,8)?;
        assert!(errors.iter().any(|e|e.contains("archive_blob_missing")));
        assert!(errors.iter().any(|e|e.contains("archive_blob_hash_mismatch")));
        Ok(())
    }).unwrap();
    let error = store.get_task("closed").unwrap_err().to_string();
    assert!(error.contains("archive_blob_hash_mismatch"), "{error}");
    assert!(
        error.contains("task=closed field=substrate_run_json"),
        "{error}"
    );
    assert_eq!(store.task_routing_decisions().unwrap().len(), 1);
}

#[test]
fn verification_failure_leaves_live_bytes_and_stale_candidates_cannot_clobber() {
    let scratch = ScratchDir::new("archive-verification");
    let store = store(&scratch);
    seed(&store, "closed", true);
    store.with_conn(|c| {
        let raw:String=c.query_row("SELECT substrate_run_json FROM manager_task",[],|r|r.get(0))?;
        open_archive(c,true)?.execute("INSERT INTO blob(sha256,bytes) VALUES (?1,x'00')",[digest(raw.as_bytes())])?;
        assert!(move_batch(c,16,BATCH_BYTES).unwrap_err().to_string().contains("archive_blob_hash_mismatch"));
        assert_eq!(c.query_row("SELECT substrate_run_json FROM manager_task",[],|r|r.get::<_,String>(0))?,raw);
        open_archive(c,true)?.execute("DELETE FROM blob",[])?;
        let batch=prepare_batch(c,16,BATCH_BYTES)?;
        c.execute("UPDATE manager_task SET substrate_run_json='new payload' WHERE background_task_id='closed'",[])?;
        assert_eq!(publish_batch(c,batch)?.moved,0);
        assert_eq!(c.query_row("SELECT substrate_run_json FROM manager_task",[],|r|r.get::<_,String>(0))?,"new payload");
        Ok(())
    }).unwrap();
}

#[test]
fn archived_observation_materializes_full_run_and_clears_reference() {
    let scratch = ScratchDir::new("archive-observation");
    let store = store(&scratch);
    seed(&store, "closed", true);
    let before = store
        .get_task("closed")
        .unwrap()
        .unwrap()
        .substrate_run_json
        .unwrap();
    drain(&store);
    let mut replacement = parse(&before).unwrap();
    replacement["report"]["body"] = json!("structurally updated run body");
    let replacement = replacement.to_string();
    store
        .set_task_substrate_run_json("closed", Some(&replacement), 10)
        .unwrap();
    store
        .with_read(|c| {
            let (raw, reference): (String, Option<String>) = c.query_row(
                "SELECT substrate_run_json,substrate_run_archive_sha256 FROM manager_task",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(
                parse(&raw)?,
                json!({"report":{"body":"structurally updated run body"}})
            );
            assert_eq!(reference, None);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .get_task("closed")
            .unwrap()
            .unwrap()
            .substrate_run_json
            .as_deref(),
        Some(replacement.as_str())
    );
    drain(&store);
    store
        .set_task_substrate_run_json("closed", None, 20)
        .unwrap();
    assert_eq!(
        store
            .get_task("closed")
            .unwrap()
            .unwrap()
            .substrate_run_json,
        None
    );
}

#[test]
fn oversized_legacy_lists_refuse_before_any_archive_read() {
    let scratch = ScratchDir::new("archive-list-bound");
    let store = store(&scratch);
    for n in 0..101 {
        seed(&store, &format!("task-{n:03}"), true);
    }
    drain(&store);
    assert_eq!(store.list_tasks_by_owner("owner").unwrap().len(), 101);
    assert_eq!(store.list_tasks_updated_since(0).unwrap().len(), 101);
    while drain(&store).selected > 0 {}
    BLOB_READS.with(|n| n.set(0));
    assert!(store
        .list_tasks_by_owner("owner")
        .unwrap_err()
        .to_string()
        .contains("archive_list_page_required"));
    assert!(store
        .list_tasks_updated_since(0)
        .unwrap_err()
        .to_string()
        .contains("archive_list_page_required"));
    assert_eq!(BLOB_READS.with(|n| n.get()), 0);
    assert_eq!(
        store.live_task_projections_updated_since(0).unwrap().len(),
        101
    );
}

#[test]
fn heartbeat_slim_shape_and_execution_history_remain_live_without_blob_reads() {
    let scratch = ScratchDir::new("archive-heartbeat-shape");
    let store = store(&scratch);
    seed(&store, "closed", true);
    let raw=json!({"active_run_id":"active","latest_run_id":"latest","last_active_status_at":20,"last_control_event_at":21,
        "run_sends":{"middle":{"send_id":"send","request":{"text":"bulk send body","plan":{"providers":[]}},"project_root":"/recorded"}},
        "last_send":{"send_id":"last","request":{"text":"bulk last body","plan":{"providers":[]}},"project_root":"/recorded"},
        "session_executions":[{"raw_session":"retired","run_ids":["earlier"]}],"mason_run_anchors":{"middle":10},
        "plan":{"identity":"id","composition_digest":"digest","send_id":"send","baseline":{"loaded":true}},"report":{"body":"bulk report"}}).to_string();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate='broca',substrate_run_json=?1",
                [&raw],
            )?;
            Ok(())
        })
        .unwrap();
    let history = serde_json::to_value(crate::agent_details::task_session_executions(
        "session-closed",
        Some(&raw),
    ))
    .unwrap();
    drain(&store);
    BLOB_READS.with(|n| n.set(0));
    store
        .record_worker_model_content("closed", "active", 100)
        .unwrap();
    assert_eq!(store.worker_model_content_at("closed").unwrap(), Some(100));
    let projection = store
        .live_task_projections_by_ids(&["closed".into()])
        .unwrap()
        .remove(0);
    assert_eq!(
        serde_json::to_value(crate::agent_details::task_session_executions(
            "session-closed",
            projection.substrate_run_json.as_deref()
        ))
        .unwrap(),
        history
    );
    let projected = parse(projection.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(projected["last_send"]["project_root"], "/recorded");
    assert!(projected["last_send"]["request"].get("text").is_none());
    assert!(projected["plan"]["baseline"].is_object());
    store.with_read(|c| {
        let slim:String=c.query_row("SELECT substrate_run_json FROM manager_task",[],|r|r.get(0))?;
        assert_eq!(parse(&slim)?,json!({"_core_archive_projection":1,"active_run_id":"active","latest_run_id":"latest","last_active_status_at":20,"last_control_event_at":21}));
        Ok(())
    }).unwrap();
    assert_eq!(BLOB_READS.with(|n| n.get()), 0);
}

#[test]
fn direct_observation_replaces_slim_and_clears_reference() {
    let scratch = ScratchDir::new("archive-direct-observation");
    let store = store(&scratch);
    seed(&store, "closed", true);
    let before = store
        .get_task("closed")
        .unwrap()
        .unwrap()
        .substrate_run_json
        .unwrap();
    drain(&store);
    let mut replacement = parse(&before).unwrap();
    replacement["report"]["body"] = json!("structurally updated direct observation");
    let replacement = replacement.to_string();
    store
        .set_task_run_observation("closed", Some(&replacement), None, 10)
        .unwrap();
    store
        .with_read(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT substrate_run_archive_sha256 FROM manager_task",
                    [],
                    |r| r.get::<_, Option<String>>(0)
                )?,
                None
            );
            assert_eq!(
                c.query_row("SELECT substrate_run_json FROM manager_task", [], |r| {
                    r.get::<_, String>(0)
                })?,
                json!({"report":{"body":"structurally updated direct observation"}}).to_string()
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .get_task("closed")
            .unwrap()
            .unwrap()
            .substrate_run_json
            .as_deref(),
        Some(replacement.as_str())
    );
}

full_read_test!(launch_receipt_never_returns_slim, |s: &AlfonsoCoreStore| {
    s.with_conn(|c| {c.execute("UPDATE manager_task SET launch_idempotency_key='key' WHERE background_task_id='closed'",[])?;Ok(())}).unwrap();
    s.operator_launch_receipt("parent", "key").unwrap().unwrap()
});

#[test]
fn refreshed_empty_snapshot_clears_manifest_and_reopened_candidate_is_not_moved() {
    let scratch = ScratchDir::new("archive-refresh");
    let store = store(&scratch);
    seed_docs(&store, "work", "done");
    assert_eq!(drain(&store).moved, 1);
    let old = store.get_delivery_snapshot("work", 1).unwrap().unwrap();
    let archived = || {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT internal_docs_archive_json,
                (SELECT count(*) FROM payload_archive_doc_ref WHERE work_item_id='work')
         FROM delivery_snapshot WHERE work_item_id='work'",
                    [],
                    |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
                )
            })
            .unwrap()
    };
    let prior = archived();
    assert!(prior.0.is_some() && prior.1 > 0);
    let mut refresh = crate::delivery_snapshot::NewDeliverySnapshot {
        work_item_id: old.work_item_id.clone(),
        execution_generation: old.execution_generation,
        base_sha: old.base_sha.clone(),
        head_sha: old.head_sha.clone(),
        changed_paths_json: old.changed_paths_json.clone(),
        gate_entries_json: old.gate_entries_json.clone(),
        skip_reasons_json: old.skip_reasons_json.clone(),
        hydration_manifest_json: old.hydration_manifest_json.clone(),
        internal_docs_json: serde_json::to_string_pretty(&parse(&old.internal_docs_json).unwrap())
            .unwrap(),
        file_fence_json: old.file_fence_json.clone(),
        acceptance_criteria_text: old.acceptance_criteria_text.clone(),
        symbol_outline_json: old.symbol_outline_json.clone(),
        policy_digest: old.policy_digest.clone(),
        built_at_ms: old.built_at_ms + 1,
    };
    assert_eq!(store.refresh_delivery_snapshot(&refresh).unwrap(), old);
    assert_eq!(archived(), prior);

    refresh.internal_docs_json = "[]".into();
    let saved = store.refresh_delivery_snapshot(&refresh).unwrap();
    assert_eq!(saved.built_at_ms, refresh.built_at_ms);
    assert_eq!(archived(), (None, 0));
    assert_eq!(
        store
            .get_delivery_snapshot("work", 1)
            .unwrap()
            .unwrap()
            .internal_docs_json,
        "[]"
    );
    seed_docs(&store, "reopened", "done");
    store.with_conn(|c| {
        let batch=prepare_batch(c,16,BATCH_BYTES)?;
        c.execute("UPDATE work_items SET status='open' WHERE id='reopened'",[])?;
        assert_eq!(publish_batch(c,batch)?.moved,0);
        assert!(c.query_row("SELECT internal_docs_archive_json IS NULL FROM delivery_snapshot WHERE work_item_id='reopened'",[],|r|r.get::<_,bool>(0))?);
        Ok(())
    }).unwrap();
}

#[test]
fn boot_defers_candidate_indexes_and_keeps_archive_wal_for_capture() {
    let scratch = ScratchDir::new("archive-capture-lifecycle");
    let descriptor = dev_descriptor(
        "archive-capture",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let archive = scratch.path().join("archive.db");
    let wal = scratch.path().join("archive.db-wal");
    assert!(archive.is_file());
    assert!(wal.is_file());
    // On Unix, the inode also proves that reopening did not replace the archive.
    #[cfg(unix)]
    let inode = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&archive).unwrap().ino()
    };
    store.with_read(|c| {
        assert_eq!(open_archive(c,false)?.query_row("PRAGMA journal_mode",[],|r|r.get::<_,String>(0))?,"wal");
        assert_eq!(c.query_row("SELECT COUNT(*) FROM sqlite_schema WHERE name IN ('manager_task_archive_quiet_pending','delivery_snapshot_archive_pending','manager_task_archive_run_sha256','manager_task_archive_routing_sha256','manager_task_archive_prompt_sha256')",[],|r|crate::sql_int::get::<usize>(r, 0))?,0);
        Ok(())
    }).unwrap();
    assert!(store.archive_payload_batch().is_err());
    store.prepare_archive_payload_indexes().unwrap();
    assert_eq!(store.archive_payload_batch().unwrap().selected, 0);
    drop(store);
    assert!(archive.is_file());
    assert!(wal.is_file());
    let readonly = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
    assert!(readonly._archive_keeper.is_some());
    assert!(archive.is_file());
    assert!(wal.is_file());
    drop(readonly);
    let reopened = open_migrated_for_tests(&descriptor).unwrap();
    assert!(archive.is_file());
    assert!(wal.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(std::fs::metadata(&archive).unwrap().ino(), inode);
    }
    drop(reopened);
}
