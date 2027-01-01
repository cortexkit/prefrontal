mod attempt_storage;
mod cancel_grace;
mod catalog_hold;
mod late_verdict;
mod panel_one_fallback;
mod resume_clocks;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

use cortexkit_store_types::StorageDescriptor;
use prefrontal_core::consult::{
    payload_digest, split_partition_scope, ChangedFileEdge, ConsultInflight, ConsultStore,
    FenceOutcome, MustLink, MustLinkReason, PartitionFileInput, PartitionFileStatus,
    PartitionPlanningDecision, PartitionScope, PartitionTunables, PathFamily, PromotionOutcome,
    SeededPlanEnvelope, SplitterDecision, SplitterInput, WriteOnceOutcome,
};
use serde_json::json;

use super::*;
use crate::{dev_descriptor, AlfonsoCoreStore};

#[test]
fn unchanged_consult_recovery_and_drive_reads_do_not_reload_documents() {
    let db = TestDb::new("consult-revision-cache");
    let store = db.open();
    create(&store, "cached", 1);
    create(&store, "other", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "cached-attempt",
                "cached",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            2,
        )
        .unwrap();
    let full = store.get_consult_snapshot("cached").unwrap().unwrap();
    let drive = store.get_consult_drive_snapshot("cached").unwrap().unwrap();
    let ids = vec!["cached".into()];
    store.consult_recovery_page_inputs_for_ids(0, &ids).unwrap();
    store.consult_drive_preflight("cached").unwrap();
    let loads = read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get);
    let decodes = read_cache::CONSULT_DECODES.with(std::cell::Cell::get);
    for _ in 0..3 {
        store.consult_recovery_page_inputs_for_ids(0, &ids).unwrap();
        store.consult_drive_preflight("cached").unwrap();
        assert_eq!(store.get_consult_snapshot("cached").unwrap().unwrap(), full);
        assert_eq!(
            store.get_consult_drive_snapshot("cached").unwrap().unwrap(),
            drive
        );
    }
    assert_eq!(
        read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get),
        loads,
        "repeat passes must not reload snapshots or plan views"
    );
    assert_eq!(
        read_cache::CONSULT_DECODES.with(std::cell::Cell::get),
        decodes,
        "preflight and recovery must reuse unchanged consult documents"
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET updated_at=updated_at WHERE consult_id='other'",
                [],
            )
        })
        .unwrap();
    store.get_consult_snapshot("cached").unwrap();
    assert_eq!(read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get), loads);
    // An attempt clock can change without changing consult.updated_at.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE llm_attempt SET next_action_at=123 WHERE attempt_id='cached-attempt'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        store
            .get_consult_snapshot("cached")
            .unwrap()
            .unwrap()
            .attempts[0]
            .next_action_at,
        123
    );
    assert_eq!(
        store
            .get_consult_drive_snapshot("cached")
            .unwrap()
            .unwrap()
            .attempts[0]
            .next_action_at,
        123
    );
    assert_eq!(
        read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get),
        loads + 2
    );
}

#[test]
fn moving_an_attempt_clock_reuses_consult_and_snapshot_documents() {
    let db = TestDb::new("consult-clock-cache");
    let store = db.open();
    create(&store, "panel", 1);
    for (id, number) in [("due-seat", 1), ("other-seat", 2)] {
        store
            .prepare_llm_attempt(
                &attempt(id, "panel", ConsultPhase::Classify, -1, "", number, 0),
                2,
            )
            .unwrap();
    }
    let consult = store.get_consult("panel").unwrap().unwrap();
    let mut full = store.get_consult_snapshot("panel").unwrap().unwrap();
    let mut drive = store.get_consult_drive_snapshot("panel").unwrap().unwrap();
    let loads = read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get);
    let decodes = read_cache::CONSULT_DECODES.with(std::cell::Cell::get);

    assert!(store.refresh_llm_attempt("due-seat", 123, 3).unwrap());
    for snapshot in [&mut full, &mut drive] {
        let seat = snapshot
            .attempts
            .iter_mut()
            .find(|row| row.attempt_id == "due-seat")
            .unwrap();
        seat.next_action_at = 123;
        seat.probe_attempts = 0;
    }
    assert_eq!(store.get_consult("panel").unwrap().unwrap(), consult);
    assert_eq!(store.get_consult_snapshot("panel").unwrap().unwrap(), full);
    assert_eq!(
        store.get_consult_drive_snapshot("panel").unwrap().unwrap(),
        drive
    );
    assert_eq!(
        (
            read_cache::CONSULT_DECODES.with(std::cell::Cell::get) - decodes,
            read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get) - loads
        ),
        (0, 0),
        "clock-only refresh must not reload the consult or either snapshot variant"
    );
}

#[test]
fn consult_attempt_reads_do_not_wait_for_writer() {
    use std::sync::mpsc;
    use std::time::Duration;

    let db = TestDb::new("consult-attempt-held-writer");
    let store = Arc::new(db.open());
    create(&store, "ct-reader", 1);
    let input = attempt(
        "a-reader",
        "ct-reader",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    store.prepare_llm_attempt(&input, 2).unwrap();
    let held = store.hold_writer_for_test("consult-attempt-reader");
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let _ = send.send((
                store.get_llm_attempt("a-reader").unwrap().unwrap(),
                store.get_llm_attempt_payload("a-reader").unwrap().unwrap(),
            ));
        });
        let result = receive.recv_timeout(Duration::from_secs(5));
        drop(held);
        let (record, payload) = result.expect("consult attempt read waited for the held writer");
        assert_eq!(record.attempt_id, input.attempt_id);
        assert_eq!(record.send_payload_json, input.send_payload_json);
        assert_eq!(payload, input.send_payload_json);
    });
}

#[test]
fn consult_next_action_includes_late_verdict_retry_without_input_changes() {
    let db = TestDb::new("consult-late-clock");
    let store = db.open();
    create(&store, "ct-clock", 1);
    store
        .prepare_llm_attempt(
            &attempt("a-clock", "ct-clock", ConsultPhase::Classify, -1, "", 1, 0),
            2,
        )
        .unwrap();
    store
        .with_conn(|c| {
            c.execute_batch(
        "UPDATE llm_attempt SET phase='fanout',subject_key='slot0:mock/member',state='dead',
           error_json='{\"code\":\"member_outcome_unknown\"}',late_recovery_retry_at=100;
         UPDATE consult SET phase='failed',updated_at=3;"
    )
        })
        .unwrap();
    let writes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    assert_eq!(store.consult_next_action_at(99).unwrap(), Some(100));
    assert!(store
        .list_late_verdict_recovery_candidates(99, 8)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .list_late_verdict_recovery_candidates(100, 8)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.consult_next_action_at(100).unwrap(), None);
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), writes);
    assert_eq!(
        store
            .consult_next_action_at(3 + AlfonsoCoreStore::LATE_VERDICT_RECOVERY_WINDOW_MS + 1)
            .unwrap(),
        None
    );
}

#[test]
fn consult_pause_has_no_synthetic_poll_or_duplicate_checkpoint_writes() {
    let db = TestDb::new("consult-pause-clock");
    let store = db.open();
    create(&store, "ct-pause-clock", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "a-pause-clock",
                "ct-pause-clock",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            2,
        )
        .unwrap();
    assert!(store
        .record_consult_pause("ct-pause-clock", "pause-clock", "owner", "hold", 3)
        .unwrap());
    assert_eq!(store.consult_next_action_at(10).unwrap(), None);
    store
        .record_consult_pause_stop("pause-clock", "a-pause-clock", Some("run"), "stopped")
        .unwrap();
    store.request_consult_resume("pause-clock", 4).unwrap();
    let writes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    store
        .record_consult_pause_stop("pause-clock", "a-pause-clock", Some("run"), "stopped")
        .unwrap();
    store.request_consult_resume("pause-clock", 5).unwrap();
    store.set_consult_pause_parent("pause-clock", None).unwrap();
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), writes);
}

#[test]
fn consult_routing_hold_updates_its_clock_but_identical_repeats_are_read_only() {
    let db = TestDb::new("consult-routing-clock");
    let store = db.open();
    create(&store, "ct-routing-clock", 1);
    store
        .defer_consult_routing("ct-routing-clock", Some("held"), Some(100))
        .unwrap();
    let writes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
    store
        .defer_consult_routing("ct-routing-clock", Some("held"), Some(100))
        .unwrap();
    assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), writes);
    store
        .defer_consult_routing("ct-routing-clock", Some("held"), Some(200))
        .unwrap();
    assert_eq!(store.consult_next_action_at(10).unwrap(), Some(200));
}

#[test]
fn next_action_clock_skips_what_is_already_due() {
    let db = TestDb::new("consult-next-action-clock");
    let store = db.open();
    create(&store, "ct-clocks", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "clock-a1",
                "ct-clocks",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            2,
        )
        .unwrap();
    store.defer_routing_attempt("clock-a1", "{}", 700).unwrap();
    store
        .defer_consult_routing("ct-clocks", Some("{}"), Some(90_002))
        .unwrap();

    assert_eq!(store.consult_next_action_at(699).unwrap(), Some(700));
    assert_eq!(store.consult_next_action_at(700).unwrap(), Some(90_002));
    assert_eq!(store.consult_next_action_at(90_002).unwrap(), None);
}

mod recovery_page_tests;

#[test]
fn consult_recovery_cycle_does_not_wrap_or_starve_due_attempts() {
    let db = TestDb::new("consult-finite-cycle");
    let store = db.open();
    for i in 0..19 {
        let id = format!("ct-cycle-{i:02}");
        create(&store, &id, 1);
        store
            .prepare_llm_attempt(
                &attempt(
                    &format!("a-{i:02}"),
                    &id,
                    ConsultPhase::Classify,
                    -1,
                    "",
                    1,
                    0,
                ),
                2,
            )
            .unwrap();
    }
    let ids = store.consult_recovery_cycle_ids().unwrap();
    create(&store, "ct-cycle-99", 1);
    create(&store, "ct-cycle-00-new", 1);
    let mut seen = Vec::new();
    for page_ids in ids.chunks(8) {
        let page = store.consult_recovery_page_for_ids(10, page_ids).unwrap();
        assert_eq!(page.due_attempts.len(), page.consults.len());
        seen.extend(page.consults.into_iter().map(|row| row.consult_id));
        assert!(seen.len() <= 19, "a completed cycle must never wrap");
    }
    assert_eq!(seen.len(), 19);
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 19);
    assert_eq!(
        store.consult_next_action_at(10).unwrap(),
        None,
        "unchanged overdue attempts are not an immediate re-wake"
    );
}

#[test]
fn terminal_consult_retention_commits_one_root_at_a_time_and_rechecks_attempts() {
    let db = TestDb::new("consult-retention-interleave");
    let store = db.open();
    for id in [
        "z-oldest",
        "y-wakes",
        "x-next",
        "w-over-limit",
        "v-cutoff",
        "u-open",
    ] {
        create(&store, id, 1);
    }
    store
        .prepare_llm_attempt(
            &attempt("wake", "y-wakes", ConsultPhase::Classify, -1, "", 1, 0),
            2,
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE consult SET phase='done',updated_at=10 WHERE consult_id='z-oldest';
                 UPDATE consult SET phase='failed',updated_at=20 WHERE consult_id='y-wakes';
                 UPDATE consult SET consult_kind='spec',phase='superseded',updated_at=30 WHERE consult_id='x-next';
                 UPDATE consult SET phase='done',updated_at=40 WHERE consult_id='w-over-limit';
                 UPDATE consult SET phase='done',updated_at=100 WHERE consult_id='v-cutoff';
                 UPDATE llm_attempt SET state='replied' WHERE attempt_id='wake';",
            )
        })
        .unwrap();

    let steps = std::rc::Rc::new(std::cell::Cell::new(0));
    AFTER_CONSULT_PRUNE_TX.with(|hook| {
        let steps = steps.clone();
        *hook.borrow_mut() = Some(Box::new(move |store| {
            let step = steps.get();
            let survivors = store
                .with_read(|conn| {
                    conn.prepare("SELECT consult_id FROM consult ORDER BY updated_at")?
                        .query_map([], |row| row.get::<_, String>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap();
            match step {
                0 | 1 => assert_eq!(
                    survivors,
                    ["u-open", "y-wakes", "x-next", "w-over-limit", "v-cutoff"]
                ),
                2 => assert_eq!(survivors, ["u-open", "y-wakes", "w-over-limit", "v-cutoff"]),
                _ => panic!("retention visited more than three candidates"),
            }
            if step == 0 {
                // Make the next candidate ineligible after the first commit.
                store
                    .with_conn(|conn| {
                        conn.execute(
                            "UPDATE llm_attempt SET state='prepared' WHERE attempt_id='wake'",
                            [],
                        )
                    })
                    .unwrap();
            }
            steps.set(step + 1);
        }));
    });
    let result = store.prune_terminal_consults(100, 3);
    AFTER_CONSULT_PRUNE_TX.with(|hook| hook.borrow_mut().take());
    assert_eq!(result.unwrap(), 2);
    assert_eq!(steps.get(), 3);
}

#[test]
fn terminal_consult_prune_seeks_cascade_children_including_retired_staging() {
    let db = TestDb::new("prune-cascade-seeks");
    let store = db.open();
    for id in ["ct-expired", "ct-history", "ct-active"] {
        create(&store, id, 1);
        to_gather(&store, id, 2);
    }
    for (id, consult) in [
        ("a-expired", "ct-expired"),
        ("a-history", "ct-history"),
        ("a-active", "ct-active"),
    ] {
        store
            .prepare_llm_attempt(&attempt(id, consult, ConsultPhase::Gather, -1, "", 1, 0), 3)
            .unwrap();
    }
    store.with_conn(|conn| {
        conn.execute_batch(
            "UPDATE consult SET phase='done',updated_at=4 WHERE consult_id='ct-expired';
             UPDATE consult SET phase='done',updated_at=3 WHERE consult_id='ct-active';
             UPDATE llm_attempt SET state='replied' WHERE attempt_id='a-expired';
             INSERT INTO evidence_staging
               (attempt_id,staging_seq,consult_id,unit_json,tool_call_key,retired_at,created_at)
               VALUES ('a-expired',1,'ct-expired','{}','retired',4,3),
                      ('a-expired',2,'ct-expired','{}','live',NULL,3);
             WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<128)
             INSERT INTO evidence_staging
               (attempt_id,staging_seq,consult_id,unit_json,tool_call_key,retired_at,created_at)
               SELECT 'a-history',n,'ct-history','{}',n,4,3 FROM history;"
        )?;
        let plan = conn.prepare("EXPLAIN QUERY PLAN DELETE FROM consult WHERE consult_id=?1")?
            .query_map(["ct-expired"], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
        assert!(plan.contains("SEARCH consult USING COVERING INDEX idx_consult_parent_cascade"), "{plan}");
        assert!(plan.contains("SEARCH evidence_staging USING COVERING INDEX idx_evidence_staging_consult_cascade"), "{plan}");
        assert!(!plan.contains("SCAN consult "), "{plan}");
        assert!(!plan.contains("SCAN evidence_staging "), "{plan}");
        Ok(())
    }).unwrap();

    assert_eq!(store.prune_terminal_consults(10, 1).unwrap(), 1);
    assert!(store.get_consult("ct-expired").unwrap().is_none());
    for id in ["ct-history", "ct-active"] {
        assert!(store.get_consult(id).unwrap().is_some(), "{id}");
    }
    store
        .with_conn(|conn| {
            let staging: Vec<(String, i64)> = conn
                .prepare("SELECT consult_id,count(*) FROM evidence_staging GROUP BY consult_id")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(staging, vec![("ct-history".into(), 128)]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn terminalization_retires_only_live_consult_evidence_without_history_scan() {
    let db = TestDb::new("terminal-live-staging");
    let store = db.open();
    for (id, attempt_id) in [("ct-current", "a-current"), ("ct-history", "a-history")] {
        create(&store, id, 1);
        to_gather(&store, id, 2);
        store
            .prepare_llm_attempt(
                &attempt(attempt_id, id, ConsultPhase::Gather, -1, "", 1, 0),
                3,
            )
            .unwrap();
    }
    store
        .with_conn(|conn| {
            for seq in 1..=64 {
                conn.execute(
                    "INSERT INTO evidence_staging
                (attempt_id,staging_seq,consult_id,unit_json,tool_call_key,retired_at,created_at)
                VALUES ('a-history',?1,'ct-history','{}',?1,4,3)",
                    [seq],
                )?;
            }
            conn.execute(
                "INSERT INTO evidence_staging
            (attempt_id,staging_seq,consult_id,unit_json,tool_call_key,retired_at,created_at)
            VALUES ('a-current',1,'ct-current','{}','live',NULL,3),
                   ('a-current',2,'ct-current','{}','retired',4,3)",
                [],
            )?;
            let tx = conn.unchecked_transaction()?;
            {
                let mut statement = tx.prepare(RETIRE_CONSULT_STAGING_SQL)?;
                assert_eq!(statement.execute(params!["ct-current", 5])?, 1);
                assert_eq!(
                    statement.get_status(rusqlite::StatementStatus::FullscanStep),
                    0,
                    "terminal retirement must not scan historical staging payloads"
                );
            }
            tx.rollback()?;
            Ok(())
        })
        .unwrap();
    let consult = store.get_consult("ct-current").unwrap().unwrap();
    assert_eq!(
        store
            .terminalize_consult_silent(
                "ct-current",
                ConsultPhase::Gather,
                consult.phase_epoch,
                ConsultPhase::Failed,
                "test failure",
                5
            )
            .unwrap(),
        ConsultCasOutcome::Applied {
            phase_epoch: consult.phase_epoch + 1
        }
    );
    assert_eq!(
        store.get_llm_attempt("a-current").unwrap().unwrap().state,
        LlmAttemptState::Canceled
    );
    assert_eq!(
        store.get_llm_attempt("a-history").unwrap().unwrap().state,
        LlmAttemptState::Prepared
    );
    let summary = store
        .get_consult_usage_summary("ct-current")
        .unwrap()
        .unwrap();
    assert_eq!(summary.attempt_count, 1);
    store.with_read(|conn| {
        let retired: Vec<(String, i64)> = conn.prepare("SELECT tool_call_key,retired_at FROM evidence_staging
            WHERE consult_id='ct-current' ORDER BY staging_seq")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(retired, [("live".into(), 5), ("retired".into(), 4)]);
        let history: i64 = conn.query_row("SELECT count(*) FROM evidence_staging WHERE consult_id='ct-history' AND retired_at=4", [], |row| row.get(0))?;
        assert_eq!(history, 64);
        Ok(())
    }).unwrap();
}

#[test]
fn route_outcome_queue_keeps_the_same_filters_order_and_receipt_semantics() {
    let db = TestDb::new("route-outcome-queue");
    let store = db.open();
    create(&store, "ct-route-queue", 1);
    store.with_conn(|conn| {
        for (id, state, context, settled, reported) in [
            ("a", "replied", r#"{"decisionId":"decision-a","routeKey":"route-a"}"#, 10, None),
            ("b", "failed", r#"{"decisionId":"decision-b","member":{"promptParams":{"variant":"seat-b"}}}"#, 20, None),
            ("corrupt", "failed", "not json", 30, None),
            ("missing", "replied", "{}", 30, None),
            ("empty", "replied", r#"{"decisionId":""}"#, 30, None),
            ("reported", "replied", r#"{"decisionId":"old"}"#, 30, Some(1)),
            ("active", "prepared", r#"{"decisionId":"live"}"#, 30, None),
            ("superseded", "superseded", r#"{"decisionId":"superseded"}"#, 30, None),
        ] {
            conn.execute(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
                  phase_epoch,input_evidence_watermark,payload_digest,session_id,
                  send_id,state,next_action_at,created_at,registry_context_json,settled_at,route_outcome_reported_at)
                 SELECT ?1,consult_id,consult_kind,'classify',-1,?1,1,0,0,0,?1,?1,
                        ?1,?2,0,1,?3,?4,?5 FROM consult WHERE consult_id='ct-route-queue'",
                params![id,state,context,settled,reported],
            )?;
        }
        Ok(())
    }).unwrap();
    let rows = store.list_unreported_route_outcomes().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r.attempt_id.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
    assert_eq!(rows[0].decision_id, "decision-b");
    assert_eq!(rows[0].seat_variant.as_deref(), Some("seat-b"));
    assert_eq!(rows[1].route_key.as_deref(), Some("route-a"));
    assert_eq!(
        store.unreported_route_outcome("b").unwrap().as_ref(),
        Some(&rows[0])
    );
    for id in ["corrupt", "missing", "reported", "active", "superseded"] {
        assert_eq!(store.unreported_route_outcome(id).unwrap(), None, "{id}");
    }
    assert!(store.mark_route_outcome_reported("b", 100).unwrap());
    assert!(!store.mark_route_outcome_reported("b", 101).unwrap());
    assert_eq!(store.list_unreported_route_outcomes().unwrap().len(), 1);
}

static NEXT_DB: AtomicUsize = AtomicUsize::new(1);

pub(super) struct TestDb {
    pub(super) path: PathBuf,
    pub(super) descriptor: StorageDescriptor,
}

impl TestDb {
    pub(super) fn new(label: &str) -> Self {
        let id = NEXT_DB.fetch_add(1, Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path = crate::scratch_root().join(format!(
            "alfonso-consult-{label}-{}-{nanos}-{id}.sqlite",
            std::process::id()
        ));
        let module_id = format!(
            "prefrontal-core-consult-{label}-{}-{id}",
            std::process::id()
        );
        let descriptor = dev_descriptor(&module_id, path.to_string_lossy());
        Self { path, descriptor }
    }

    pub(super) fn open(&self) -> AlfonsoCoreStore {
        crate::open_migrated_for_tests(&self.descriptor).unwrap()
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(self.path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(self.path.with_extension("sqlite-shm"));
        let _ = std::fs::remove_file(self.path.with_extension("sqlite.lock"));
    }
}

/// Migration files must never write to `consult`: its identity columns and identity trigger
/// are added outside the migrations, so live and virgin stores disagree about the table's shape at
/// migration-replay time. An identity-less insert passes every virgin-store gate (no marker,
/// trigger dormant) and aborts the boot of a live store (marker present, trigger armed). A
/// stamped insert fails the other way (virgin stores lack the columns mid-replay), so NO
/// shape is safe: the pin is textual absence.
#[test]
fn consult_migrations_never_insert_into_consult() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut offenders = Vec::new();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        // Pre-ceremony migrations (< 070) replay before the identity
        // trigger exists and are safe at their position by construction;
        // the hazard begins at the directory-to-project boundary.
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let ordinal: u32 = name
            .chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .unwrap_or(0);
        if ordinal < 70 {
            continue;
        }
        let sql = std::fs::read_to_string(&path).unwrap().to_lowercase();
        let compact = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        if compact.contains("insert into consult (") || compact.contains("insert into consult(") {
            offenders.push(path.file_name().unwrap().to_string_lossy().into_owned());
        }
    }
    assert!(
        offenders.is_empty(),
        "migration files write to ceremony-managed consult: {offenders:?}"
    );
}

pub(super) fn create(store: &AlfonsoCoreStore, id: &str, now: i64) -> ConsultRecord {
    {
        let input = &CreateConsultInput {
            consult_id: id.into(),
            caller_kind: "athena".into(),
            caller_session: Some("parent".into()),
            caller_directory: "/repo".into(),
            prompt_json: json!({"prompt":"why"}).to_string(),
            panel_context: None,
            resolved_scope_json: json!({"root":"/repo"}).to_string(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: None,
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            now,
        )
    }
    .unwrap()
}

/// Like [`create`] but with an explicit caller directory, for projections that
/// group consults by the directory that called them.
/// Like [`create`] but with an explicit caller session (None = a consult
/// raised outside any session context).
pub(super) fn create_with_session(
    store: &AlfonsoCoreStore,
    id: &str,
    caller_session: Option<&str>,
    now: i64,
) -> ConsultRecord {
    {
        let input = &CreateConsultInput {
            consult_id: id.into(),
            caller_kind: "athena".into(),
            caller_session: caller_session.map(Into::into),
            caller_directory: "/repo".into(),
            prompt_json: json!({"prompt":"why"}).to_string(),
            panel_context: None,
            resolved_scope_json: json!({"root":"/repo"}).to_string(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: None,
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            now,
        )
    }
    .unwrap()
}

#[test]
fn observation_caller_filter_scopes_without_hiding_unattributed_rows() {
    // A quiet agent's newest consult can sit deeper in the fleet-wide ordering than the
    // page cap reaches: unreachable at any permitted page size. The filter answers the
    // per-agent question server-side; rows with NO caller session must stay reachable
    // through the unfiltered listing (they are a real category, not missing data) and
    // must never match a session filter.
    let db = TestDb::new("obs-filter");
    let store = db.open();
    create_with_session(&store, "ct-quiet", Some("ses_quiet"), 1);
    for n in 0..5 {
        create_with_session(&store, &format!("ct-loud-{n}"), Some("ses_loud"), 2 + n);
    }
    create_with_session(&store, "ct-unattributed", None, 10);

    // A 3-row fleet page misses the quiet agent entirely...
    let fleet = store.list_consult_observations(None, 3).unwrap();
    assert!(fleet.iter().all(|o| o.consult.consult_id != "ct-quiet"));
    // ...while the filtered page finds it first try, and ONLY its rows.
    let quiet = store
        .list_consult_observations_filtered(None, 3, Some("ses_quiet"))
        .unwrap();
    assert_eq!(
        quiet
            .iter()
            .map(|o| o.consult.consult_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ct-quiet"]
    );
    // The unattributed row never matches a session filter...
    let loud = store
        .list_consult_observations_filtered(None, 50, Some("ses_loud"))
        .unwrap();
    assert!(loud
        .iter()
        .all(|o| o.consult.consult_id != "ct-unattributed"));
    assert_eq!(loud.len(), 5);
    // ...and stays reachable through the unfiltered listing.
    let all = store.list_consult_observations(None, 50).unwrap();
    assert!(all
        .iter()
        .any(|o| o.consult.consult_id == "ct-unattributed"));
}

#[test]
fn consult_glance_leaves_spec_campaigns_out_and_counts_every_finished_row() {
    let db = TestDb::new("consult-glance");
    let store = db.open();
    create_with_session(&store, "ct-verdict-old-done", Some("ses_head"), 1);
    create_with_session(&store, "ct-verdict-failed", Some("ses_head"), 2);
    create_with_session(&store, "ct-spec-done", Some("ses_head"), 3);
    create_with_session(&store, "ct-spec-running", Some("ses_head"), 4);
    create_with_session(&store, "ct-verdict-running", Some("ses_head"), 5);
    create_with_session(&store, "ct-other-caller", Some("ses_other"), 6);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE consult SET phase='done' WHERE consult_id IN ('ct-verdict-old-done','ct-spec-done');
                 UPDATE consult SET phase='failed',terminal_reason='stopped' WHERE consult_id='ct-verdict-failed';
                 UPDATE consult SET phase='fanout' WHERE consult_id IN ('ct-spec-running','ct-verdict-running');
                 UPDATE consult SET consult_kind='spec' WHERE consult_id IN ('ct-spec-done','ct-spec-running');",
            )
        })
        .unwrap();
    let ids = |rows: &[ConsultRecord]| {
        rows.iter()
            .map(|row| row.consult_id.clone())
            .collect::<Vec<_>>()
    };

    let glance = store.list_consult_glance(1, Some("ses_head")).unwrap();
    assert_eq!(ids(&glance.open), vec!["ct-verdict-running"]);
    assert_eq!(ids(&glance.finished), vec!["ct-verdict-failed"]);
    // Both finished verdicts count, the finished spec campaign does not.
    assert_eq!(glance.finished_total, 2);

    let unscoped = store.list_consult_glance(5, None).unwrap();
    assert_eq!(
        ids(&unscoped.open),
        vec!["ct-other-caller", "ct-verdict-running"]
    );
    assert_eq!(
        ids(&unscoped.finished),
        vec!["ct-verdict-failed", "ct-verdict-old-done"]
    );
    assert_eq!(unscoped.finished_total, 2);
}

pub(super) fn create_in(
    store: &AlfonsoCoreStore,
    id: &str,
    caller_directory: &str,
    now: i64,
) -> ConsultRecord {
    {
        let input = &CreateConsultInput {
            consult_id: id.into(),
            caller_kind: "athena".into(),
            caller_session: Some("parent".into()),
            caller_directory: caller_directory.into(),
            prompt_json: json!({"prompt":"why"}).to_string(),
            panel_context: None,
            resolved_scope_json: json!({"root":"/repo"}).to_string(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: None,
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            now,
        )
    }
    .unwrap()
}

/// Consult and panel seats are kept for days after the consult ends, so
/// their transcripts stay readable; ending a consult records no release.
#[test]
fn ending_a_consult_records_no_release_of_its_seat_sessions() {
    let db = TestDb::new("keep-on-end");
    let store = db.open();
    create_in(&store, "ct-keep", "/repo/caller", 1);
    store
        .with_conn(|conn| {
            for (attempt, n, subject, session) in [
                ("a1", 1, "s1", "consult-a1"),
                ("a2", 1, "s2", "consult-a2"),
                // A seat's later round continues the same session.
                ("a2b", 2, "s2", "consult-a2"),
            ] {
                conn.execute(
                    "INSERT INTO llm_attempt
                     (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                      input_evidence_watermark,payload_digest,registry_context_json,
                      session_id,send_id,state,next_action_at,created_at)
                     VALUES (?1,'ct-keep',(SELECT consult_kind FROM consult WHERE consult_id='ct-keep'),
                      'classify',-1,?2,?3,0,0,'digest',NULL,?4,?5,'replied',1,1)",
                    params![attempt, subject, n, session, format!("send-{attempt}")],
                )?;
            }
            conn.execute("UPDATE consult SET phase='done' WHERE consult_id='ct-keep'", [])
        })
        .unwrap();
    let phase: String = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT phase FROM consult WHERE consult_id='ct-keep'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(phase, "done");
    assert_eq!(store.list_runner_session_releases().unwrap(), vec![]);
}

pub(super) fn classify_for_partitioning(store: &AlfonsoCoreStore, consult_id: &str) {
    let requested = json!({
        "schema": 1,
        "class": "AUDIT",
        "evidence_mode": "shared",
        "panel_spec": {"size": 3},
        "gather": true
    });
    let qualified = json!({
        "requestedPlan": requested.clone(),
        "executedPlan": requested,
        "clamps": [],
        "requestedPanelOfOne": false
    });
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO classify_attempt
                 (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at)
                 VALUES (?1,?2,NULL,0,?3,1)",
                params![
                    consult_id,
                    requested.to_string(),
                    format!("classify-{consult_id}")
                ],
            )?;
            conn.execute(
                "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
                params![consult_id, qualified.to_string()],
            )?;
            Ok(())
        })
        .unwrap();
}

pub(super) fn promoted_decision() -> PartitionPlanningDecision {
    let paths = ["Cargo.toml", "Cargo.lock", "src/a.rs", "src/b.rs"];
    let input = SplitterInput {
        scope: PartitionScope::FileList {
            paths: paths.iter().map(|path| (*path).to_string()).collect(),
        },
        files: paths
            .iter()
            .map(|path| PartitionFileInput {
                path: (*path).to_string(),
                status: PartitionFileStatus::Modified,
                estimated_input_tokens: 40,
                content_identity: format!("blob:{path}"),
            })
            .collect(),
        changed_file_edges: vec![ChangedFileEdge {
            left: "src/a.rs".into(),
            right: "src/b.rs".into(),
        }],
        path_families: vec![PathFamily {
            family: "src".into(),
            paths: vec!["src/a.rs".into(), "src/b.rs".into()],
        }],
        must_links: vec![MustLink {
            left: "Cargo.toml".into(),
            right: "Cargo.lock".into(),
            reason: MustLinkReason::ManifestLockfile,
        }],
        smallest_usable_capacity_tokens: 100,
        tunables: PartitionTunables {
            partition_threshold: 0.5,
            max_partitions: 4,
            max_files_per_partition: 2,
            max_estimated_input_tokens: 100,
        },
    };
    match split_partition_scope(&input).unwrap() {
        SplitterDecision::Promoted(plan) => PartitionPlanningDecision::Promoted { plan },
        SplitterDecision::Monolithic(_) => panic!("store fixture must partition"),
    }
}

pub(super) fn monolithic_decision() -> PartitionPlanningDecision {
    let input = SplitterInput {
        scope: PartitionScope::FileList {
            paths: vec!["src/small.rs".into()],
        },
        files: vec![PartitionFileInput {
            path: "src/small.rs".into(),
            status: PartitionFileStatus::Modified,
            estimated_input_tokens: 10,
            content_identity: "blob:small".into(),
        }],
        changed_file_edges: Vec::new(),
        path_families: Vec::new(),
        must_links: Vec::new(),
        smallest_usable_capacity_tokens: 100,
        tunables: PartitionTunables {
            partition_threshold: 0.5,
            max_partitions: 4,
            max_files_per_partition: 10,
            max_estimated_input_tokens: 100,
        },
    };
    match split_partition_scope(&input).unwrap() {
        SplitterDecision::Monolithic(assessment) => {
            PartitionPlanningDecision::Monolithic { assessment }
        }
        SplitterDecision::Promoted(_) => panic!("small store fixture must remain monolithic"),
    }
}

pub(super) fn seeded_envelope(plan_digest: &str) -> SeededPlanEnvelope {
    SeededPlanEnvelope {
        requested_plan: json!({
            "schema": 1,
            "class": "AUDIT",
            "evidence_mode": "shared",
            "panel_spec": {"size": 3},
            "gather": true
        }),
        executed_plan: json!({
            "schema": 1,
            "class": "AUDIT",
            "evidence_mode": "shared",
            "panel_spec": {"size": 3},
            "gather": true
        }),
        clamps: Vec::new(),
        requested_panel_of_one: false,
        parent_plan_digest: plan_digest.to_string(),
    }
}

pub(super) fn attempt(
    id: &str,
    consult_id: &str,
    phase: ConsultPhase,
    round: i64,
    subject: &str,
    n: i64,
    watermark: i64,
) -> PrepareLlmAttemptInput {
    let payload =
        json!({"method":"session.send","params":{"prompt":"frozen","route":"r1"}}).to_string();
    PrepareLlmAttemptInput {
        attempt_id: id.into(),
        consult_id: consult_id.into(),
        phase,
        round,
        subject_key: subject.into(),
        attempt_n: n,
        input_evidence_watermark: watermark,
        payload_digest: payload_digest(&payload).unwrap(),
        send_payload_json: payload,
        registry_context_json: None,
        session_id: format!("session-{id}"),
        send_id: format!("send-{id}"),
        next_action_at: 10,
    }
}

#[test]
fn attribution_attempt_and_run_receipt_hooks_replay_without_new_facts() {
    let db = TestDb::new("attribution-consult");
    let store = db.open();
    create(&store, "consult-attribution", 1);
    let input = attempt(
        "attribution-attempt",
        "consult-attribution",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    store.prepare_llm_attempt(&input, 10).unwrap();
    store.prepare_llm_attempt(&input, 11).unwrap();
    store
        .record_attempt_broca_receipt(
            &input.attempt_id,
            &input.send_id,
            r#"{"run_id":"run-consult"}"#,
            None,
        )
        .unwrap();
    store
        .record_attempt_broca_receipt(
            &input.attempt_id,
            &input.send_id,
            r#"{"run_id":"run-consult"}"#,
            None,
        )
        .unwrap();
    let page = store.attribution_read(0, 500).unwrap();
    assert_eq!(page.facts.len(), 2);
    assert_eq!(page.facts[0].workload, "athena_seat");
    assert_eq!(
        page.facts[0].task.as_deref(),
        Some(prefrontal_core::module_name!(".athena.classifier"))
    );
    assert_eq!(page.facts[1].parent, Some(page.facts[0].subject.clone()));
    assert_eq!(page.facts[1].project_id, page.facts[0].project_id);
}

#[test]
fn attribution_seat_dispatch_and_terminal_writers_do_not_merge_attempts() {
    use crate::attribution::{Job, JobKind, JobStatus, Subject};
    let db = TestDb::new("attribution-seat-jobs");
    let store = db.open();
    for (id, failed, run) in [
        ("seat-one", false, "run-one"),
        ("seat-two", true, "run-two"),
    ] {
        create(&store, id, 1);
        let mut input = attempt(id, id, ConsultPhase::Classify, -1, "", 1, 0);
        input.session_id = "shared-seat-session".into();
        store.prepare_llm_attempt(&input, 2).unwrap();
        let mark = store.attribution_read(0, 100).unwrap().through;
        assert!(store
            .record_attempt_pending_broca_request(&input.session_id, &input.send_id, "{}")
            .unwrap());
        assert!(!store
            .record_attempt_pending_broca_request(&input.session_id, &input.send_id, "{}")
            .unwrap());
        let start = store
            .attribution_read_with_job_facts(mark, 100, true)
            .unwrap()
            .facts;
        assert_eq!(
            start
                .iter()
                .filter(|fact| matches!(fact.subject, Subject::Job { .. }))
                .count(),
            1
        );
        store
            .record_attempt_broca_receipt(
                id,
                &input.send_id,
                &json!({"run_id": run}).to_string(),
                None,
            )
            .unwrap();
        let now = crate::now_ms();
        if failed {
            store.fail_llm_attempt_send(id, "{}", now).unwrap();
        } else {
            store
                .transition_llm_attempt(id, AttemptTrigger::SendAcknowledged, now)
                .unwrap();
            store
                .record_classify_result(id, Some("{}"), None, false, now + 1)
                .unwrap();
        }
        let facts = store
            .attribution_read_with_job_facts(0, 100, true)
            .unwrap()
            .facts;
        let jobs: Vec<_> = facts
            .iter()
            .filter(|fact| {
                fact.subject
                    == (Subject::Job {
                        job_kind: JobKind::Seat,
                        id: id.into(),
                    })
            })
            .collect();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[1].supersedes.as_ref(), Some(&jobs[0].fact_id));
        assert_eq!(
            jobs[1].ended_at_ms,
            Some(if failed { now } else { now + 1 })
        );
        assert_eq!(
            jobs[1].status,
            Some(if failed {
                JobStatus::Failed
            } else {
                JobStatus::Succeeded
            })
        );
        let linked_run = facts
            .iter()
            .find(|fact| matches!(&fact.subject, Subject::Run { run_id, .. } if run_id == run))
            .unwrap();
        assert_eq!(
            linked_run.job.as_ref(),
            Some(&Job {
                kind: JobKind::Seat,
                id: id.into()
            })
        );
        let session = facts
            .iter()
            .rev()
            .find(|fact| matches!(fact.subject, Subject::Session { .. }))
            .unwrap();
        assert_eq!(session.job, linked_run.job);
    }
}

pub(super) fn send(store: &AlfonsoCoreStore, attempt_id: &str, now: i64) {
    let outcome = store
        .transition_llm_attempt(attempt_id, AttemptTrigger::SendAcknowledged, now)
        .unwrap();
    let FenceOutcome::Applied(stored) = outcome else {
        panic!("send acknowledgement must apply for {attempt_id}");
    };
    assert_eq!(
        stored.sent_at,
        Some(now),
        "send acknowledgement stamps sent_at"
    );
}

fn to_gather(store: &AlfonsoCoreStore, id: &str, now: i64) -> ConsultRecord {
    let row = store.get_consult(id).unwrap().unwrap();
    store
        .transition_consult(
            id,
            ConsultPhase::Classify,
            row.phase_epoch,
            ConsultPhase::Gather,
            -1,
            now,
        )
        .unwrap();
    store.get_consult(id).unwrap().unwrap()
}

pub(super) fn to_fanout(store: &AlfonsoCoreStore, id: &str, now: i64) -> ConsultRecord {
    let row = to_gather(store, id, now);
    store
        .enter_fanout(
            ConsultPhase::Gather,
            row.phase_epoch,
            &PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: json!(["member"]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "admission-1".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now + 1,
        )
        .unwrap();
    store.get_consult(id).unwrap().unwrap()
}

#[test]
fn panel_selection_freezes_refusals_in_both_phase_domains_without_advancing() {
    for (kind, phase) in [
        (ConsultKind::Verdict, LifecyclePhase::Gather),
        (ConsultKind::Spec, LifecyclePhase::SpecRoundsPending),
    ] {
        let db = TestDb::new("selection-phase-cas");
        let store = db.open();
        let id = "ct-selection-phase";
        create(&store, id, 1);
        store.with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET consult_kind=?1,phase=?2,phase_epoch=7,next_unit_seq=3 WHERE consult_id=?3",
                params![kind.token(), phase.token(), id],
            )?;
            Ok(())
        }).unwrap();
        let before = store.get_consult(id).unwrap().unwrap();
        let mut panel = PanelRoundInput {
            consult_id: id.into(),
            round: 0,
            panel_json: "[]".into(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "refused-decision".into(),
            shortfall_json: Some(json!({"code": "package_unmeetable"}).to_string()),
            selection_meta_json: Some(json!({"width": 4}).to_string()),
        };
        assert_eq!(
            store
                .record_panel_selection_in_phase(
                    LifecyclePhase::Classify,
                    before.phase_epoch,
                    &panel,
                    2
                )
                .unwrap(),
            FenceOutcome::Lost
        );
        assert_eq!(
            store
                .record_panel_selection_in_phase(phase, before.phase_epoch + 1, &panel, 2)
                .unwrap(),
            FenceOutcome::Lost
        );
        assert!(store.list_panel_rounds(id).unwrap().is_empty());
        let inserted = if kind == ConsultKind::Verdict {
            store.record_panel_selection(ConsultPhase::Gather, before.phase_epoch, &panel, 2)
        } else {
            store.record_panel_selection_in_phase(phase, before.phase_epoch, &panel, 2)
        }
        .unwrap();
        assert_eq!(inserted, FenceOutcome::Applied(true));
        let frozen = store.list_panel_rounds(id).unwrap().remove(0);
        assert_eq!(frozen.shortfall_json, panel.shortfall_json);
        assert_eq!(frozen.evidence_watermark, 2);
        panel.shortfall_json = None;
        assert_eq!(
            store
                .record_panel_selection_in_phase(phase, before.phase_epoch, &panel, 3)
                .unwrap(),
            FenceOutcome::Applied(false)
        );
        assert_eq!(store.list_panel_rounds(id).unwrap(), vec![frozen]);
        assert_eq!(store.get_consult(id).unwrap().unwrap(), before);
    }
}

#[test]
fn seating_causes_and_replacements_are_fenced_against_stale_rounds_and_drives() {
    let db = TestDb::new("seating-cas");
    let store = db.open();
    let id = "ct-seating-cas";
    create(&store, id, 1);
    let row = to_fanout(&store, id, 2);
    let previous = store.list_panel_rounds(id).unwrap().pop().unwrap();
    let mut panel = PanelRoundInput {
        consult_id:id.into(),round:0,panel_json:previous.panel_json.clone(),
        runner_up_json:previous.runner_up_json.clone(),admission_snapshot_ref:previous.admission_snapshot_ref.clone(),
        shortfall_json:Some(json!({"code":"size_reduced","seated":1,"causes":[{"model":"p/dead","reason":"member_died","detail":"confirmed_terminal_no_output"}]}).to_string()),
        selection_meta_json:None,
    };
    assert!(matches!(
        store
            .revise_panel_seating(row.phase_epoch + 1, &previous, &panel)
            .unwrap(),
        FenceOutcome::Lost
    ));
    assert!(matches!(
        store
            .revise_panel_seating(row.phase_epoch, &previous, &panel)
            .unwrap(),
        FenceOutcome::Applied(())
    ));
    let frozen = store.list_panel_rounds(id).unwrap().pop().unwrap();
    panel.shortfall_json = None;
    assert!(matches!(
        store
            .revise_panel_seating(row.phase_epoch, &previous, &panel)
            .unwrap(),
        FenceOutcome::Lost
    ));
    assert_eq!(store.list_panel_rounds(id).unwrap().pop().unwrap(), frozen);
    store
        .transition_consult(
            id,
            ConsultPhase::Fanout,
            row.phase_epoch,
            ConsultPhase::Merge,
            0,
            4,
        )
        .unwrap();
    assert!(matches!(
        store
            .revise_panel_seating(row.phase_epoch, &frozen, &panel)
            .unwrap(),
        FenceOutcome::Lost
    ));
    assert_eq!(store.list_panel_rounds(id).unwrap().pop().unwrap(), frozen);
    let listing = store.list_consult_observations(None, 10).unwrap();
    assert_eq!(listing[0].panel_shortfall_json, frozen.shortfall_json);
}

fn to_merge(store: &AlfonsoCoreStore, id: &str, now: i64) -> ConsultRecord {
    let row = to_fanout(store, id, now);
    store
        .transition_consult(
            id,
            ConsultPhase::Fanout,
            row.phase_epoch,
            ConsultPhase::Merge,
            0,
            now + 2,
        )
        .unwrap();
    store.get_consult(id).unwrap().unwrap()
}

fn add_merge_requests(store: &AlfonsoCoreStore, id: &str, keys: &[(&str, RequestKind)]) {
    store
        .record_merge_round(
            &MergeRoundInput {
                consult_id: id.into(),
                round: 0,
                resolved_requests_json: "[]".into(),
                budget_json: "{}".into(),
                requests: keys
                    .iter()
                    .map(|(key, kind)| RequestExecutionInput {
                        request_key: (*key).into(),
                        kind: *kind,
                    })
                    .collect(),
            },
            20,
        )
        .unwrap();
}

fn snippet(id: &str, path: &str, supersedes: &[&str]) -> String {
    json!({
        "id": id,
        "kind":"snippet",
        "path":path,
        "startLine":1,
        "endLine":2,
        "text":"line",
        "source":{"tool":"read","args":{"path":path}},
        "gatheredAtGitHead":"abc",
        "supersedes":supersedes
    })
    .to_string()
}

fn stage_completed(store: &AlfonsoCoreStore, attempt_id: &str, key: &str, unit: &str, now: i64) {
    store
        .observe_evidence_tool_call(attempt_id, key, now)
        .unwrap();
    assert!(matches!(
        store.append_evidence_staging(attempt_id, key, unit, now + 1),
        Ok(FenceOutcome::Applied(_))
    ));
    store
        .settle_evidence_tool_call(attempt_id, key, "completed", now + 2)
        .unwrap();
}

fn fail_with_proof(store: &AlfonsoCoreStore, attempt_id: &str, now: i64) {
    store
        .begin_canceling(&store.get_llm_attempt(attempt_id).unwrap().unwrap(), now)
        .unwrap();
    store
        .mark_cancel_attempted(attempt_id, now + 10, now + 1, now + 1)
        .unwrap();
    store
        .settle_canceling(attempt_id, ProbeDisposition::ConfirmedTerminal, now + 2)
        .unwrap();
}

#[test]
fn consult_llm_crash_after_send_rehydrates_same_run() {
    let db = TestDb::new("send-crash");
    let mut substrate_send_ids: HashSet<String> = HashSet::new();
    let frozen;
    {
        let store = db.open();
        create(&store, "ct-send", 1);
        let prepared = store
            .prepare_llm_attempt(
                &attempt("a1", "ct-send", ConsultPhase::Classify, -1, "", 1, 0),
                2,
            )
            .unwrap();
        frozen = match prepared {
            WriteOnceOutcome::Inserted(row) => row.send_payload_json,
            _ => panic!("first prepare must insert"),
        };
        assert!(substrate_send_ids.insert("send-a1".into()));
        // The fake substrate accepts here; dropping the real store handle models a kill
        // before the prepared-to-sent acknowledgement can commit.
    }
    let store = db.open();
    let recovered = store.get_llm_attempt("a1").unwrap().unwrap();
    assert_eq!(recovered.state, LlmAttemptState::Prepared);
    assert_eq!(recovered.send_payload_json, frozen);
    assert!(recovered.send_payload_json.contains("\"route\":\"r1\""));
    assert!(!substrate_send_ids.insert(recovered.send_id.clone()));
    assert_eq!(substrate_send_ids.len(), 1);
    send(&store, "a1", 3);
    drop(store);
    let store = db.open();
    let sent = store.get_llm_attempt("a1").unwrap().unwrap();
    assert_eq!(sent.state, LlmAttemptState::Sent);
    assert!(!substrate_send_ids.insert(sent.send_id.clone()));
    assert_eq!(substrate_send_ids.len(), 1);
    assert!(matches!(
        store.record_classify_result("a1", Some("{}"), None, false, 4),
        Ok(FenceOutcome::Applied(()))
    ));
    assert_eq!(
        store.get_llm_attempt("a1").unwrap().unwrap().session_id,
        "session-a1"
    );
}

#[test]
fn consult_runner_continuation_is_durable_once_and_obeys_pause_fence() {
    let db = TestDb::new("runner-continuation");
    let store = db.open();
    for id in ["ct-continue", "ct-paused"] {
        create(&store, id, 1);
        store
            .prepare_llm_attempt(&attempt(id, id, ConsultPhase::Classify, -1, "", 1, 0), 2)
            .unwrap();
        send(&store, id, 3);
    }
    store
        .begin_canceling(&store.get_llm_attempt("ct-continue").unwrap().unwrap(), 4)
        .unwrap();
    store
        .mark_cancel_attempted("ct-continue", 10, 10, 4)
        .unwrap();
    let marker =
        json!({"attemptId":"ct-continue","sendId":"send-continue","request":{"saved":true}})
            .to_string();
    assert!(store
        .claim_llm_attempt_runner_continuation("ct-continue", &marker, 5)
        .unwrap());
    let claimed = store.get_llm_attempt("ct-continue").unwrap().unwrap();
    assert_eq!(claimed.state, LlmAttemptState::Sent);
    assert_eq!(claimed.next_action_at, 5);
    assert_eq!(claimed.cancel_requested_at, None);
    assert_eq!(claimed.cancel_grace_at, None);
    assert!(store
        .record_consult_pause("ct-paused", "pause", "user", "paused", 5)
        .unwrap());
    assert!(!store
        .claim_llm_attempt_runner_continuation(
            "ct-paused",
            &json!({"attemptId":"ct-paused"}).to_string(),
            6
        )
        .unwrap());
    drop(store);
    let store = db.open();
    assert!(!store
        .claim_llm_attempt_runner_continuation("ct-continue", &marker, 6)
        .unwrap());
    let recovered = store.get_llm_attempt("ct-continue").unwrap().unwrap();
    assert_eq!(
        recovered.registry_context_json,
        claimed.registry_context_json
    );
}

#[test]
fn routing_wait_clocks_and_refusal_evidence_reopen_without_changing_send_identity() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
    let db = TestDb::new("routing-wait-reopen");
    let store = db.open();
    create(&store, "ct-routing-wait", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "routing-a1",
                "ct-routing-wait",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            2,
        )
        .unwrap();
    let frozen = store.get_llm_attempt("routing-a1").unwrap().unwrap();
    let evidence = r#"{"code":"account_hold","routingWait":{"reason":"account_hold","retry_at":120002,"deadline":300002}}"#;
    assert!(store
        .defer_routing_attempt("routing-a1", evidence, 120_002)
        .unwrap());
    store
        .defer_consult_routing("ct-routing-wait", Some(evidence), Some(90_002))
        .unwrap();
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: "routing-effect".into(),
                task_id: None,
                effect_type: "prompt_session".into(),
                target_session: Some("session".into()),
                owner_provider: "substrate:broca".into(),
                intent_epoch: 7,
                transport: None,
                payload_json: r#"{"send_id":"routing-send","prompt":"unchanged"}"#.into(),
                reconcile_deadline: None,
            },
            2,
        )
        .unwrap();
    assert!(
        !store
            .defer_routing_effect("routing-effect", 6, "account_hold", evidence, 120_002)
            .unwrap(),
        "a stale connection cannot schedule the current send"
    );
    assert!(store
        .defer_routing_effect("routing-effect", 7, "account_hold", evidence, 120_002)
        .unwrap());
    drop(store);
    let store = db.open();
    let recovered = store.get_llm_attempt("routing-a1").unwrap().unwrap();
    assert_eq!(recovered.next_action_at, 120_002);
    assert_eq!(recovered.error_json.as_deref(), Some(evidence));
    assert_eq!(recovered.send_id, frozen.send_id);
    assert_eq!(recovered.send_payload_json, frozen.send_payload_json);
    assert_eq!(store.consult_next_action_at(2).unwrap(), Some(90_002));
    assert_eq!(
        store
            .consult_routing_wait("ct-routing-wait")
            .unwrap()
            .as_deref(),
        Some(evidence)
    );
    let recovered_effect = store.get_intent("routing-effect").unwrap().unwrap();
    assert_eq!(recovered_effect.next_reconcile_at, Some(120_002));
    assert_eq!(recovered_effect.error_code.as_deref(), Some("account_hold"));
    assert_eq!(
        recovered_effect.payload_json,
        r#"{"send_id":"routing-send","prompt":"unchanged"}"#
    );
    store
        .transition_llm_attempt("routing-a1", AttemptTrigger::SendAcknowledged, 120_002)
        .unwrap();
    assert!(
        store
            .get_llm_attempt("routing-a1")
            .unwrap()
            .unwrap()
            .error_json
            .is_none(),
        "acceptance clears the admission wait atomically"
    );
    assert!(
        !store
            .defer_routing_attempt("routing-a1", evidence, 200_000)
            .unwrap(),
        "a late refusal cannot move an admitted send back to waiting"
    );
}

#[test]
fn terminal_worker_cannot_gain_a_scheduled_account_retry() {
    use prefrontal_core::effects::{store::EffectStore, types::RecordIntentInput};
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let db = TestDb::new("terminal-routing-wait");
    let store = db.open();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "cancelled-worker".into(),
                status_snapshot: "cancelled".into(),
                task_state: Some("cancelled".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let input = RecordIntentInput {
        effect_id: "late-account-retry".into(),
        task_id: Some("cancelled-worker".into()),
        effect_type: "prompt_session".into(),
        target_session: Some("session".into()),
        owner_provider: "substrate:broca".into(),
        intent_epoch: 0,
        transport: None,
        payload_json: r#"{"send_id":"new-episode"}"#.into(),
        reconcile_deadline: Some(1800001),
    };
    store
        .record_routing_retry_effect(
            &input,
            "account_limit_exhausted",
            r#"{"code":"account_limit_exhausted"}"#,
            900001,
            1,
        )
        .unwrap();
    assert!(
        store.get_intent(&input.effect_id).unwrap().is_none(),
        "a stale observation cannot start another episode after cancellation"
    );
}

#[test]
fn kick_consult_advances_live_consults() {
    let db = TestDb::new("epoch");
    let store = db.open();
    create(&store, "ct-epoch", 1);
    let inflight = ConsultInflight::default();
    let guard = inflight.claim("ct-epoch").unwrap();
    assert!(inflight.claim("ct-epoch").is_none());
    drop(guard);
    let stale = store
        .transition_consult(
            "ct-epoch",
            ConsultPhase::Classify,
            99,
            ConsultPhase::Gather,
            -1,
            2,
        )
        .unwrap();
    assert_eq!(stale, ConsultCasOutcome::Lost);
    let fanout = to_fanout(&store, "ct-epoch", 3);
    let prepared = store
        .prepare_llm_attempt(
            &attempt(
                "member-a1",
                "ct-epoch",
                ConsultPhase::Fanout,
                0,
                "member",
                1,
                0,
            ),
            5,
        )
        .unwrap();
    let row = match prepared {
        WriteOnceOutcome::Inserted(row) => row,
        _ => unreachable!(),
    };
    assert_eq!(row.phase_epoch, fanout.phase_epoch);
    send(&store, "member-a1", 6);
    assert!(matches!(
        store.record_member_verdict("member-a1", "member", "{}", "{}", 7),
        Ok(FenceOutcome::Applied(()))
    ));
}

#[test]
fn drive_consult_is_idempotent_at_every_cutpoint() {
    let db = TestDb::new("atomic");
    let store = db.open();
    create(&store, "ct-atomic", 1);
    let gather = to_gather(&store, "ct-atomic", 2);
    let entered = store
        .enter_fanout(
            ConsultPhase::Gather,
            gather.phase_epoch,
            &PanelRoundInput {
                consult_id: "ct-atomic".into(),
                round: 0,
                panel_json: "[\"m\"]".into(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "snap".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            3,
        )
        .unwrap();
    assert!(matches!(entered, ConsultCasOutcome::Applied { .. }));
    store
        .prepare_llm_attempt(
            &attempt("atomic-a1", "ct-atomic", ConsultPhase::Fanout, 0, "m", 1, 0),
            4,
        )
        .unwrap();
    let fanout = store.get_consult("ct-atomic").unwrap().unwrap();
    // The caller's notice is an inbox item for the head living in its session.
    store
        .register_inbox_test_head("head-parent", "opencode", "parent")
        .unwrap();
    let terminal = store
        .terminalize_consult_with_intents(
            "ct-atomic",
            ConsultPhase::Fanout,
            fanout.phase_epoch,
            ConsultPhase::Failed,
            "merge_error",
            &TerminalNotifyIntent {
                effect_id: "notify-consult-atomic".into(),
                target_session: Some("parent".into()),
                owner_provider: "provider".into(),
                intent_epoch: 1,
                transport: Some("host".into()),
                payload_json: "{}".into(),
                next_reconcile_at: 5,
                reconcile_deadline: 50,
            },
            5,
        )
        .unwrap();
    assert!(matches!(terminal, ConsultCasOutcome::Applied { .. }));
    // The terminalization fence settles the attempt in the SAME transaction: a
    // terminal consult can never harvest it, so it must not sit canceling for the
    // grace-probe lane (which would probe it forever).
    let settled = store.get_llm_attempt("atomic-a1").unwrap().unwrap();
    assert_eq!(settled.state, LlmAttemptState::Canceled);
    assert!(settled
        .error_json
        .as_deref()
        .unwrap_or("")
        .contains("parent_terminal"));
    assert_eq!(settled.settled_at, Some(5));
    store
        .with_conn(|conn| {
            let panels: i64 = conn.query_row(
                "SELECT COUNT(*) FROM panel_round WHERE consult_id='ct-atomic'",
                [],
                |r| r.get(0),
            )?;
            let (intents, notices): (i64, i64) = conn.query_row(
                "SELECT (SELECT COUNT(*) FROM effect_intent WHERE effect_id='notify-consult-atomic'),
                        (SELECT COUNT(*) FROM inbox_item WHERE family='consult_completion'
                           AND json_extract(source_json,'$.consult_id')='ct-atomic')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((panels, intents, notices), (1, 0, 1));
            Ok(())
        })
        .unwrap();
}

#[test]
fn terminalization_fence_settles_canceling_attempts_with_parent_terminal() {
    let db = TestDb::new("canceling-fence");
    let store = db.open();
    create(&store, "ct-fence", 1);
    to_gather(&store, "ct-fence", 2);
    store
        .prepare_llm_attempt(
            &attempt("g-fence-1", "ct-fence", ConsultPhase::Gather, -1, "", 1, 0),
            3,
        )
        .unwrap();
    send(&store, "g-fence-1", 4);
    assert!(matches!(
        store.begin_canceling(&store.get_llm_attempt("g-fence-1").unwrap().unwrap(), 5),
        Ok(FenceOutcome::Applied(_))
    ));
    let consult = store.get_consult("ct-fence").unwrap().unwrap();
    assert!(matches!(
        store.fail_consult(
            "ct-fence",
            ConsultPhase::Gather,
            consult.phase_epoch,
            "fence_test",
            6
        ),
        Ok(ConsultCasOutcome::Applied { .. })
    ));
    // The fence fires inside the terminalization transaction: no sweep pass needed.
    let reaped = store.get_llm_attempt("g-fence-1").unwrap().unwrap();
    assert_eq!(reaped.state, LlmAttemptState::Canceled);
    assert!(reaped
        .error_json
        .as_deref()
        .unwrap_or("")
        .contains("parent_terminal"));
    assert_eq!(reaped.settled_at, Some(6));
}

#[test]
fn canceling_reap_settles_attempts_on_terminal_consults_and_spares_live_ones() {
    let db = TestDb::new("canceling-reap");
    let store = db.open();
    // A consult terminalized BEFORE the fence existed (raw phase write: the
    // deploy-time scenario) with an attempt still canceling.
    create(&store, "ct-reap-terminal", 1);
    to_gather(&store, "ct-reap-terminal", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "g-reap-1",
                "ct-reap-terminal",
                ConsultPhase::Gather,
                -1,
                "",
                1,
                0,
            ),
            3,
        )
        .unwrap();
    send(&store, "g-reap-1", 4);
    assert!(matches!(
        store.begin_canceling(&store.get_llm_attempt("g-reap-1").unwrap().unwrap(), 5),
        Ok(FenceOutcome::Applied(_))
    ));
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET phase='failed',terminal_reason='preexisting' WHERE consult_id='ct-reap-terminal'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    // A LIVE consult with a canceling attempt: the reap must not touch it.
    create(&store, "ct-reap-live", 1);
    to_gather(&store, "ct-reap-live", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "g-reap-2",
                "ct-reap-live",
                ConsultPhase::Gather,
                -1,
                "",
                1,
                0,
            ),
            3,
        )
        .unwrap();
    send(&store, "g-reap-2", 4);
    assert!(matches!(
        store.begin_canceling(&store.get_llm_attempt("g-reap-2").unwrap().unwrap(), 5),
        Ok(FenceOutcome::Applied(_))
    ));

    // One sweep pass settles the orphan on the terminal consult, exactly once.
    let settled = store
        .settle_canceling_attempts_on_terminal_consults(100)
        .unwrap();
    assert_eq!(
        settled,
        vec![("g-reap-1".to_string(), "ct-reap-terminal".to_string())]
    );
    let reaped = store.get_llm_attempt("g-reap-1").unwrap().unwrap();
    assert_eq!(reaped.state, LlmAttemptState::Canceled);
    assert!(reaped
        .error_json
        .as_deref()
        .unwrap_or("")
        .contains("parent_terminal"));
    assert_eq!(reaped.settled_at, Some(100));
    let live = store.get_llm_attempt("g-reap-2").unwrap().unwrap();
    assert_eq!(live.state, LlmAttemptState::Canceling);
    assert_eq!(live.settled_at, None);

    // Only a live parent's attempt remains, so the repair need not take the writer.
    let writes = store.writer_access_call_count();
    assert!(store
        .settle_canceling_attempts_on_terminal_consults(200)
        .unwrap()
        .is_empty());
    assert_eq!(store.writer_access_call_count(), writes);
}

#[test]
fn superseded_member_attempt_late_reply_cannot_claim_canonical_verdict() {
    let db = TestDb::new("late");
    let store = db.open();
    create(&store, "ct-late", 1);
    to_fanout(&store, "ct-late", 2);
    let first = attempt(
        "late-a1",
        "ct-late",
        ConsultPhase::Fanout,
        0,
        "member",
        1,
        0,
    );
    store.prepare_llm_attempt(&first, 4).unwrap();
    send(&store, "late-a1", 5);
    fail_with_proof(&store, "late-a1", 6);
    let second = attempt(
        "late-a2",
        "ct-late",
        ConsultPhase::Fanout,
        0,
        "member",
        2,
        0,
    );
    store
        .create_successor("late-a1", &second, false, 10)
        .unwrap();
    assert!(matches!(
        store.record_member_verdict("late-a1", "member", "{\"old\":true}", "{}", 11),
        Ok(FenceOutcome::Lost)
    ));
    send(&store, "late-a2", 12);
    assert!(matches!(
        store.record_member_verdict("late-a2", "member", "{\"new\":true}", "{}", 13),
        Ok(FenceOutcome::Applied(()))
    ));
}

#[test]
fn initial_gather_budget_rejection_is_durable_and_recovery_detectable() {
    let db = TestDb::new("budget-replay");
    let store = db.open();
    create(&store, "ct-budget-replay", 1);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET effective_config_json=?2 WHERE consult_id=?1",
                params![
                    "ct-budget-replay",
                    json!({
                        "maxPanelSize": 5,
                        "iqFloor": {
                            "audit": 70,
                            "designReview": 70,
                            "diagnose": 80,
                            "evaluate": 60,
                            "explain": 50
                        },
                        "proMemberMaxPackageTokens": 8000,
                        "gather": { "maxPackageTokens": 1, "maxSteps": 80 }
                    })
                    .to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    to_gather(&store, "ct-budget-replay", 2);
    let mut input = attempt(
        "budget-a1",
        "ct-budget-replay",
        ConsultPhase::Gather,
        -1,
        "",
        1,
        0,
    );
    input.registry_context_json = Some(json!({ "maxPackageTokens": 1 }).to_string());
    store.prepare_llm_attempt(&input, 3).unwrap();
    send(&store, "budget-a1", 4);
    stage_completed(
        &store,
        "budget-a1",
        "read-1",
        &json!({
            "id": "ev-1",
            "kind": "snippet",
            "path": "large.rs",
            "startLine": 1,
            "endLine": 2,
            "text": "line",
            "source": { "tool": "read", "args": { "path": "large.rs" } },
            "gatheredAtGitHead": "abc"
        })
        .to_string(),
        5,
    );

    assert_eq!(
        store.promote_evidence("budget-a1", "gather", 6).unwrap(),
        PromotionOutcome::BudgetUnmeetable
    );
    let attempt = store.get_llm_attempt("budget-a1").unwrap().unwrap();
    assert_eq!(attempt.state, LlmAttemptState::Replied);
    let marker: Value = serde_json::from_str(attempt.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(marker["code"], "package_budget_unmeetable");
    assert_eq!(marker["disposition"], "valid_output_budget_rejected");
    assert!(store.list_evidence_staging("budget-a1").unwrap().is_empty());
    assert!(store
        .list_consult_evidence("ct-budget-replay", None)
        .unwrap()
        .is_empty());
    let consult = store.get_consult("ct-budget-replay").unwrap().unwrap();
    assert_eq!(consult.next_unit_seq, 1);
    assert_eq!(consult.gather_done_at, None);
    assert!(matches!(
        store.promote_evidence("budget-a1", "gather", 7),
        Ok(PromotionOutcome::AlreadyPublished(ref ids)) if ids.is_empty()
    ));
}

/// Re-executing a request whose earlier execution dropped a suffix under the
/// package budget must reuse the committed omission row. Candidate units
/// deduplicate against committed rows, so minting another omission with the same
/// producer key would trip the unique key and terminalize the consult without a verdict.
#[test]
fn re_promoting_a_budget_dropped_request_reuses_the_committed_omission_row() {
    let db = TestDb::new("omission-replay");
    let store = db.open();
    create(&store, "ct-omission-replay", 1);
    let unit = |id: &str, path: &str| {
        json!({
            "id": id,
            "kind": "snippet",
            "path": path,
            "startLine": 1,
            "endLine": 2,
            "text": "line",
            "source": { "tool": "read", "args": { "path": path } },
            "gatheredAtGitHead": "abc"
        })
    };
    // A budget that admits the first unit and its omission marker but not the second.
    let one_unit: EvidenceUnit = serde_json::from_value(unit("ev-1", "a.rs")).unwrap();
    let omission: EvidenceUnit =
        serde_json::from_value(package_budget_omission_json("ev-2", 1, 1, "abc")).unwrap();
    let budget = member_view_token_count(&[one_unit, omission], 0);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET effective_config_json=?2 WHERE consult_id=?1",
                params![
                    "ct-omission-replay",
                    json!({
                        "maxPanelSize": 5,
                        "iqFloor": { "audit": 70, "designReview": 70, "diagnose": 80, "evaluate": 60, "explain": 50 },
                        "proMemberMaxPackageTokens": 8000,
                        "gather": { "maxPackageTokens": budget, "maxSteps": 80 }
                    })
                    .to_string()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    to_gather(&store, "ct-omission-replay", 2);
    let stage_attempt = |attempt_id: &str, attempt_n: i64, at: i64| {
        let mut input = attempt(
            attempt_id,
            "ct-omission-replay",
            ConsultPhase::Gather,
            -1,
            "",
            attempt_n,
            0,
        );
        input.registry_context_json = Some(json!({ "maxPackageTokens": budget }).to_string());
        store.prepare_llm_attempt(&input, at).unwrap();
        send(&store, attempt_id, at + 1);
        stage_completed(
            &store,
            attempt_id,
            "read-1",
            &unit("ev-1", "a.rs").to_string(),
            at + 2,
        );
        stage_completed(
            &store,
            attempt_id,
            "read-2",
            &unit("ev-2", "b.rs").to_string(),
            at + 3,
        );
    };
    stage_attempt("omit-a1", 1, 3);
    let first = store.promote_evidence("omit-a1", "gather", 8).unwrap();
    let PromotionOutcome::Published(first_ids) = first else {
        panic!("first promotion publishes: {first:?}");
    };
    let omissions_after_first = store
        .list_consult_evidence("ct-omission-replay", None)
        .unwrap()
        .into_iter()
        .filter(|row| row.kind == "omission")
        .count();
    assert_eq!(
        omissions_after_first, 1,
        "the first promotion dropped one unit"
    );
    stage_attempt("omit-a2", 2, 20);
    // The second attempt re-executes the same request: its units and its omission
    // already exist under the same producer key, so it publishes them, inserts
    // nothing new, and above all does not fail.
    let second = store
        .promote_evidence("omit-a2", "gather", 25)
        .expect("re-promotion must not trip the (producer_key, source_fingerprint) key");
    let PromotionOutcome::Published(second_ids) = second else {
        panic!("second promotion publishes: {second:?}");
    };
    assert_eq!(second_ids, first_ids);
    let omissions_after_second = store
        .list_consult_evidence("ct-omission-replay", None)
        .unwrap()
        .into_iter()
        .filter(|row| row.kind == "omission")
        .count();
    assert_eq!(omissions_after_second, 1);
}

/// The deterministic-request budget comes from the seated panel's context
/// windows (the same computation the module seats with), not from config: a
/// seat whose window leaves (16_002 - 0 - 16_000) / 2 = 1 token refuses a unit.
#[test]
fn mutation_proof_seated_panel_ceiling_caps_deterministic_evidence() {
    let db = TestDb::new("class-keyed-deterministic-budget");
    let store = db.open();
    create(&store, "ct-class-keyed-budget", 1);
    to_merge(&store, "ct-class-keyed-budget", 2);
    store
        .with_conn(|conn| {
            let updated = conn.execute(
                "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1",
                params![
                    "ct-class-keyed-budget",
                    json!([{ "routeKey": "tiny/seat", "contextWindow": 16_002, "maxOutputTokens": 0 }])
                        .to_string()
                ],
            )?;
            assert!(updated >= 1, "the merge fixture seats a panel");
            Ok(())
        })
        .unwrap();
    add_merge_requests(
        &store,
        "ct-class-keyed-budget",
        &[("read:large.rs:1-2", RequestKind::Deterministic)],
    );
    let unit = json!({
        "id": "ev-1",
        "kind": "snippet",
        "path": "large.rs",
        "lang": "rust",
        "startLine": 1,
        "endLine": 2,
        "contentSha256": "abc",
        "text": "line",
        "fileTotalLines": 2,
        "source": { "tool": "read", "args": { "filePath": "large.rs" } },
        "gatheredAtGitHead": "abc",
        "supersedes": []
    })
    .to_string();
    let value: Value = serde_json::from_str(&unit).unwrap();
    let draft = EvidenceDraft {
        kind: "snippet".into(),
        source_fingerprint: evidence_source_fingerprint(&value).unwrap(),
        unit_json: unit,
    };

    assert_eq!(
        store
            .settle_deterministic_request(
                "ct-class-keyed-budget",
                0,
                "read:large.rs:1-2",
                &[draft],
                21,
            )
            .unwrap(),
        PromotionOutcome::BudgetUnmeetable
    );
    assert!(store
        .list_consult_evidence("ct-class-keyed-budget", None)
        .unwrap()
        .is_empty());
}

#[test]
fn mutation_proof_budget_rejected_interpretive_request_releases_staging_and_sequence() {
    let db = TestDb::new("merge-budget-release");
    let store = db.open();
    create(&store, "ct-merge-budget-release", 1);
    to_merge(&store, "ct-merge-budget-release", 2);
    let request_key = "search:semantic:send_id_replay(";
    add_merge_requests(
        &store,
        "ct-merge-budget-release",
        &[(request_key, RequestKind::Interpretive)],
    );
    let mut input = attempt(
        "merge-budget-release-a1",
        "ct-merge-budget-release",
        ConsultPhase::Merge,
        0,
        request_key,
        1,
        0,
    );
    input.registry_context_json = Some(json!({ "maxPackageTokens": 1 }).to_string());
    store.prepare_llm_attempt(&input, 21).unwrap();
    send(&store, "merge-budget-release-a1", 22);
    stage_completed(
        &store,
        "merge-budget-release-a1",
        "final-json-0",
        &json!({
            "id": "ev-1",
            "kind": "omission",
            "what": "semantic search results",
            "why": "empty_result",
            "detail": "No source evidence was returned.",
            "source": { "tool": "gather.context", "args": {} },
            "gatheredAtGitHead": "abc"
        })
        .to_string(),
        23,
    );

    assert_eq!(
        store
            .promote_evidence("merge-budget-release-a1", request_key, 26)
            .unwrap(),
        PromotionOutcome::BudgetUnmeetable
    );
    let execution = store
        .list_request_executions("ct-merge-budget-release", 0)
        .unwrap()
        .into_iter()
        .next()
        .expect("request execution");
    assert_eq!(execution.state, RequestState::Failed);
    assert_eq!(execution.unit_ids_json, None);
    assert!(execution
        .error_json
        .as_deref()
        .is_some_and(|error| error.contains("package_budget_unmeetable")));
    assert!(store
        .list_evidence_staging("merge-budget-release-a1")
        .unwrap()
        .is_empty());
    assert!(store
        .list_consult_evidence("ct-merge-budget-release", None)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .get_consult("ct-merge-budget-release")
            .unwrap()
            .unwrap()
            .next_unit_seq,
        1
    );
}

#[test]
fn interpretive_execution_crash_exposes_no_partial_units_and_only_pending_work_may_rerun() {
    let db = TestDb::new("promotion-crash");
    {
        let store = db.open();
        create(&store, "ct-promote", 1);
        to_merge(&store, "ct-promote", 2);
        add_merge_requests(
            &store,
            "ct-promote",
            &[
                ("r1", RequestKind::Interpretive),
                ("r2", RequestKind::Interpretive),
                ("r3", RequestKind::Interpretive),
            ],
        );
        store
            .prepare_llm_attempt(
                &attempt("p-a1", "ct-promote", ConsultPhase::Merge, 0, "r1", 1, 0),
                21,
            )
            .unwrap();
        send(&store, "p-a1", 22);
        stage_completed(&store, "p-a1", "tool-1", &snippet("ev-1", "a.rs", &[]), 23);
        assert!(store
            .list_consult_evidence("ct-promote", None)
            .unwrap()
            .is_empty());
    }
    let store = db.open();
    assert_eq!(store.list_evidence_staging("p-a1").unwrap().len(), 1);
    assert!(matches!(
        store.promote_evidence("p-a1", "r1", 30),
        Ok(PromotionOutcome::Published(ref ids)) if ids == &["ev-1"]
    ));
    assert!(matches!(
        store.promote_evidence("p-a1", "r1", 31),
        Ok(PromotionOutcome::AlreadyPublished(ref ids)) if ids == &["ev-1"]
    ));
    store
        .prepare_llm_attempt(
            &attempt("p2-a1", "ct-promote", ConsultPhase::Merge, 0, "r2", 1, 0),
            32,
        )
        .unwrap();
    send(&store, "p2-a1", 33);
    stage_completed(&store, "p2-a1", "tool-2", &snippet("ev-1", "b.rs", &[]), 34);
    assert!(matches!(
        store.promote_evidence("p2-a1", "r2", 37),
        Ok(PromotionOutcome::Published(ref ids)) if ids == &["ev-2"]
    ));
    store
        .prepare_llm_attempt(
            &attempt("p3-a1", "ct-promote", ConsultPhase::Merge, 0, "r3", 1, 0),
            38,
        )
        .unwrap();
    send(&store, "p3-a1", 39);
    stage_completed(&store, "p3-a1", "tool-3", &snippet("ev-1", "c.rs", &[]), 40);
    let store = Arc::new(store);
    let barrier = Arc::new(Barrier::new(2));
    let promoters: Vec<_> = (0..2)
        .map(|_| {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                store.promote_evidence("p3-a1", "r3", 43).unwrap()
            })
        })
        .collect();
    let outcomes: Vec<_> = promoters
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert!(outcomes
        .iter()
        .any(|outcome| matches!(outcome, PromotionOutcome::Published(ids) if ids == &["ev-3"])));
    assert!(outcomes.iter().any(
        |outcome| matches!(outcome, PromotionOutcome::AlreadyPublished(ids) if ids == &["ev-3"])
    ));
    let evidence = store.list_consult_evidence("ct-promote", None).unwrap();
    assert_eq!(
        evidence.iter().map(|u| u.unit_seq).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
}

#[test]
fn same_source_across_requests_does_not_alias_mismatched_units() {
    let db = TestDb::new("dedup");
    let store = db.open();
    create(&store, "ct-dedup", 1);
    to_merge(&store, "ct-dedup", 2);
    add_merge_requests(
        &store,
        "ct-dedup",
        &[
            ("r1", RequestKind::Deterministic),
            ("r2", RequestKind::Deterministic),
        ],
    );
    let json = snippet("ev-1", "same.rs", &[]);
    let value: Value = serde_json::from_str(&json).unwrap();
    let fingerprint = evidence_source_fingerprint(&value).unwrap();
    let draft = EvidenceDraft {
        kind: "snippet".into(),
        unit_json: json.clone(),
        source_fingerprint: fingerprint.clone(),
    };
    let mismatch = EvidenceDraft {
        kind: "snippet".into(),
        unit_json: snippet("ev-99", "different.rs", &[]),
        source_fingerprint: fingerprint,
    };
    store
        .settle_deterministic_request(
            "ct-dedup",
            0,
            "r1",
            &[draft.clone(), draft.clone(), mismatch],
            20,
        )
        .unwrap();
    store
        .settle_deterministic_request("ct-dedup", 0, "r2", &[draft], 21)
        .unwrap();
    let evidence = store.list_consult_evidence("ct-dedup", None).unwrap();
    assert_eq!(evidence.len(), 2);
    assert_ne!(evidence[0].producer_key, evidence[1].producer_key);
    assert!(evidence[0].unit_json.contains("same.rs"));
}

#[test]
fn terminal_consult_fails_its_pending_request_executions() {
    let db = TestDb::new("r107-request-terminal");
    let store = db.open();
    create(&store, "ct-r107", 1);
    to_merge(&store, "ct-r107", 2);
    add_merge_requests(
        &store,
        "ct-r107",
        &[
            ("normal", RequestKind::Deterministic),
            ("orphan", RequestKind::Deterministic),
        ],
    );
    assert!(store
        .fail_request_execution("ct-r107", 0, "normal", "{\"code\":\"normal_failure\"}", 10)
        .unwrap());
    let current = store.get_consult("ct-r107").unwrap().unwrap();
    assert!(matches!(
        store
            .terminalize_consult_silent(
                "ct-r107",
                ConsultPhase::Merge,
                current.phase_epoch,
                ConsultPhase::Failed,
                "operator_cancel",
                11
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let requests = store.list_request_executions("ct-r107", 0).unwrap();
    assert_eq!(
        requests
            .iter()
            .find(|r| r.request_key == "normal")
            .unwrap()
            .state,
        RequestState::Failed
    );
    assert!(
        !store
            .fail_request_execution("ct-r107", 0, "orphan", "{\"code\":\"parent_terminal\"}", 12)
            .unwrap(),
        "the ordinary closer is fenced out after terminalization"
    );
    assert_eq!(
        requests
            .iter()
            .find(|r| r.request_key == "orphan")
            .unwrap()
            .state,
        RequestState::Failed,
        "terminal parent left its request pending"
    );
}

#[test]
fn request_settlement_replays_survive_phase_movement_but_pending_rows_stay_fenced() {
    let db = TestDb::new("request-replay-fence");
    let store = db.open();
    create(&store, "ct-request-replay", 1);
    to_merge(&store, "ct-request-replay", 2);
    add_merge_requests(
        &store,
        "ct-request-replay",
        &[
            ("executed", RequestKind::Deterministic),
            ("failed", RequestKind::Deterministic),
            ("pending", RequestKind::Deterministic),
        ],
    );
    assert!(matches!(
        store.settle_deterministic_request(
            "ct-request-replay",
            0,
            "executed",
            &[],
            10,
        ),
        Ok(PromotionOutcome::Published(ref ids)) if ids.is_empty()
    ));
    assert!(store
        .fail_request_execution("ct-request-replay", 0, "failed", "{\"error\":1}", 11)
        .unwrap());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET phase='done',round=-1,phase_epoch=phase_epoch+1
                 WHERE consult_id='ct-request-replay'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        store.settle_deterministic_request(
            "ct-request-replay",
            0,
            "executed",
            &[],
            12,
        ),
        Ok(PromotionOutcome::AlreadyPublished(ref ids)) if ids.is_empty()
    ));
    assert!(store
        .fail_request_execution("ct-request-replay", 0, "failed", "{\"error\":1}", 13)
        .unwrap());
    assert!(!store
        .fail_request_execution("ct-request-replay", 0, "failed", "{\"error\":2}", 14)
        .unwrap());
    assert!(!store
        .fail_request_execution("ct-request-replay", 0, "pending", "{\"error\":3}", 15)
        .unwrap());
}

#[test]
fn classify_send_acknowledgement_reaches_sent_and_stamps_sent_at() {
    let db = TestDb::new("classify-send-ack");
    let store = db.open();
    create(&store, "ct-classify-ack", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "classify-ack-a1",
                "ct-classify-ack",
                ConsultPhase::Classify,
                -1,
                "classifier",
                1,
                0,
            ),
            30,
        )
        .unwrap();
    let outcome = store
        .transition_llm_attempt("classify-ack-a1", AttemptTrigger::SendAcknowledged, 40)
        .unwrap();
    let FenceOutcome::Applied(stored) = outcome else {
        panic!("classify send acknowledgement must not lose the fence");
    };
    assert_eq!(stored.state, LlmAttemptState::Sent);
    assert_eq!(stored.sent_at, Some(40));
}

#[test]
fn spec_merge_send_acknowledgement_reaches_sent_and_stamps_sent_at() {
    // A spec consult enters merge, its aggregator attempt is prepared, and the
    // engine acknowledges the send. Spec merges have no pending request_execution
    // row, so the fence must not demand one for every merge attempt carrying a
    // subject key. Otherwise the attempt never reaches 'sent' (sent_at stays NULL)
    // and only the deadline's cancellation grace probe can harvest it. The
    // transition must apply and stamp sent_at so the sent-state probe arm can
    // harvest the run as soon as its status turns non-active.
    let db = TestDb::new("spec-merge-send-ack");
    let store = db.open();
    create(&store, "ct-spec-merge-ack", 1);
    to_merge(&store, "ct-spec-merge-ack", 2);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET consult_kind='spec' WHERE consult_id='ct-spec-merge-ack'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .prepare_llm_attempt(
            &attempt(
                "spec-merge-ack-a1",
                "ct-spec-merge-ack",
                ConsultPhase::Merge,
                0,
                "spec-aggregator",
                1,
                0,
            ),
            30,
        )
        .unwrap();
    let outcome = store
        .transition_llm_attempt("spec-merge-ack-a1", AttemptTrigger::SendAcknowledged, 40)
        .unwrap();
    let FenceOutcome::Applied(stored) = outcome else {
        panic!("spec merge send acknowledgement must not lose the fence");
    };
    assert_eq!(stored.state, LlmAttemptState::Sent);
    assert_eq!(stored.sent_at, Some(40));
}

#[test]
fn fanout_send_acknowledgement_still_reaches_sent_and_stamps_sent_at() {
    // Regression pin: the merge-fence correction must not touch the fanout
    // send path, which transitioned and stamped sent_at correctly all along
    // (fanout harvest lag stayed at seconds while merge legs waited out
    // their deadlines).
    let db = TestDb::new("fanout-send-ack");
    let store = db.open();
    create(&store, "ct-fanout-ack", 1);
    to_fanout(&store, "ct-fanout-ack", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "fanout-ack-a1",
                "ct-fanout-ack",
                ConsultPhase::Fanout,
                0,
                "slot0:model",
                1,
                0,
            ),
            30,
        )
        .unwrap();
    let outcome = store
        .transition_llm_attempt("fanout-ack-a1", AttemptTrigger::SendAcknowledged, 40)
        .unwrap();
    let FenceOutcome::Applied(stored) = outcome else {
        panic!("fanout send acknowledgement must keep applying");
    };
    assert_eq!(stored.state, LlmAttemptState::Sent);
    assert_eq!(stored.sent_at, Some(40));
}

#[test]
fn verdict_merge_send_acknowledgement_still_requires_pending_request_execution() {
    // The fence correction is kind-scoped, not a loosening: verdict merge
    // attempts execute arbitration requests, and their send acknowledgement
    // must still lose once the request row settled elsewhere, or a stale
    // ack could resurrect work the dedup protection retired.
    let db = TestDb::new("verdict-merge-fence");
    let store = db.open();
    create(&store, "ct-verdict-merge-fence", 1);
    to_merge(&store, "ct-verdict-merge-fence", 2);
    add_merge_requests(
        &store,
        "ct-verdict-merge-fence",
        &[
            ("req-live", RequestKind::Deterministic),
            ("req-settled", RequestKind::Deterministic),
        ],
    );
    store
        .prepare_llm_attempt(
            &attempt(
                "verdict-fence-a1",
                "ct-verdict-merge-fence",
                ConsultPhase::Merge,
                0,
                "req-live",
                1,
                0,
            ),
            30,
        )
        .unwrap();
    store
        .prepare_llm_attempt(
            &attempt(
                "verdict-fence-a2",
                "ct-verdict-merge-fence",
                ConsultPhase::Merge,
                0,
                "req-settled",
                1,
                0,
            ),
            31,
        )
        .unwrap();
    // While the execution is pending, the acknowledgement applies...
    assert!(matches!(
        store.transition_llm_attempt("verdict-fence-a1", AttemptTrigger::SendAcknowledged, 40,),
        Ok(FenceOutcome::Applied(_))
    ));
    // ...and once the request settled, the acknowledgement loses.
    assert!(matches!(
        store.settle_deterministic_request("ct-verdict-merge-fence", 0, "req-settled", &[], 41,),
        Ok(PromotionOutcome::Published(_))
    ));
    assert!(matches!(
        store.transition_llm_attempt("verdict-fence-a2", AttemptTrigger::SendAcknowledged, 42,),
        Ok(FenceOutcome::Lost)
    ));
}

#[test]
fn phase_advance_retires_only_open_earlier_epoch_attempts() {
    let db = TestDb::new("epoch-retirement");
    let store = db.open();
    for id in ["ct-epoch", "ct-other-epoch"] {
        create(&store, id, 1);
        to_fanout(&store, id, 2);
    }
    for (id, subject) in [
        ("epoch-prepared", "slot0:model"),
        ("epoch-sent", "slot1:model"),
        ("epoch-canceling", "slot2:model"),
        ("epoch-dead", "slot3:model"),
    ] {
        store
            .prepare_llm_attempt(
                &attempt(id, "ct-epoch", ConsultPhase::Fanout, 0, subject, 1, 0),
                10,
            )
            .unwrap();
    }
    send(&store, "epoch-sent", 11);
    send(&store, "epoch-canceling", 11);
    store
        .begin_canceling(
            &store.get_llm_attempt("epoch-canceling").unwrap().unwrap(),
            12,
        )
        .unwrap();
    store.with_conn(|conn| {
        conn.execute("UPDATE llm_attempt SET state='dead',settled_at=12,error_json='{\"code\":\"member_outcome_unknown\"}' WHERE attempt_id='epoch-dead'", [])?;
        conn.execute("INSERT INTO evidence_staging (attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at)
            VALUES ('epoch-sent',1,'ct-epoch','{}','epoch-tool',11)", [])?;
        Ok(())
    }).unwrap();
    let dead = store.get_llm_attempt("epoch-dead").unwrap().unwrap();
    store
        .prepare_llm_attempt(
            &attempt(
                "epoch-other",
                "ct-other-epoch",
                ConsultPhase::Fanout,
                0,
                "slot0:model",
                1,
                0,
            ),
            10,
        )
        .unwrap();
    send(&store, "epoch-other", 11);
    let other = store.get_llm_attempt("epoch-other").unwrap().unwrap();
    let consult = store.get_consult("ct-epoch").unwrap().unwrap();

    // A failed transaction must expose neither the phase nor its retirements.
    let rolled_back = store.with_conn(|conn| -> rusqlite::Result<()> {
        let tx = conn.unchecked_transaction()?;
        tx.execute("UPDATE consult SET phase='merge',phase_epoch=phase_epoch+1,updated_at=20 WHERE consult_id='ct-epoch'", [])?;
        Err(invariant("phase advance rolled back by the test"))
    });
    assert!(rolled_back.is_err());
    assert_eq!(
        store.get_llm_attempt("epoch-sent").unwrap().unwrap().state,
        LlmAttemptState::Sent
    );
    assert_eq!(
        store
            .get_llm_attempt("epoch-canceling")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Canceling
    );
    assert_eq!(
        store.get_consult("ct-epoch").unwrap().unwrap().phase_epoch,
        consult.phase_epoch
    );

    assert!(matches!(
        store
            .transition_consult(
                "ct-epoch",
                ConsultPhase::Fanout,
                consult.phase_epoch,
                ConsultPhase::Merge,
                0,
                20
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    for id in ["epoch-prepared", "epoch-sent", "epoch-canceling"] {
        let stored = store.get_llm_attempt(id).unwrap().unwrap();
        assert_eq!(stored.state, LlmAttemptState::Superseded);
        assert_eq!(stored.settled_at, Some(20));
        assert_eq!(stored.next_action_at, 20);
        assert_eq!(
            serde_json::from_str::<Value>(stored.error_json.as_deref().unwrap()).unwrap()
                ["phase_advanced"],
            1
        );
    }
    store
        .with_read(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT retired_at FROM evidence_staging WHERE attempt_id='epoch-sent'",
                    [],
                    |row| row.get::<_, i64>(0)
                )?,
                20
            );
            Ok(())
        })
        .unwrap();
    let unchanged_dead = store.get_llm_attempt("epoch-dead").unwrap().unwrap();
    assert_eq!(unchanged_dead.state, dead.state);
    assert_eq!(unchanged_dead.error_json, dead.error_json);
    assert_eq!(unchanged_dead.settled_at, dead.settled_at);
    assert_eq!(
        store.get_llm_attempt("epoch-other").unwrap().unwrap().state,
        other.state
    );
    assert!(store
        .list_due_attempts("ct-epoch", 30, 20)
        .unwrap()
        .iter()
        .all(|a| a.consult_id != "ct-epoch"));
    let to_cancel = store.list_parent_terminal_runs_to_cancel(0, 20).unwrap();
    let mut to_cancel: Vec<_> = to_cancel.iter().map(|a| a.attempt_id.as_str()).collect();
    to_cancel.sort_unstable();
    assert_eq!(
        to_cancel,
        ["epoch-canceling", "epoch-sent"],
        "an attempt that was never sent has no run to stop"
    );
    assert!(store
        .mark_parent_terminal_run_cancel_sent("epoch-sent", 21)
        .unwrap());
    assert!(!store
        .mark_parent_terminal_run_cancel_sent("epoch-sent", 22)
        .unwrap());
    assert_eq!(
        store
            .list_parent_terminal_runs_to_cancel(0, 20)
            .unwrap()
            .len(),
        1
    );
    assert!(matches!(
        store
            .transition_consult(
                "ct-epoch",
                ConsultPhase::Fanout,
                consult.phase_epoch,
                ConsultPhase::Merge,
                0,
                30
            )
            .unwrap(),
        ConsultCasOutcome::Lost
    ));
    assert_eq!(
        store
            .get_llm_attempt("epoch-sent")
            .unwrap()
            .unwrap()
            .settled_at,
        Some(20)
    );
}

#[test]
fn recovery_cycle_surfaces_due_attempts_past_the_first_page() {
    // One recovery pass reads every live consult in pages of eight. A due
    // attempt must be found on whichever page its consult lands.
    let db = TestDb::new("due-lane");
    let store = db.open();
    // Ten plain live consults; an 8-row consult page cannot cover them all.
    for n in 0..10 {
        create(&store, &format!("ct-due-decoy-{n:02}"), 1 + n);
    }
    create(&store, "ct-due-target", 20);
    to_fanout(&store, "ct-due-target", 21);
    let mut due_input = attempt(
        "due-lane-a1",
        "ct-due-target",
        ConsultPhase::Fanout,
        0,
        "slot0:model",
        1,
        0,
    );
    due_input.next_action_at = 5;
    store.prepare_llm_attempt(&due_input, 30).unwrap();
    // A not-yet-due attempt on the same consult stays out of the lane.
    let mut future_input = attempt(
        "due-lane-a2",
        "ct-due-target",
        ConsultPhase::Fanout,
        0,
        "slot1:model",
        1,
        0,
    );
    future_input.next_action_at = 500;
    store.prepare_llm_attempt(&future_input, 30).unwrap();

    let due_by_page = |now| {
        let ids = store.consult_recovery_cycle_ids().unwrap();
        ids.chunks(8)
            .map(|page_ids| {
                store
                    .consult_recovery_page_for_ids(now, page_ids)
                    .unwrap()
                    .due_attempts
                    .into_iter()
                    .map(|attempt| attempt.attempt_id)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(due_by_page(100), [vec![], vec!["due-lane-a1".to_owned()]]);

    // Once the consult moves past the attempt's phase epoch, the page drops
    // it: stale attempts from a prior phase must never be dispatched.
    let target = store.get_consult("ct-due-target").unwrap().unwrap();
    store
        .transition_consult(
            "ct-due-target",
            ConsultPhase::Fanout,
            target.phase_epoch,
            ConsultPhase::Merge,
            0,
            120,
        )
        .unwrap();
    assert!(due_by_page(200).iter().all(Vec::is_empty));
}

#[test]
fn gather_freezes_before_fanout_rejects_late_append_and_remaps_delta_ids() {
    let db = TestDb::new("freeze");
    let store = db.open();
    create(&store, "ct-freeze", 1);
    to_gather(&store, "ct-freeze", 2);
    store
        .prepare_llm_attempt(
            &attempt("g-a1", "ct-freeze", ConsultPhase::Gather, -1, "", 1, 0),
            3,
        )
        .unwrap();
    send(&store, "g-a1", 4);
    stage_completed(
        &store,
        "g-a1",
        "g-tool",
        &snippet("ev-1", "base.rs", &[]),
        5,
    );
    let gather = store.get_consult("ct-freeze").unwrap().unwrap();
    store
        .enter_fanout(
            ConsultPhase::Gather,
            gather.phase_epoch,
            &PanelRoundInput {
                consult_id: "ct-freeze".into(),
                round: 0,
                panel_json: "[]".into(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "s".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            8,
        )
        .unwrap();
    assert_eq!(
        store.promote_evidence("g-a1", "gather", 9).unwrap(),
        PromotionOutcome::Fenced
    );
    assert!(matches!(
        store.append_evidence_staging("g-a1", "late", &snippet("ev-2", "late.rs", &[]), 10),
        Ok(FenceOutcome::Lost)
    ));

    // Seed the prior-round unit, then capture it in the merge request watermark.
    store.with_conn(|conn| {
        conn.execute("INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at) VALUES ('ct-freeze','ev-1',1,'snippet','{}','prior','prior-fp',10)", [])?;
        conn.execute("UPDATE consult SET next_unit_seq=2 WHERE consult_id='ct-freeze'", [])?;
        Ok(())
    }).unwrap();
    let fanout = store.get_consult("ct-freeze").unwrap().unwrap();
    store
        .transition_consult(
            "ct-freeze",
            ConsultPhase::Fanout,
            fanout.phase_epoch,
            ConsultPhase::Merge,
            0,
            11,
        )
        .unwrap();
    add_merge_requests(&store, "ct-freeze", &[("delta", RequestKind::Interpretive)]);
    store
        .prepare_llm_attempt(
            &attempt("d-a1", "ct-freeze", ConsultPhase::Merge, 0, "delta", 1, 999),
            21,
        )
        .unwrap();
    assert_eq!(
        store
            .get_llm_attempt("d-a1")
            .unwrap()
            .unwrap()
            .input_evidence_watermark,
        1
    );
    send(&store, "d-a1", 22);
    stage_completed(
        &store,
        "d-a1",
        "d1",
        &snippet("local-a", "a.rs", &["consult:ev-1"]),
        23,
    );
    stage_completed(
        &store,
        "d-a1",
        "d2",
        &snippet("local-b", "b.rs", &["local-a"]),
        26,
    );
    stage_completed(
        &store,
        "d-a1",
        "d3",
        &snippet("local-c", "c.rs", &["consult:ev-1"]),
        29,
    );
    let interpretation = json!({"id":"local-i","kind":"interpretation","text":"not legal in delta","source":{"tool":"search","args":{}},"gatheredAtGitHead":"abc"}).to_string();
    stage_completed(&store, "d-a1", "d4", &interpretation, 32);
    assert!(
        matches!(store.promote_evidence("d-a1", "delta", 35).unwrap(), PromotionOutcome::Published(ref ids) if ids == &["ev-2", "ev-3", "ev-4"])
    );
    let evidence = store.list_consult_evidence("ct-freeze", None).unwrap();
    assert_eq!(
        evidence
            .iter()
            .map(|unit| unit.unit_seq)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(evidence[0].superseded_by.as_deref(), Some("ev-2"));
    assert_eq!(evidence[1].superseded_by.as_deref(), Some("ev-3"));
    assert!(evidence[3].unit_json.contains("\"supersedes\":[]"));
    assert!(evidence.iter().all(|unit| unit.kind != "interpretation"));
}

#[test]
fn consult_schema_roundtrips_attempts_markers_sessions_and_replacement_lineage() {
    let db = TestDb::new("roundtrip");
    let store = db.open();
    create(&store, "ct-roundtrip", 1);
    let first = attempt(
        "schema-a1",
        "ct-roundtrip",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    store.prepare_llm_attempt(&first, 2).unwrap();
    let row = store.get_llm_attempt("schema-a1").unwrap().unwrap();
    assert_eq!(row.session_id, "session-schema-a1");
    assert_eq!(row.send_id, "send-schema-a1");
    let duplicate = PrepareLlmAttemptInput {
        attempt_id: "different-id".into(),
        send_id: "different-send".into(),
        ..first
    };
    assert!(store.prepare_llm_attempt(&duplicate, 3).is_err());
}

#[test]
fn consult_receipt_preserves_admission_holder_and_releases_replay_body() {
    for runner_reports in [false, true] {
        let db = TestDb::new("receipt-holder");
        let store = db.open();
        create(&store, "ct-receipt-holder", 1);
        let input = attempt(
            "receipt-holder-a1",
            "ct-receipt-holder",
            ConsultPhase::Classify,
            -1,
            "",
            1,
            0,
        );
        store.prepare_llm_attempt(&input, 2).unwrap();
        let request =
            json!({"send_id": input.send_id, "request": {"prompt": "replay body"}}).to_string();
        let holder = json!({"reportsAdmissions": runner_reports});
        assert!(store
            .record_attempt_pending_broca_request(&input.session_id, &input.send_id, &request)
            .unwrap());
        assert!(store
            .record_attempt_broca_receipt_with_admission_holder(
                &input.attempt_id,
                &input.send_id,
                r#"{"state":"pending"}"#,
                Some(&request),
                Some(&holder.to_string()),
            )
            .unwrap());
        assert_eq!(
            store
                .pending_attempt_broca_request(&input.session_id, &input.send_id)
                .unwrap()
                .as_deref(),
            Some(request.as_str())
        );
        drop(store);

        let store = db.open();
        assert!(!store
            .record_attempt_broca_receipt_with_admission_holder(
                &input.attempt_id,
                "different-send",
                r#"{"state":"active","run_id":"wrong"}"#,
                None,
                Some(&json!({"reportsAdmissions": !runner_reports}).to_string()),
            )
            .unwrap());
        assert!(store
            .record_attempt_broca_receipt(
                &input.attempt_id,
                &input.send_id,
                r#"{"state":"active","run_id":"admitted-run"}"#,
                None,
            )
            .unwrap());
        assert!(store
            .pending_attempt_broca_request(&input.session_id, &input.send_id)
            .unwrap()
            .is_none());
        let stored = store.get_llm_attempt(&input.attempt_id).unwrap().unwrap();
        let context: Value =
            serde_json::from_str(stored.registry_context_json.as_deref().unwrap()).unwrap();
        // Replay bytes are stored in the journal, not in the receipt marker.
        assert_eq!(
            context["brocaSend"],
            json!({
                "sendId": input.send_id,
                "receipt": {"state": "active", "run_id": "admitted-run"},
                "admissionHolder": holder,
            })
        );
    }
}

#[test]
fn attempt_usage_is_write_once_and_preserves_absence() {
    let db = TestDb::new("attempt-usage");
    let store = db.open();
    create(&store, "ct-attempt-usage", 1);
    let input = attempt(
        "usage-a1",
        "ct-attempt-usage",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    store.prepare_llm_attempt(&input, 2).unwrap();

    assert!(!store.record_attempt_usage("usage-a1", None, 3).unwrap());
    assert_eq!(
        store
            .get_llm_attempt("usage-a1")
            .unwrap()
            .unwrap()
            .usage_json,
        None
    );

    let usage = json!({
        "input_tokens": 12,
        "cached_input_tokens": 3,
        "cache_write_tokens": 2,
        "output_tokens": 7,
        "reasoning_tokens": 5
    })
    .to_string();
    assert!(store
        .record_attempt_usage("usage-a1", Some(&usage), 4)
        .unwrap());
    assert!(!store
        .record_attempt_usage("usage-a1", Some(&usage), 5)
        .unwrap());
    assert!(!store.record_attempt_usage("usage-a1", None, 6).unwrap());
    let different_usage = json!({"input_tokens": 99}).to_string();
    assert!(!store
        .record_attempt_usage("usage-a1", Some(&different_usage), 7)
        .unwrap());
    assert_eq!(
        store
            .get_llm_attempt("usage-a1")
            .unwrap()
            .unwrap()
            .usage_json
            .as_deref(),
        Some(usage.as_str())
    );
}

#[test]
fn evidence_snapshot_pin_is_durable_and_first_writer_wins() {
    let db = TestDb::new("evidence-snapshot-pin");
    let store = db.open();
    let consult = create(&store, "ct-evidence-pin", 1);
    assert_eq!(consult.evidence_head_sha, None);
    assert_eq!(consult.evidence_mixed_snapshot, None);

    let first = "1111111111111111111111111111111111111111";
    let later = "2222222222222222222222222222222222222222";
    assert_eq!(
        store
            .pin_evidence_head_sha(&consult.consult_id, first, 2)
            .unwrap(),
        first
    );
    assert_eq!(
        store
            .pin_evidence_head_sha(&consult.consult_id, later, 3)
            .unwrap(),
        first,
        "a recovered gather must keep the snapshot chosen by the first drive"
    );
    let mixed = store
        .record_evidence_mixed_snapshot(
            &consult.consult_id,
            "pinned checkout failed; evidence reads used live HEAD 222222222222",
            4,
        )
        .unwrap();
    assert!(mixed.contains("used live HEAD"));

    let stored = store.get_consult(&consult.consult_id).unwrap().unwrap();
    assert_eq!(stored.evidence_head_sha.as_deref(), Some(first));
    assert_eq!(
        stored.evidence_mixed_snapshot.as_deref(),
        Some(mixed.as_str())
    );
}

#[test]
fn spec_consult_creation_stores_the_acknowledged_draft_bytes() {
    let db = TestDb::new("spec-draft-snapshot");
    let store = db.open();
    let snapshot = SpecDraftSnapshot {
        draft_path: "/repo/.cortexkit/prefrontal/drafts/spec.md".into(),
        draft_digest: "d".repeat(64),
        draft_bytes: b"owned draft bytes\n".to_vec(),
    };
    {
        let input = &CreateConsultInput {
            consult_id: "ct-draft-snapshot".into(),
            caller_kind: "primary".into(),
            caller_session: Some("parent".into()),
            caller_directory: "/repo".into(),
            prompt_json: json!({"prompt":"draft: spec.md"}).to_string(),
            panel_context: None,
            resolved_scope_json: json!({"root":"/repo"}).to_string(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: Some(snapshot.clone()),
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
    }
    .unwrap();
    assert_eq!(
        store.get_spec_draft_snapshot("ct-draft-snapshot").unwrap(),
        Some(snapshot)
    );
}

#[test]
fn consult_creation_preserves_per_class_roster_mode() {
    let db = TestDb::new("roster-by-class");
    let store = db.open();
    let roster = json!({
        "audit": [{"model": "openai/gpt-5.6-sol", "promptParams": {"variant": "max"}}],
        "explain": [{"model": "anthropic/claude-opus-4-6", "promptParams": {}}]
    })
    .to_string();
    let created = {
        let input = &CreateConsultInput {
            consult_id: "ct-roster-by-class".into(),
            caller_kind: "athena".into(),
            caller_session: Some("parent".into()),
            caller_directory: "/repo".into(),
            prompt_json: json!({"prompt":"why"}).to_string(),
            panel_context: None,
            resolved_scope_json: json!({"root":"/repo"}).to_string(),
            roster_json: roster.clone(),
            selection_mode: "roster_by_class".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: None,
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
    }
    .unwrap();

    assert_eq!(created.selection_mode, "roster_by_class");
    assert_eq!(created.roster_json, roster);
}

#[test]
fn consult_creation_freezes_excluded_route_keys() {
    let db = TestDb::new("exclude-policy");
    let store = db.open();
    let mut input = CreateConsultInput {
        consult_id: "ct-exclude-policy".into(),
        caller_kind: "athena".into(),
        caller_session: Some("parent".into()),
        caller_directory: "/repo".into(),
        prompt_json: json!({"prompt":"why"}).to_string(),
        panel_context: None,
        resolved_scope_json: json!({"root":"/repo"}).to_string(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: json!(["anthropic", "-anthropic/allowed"]).to_string(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "provider".into(),
        evidence_head_sha: String::new(),
        evidence_ref: None,
        evidence_includes_json: "[]".into(),
        spec_draft_snapshot: None,
    };
    let created = {
        let input = &input;
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
    }
    .unwrap();
    assert_eq!(
        created.exclude_route_keys_json,
        "[\"anthropic\",\"-anthropic/allowed\"]"
    );
    input.exclude_route_keys_json = "[]".into();
    assert_eq!(
        store
            .get_consult("ct-exclude-policy")
            .unwrap()
            .unwrap()
            .exclude_route_keys_json,
        "[\"anthropic\",\"-anthropic/allowed\"]"
    );
}

#[test]
fn consult_migration_enforces_constraints_and_recovery_query_indexes() {
    let db = TestDb::new("schema");
    let store = db.open();
    create(&store, "ct-schema", 1);
    store.with_conn(|conn| {
        assert!(conn.execute("UPDATE consult SET phase='invalid' WHERE consult_id='ct-schema'", []).is_err());
        let indexes: HashSet<String> = conn.prepare("SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%recovery'")?
            .query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        assert!(indexes.contains("idx_llm_attempt_consult_recovery"));
        assert!(indexes.contains("idx_llm_attempt_canceling_recovery"));
        assert!(indexes.contains("idx_request_execution_recovery"));
        let plan: String = conn.query_row(
            "EXPLAIN QUERY PLAN SELECT attempt_id FROM llm_attempt WHERE state='canceling' AND next_action_at<=1 ORDER BY next_action_at",
            [], |r| r.get(3))?;
        assert!(plan.contains("idx_llm_attempt_canceling_recovery"), "{plan}");
        Ok(())
    }).unwrap();
}

#[test]
fn consult_write_once_rows_are_strict_and_interpretation_is_unique() {
    let db = TestDb::new("strict");
    let store = db.open();
    create(&store, "ct-strict", 1);
    let input = attempt(
        "strict-a1",
        "ct-strict",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    assert!(matches!(
        store.prepare_llm_attempt(&input, 2).unwrap(),
        WriteOnceOutcome::Inserted(_)
    ));
    assert!(matches!(
        store.prepare_llm_attempt(&input, 3).unwrap(),
        WriteOnceOutcome::ExistingIdentical(_)
    ));
    let mut mismatch = PrepareLlmAttemptInput {
        send_payload_json: "{\"different\":true}".into(),
        ..input
    };
    mismatch.payload_digest = payload_digest(&mismatch.send_payload_json).unwrap();
    assert!(matches!(
        store.prepare_llm_attempt(&mismatch, 4).unwrap(),
        WriteOnceOutcome::ExistingMismatch(_)
    ));
    store.with_conn(|conn| {
        conn.execute(
            "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at) VALUES ('ct-strict','ev-1',1,'interpretation','{}','gather','f1',5)",
            [],
        )?;
        assert!(conn.execute(
            "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at) VALUES ('ct-strict','ev-2',2,'interpretation','{}','other','f2',6)",
            [],
        ).is_err());
        Ok(())
    }).unwrap();
}

#[test]
fn superseded_predecessor_mints_successor_mutation_proof() {
    let db = TestDb::new("superseded-successor");
    let store = db.open();
    create(&store, "ct-superseded-successor", 1);
    let first = attempt(
        "superseded-a1",
        "ct-superseded-successor",
        ConsultPhase::Classify,
        -1,
        "classifier",
        1,
        0,
    );
    let second = attempt(
        "superseded-a2",
        "ct-superseded-successor",
        ConsultPhase::Classify,
        -1,
        "classifier",
        2,
        0,
    );
    store.prepare_llm_attempt(&first, 2).unwrap();
    send(&store, &first.attempt_id, 3);
    fail_with_proof(&store, &first.attempt_id, 4);
    store
        .create_successor(&first.attempt_id, &second, false, 5)
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM llm_attempt WHERE attempt_id=?1",
                [&second.attempt_id],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .get_llm_attempt(&first.attempt_id)
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Superseded
    );

    let minted = store
        .create_successor(&first.attempt_id, &second, false, 6)
        .unwrap()
        .expect("a superseded predecessor is dead and may mint its missing successor");
    assert_eq!(minted.attempt_id, second.attempt_id);
    assert_eq!(minted.state, LlmAttemptState::Prepared);
}

#[test]
fn non_terminal_predecessor_prepared_and_sent_still_refuses_successor() {
    let db = TestDb::new("live-predecessor-successor");
    let store = db.open();
    create(&store, "ct-live-predecessor", 1);
    let first = attempt(
        "live-a1",
        "ct-live-predecessor",
        ConsultPhase::Classify,
        -1,
        "classifier",
        1,
        0,
    );
    let second = attempt(
        "live-a2",
        "ct-live-predecessor",
        ConsultPhase::Classify,
        -1,
        "classifier",
        2,
        0,
    );
    store.prepare_llm_attempt(&first, 2).unwrap();
    for expected in [LlmAttemptState::Prepared, LlmAttemptState::Sent] {
        let error = store
            .create_successor(&first.attempt_id, &second, false, 3)
            .expect_err("a live predecessor must refuse a successor");
        assert!(error
            .to_string()
            .contains("successor requires terminal predecessor"));
        assert_eq!(
            store
                .get_llm_attempt(&first.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            expected
        );
        if expected == LlmAttemptState::Prepared {
            send(&store, &first.attempt_id, 4);
        }
    }
    assert!(store.get_llm_attempt(&second.attempt_id).unwrap().is_none());
}

#[test]
fn member_ladder_and_dead_are_substrate_true() {
    let db = TestDb::new("ladder");
    let store = db.open();
    create(&store, "ct-ladder", 1);
    let first = attempt(
        "ladder-a1",
        "ct-ladder",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    store.prepare_llm_attempt(&first, 2).unwrap();
    assert!(store
        .create_successor(
            "ladder-a1",
            &attempt(
                "ladder-a2",
                "ct-ladder",
                ConsultPhase::Classify,
                -1,
                "",
                2,
                0
            ),
            false,
            3
        )
        .is_err());
    send(&store, "ladder-a1", 4);
    let canceling = store
        .begin_canceling(&store.get_llm_attempt("ladder-a1").unwrap().unwrap(), 5)
        .unwrap();
    assert!(
        matches!(canceling, FenceOutcome::Applied(ref row) if row.cancel_requested_at == Some(5))
    );
    store.mark_cancel_attempted("ladder-a1", 15, 6, 6).unwrap();
    let dead = store
        .settle_canceling("ladder-a1", ProbeDisposition::Active, 16)
        .unwrap();
    assert_eq!(dead.state, LlmAttemptState::Dead);
    assert!(store
        .create_successor(
            "ladder-a1",
            &attempt(
                "ladder-a2",
                "ct-ladder",
                ConsultPhase::Classify,
                -1,
                "",
                2,
                0
            ),
            false,
            17
        )
        .unwrap()
        .is_some());
    assert_eq!(
        store.get_consult("ct-ladder").unwrap().unwrap().phase,
        LifecyclePhase::Classify
    );

    create(&store, "ct-prepared-ladder", 20);
    store
        .prepare_llm_attempt(
            &attempt(
                "prepared-ladder-a1",
                "ct-prepared-ladder",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            21,
        )
        .unwrap();
    store
        .begin_canceling(
            &store
                .get_llm_attempt("prepared-ladder-a1")
                .unwrap()
                .unwrap(),
            22,
        )
        .unwrap();
    store
        .mark_cancel_attempted("prepared-ladder-a1", 30, 23, 23)
        .unwrap();
    store
        .mark_cancel_attempted("prepared-ladder-a1", 99, 24, 24)
        .unwrap();
    let prepared = store
        .get_llm_attempt("prepared-ladder-a1")
        .unwrap()
        .unwrap();
    assert_eq!(prepared.cancel_grace_at, Some(30));
    store
        .settle_canceling("prepared-ladder-a1", ProbeDisposition::Unknown, 31)
        .unwrap();

    create(&store, "ct-terminal-pager", 40);
    store
        .prepare_llm_attempt(
            &attempt(
                "terminal-pager-a1",
                "ct-terminal-pager",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            41,
        )
        .unwrap();
    send(&store, "terminal-pager-a1", 42);
    store
        .begin_canceling(
            &store.get_llm_attempt("terminal-pager-a1").unwrap().unwrap(),
            43,
        )
        .unwrap();
    // While the consult is live, the recovery page's canceling lane sees the attempt.
    let page = store
        .consult_recovery_page_for_ids(43, &["ct-terminal-pager".into()])
        .unwrap();
    assert!(page
        .canceling_attempts
        .iter()
        .any(|attempt| attempt.attempt_id == "terminal-pager-a1"));
    let terminal = store.get_consult("ct-terminal-pager").unwrap().unwrap();
    store
        .terminalize_consult_with_intents(
            "ct-terminal-pager",
            ConsultPhase::Classify,
            terminal.phase_epoch,
            ConsultPhase::Failed,
            "stopped",
            &TerminalNotifyIntent {
                effect_id: "notify-terminal-pager".into(),
                target_session: Some("parent".into()),
                owner_provider: "p".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                next_reconcile_at: 44,
                reconcile_deadline: 100,
            },
            44,
        )
        .unwrap();
    // The terminalization fence settled the canceling attempt in the same
    // transaction, so no later pass has a cancellation to resolve.
    assert_eq!(
        store
            .get_llm_attempt("terminal-pager-a1")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Canceled
    );
}

fn serialized_unit(
    payload: prefrontal_core::evidence::types::EvidencePayload,
    tool: &str,
    args: Value,
) -> String {
    serde_json::to_string(&prefrontal_core::evidence::types::EvidenceUnitDraft {
        payload,
        source: prefrontal_core::evidence::types::EvidenceSource {
            tool: tool.into(),
            args,
        },
        gathered_at_git_head: "abc".into(),
        supersedes: Vec::new(),
    })
    .unwrap()
}

/// When a requested line range is too large for one unit, its parts keep the
/// source arguments of the original request.
fn split_part(start: u32, end: u32) -> String {
    use prefrontal_core::evidence::types::{EvidencePayload, SnippetEvidence};
    serialized_unit(
        EvidencePayload::Snippet(SnippetEvidence {
            path: "big.rs".into(),
            lang: "rust".into(),
            start_line: start,
            end_line: end,
            content_sha256: String::new(),
            text: format!("line {start}\n"),
            file_total_lines: 400,
            complete: Some(false),
            truncated: false,
            omitted_line_ranges: Vec::new(),
            source_sha256: None,
        }),
        "gather.context",
        json!({"path": "big.rs", "startLine": 1, "endLine": 400, "authoredBy": "model"}),
    )
}

/// Module omissions all use the same source tool and empty arguments.
fn module_omission(what: &str) -> String {
    use prefrontal_core::evidence::types::{EvidencePayload, OmissionEvidence, OmissionWhy};
    serialized_unit(
        EvidencePayload::Omission(OmissionEvidence {
            what: what.into(),
            why: OmissionWhy::Budget,
            detail: format!("{what} was cut for the package budget"),
        }),
        "gather.context",
        json!({}),
    )
}

#[test]
fn gather_promotion_publishes_every_distinct_snippet_part_and_module_omission() {
    let db = TestDb::new("fingerprint-promote");
    let store = db.open();
    create(&store, "ct-fingerprint", 1);
    to_gather(&store, "ct-fingerprint", 2);
    let mut gather = attempt(
        "fingerprint-a1",
        "ct-fingerprint",
        ConsultPhase::Gather,
        -1,
        "",
        1,
        0,
    );
    gather.registry_context_json = Some("{\"git_head\":\"abc\"}".into());
    store.prepare_llm_attempt(&gather, 21).unwrap();
    send(&store, "fingerprint-a1", 22);
    stage_completed(&store, "fingerprint-a1", "read", &split_part(1, 200), 23);
    stage_completed(
        &store,
        "fingerprint-a1",
        "read:split-1",
        &split_part(201, 400),
        26,
    );
    stage_completed(
        &store,
        "fingerprint-a1",
        "trunc-a",
        &module_omission("read snippet a.rs:1-200"),
        29,
    );
    stage_completed(
        &store,
        "fingerprint-a1",
        "trunc-b",
        &module_omission("read snippet b.rs:1-300"),
        32,
    );
    // Control: the four staged units are distinct rows.
    let staged: i64 = store
        .with_conn(|c| c.query_row("SELECT count(DISTINCT unit_json) FROM evidence_staging WHERE attempt_id='fingerprint-a1'", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(staged, 4);
    let outcome = store
        .promote_evidence("fingerprint-a1", "gather", 40)
        .unwrap();
    let PromotionOutcome::Published(ids) = outcome else {
        panic!("the gather promotion publishes: {outcome:?}");
    };
    let kinds: Vec<_> = store
        .list_consult_evidence("ct-fingerprint", None)
        .unwrap()
        .into_iter()
        .map(|row| row.kind)
        .collect();
    assert_eq!(
        ids.len(),
        4,
        "every distinct staged unit is published; published kinds: {kinds:?}"
    );
}

#[test]
fn gather_promotion_reuses_only_exact_drafts_with_the_same_source() {
    let db = TestDb::new("same-source-promote");
    let store = db.open();
    let consult_id = "ct-same-source";
    create(&store, consult_id, 1);
    to_gather(&store, consult_id, 2);

    let snippet: Value = serde_json::from_str(&split_part(1, 200)).unwrap();
    let version = |text| {
        let mut value = snippet.clone();
        value["text"] = json!(text);
        value.to_string()
    };
    let first = version("first");
    let second = version("second");
    let third = version("third");
    let promote = |attempt_id: &str, attempt_n, at, units: &[&str]| {
        let gather = attempt(
            attempt_id,
            consult_id,
            ConsultPhase::Gather,
            -1,
            "",
            attempt_n,
            0,
        );
        store.prepare_llm_attempt(&gather, at).unwrap();
        send(&store, attempt_id, at + 1);
        for (index, unit) in units.iter().enumerate() {
            stage_completed(
                &store,
                attempt_id,
                &format!("read:{index}"),
                unit,
                at + 2 + index as i64 * 3,
            );
        }
        let outcome = store
            .promote_evidence(attempt_id, "gather", at + 20)
            .unwrap();
        let PromotionOutcome::Published(ids) = outcome else {
            panic!("the gather promotion publishes: {outcome:?}");
        };
        ids
    };

    assert_eq!(
        promote("same-source-a1", 1, 3, &[&first, &second]),
        ["ev-1", "ev-2"]
    );
    assert_eq!(
        promote("same-source-a2", 2, 30, &[&second, &third, &first]),
        ["ev-2", "ev-1", "ev-3"]
    );
    let texts: Vec<_> = store
        .list_consult_evidence(consult_id, None)
        .unwrap()
        .into_iter()
        .map(|row| serde_json::from_str::<Value>(&row.unit_json).unwrap()["text"].clone())
        .collect();
    assert_eq!(texts, [json!("first"), json!("second"), json!("third")]);
}

#[test]
fn named_path_seed_keeps_two_same_named_symbols_of_one_file() {
    use prefrontal_core::evidence::types::{EvidencePayload, SignatureEvidence};
    let db = TestDb::new("fingerprint-seed");
    let store = db.open();
    create(&store, "ct-fingerprint-seed", 1);
    // One zoom reply with two ranges (e.g. `fmt` in two impls of one file)
    // becomes two signature drafts with the same tool and arguments.
    let draft = |start: u32, text: &str| {
        let unit_json = serialized_unit(
            EvidencePayload::Signature(SignatureEvidence {
                symbol: "fmt".into(),
                symbol_kind: "method".into(),
                path: "lib.rs".into(),
                start_line: start,
                end_line: start + 2,
                container_chain: Vec::new(),
                text: text.into(),
            }),
            "zoom",
            json!({"filePath": "lib.rs", "symbols": "fmt"}),
        );
        let value: Value = serde_json::from_str(&unit_json).unwrap();
        EvidenceDraft {
            kind: "signature".into(),
            source_fingerprint: evidence_source_fingerprint(&value).unwrap(),
            unit_json,
        }
    };
    let drafts = [
        draft(10, "fn fmt(&self) -> String { \"a\".into() }"),
        draft(40, "fn fmt(&self) -> String { \"b\".into() }"),
    ];
    assert_eq!(drafts[0].source_fingerprint, drafts[1].source_fingerprint);
    let seeded = store.seed_named_path_evidence("ct-fingerprint-seed", &drafts, 5);
    assert!(
        matches!(seeded, Ok(ref ids) if ids.len() == 2),
        "both symbols are seeded: {seeded:?}"
    );
    let ids = seeded.unwrap();
    assert_ne!(ids[0], ids[1]);
    let replay = [drafts[1].clone(), drafts[0].clone(), drafts[1].clone()];
    assert_eq!(
        store
            .seed_named_path_evidence("ct-fingerprint-seed", &replay, 6)
            .unwrap(),
        [ids[1].clone(), ids[0].clone(), ids[1].clone()]
    );
    assert_eq!(
        store
            .list_consult_evidence("ct-fingerprint-seed", None)
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn consult_gather_stages_durably() {
    let db = TestDb::new("staging-fence");
    let store = db.open();
    create(&store, "ct-staging", 1);
    to_gather(&store, "ct-staging", 2);
    let mut gather_attempt = attempt("stage-a1", "ct-staging", ConsultPhase::Gather, -1, "", 1, 0);
    gather_attempt.registry_context_json = Some("{\"git_head\":\"abc\"}".into());
    store.prepare_llm_attempt(&gather_attempt, 21).unwrap();
    send(&store, "stage-a1", 22);
    store
        .observe_evidence_tool_call("stage-a1", "tool", 23)
        .unwrap();
    let original = snippet("ev-1", "one.rs", &[]);
    let changed = snippet("ev-1", "two.rs", &[]);
    store
        .append_evidence_staging("stage-a1", "tool", &original, 24)
        .unwrap();
    assert!(
        matches!(store.append_evidence_staging("stage-a1", "tool", &changed, 25), Ok(FenceOutcome::Applied(WriteOnceOutcome::ExistingMismatch(ref row))) if row.unit_json == original)
    );
    drop(store);
    let store = db.open();
    assert_eq!(
        store
            .get_llm_attempt("stage-a1")
            .unwrap()
            .unwrap()
            .registry_context_json
            .as_deref(),
        Some("{\"git_head\":\"abc\"}")
    );
    stage_completed(
        &store,
        "stage-a1",
        "tool-after-restart",
        &snippet("ev-2", "restart.rs", &[]),
        26,
    );
    assert!(matches!(
        store.promote_evidence("stage-a1", "r", 29).unwrap(),
        PromotionOutcome::Published(ref ids) if ids.len() == 2
    ));
    assert!(matches!(
        store.promote_evidence("stage-a1", "r", 31).unwrap(),
        PromotionOutcome::AlreadyPublished(ref ids) if ids.len() == 2
    ));
    assert!(matches!(
        store.append_evidence_staging("stage-a1", "late", &changed, 32),
        Ok(FenceOutcome::Lost)
    ));
}

#[test]
fn gather_final_json_staging_replays_after_atomic_publication() {
    let db = TestDb::new("gather-final-json-replay");
    let store = db.open();
    create(&store, "ct-final-json", 1);
    to_gather(&store, "ct-final-json", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "gather-final-json-a1",
                "ct-final-json",
                ConsultPhase::Gather,
                -1,
                "",
                1,
                0,
            ),
            3,
        )
        .unwrap();
    send(&store, "gather-final-json-a1", 4);
    let unit = json!({
        "kind": "interpretation",
        "requestAsUnderstood": "inspect the consult",
        "scopeResolved": [],
        "source": { "tool": "gather.context", "args": {} },
        "gatheredAtGitHead": "abc",
        "supersedes": []
    })
    .to_string();
    stage_completed(&store, "gather-final-json-a1", "final-json-0", &unit, 5);
    assert!(matches!(
        store
            .promote_evidence("gather-final-json-a1", "gather", 6)
            .unwrap(),
        PromotionOutcome::Published(ref ids) if ids == &["ev-1"]
    ));

    assert!(!store
        .observe_evidence_tool_call("gather-final-json-a1", "final-json-0", 7)
        .unwrap());
    assert!(matches!(
        store
            .append_evidence_staging("gather-final-json-a1", "final-json-0", &unit, 7,)
            .unwrap(),
        FenceOutcome::Applied(WriteOnceOutcome::ExistingIdentical(_))
    ));
    assert!(matches!(
        store
            .promote_evidence("gather-final-json-a1", "gather", 8)
            .unwrap(),
        PromotionOutcome::AlreadyPublished(ref ids) if ids == &["ev-1"]
    ));
    assert_eq!(
        store
            .list_consult_evidence("ct-final-json", None)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn durable_staging_proves_an_observed_tool_call_completed() {
    let db = TestDb::new("observed-staging-promotion");
    let store = db.open();
    create(&store, "ct-observed-stage", 1);
    to_gather(&store, "ct-observed-stage", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "observed-stage-a1",
                "ct-observed-stage",
                ConsultPhase::Gather,
                -1,
                "",
                1,
                0,
            ),
            3,
        )
        .unwrap();
    send(&store, "observed-stage-a1", 4);
    let unit = json!({
        "kind": "interpretation",
        "requestAsUnderstood": "inspect the consult",
        "scopeResolved": [],
        "source": { "tool": "gather.context", "args": {} },
        "gatheredAtGitHead": "abc",
        "supersedes": []
    })
    .to_string();
    assert!(store
        .observe_evidence_tool_call("observed-stage-a1", "call-1", 5)
        .unwrap());
    assert!(matches!(
        store.append_evidence_staging("observed-stage-a1", "call-1", &unit, 6),
        Ok(FenceOutcome::Applied(WriteOnceOutcome::Inserted(_)))
    ));
    assert!(store
        .observe_evidence_tool_call("observed-stage-a1", "call-2", 6)
        .unwrap());
    assert!(matches!(
        store.append_evidence_staging("observed-stage-a1", "call-2", &unit, 6),
        Ok(FenceOutcome::Applied(WriteOnceOutcome::ExistingIdentical(row))) if row.staging_seq == 1
    ));
    let changed = unit.replace("inspect the consult", "inspect the answer");
    assert!(matches!(
        store.append_evidence_staging("observed-stage-a1", "call-2", &changed, 6),
        Ok(FenceOutcome::Applied(WriteOnceOutcome::ExistingMismatch(row))) if row.staging_seq == 1
    ));

    assert!(matches!(
        store
            .promote_evidence("observed-stage-a1", "gather", 7)
            .unwrap(),
        PromotionOutcome::Published(ref ids) if ids == &["ev-1"]
    ));
    assert!(matches!(
        store.append_evidence_staging("observed-stage-a1", "call-3", &unit, 7),
        Ok(FenceOutcome::Lost)
    ));
    assert!(matches!(
        store
            .promote_evidence("observed-stage-a1", "gather", 8)
            .unwrap(),
        PromotionOutcome::AlreadyPublished(ref ids) if ids == &["ev-1"]
    ));
    assert_eq!(
        store
            .list_consult_evidence("ct-observed-stage", None)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn round_rendering_is_watermark_stable() {
    let db = TestDb::new("watermark");
    let store = db.open();
    create(&store, "ct-watermark", 1);
    store.with_conn(|conn| {
        conn.execute("INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at) VALUES ('ct-watermark','ev-1',1,'snippet','{}','p','f1',1)", [])?;
        conn.execute("INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at) VALUES ('ct-watermark','ev-2',2,'snippet','{}','p','f2',2)", [])?;
        conn.execute("UPDATE consult_evidence SET superseded_by='ev-2' WHERE consult_id='ct-watermark' AND unit_id='ev-1'", [])?;
        Ok(())
    }).unwrap();
    let old = store
        .list_consult_evidence("ct-watermark", Some(1))
        .unwrap();
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].superseded_by, None);
    assert_eq!(
        store
            .list_consult_evidence("ct-watermark", Some(2))
            .unwrap()[0]
            .superseded_by
            .as_deref(),
        Some("ev-2")
    );
}

#[test]
fn budget_measurement_matches_the_delivered_member_view() {
    let unit = |id: &str, path: &str, supersedes: Vec<String>| EvidenceUnit {
        id: id.into(),
        payload: prefrontal_core::evidence::types::EvidencePayload::Snippet(
            prefrontal_core::evidence::types::SnippetEvidence {
                path: path.into(),
                lang: "rust".into(),
                start_line: 1,
                end_line: 2,
                content_sha256: id.into(),
                text: format!("content for {path}"),
                file_total_lines: 0,
                complete: None,
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            },
        ),
        source: prefrontal_core::evidence::types::EvidenceSource {
            tool: "read".into(),
            args: json!({"filePath": path}),
        },
        gathered_at_git_head: "abc".into(),
        supersedes,
    };
    let units = vec![
        unit("ev-1", "src/old.rs", Vec::new()),
        unit("ev-2", "src/new.rs", vec!["ev-1".into()]),
    ];
    let delivered = render_member_view_parts(&units, 1);
    let delivered_tokens =
        (delivered.package.len() + delivered.correction_digest.len()).div_ceil(4);
    assert_eq!(member_view_token_count(&units, 1), delivered_tokens);
    assert_ne!(
        prefrontal_core::evidence::render::render_package(&units)
            .len()
            .div_ceil(4),
        delivered_tokens
    );
}

#[test]
fn late_harvest_replies_settle_from_canceling_in_every_llm_phase() {
    let db = TestDb::new("cancel-late-replies");
    let store = db.open();

    create(&store, "ct-late-classify", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "late-classify-a1",
                "ct-late-classify",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            2,
        )
        .unwrap();
    send(&store, "late-classify-a1", 3);
    store
        .begin_canceling(
            &store.get_llm_attempt("late-classify-a1").unwrap().unwrap(),
            4,
        )
        .unwrap();
    assert!(matches!(
        store.record_classify_result("late-classify-a1", Some("{}"), None, false, 5),
        Ok(FenceOutcome::Applied(()))
    ));
    assert_eq!(
        store
            .get_llm_attempt("late-classify-a1")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Replied
    );

    create(&store, "ct-late-gather", 10);
    to_gather(&store, "ct-late-gather", 11);
    store
        .prepare_llm_attempt(
            &attempt(
                "late-gather-a1",
                "ct-late-gather",
                ConsultPhase::Gather,
                -1,
                "",
                1,
                0,
            ),
            12,
        )
        .unwrap();
    send(&store, "late-gather-a1", 13);
    store
        .begin_canceling(
            &store.get_llm_attempt("late-gather-a1").unwrap().unwrap(),
            14,
        )
        .unwrap();
    assert!(matches!(
        store.append_evidence_staging(
            "late-gather-a1",
            "final-json-0",
            &snippet("local-1", "src/lib.rs", &[]),
            15,
        ),
        Ok(FenceOutcome::Applied(_))
    ));
    assert!(matches!(
        store.promote_evidence("late-gather-a1", "gather", 16),
        Ok(PromotionOutcome::Published(_))
    ));
    assert_eq!(
        store
            .get_llm_attempt("late-gather-a1")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Replied
    );

    create(&store, "ct-late-member", 20);
    to_fanout(&store, "ct-late-member", 21);
    store
        .prepare_llm_attempt(
            &attempt(
                "late-member-a1",
                "ct-late-member",
                ConsultPhase::Fanout,
                0,
                "slot0:model",
                1,
                0,
            ),
            23,
        )
        .unwrap();
    send(&store, "late-member-a1", 24);
    store
        .begin_canceling(
            &store.get_llm_attempt("late-member-a1").unwrap().unwrap(),
            25,
        )
        .unwrap();
    assert!(matches!(
        store.record_member_verdict("late-member-a1", "slot0:model", "{}", "{}", 26,),
        Ok(FenceOutcome::Applied(()))
    ));
    assert_eq!(
        store
            .get_llm_attempt("late-member-a1")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Replied
    );

    create(&store, "ct-late-merge", 30);
    to_merge(&store, "ct-late-merge", 31);
    add_merge_requests(
        &store,
        "ct-late-merge",
        &[("request-1", RequestKind::Interpretive)],
    );
    store
        .prepare_llm_attempt(
            &attempt(
                "late-merge-a1",
                "ct-late-merge",
                ConsultPhase::Merge,
                0,
                "request-1",
                1,
                0,
            ),
            34,
        )
        .unwrap();
    send(&store, "late-merge-a1", 35);
    store
        .begin_canceling(
            &store.get_llm_attempt("late-merge-a1").unwrap().unwrap(),
            36,
        )
        .unwrap();
    assert!(matches!(
        store.append_evidence_staging(
            "late-merge-a1",
            "merge-final-json-0",
            &snippet("local-1", "src/main.rs", &[]),
            37,
        ),
        Ok(FenceOutcome::Applied(_))
    ));
    assert!(matches!(
        store.promote_evidence("late-merge-a1", "request-1", 38),
        Ok(PromotionOutcome::Published(_))
    ));
    assert_eq!(
        store
            .get_llm_attempt("late-merge-a1")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Replied
    );

    create(&store, "ct-late-synthesis", 40);
    let fanout = to_fanout(&store, "ct-late-synthesis", 41);
    store
        .transition_consult(
            "ct-late-synthesis",
            ConsultPhase::Fanout,
            fanout.phase_epoch,
            ConsultPhase::Synthesize,
            -1,
            43,
        )
        .unwrap();
    store
        .prepare_llm_attempt(
            &attempt(
                "late-synthesis-a1",
                "ct-late-synthesis",
                ConsultPhase::Synthesize,
                -1,
                "aggregator",
                1,
                0,
            ),
            44,
        )
        .unwrap();
    send(&store, "late-synthesis-a1", 45);
    store
        .begin_canceling(
            &store.get_llm_attempt("late-synthesis-a1").unwrap().unwrap(),
            46,
        )
        .unwrap();
    assert!(matches!(
        store.record_synthesis_result("late-synthesis-a1", "{}", false, 47),
        Ok(FenceOutcome::Applied(()))
    ));
    assert_eq!(
        store
            .get_llm_attempt("late-synthesis-a1")
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Replied
    );
}

#[test]
fn canceling_settlement_branches_on_consult_state() {
    let db = TestDb::new("cancel-branches");
    let store = db.open();
    create(&store, "ct-terminal-cancel", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "cancel-a1",
                "ct-terminal-cancel",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            2,
        )
        .unwrap();
    send(&store, "cancel-a1", 3);
    store
        .begin_canceling(&store.get_llm_attempt("cancel-a1").unwrap().unwrap(), 4)
        .unwrap();
    // Terminalize WITHOUT the fence (raw phase write) so this test can still
    // validate settle_canceling's own consult-state branch; the fence itself
    // (canceling -> canceled at terminalization) is covered by its own tests.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET phase='failed',terminal_reason='stopped' WHERE consult_id='ct-terminal-cancel'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    store.mark_cancel_attempted("cancel-a1", 10, 5, 5).unwrap();
    let dead = store
        .settle_canceling("cancel-a1", ProbeDisposition::NoMatchingRun, 11)
        .unwrap();
    assert_eq!(dead.state, LlmAttemptState::Dead);
    let consult = store.get_consult("ct-terminal-cancel").unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Failed);
    store
        .with_conn(|conn| {
            let fallback: i64 = conn.query_row(
                "SELECT COUNT(*) FROM classify_attempt WHERE consult_id='ct-terminal-cancel'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(fallback, 0);
            Ok(())
        })
        .unwrap();

    create(&store, "ct-live-cancel", 20);
    store
        .prepare_llm_attempt(
            &attempt(
                "live-cancel-a1",
                "ct-live-cancel",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            21,
        )
        .unwrap();
    send(&store, "live-cancel-a1", 22);
    store
        .begin_canceling(
            &store.get_llm_attempt("live-cancel-a1").unwrap().unwrap(),
            23,
        )
        .unwrap();
    store
        .mark_cancel_attempted("live-cancel-a1", 30, 24, 24)
        .unwrap();
    store
        .settle_canceling("live-cancel-a1", ProbeDisposition::Unknown, 31)
        .unwrap();
    store.with_conn(|conn| {
        let fallback: i64 = conn.query_row("SELECT COUNT(*) FROM classify_attempt WHERE consult_id='ct-live-cancel' AND applied_default=1", [], |r| r.get(0))?;
        assert_eq!(fallback, 0);
        Ok(())
    }).unwrap();

    create(&store, "ct-stale-cancel", 40);
    store
        .prepare_llm_attempt(
            &attempt(
                "stale-cancel-a1",
                "ct-stale-cancel",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            41,
        )
        .unwrap();
    send(&store, "stale-cancel-a1", 42);
    store
        .begin_canceling(
            &store.get_llm_attempt("stale-cancel-a1").unwrap().unwrap(),
            43,
        )
        .unwrap();
    // Bypass epoch retirement to retain coverage for legacy phase-only writes.
    // Normal phase advances now supersede the stale attempt immediately.
    store.with_conn(|conn| {
        conn.execute("UPDATE consult SET phase='gather',updated_at=44 WHERE consult_id='ct-stale-cancel'", [])?;
        Ok(())
    }).unwrap();
    store
        .mark_cancel_attempted("stale-cancel-a1", 50, 45, 45)
        .unwrap();
    store
        .settle_canceling("stale-cancel-a1", ProbeDisposition::Active, 51)
        .unwrap();
    let stale = store.get_consult("ct-stale-cancel").unwrap().unwrap();
    assert_eq!(stale.phase, LifecyclePhase::Gather);
    assert!(!stale.gatherer_failed);
}

#[test]
fn only_member_slot_subjects_are_labelled_member_outcome_unknown() {
    assert!(is_panel_member_subject("slot0:provider/model"));
    assert!(is_panel_member_subject("slot12:provider/model"));
    assert!(!is_panel_member_subject(
        crate::SPEC_RULING_APPLICATION_SUBJECT
    ));
    assert!(!is_panel_member_subject("slot:provider/model"));
    assert!(!is_panel_member_subject("slotx:provider/model"));
    assert!(!is_panel_member_subject(""));

    // The spec ruling application pass runs in fanout with a non-empty subject;
    // when its grace expires it is an aggregator whose outcome is unknown, not a
    // panel member, so late member-verdict recovery never picks it up.
    let db = TestDb::new("ruling-pass-outcome-unknown");
    let store = db.open();
    create(&store, "ct-ruling-pass-dead", 1);
    let fanout = to_fanout(&store, "ct-ruling-pass-dead", 2);
    store
        .prepare_llm_attempt(
            &attempt(
                "ruling-pass-a1",
                "ct-ruling-pass-dead",
                ConsultPhase::Fanout,
                0,
                crate::SPEC_RULING_APPLICATION_SUBJECT,
                1,
                fanout.round,
            ),
            3,
        )
        .unwrap();
    send(&store, "ruling-pass-a1", 4);
    store
        .begin_canceling(
            &store.get_llm_attempt("ruling-pass-a1").unwrap().unwrap(),
            5,
        )
        .unwrap();
    store
        .mark_cancel_attempted("ruling-pass-a1", 6, 6, 6)
        .unwrap();
    let row = store
        .settle_canceling("ruling-pass-a1", ProbeDisposition::Active, 7)
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(row.error_json.as_deref().unwrap()).unwrap()["code"],
        "outcome_unknown_active"
    );
    assert_eq!(row.state, LlmAttemptState::Dead);
    // Nor does its death stand in for a member verdict.
    let verdicts: i64 = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM member_verdict WHERE consult_id='ct-ruling-pass-dead'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(verdicts, 0);
}

#[test]
fn ambiguity_is_durable_and_capped() {
    let db = TestDb::new("ambiguity");
    {
        let store = db.open();
        create(&store, "ct-ambiguity", 1);
        to_merge(&store, "ct-ambiguity", 2);
        add_merge_requests(&store, "ct-ambiguity", &[("r", RequestKind::Interpretive)]);
        store
            .prepare_llm_attempt(
                &attempt("amb-a1", "ct-ambiguity", ConsultPhase::Merge, 0, "r", 1, 0),
                21,
            )
            .unwrap();
        send(&store, "amb-a1", 22);
        store
            .observe_evidence_tool_call("amb-a1", "tool", 23)
            .unwrap();
        store
            .append_evidence_staging("amb-a1", "tool", &snippet("ev-1", "a.rs", &[]), 24)
            .unwrap();
        store
            .observe_evidence_tool_call("amb-a1", "unmatched-tool", 25)
            .unwrap();
    }
    let store = db.open();
    assert_eq!(
        store.promote_evidence("amb-a1", "r", 30).unwrap(),
        PromotionOutcome::AmbiguousToolCalls
    );
    store
        .settle_evidence_tool_call("amb-a1", "unmatched-tool", "outcome_unknown", 31)
        .unwrap();
    fail_with_proof(&store, "amb-a1", 32);
    let second = attempt("amb-a2", "ct-ambiguity", ConsultPhase::Merge, 0, "r", 2, 0);
    assert!(store
        .create_successor("amb-a1", &second, false, 36)
        .unwrap()
        .is_some());
    send(&store, "amb-a2", 37);
    fail_with_proof(&store, "amb-a2", 38);
    assert!(store
        .create_successor(
            "amb-a2",
            &attempt("amb-a3", "ct-ambiguity", ConsultPhase::Merge, 0, "r", 3, 0),
            false,
            42
        )
        .unwrap()
        .is_some());
    send(&store, "amb-a3", 43);
    fail_with_proof(&store, "amb-a3", 44);
    assert!(store
        .create_successor(
            "amb-a3",
            &attempt("amb-a4", "ct-ambiguity", ConsultPhase::Merge, 0, "r", 4, 0),
            false,
            45
        )
        .unwrap()
        .is_none());
    store.with_conn(|conn| {
        let executions: i64 = conn.query_row("SELECT COUNT(*) FROM llm_attempt WHERE consult_id='ct-ambiguity'", [], |r| r.get(0))?;
        let state: String = conn.query_row("SELECT state FROM request_execution WHERE consult_id='ct-ambiguity' AND request_key='r'", [], |r| r.get(0))?;
        assert_eq!(executions, 3);
        assert_eq!(state, "failed");
        Ok(())
    }).unwrap();
}
