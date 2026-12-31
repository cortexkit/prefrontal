use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::Connection;

const NOW: i64 = 100 * 86_400_000;

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    fixture_with_sizes(&[("group-a", 2), ("group-b", 3)])
}

fn fixture_with_sizes(sizes: &[(&str, usize)]) -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("attempt-prune-planning");
    let store = open_migrated_for_tests(&dev_descriptor(
        "attempt-prune-planning",
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        for &(id, size) in sizes {
            tx.execute("INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional,caller_project_id_provisional_since) VALUES (?1,'verdict','test','/tmp','{}','{}','done',1,1,'/tmp','fixture-project',0,NULL)", [id])?;
            for n in 0..size {
                let attempt = format!("{id}-{n}");
                tx.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES (?1,?2,'verdict','fanout',0,?1,1,0,'d',?1,?1,'replied',1,1)", params![attempt,id])?;
            }
        }
        tx.commit()
    }).unwrap();
    assert_eq!(
        store.backfill_terminal_consult_usage(10).unwrap(),
        sizes.len()
    );
    (scratch, store)
}

#[test]
fn raw_attempt_candidates_keep_only_eligible_groups_and_preserve_pages() {
    let (scratch, store) = fixture_with_sizes(&[
        ("00-fanout", 40),
        ("01-refired", 1),
        ("02-live", 1),
        ("03-no-proof", 1),
        ("04-recent", 1),
        ("10-terminal", 2),
        ("20-parentless", 3),
        ("30-terminal", 1),
    ]);
    let external = Connection::open(scratch.join("store.db")).unwrap();
    external.execute_batch(
        "PRAGMA foreign_keys=OFF;
         DELETE FROM consult WHERE consult_id='20-parentless';
         DELETE FROM consult_read_revision WHERE consult_id='20-parentless';
         UPDATE consult SET phase='fanout' WHERE consult_id='02-live';
         DELETE FROM consult_terminal_tombstone WHERE consult_id IN ('03-no-proof','04-recent');
         INSERT INTO consult_terminal_tombstone VALUES
             ('04-recent','done','test',8640000000,1), ('05-empty','done','test',1,1);
         INSERT INTO campaign (campaign_id,phase,created_at,updated_at,refired_from) VALUES
             ('00-fanout','done',1,1,NULL), ('successor','done',1,1,'01-refired');
         INSERT INTO campaign_fanout_plan (campaign_id,round,plan_json,plan_fingerprint,created_at)
             VALUES ('00-fanout',1,'[]','plan',1);
         INSERT INTO campaign_fanout_send (campaign_id,round,slot,ordinal,route_spec_json,send_payload_json,
             spec_fingerprint,identity_hash,created_at,attempt_id)
             VALUES ('00-fanout',1,0,0,'{}','{}','send','identity',1,'00-fanout-9');",
    ).unwrap();

    let cutoff = terminal_cutoff(NOW, 7);
    store
        .with_read(|conn| {
            let mut stmt = conn.prepare(RAW_ATTEMPT_CANDIDATES_SQL)?;
            let candidates = stmt
                .query_map(params![cutoff, 128, ""], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect::<rusqlite::Result<Vec<(String, i64)>>>()?;
            assert_eq!(
                candidates
                    .iter()
                    .map(|(id, count)| (id.as_str(), *count))
                    .collect::<Vec<_>>(),
                [("10-terminal", 2), ("20-parentless", 3), ("30-terminal", 1)]
            );
            // The reference is last in session-ID order: checking it once per
            // attempt would walk the 40-row group 40 times instead of once.
            let steps = stmt.get_status(rusqlite::StatementStatus::VmStep);
            assert!(steps < 2_000, "candidate selector took {steps} VM steps");
            Ok(())
        })
        .unwrap();

    for (id, count, next) in [
        ("10-terminal", 2, Some("10-terminal")),
        ("20-parentless", 3, Some("20-parentless")),
        ("30-terminal", 1, None),
    ] {
        let plan = store.plan_raw_consult_attempt_prune(cutoff, 2).unwrap();
        assert_eq!(plan.groups.len(), 1);
        assert_eq!(
            (plan.groups[0].0.as_str(), plan.groups[0].1.attempt_count),
            (id, count)
        );
        assert_eq!(plan.next_cursor.as_deref(), next);
        *store.raw_attempt_prune_cursor.lock().unwrap() = plan.next_cursor;
    }
}

struct Trace<'a> {
    store: &'a AlfonsoCoreStore,
    statements: Vec<(String, bool)>,
}

unsafe extern "C" fn trace_statement(
    _: u32,
    context: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
) -> i32 {
    let trace = &mut *context.cast::<Trace<'_>>();
    let sql = rusqlite::ffi::sqlite3_sql(statement.cast());
    if !sql.is_null() {
        trace.statements.push((
            std::ffi::CStr::from_ptr(sql).to_string_lossy().into_owned(),
            trace.store.writer_is_held_for_test(),
        ));
    }
    0
}

#[test]
fn attempt_prune_selects_use_reader_and_each_group_releases_writer() {
    let (_scratch, store) = fixture();
    store.set_store_timing_enabled_for_test(true);
    let mut trace = Box::new(Trace {
        store: &store,
        statements: Vec::new(),
    });
    let context = (&mut *trace as *mut Trace<'_>) as usize;
    let install = |conn: &Connection| {
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_PROFILE as u32,
                    Some(trace_statement),
                    context as *mut std::ffi::c_void,
                )
            },
            rusqlite::ffi::SQLITE_OK
        );
        Ok(())
    };
    store.with_conn(install).unwrap();
    store.with_read(install).unwrap();
    let before = store.writer_access_call_count();
    let deleted = store.prune_raw_consult_attempts(NOW, 7, 128);
    let writer_entries = store.writer_access_call_count() - before;
    let second = store.prune_raw_consult_attempts(NOW + 600_000, 7, 128);
    let uninstall = |conn: &Connection| {
        unsafe {
            rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
        }
        Ok(())
    };
    store.with_conn(uninstall).unwrap();
    store.with_read(uninstall).unwrap();
    assert_eq!(deleted.unwrap(), 5);
    assert_eq!(second.unwrap(), 0);
    assert_eq!(
        writer_entries, 3,
        "diagnostics and one writer entry per group"
    );

    for query in [
        RAW_ATTEMPT_DIAGNOSTICS_SQL,
        RAW_ATTEMPT_CANDIDATES_SQL,
        ATTEMPT_READ_AHEAD_SQL,
    ] {
        let selects: Vec<_> = trace
            .statements
            .iter()
            .filter(|(sql, _)| sql == query)
            .collect();
        assert!(!selects.is_empty(), "did not exercise {query}");
        assert!(
            selects.iter().all(|(_, writer)| !writer),
            "SELECT held the writer: {selects:?}"
        );
    }
    assert_eq!(
        trace
            .statements
            .iter()
            .filter(|(sql, _)| sql == RAW_ATTEMPT_DIAGNOSTICS_SQL)
            .count(),
        1,
        "the second prune tick must not repeat the diagnostics census"
    );
    let mut transaction = false;
    let mut deletes = 0;
    let mut delete_transactions = 0;
    let mut read_ahead = false;
    for (sql, writer) in &trace.statements {
        if !writer {
            read_ahead |= sql == ATTEMPT_READ_AHEAD_SQL;
            continue;
        }
        if sql == "BEGIN IMMEDIATE" {
            assert!(!transaction);
            transaction = true;
            deletes = 0;
        } else if sql.starts_with("DELETE FROM llm_attempt") {
            assert!(transaction);
            deletes += 1;
            assert_eq!(deletes, 1, "two groups shared a writer transaction");
            assert!(
                std::mem::take(&mut read_ahead),
                "the group's pages weren't read before its delete"
            );
        } else if sql == "COMMIT" && transaction {
            assert!(transaction);
            delete_transactions += deletes;
            transaction = false;
        }
    }
    assert!(!transaction);
    assert_eq!(delete_transactions, 2);
}

#[test]
fn the_read_ahead_of_a_group_reads_no_whole_table() {
    let (_scratch, store) = fixture();
    let plan = |sql: &str| {
        store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(["consult"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    let steps = plan(ATTEMPT_READ_AHEAD_SQL);
    // Only the group's own attempts, once materialized, are walked in full.
    assert!(
        steps
            .iter()
            .all(|step| !step.starts_with("SCAN ") || step == "SCAN a"),
        "{steps:?}"
    );

    // A new computer has no snapshot index until its background build ends.
    assert!(!store.consult_snapshot_indexes_ready().unwrap());
    store.prepare_consult_snapshot_indexes().unwrap();
    assert_eq!(
        plan(SNAPSHOT_INDEX_READ_AHEAD_SQL),
        ["SEARCH llm_attempt USING COVERING INDEX llm_attempt_snapshot_static_idx (consult_id=?)"]
    );
    assert_eq!(store.prune_raw_consult_attempts(NOW, 7, 128).unwrap(), 5);
}

#[test]
fn raw_attempt_diagnostics_find_faults_on_their_own_interval() {
    let (scratch, store) = fixture_with_sizes(&[("group-a", 2), ("group-b", 3), ("history", 256)]);
    assert!(super::tests::capture_orphan_diagnostics(|| {
        assert_eq!(store.prune_raw_consult_attempts(10, 7, 128).unwrap(), 0);
    })
    .iter()
    .all(|message| !message.contains("WARN:")));
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO campaign (campaign_id,phase,created_at,updated_at) VALUES ('group-a','done',1,1);
         INSERT INTO campaign_fanout_plan (campaign_id,round,plan_json,plan_fingerprint,created_at) VALUES ('group-a',1,'[]','plan',1);
         INSERT INTO campaign_fanout_send (campaign_id,round,slot,ordinal,route_spec_json,send_payload_json,spec_fingerprint,identity_hash,created_at,attempt_id) VALUES ('group-a',1,0,0,'{}','{}','send','identity',1,'group-a-0');
         INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES ('orphan','verdict','test','/tmp','{}','{}','fanout',1,1,'/tmp','fixture-project',0);
         INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES ('orphan-0','orphan','verdict','fanout',0,'orphan-0',1,0,'d','orphan-0','orphan-0','replied',1,1);"
    )).unwrap();
    // Reproduce a legacy orphan without bypassing the store's configured constraints.
    Connection::open(scratch.join("store.db"))
        .unwrap()
        .execute_batch("PRAGMA foreign_keys=OFF; DELETE FROM consult WHERE consult_id='orphan';")
        .unwrap();
    let cutoff = terminal_cutoff(NOW, 7);
    let messages = super::tests::capture_orphan_diagnostics(|| {
        store
            .run_raw_attempt_diagnostics(10 + RAW_ATTEMPT_DIAGNOSTICS_INTERVAL_MS - 1, cutoff, 128)
            .unwrap();
    });
    assert!(messages.is_empty());
    let messages = super::tests::capture_orphan_diagnostics(|| {
        store
            .run_raw_attempt_diagnostics(10 + RAW_ATTEMPT_DIAGNOSTICS_INTERVAL_MS, cutoff, 128)
            .unwrap();
    });
    assert!(
        messages
            .iter()
            .any(|message| message.contains("WARN:") && message.contains("consult_id=orphan")),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|message| message
                .contains("consult_id=group-a reason=campaign_fanout_send_reference")),
        "{messages:?}"
    );
    assert_eq!(store.prune_raw_consult_attempts(NOW, 7, 128).unwrap(), 3);
    assert_eq!(store.prune_raw_consult_attempts(NOW, 7, 128).unwrap(), 256);
    let remaining = store
        .with_read(|conn| {
            let mut stmt =
                conn.prepare("SELECT attempt_id FROM llm_attempt ORDER BY attempt_id")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(remaining, ["group-a-0", "group-a-1", "orphan-0"]);
}

#[test]
fn attempt_prune_rechecks_summary_without_blocking_unchanged_groups() {
    let (_scratch, store) = fixture();
    let plan = store
        .plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 128)
        .unwrap();
    assert_eq!(plan.groups.len(), 2);
    assert!(plan
        .groups
        .iter()
        .all(|(_, inputs)| inputs.revision.is_some() && inputs.parentless_attempts.is_empty()));
    // Keep row counts identical: a count-only recheck would miss this mismatch.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET usage_json='{}' WHERE attempt_id='group-a-0'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(
        store
            .apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 128)
            .unwrap(),
        3
    );
    assert_eq!(
        store
            .with_read(
                |conn| conn.query_row("SELECT count(*) FROM llm_attempt", [], |row| row
                    .get::<_, i64>(0))
            )
            .unwrap(),
        2
    );
}

#[test]
fn retention_parentless_attempt_recheck_compares_exact_usage_inputs() {
    for changed in [false, true] {
        let (scratch, store) = fixture();
        let external = Connection::open(scratch.path().join("store.db")).unwrap();
        external
            .execute_batch(
                "PRAGMA foreign_keys=OFF;
             DELETE FROM consult WHERE consult_id='group-a';
             DELETE FROM consult_read_revision WHERE consult_id='group-a';",
            )
            .unwrap();
        let plan = store
            .plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 128)
            .unwrap();
        let (_, inputs) = plan.groups.iter().find(|(id, _)| id == "group-a").unwrap();
        assert!(inputs.revision.is_none());
        assert_eq!(inputs.parentless_attempts.len(), 2);
        if changed {
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE llm_attempt SET usage_json='{}' WHERE attempt_id='group-a-0'",
                        [],
                    )
                    .map(|_| ())
                })
                .unwrap();
        }
        assert_eq!(
            store
                .apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 128)
                .unwrap(),
            if changed { 3 } else { 5 }
        );
    }
}

#[test]
fn attempt_prune_rechecks_terminal_phase_without_blocking_unchanged_groups() {
    let (scratch, store) = fixture();
    let plan = store
        .plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 128)
        .unwrap();
    assert_eq!(plan.groups.len(), 2);
    let external = Connection::open(scratch.path().join("store.db")).unwrap();
    external
        .execute(
            "UPDATE consult SET phase='fanout' WHERE consult_id='group-a'",
            [],
        )
        .unwrap();
    assert_eq!(
        store
            .apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 128)
            .unwrap(),
        3
    );
    assert_eq!(
        store
            .with_read(
                |conn| conn.query_row("SELECT count(*) FROM llm_attempt", [], |row| row
                    .get::<_, i64>(0))
            )
            .unwrap(),
        2
    );
}

#[test]
fn attempt_prune_rechecks_new_fanout_reference_before_deleting_whole_group() {
    let (_scratch, store) = fixture();
    store.with_conn(|conn| conn.execute("INSERT INTO campaign (campaign_id,phase,created_at,updated_at) VALUES ('group-a','done',1,1)", []).map(|_| ())).unwrap();
    let plan = store
        .plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 128)
        .unwrap();
    assert_eq!(plan.groups.len(), 2);
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO campaign_fanout_plan (campaign_id,round,plan_json,plan_fingerprint,created_at) VALUES ('group-a',1,'[]','plan',1);
         INSERT INTO campaign_fanout_send (campaign_id,round,slot,ordinal,route_spec_json,send_payload_json,spec_fingerprint,identity_hash,created_at,attempt_id) VALUES ('group-a',1,0,0,'{}','{}','send','identity',1,'group-a-0');"
    )).unwrap();
    assert_eq!(
        store
            .apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 128)
            .unwrap(),
        3
    );
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT count(*) FROM llm_attempt WHERE consult_id='group-a'",
                [],
                |row| row.get::<_, i64>(0)
            ))
            .unwrap(),
        2
    );
}

#[test]
fn attempt_prune_does_not_defer_plan_after_unrelated_write() {
    use prefrontal_core::manager::ManagerTaskStore;
    let (_scratch, store) = fixture();
    let plan = store
        .plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 128)
        .unwrap();
    store
        .save_module_config("unrelated-prune-test", "true", NOW)
        .unwrap();
    assert_eq!(
        store
            .apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 128)
            .unwrap(),
        5
    );
}

#[test]
fn attempt_prune_rechecks_every_retained_summary_input() {
    for mutation in [
        "UPDATE consult_usage_summary SET anomaly_rows=anomaly_rows+1 WHERE consult_id='group-a'",
        "UPDATE consult_usage_model SET calls=calls+1 WHERE consult_id='group-a'",
        "UPDATE consult_terminal_tombstone SET terminal_reason='changed' WHERE consult_id='group-a'",
        "UPDATE llm_attempt SET model_key='changed' WHERE attempt_id='group-a-0'",
        "UPDATE llm_attempt SET created_at=2 WHERE attempt_id='group-a-0'",
    ] {
        let (_scratch, store) = fixture();
        let plan = store.plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 128).unwrap();
        // Model a legacy writer bypassing today's immutable-proof triggers.
        // The apply phase must still reject proof edits after reader validation.
        store.with_conn(|conn| conn.execute_batch(
            "DROP TRIGGER consult_usage_summary_immutable;
             DROP TRIGGER consult_usage_model_immutable;
             DROP TRIGGER consult_terminal_tombstone_immutable;"
        )).unwrap();
        store.with_conn(|conn| conn.execute(mutation, []).map(|_| ())).unwrap();
        assert_eq!(store.apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 128).unwrap(), 3,
            "changed validation inputs must defer only their own group: {mutation}");
    }
}

#[test]
fn retention_attempt_group_recheck_cost_and_index_plan() {
    let (_scratch, store) = fixture_with_sizes(&[("group-a", 140), ("group-b", 2048)]);
    let plan = store
        .plan_raw_consult_attempt_prune(terminal_cutoff(NOW, 7), 4096)
        .unwrap();
    store
        .with_read(|conn| {
            let details = conn
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {ATTEMPT_VALIDATION_INPUTS_SQL}"
                ))?
                .query_map(["group-b"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                details.iter().any(|d| d.contains(
                    "SEARCH llm_attempt USING INDEX llm_attempt_consult_session_idx (consult_id=?)"
                )),
                "{details:?}"
            );
            assert!(
                !details
                    .iter()
                    .any(|d| d.contains("SCAN llm_attempt") || d.contains("TEMP B-TREE")),
                "{details:?}"
            );
            eprintln!("retention attempt input plan: {details:?}");
            for sql in [
                "SELECT model_key,usage_json,created_at FROM llm_attempt WHERE consult_id='group-b' ORDER BY created_at,attempt_id",
                "SELECT MIN(next_action_at) FROM llm_attempt WHERE consult_id='group-b' AND state IN ('prepared','sent','canceling')",
                "DELETE FROM llm_attempt WHERE consult_id='group-b'",
                "DELETE FROM consult_evidence WHERE consult_id='group-b'",
            ] {
                let details = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if sql.starts_with("DELETE FROM llm_attempt") {
                    assert!(details.iter().any(|d| d.contains(
                        "SEARCH consult_pause_attempt USING COVERING INDEX consult_pause_attempt_attempt_idx (attempt_id=?)"
                    )), "{details:?}");
                    assert!(!details.iter().any(|d| d.contains("SCAN consult_pause_attempt")), "{details:?}");
                }
                eprintln!("retention group plan sql={sql}: {details:?}");
            }
            Ok(())
        })
        .unwrap();
    for (id, expected) in &plan.groups {
        store
            .with_conn(|conn| {
                let start = std::time::Instant::now();
                let current = attempt_validation_inputs(conn, id)?;
                assert!(current == *expected);
                eprintln!(
                    "retention attempt recheck rows={} elapsed_us={}",
                    current.attempt_count,
                    start.elapsed().as_micros()
                );
                Ok(())
            })
            .unwrap();
    }
    store.set_store_timing_enabled_for_test(true);
    assert_eq!(
        store
            .apply_raw_consult_attempt_prune(plan, terminal_cutoff(NOW, 7), 4096)
            .unwrap(),
        2188
    );
    for (label, count, _wait, execution) in store.access_timing.totals_for_probe() {
        if label.contains("apply_raw_consult_attempt_prune") {
            eprintln!(
                "retention group writer label={label} calls={count} execution_us={}",
                execution.as_micros()
            );
        }
    }
}

/// Consults whose usage summary never validates sort ahead of a valid one and
/// outnumber the page. Each pass must continue after the groups it already
/// examined, so the valid group behind them is still reached and pruned.
#[test]
fn invalid_summaries_ahead_of_the_page_do_not_stall_later_groups() {
    let (_scratch, store) =
        fixture_with_sizes(&[("bad-0", 1), ("bad-1", 1), ("bad-2", 1), ("zz-good", 1)]);
    store
        .with_conn(|conn| {
            // Model a summary that a later correction made stale: the stored
            // count no longer matches the attempts, so validation fails.
            conn.execute_batch(
                "DROP TRIGGER consult_usage_summary_immutable;
                 UPDATE consult_usage_summary SET attempt_count=attempt_count+1
                 WHERE consult_id LIKE 'bad-%';",
            )
        })
        .unwrap();
    let remaining = |id: &str| -> i64 {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM llm_attempt WHERE consult_id=?1",
                    [id],
                    |r| r.get(0),
                )
            })
            .unwrap()
    };
    for _ in 0..3 {
        store.prune_raw_consult_attempts(NOW, 7, 2).unwrap();
    }
    assert_eq!(
        remaining("zz-good"),
        0,
        "the valid group behind the invalid ones was never pruned"
    );
    for bad in ["bad-0", "bad-1", "bad-2"] {
        assert_eq!(
            remaining(bad),
            1,
            "{bad} has an invalid summary and must be kept"
        );
    }
}

/// Once every terminal consult has a summary, the retention pass's backfill
/// finds nothing and must not acquire the database writer connection to learn that.
#[test]
fn completed_usage_backfill_takes_no_writer() {
    let (_scratch, store) = fixture();
    let before = store.writer_access_call_count();
    assert_eq!(store.backfill_terminal_consult_usage(10).unwrap(), 0);
    assert_eq!(
        store.writer_access_call_count() - before,
        0,
        "an empty backfill entered the writer"
    );
}
