use super::tests::{attempt, create, TestDb};
use super::*;

#[test]
fn refresh_preflight_is_covering_and_identical_calls_do_not_write_payload_rows() {
    let db = TestDb::new("refresh-preflight");
    let store = db.open();
    create(&store, "ct_refresh", 1);
    let mut input = attempt(
        "refresh",
        "ct_refresh",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    input.send_payload_json = json!({"prompt": "x".repeat(1024 * 1024)}).to_string();
    input.payload_digest =
        prefrontal_core::consult::evidence::payload_digest(&input.send_payload_json).unwrap();
    store.prepare_llm_attempt(&input, 1).unwrap();

    for prepared in [false, true] {
        if prepared {
            store.prepare_consult_snapshot_indexes().unwrap();
            store
                .with_read(|conn| {
                    let plan = conn
                        .prepare(&format!(
                            "EXPLAIN QUERY PLAN {REFRESH_ATTEMPT_CLOCK_COVERING_SQL}"
                        ))?
                        .query_map(["refresh"], |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                        .join("\n");
                    assert!(
                        plan.contains(
                            "COVERING INDEX llm_attempt_snapshot_state_idx (attempt_id=?)"
                        ),
                        "{plan}"
                    );
                    Ok(())
                })
                .unwrap();
        }
        let before = store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        let writers = store.writer_access_call_count();
        assert!(store.refresh_llm_attempt("refresh", 10, 999).unwrap());
        assert!(!store.refresh_llm_attempt("missing", 10, 999).unwrap());
        assert_eq!(store.writer_access_call_count(), writers);
        let after = store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        assert_eq!(
            after, before,
            "identical refresh must not UPDATE the payload-bearing attempt or consult"
        );

        assert!(store.refresh_llm_attempt("refresh", 11, 999).unwrap());
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE llm_attempt SET probe_attempts=7 WHERE attempt_id='refresh'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(store.refresh_llm_attempt("refresh", 11, 999).unwrap());
        let stored = store.get_llm_attempt("refresh").unwrap().unwrap();
        assert_eq!(
            stored.probe_attempts, 0,
            "equal clock must still reset differing probe count"
        );
        assert_eq!(stored.next_action_at, 11);
        assert_eq!(stored.send_payload_json, input.send_payload_json);
        assert!(store.refresh_llm_attempt("refresh", 10, 999).unwrap());
    }
}

#[test]
fn refresh_rejects_stale_clock_and_leaves_settled_attempts_alone() {
    let db = TestDb::new("refresh-recheck");
    let store = db.open();
    create(&store, "ct_refresh", 1);
    store
        .prepare_llm_attempt(
            &attempt(
                "refresh",
                "ct_refresh",
                ConsultPhase::Classify,
                -1,
                "",
                1,
                0,
            ),
            1,
        )
        .unwrap();
    store.prepare_consult_snapshot_indexes().unwrap();
    let observed = ("prepared".to_owned(), 10, 0);
    // Change a field after the reader saw the clock, then try to publish its stale update.
    for (state, next, probes, expected) in [
        ("prepared", 12, 0, true),
        ("sent", 10, 3, true),
        ("canceling", 12, 3, false),
        ("replied", 12, 3, false),
        ("failed", 12, 3, false),
        ("superseded", 12, 3, false),
        ("dead", 12, 3, false),
        ("canceled", 12, 3, false),
    ] {
        store.with_conn(|conn| {
            conn.execute("UPDATE llm_attempt SET state=?1,next_action_at=?2,probe_attempts=?3 WHERE attempt_id='refresh'", params![state, next, probes])?;
            assert!(!read_cache::refresh_attempt_after_preflight(conn, "refresh", 11, &observed)?);
            let clock = attempt_refresh_clock(conn, REFRESH_ATTEMPT_CLOCK_COVERING_SQL, "refresh")?.unwrap();
            assert_eq!(clock, (state.into(), next, probes));
            Ok(())
        }).unwrap();
        let writers = store.writer_access_call_count();
        assert_eq!(
            store.refresh_llm_attempt("refresh", 11, 999).unwrap(),
            expected
        );
        assert_eq!(
            store.writer_access_call_count() - writers,
            usize::from(expected)
        );
    }
}

#[test]
fn out_of_order_clock_cache_patches_reload_the_latest_snapshot() {
    let db = TestDb::new("refresh-out-of-order");
    let store = db.open();
    create(&store, "panel", 1);
    store
        .prepare_llm_attempt(
            &attempt("seat", "panel", ConsultPhase::Classify, -1, "", 1, 0),
            2,
        )
        .unwrap();
    store.get_consult_snapshot("panel").unwrap().unwrap();
    store.get_consult_drive_snapshot("panel").unwrap().unwrap();
    let loads = read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get);
    let write = |before, after| {
        let (changed, patch) = store
            .with_conn(|conn| {
                read_cache::write_attempt_clock(
                    conn,
                    "seat",
                    after,
                    &("prepared".into(), before, 0),
                )
            })
            .unwrap();
        assert!(changed);
        patch.unwrap()
    };
    let first = write(10, 11);
    let second = write(11, 12);
    store.patch_attempt_clock("seat", 12, second);
    store.patch_attempt_clock("seat", 11, first);

    for snapshot in [
        store.get_consult_snapshot("panel"),
        store.get_consult_drive_snapshot("panel"),
    ] {
        assert_eq!(snapshot.unwrap().unwrap().attempts[0].next_action_at, 12);
    }
    assert_eq!(
        read_cache::SNAPSHOT_LOADS.with(std::cell::Cell::get) - loads,
        2
    );
}

#[test]
fn recovery_trigger_tracks_probe_clocks_without_board_visible_invalidation() {
    let db = TestDb::new("refresh-recovery-parity");
    let store = db.open();
    for id in ["ct_one", "ct_two", "ct_identity"] {
        create(&store, id, 1);
    }
    for (id, consult, next) in [
        ("first", "ct_one", 10),
        ("other", "ct_one", 20),
        ("second", "ct_two", 30),
    ] {
        let mut input = attempt(id, consult, ConsultPhase::Classify, -1, id, 1, 0);
        input.next_action_at = next;
        store.prepare_llm_attempt(&input, 1).unwrap();
    }
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        tx.pragma_update(None, "defer_foreign_keys", true)?;
        let conn = &tx;
        conn.execute_batch("INSERT INTO board_dependency VALUES('consult','ct_one','dependent-owner'),
                  ('consult','ct_two','dependent-owner'),('consult','ct_identity','dependent-owner');
            CREATE TEMP TABLE consult_writes(id TEXT);
            CREATE TEMP TRIGGER count_consult_write AFTER UPDATE ON consult
                  BEGIN INSERT INTO consult_writes VALUES(NEW.consult_id); END;")?;

        // Board references project consult_id, phase and updated_at in
        // board_versions::references; board_generations::attribution also reads
        // caller_directory to scope work summaries. Recovery clocks are not
        // board-visible. Changes to those four columns must still invalidate an
        // existing dependency owner, regardless of the exact counter increment.
        let operations = [
            ("another attempt holds minimum", "UPDATE llm_attempt SET next_action_at=30 WHERE attempt_id='other'", false),
            ("minimum moves later", "UPDATE llm_attempt SET next_action_at=40 WHERE attempt_id='first'", false),
            ("identical clock", "UPDATE llm_attempt SET next_action_at=30 WHERE attempt_id='other'", false),
            ("send acknowledged", "UPDATE llm_attempt SET state='sent' WHERE attempt_id='other'", false),
            ("probe moves earlier", "UPDATE llm_attempt SET next_action_at=25 WHERE attempt_id='first'", false),
            ("canceling remains live", "UPDATE llm_attempt SET state='canceling' WHERE attempt_id='first'", false),
            ("replied retires minimum", "UPDATE llm_attempt SET state='replied' WHERE attempt_id='first'", false),
            ("failed falls back to updated_at", "UPDATE llm_attempt SET state='failed' WHERE attempt_id='other'", false),
            ("superseded is terminal", "UPDATE llm_attempt SET state='superseded' WHERE attempt_id='other'", false),
            ("dead is terminal", "UPDATE llm_attempt SET state='dead' WHERE attempt_id='other'", false),
            ("canceled is terminal", "UPDATE llm_attempt SET state='canceled' WHERE attempt_id='other'", false),
            ("other consult clock", "UPDATE llm_attempt SET next_action_at=50 WHERE attempt_id='second'", false),
            ("visible phase", "UPDATE consult SET phase='gather' WHERE consult_id='ct_one'", true),
            ("visible timestamp", "UPDATE consult SET updated_at=60 WHERE consult_id='ct_one'", true),
            ("visible directory scope", "UPDATE consult SET caller_directory='/other' WHERE consult_id='ct_one'", true),
            ("visible reference identity", "UPDATE consult SET consult_id='ct_renamed' WHERE consult_id='ct_identity'", true),
        ];
        let writes = || conn.query_row("SELECT count(*) FROM consult_writes", [], |row| row.get::<_, i64>(0));
        let mut snapshots = Vec::<(Vec<(String, i64)>, i64)>::new();
            for (label, sql, visible) in operations {
                let before = writes()?;
                conn.execute(sql, [])?;
                let delta = writes()? - before;
                let queued: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM board_generation_dirty_owner WHERE agent='dependent-owner')", [], |r|r.get(0))?;
                assert_eq!(queued, visible, "board invalidation: {label}");
                conn.execute("DELETE FROM board_generation_dirty_owner", [])?;
                let clocks = conn.prepare("SELECT consult_id,recovery_order_at FROM consult ORDER BY consult_id")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                snapshots.push((clocks, delta));
            }
        assert_eq!(snapshots[0].1, 0, "another minimum must not rewrite the wide consult row");
        assert_eq!(snapshots[1].1, 1, "moving the minimum updates its consult only once");
        assert_eq!(snapshots[2].1, 0, "identical clock must not rewrite the wide consult row");
        assert_eq!(snapshots[0].0, vec![("ct_identity".into(), 1), ("ct_one".into(), 10), ("ct_two".into(), 30)]);
        assert_eq!(snapshots[1].0, vec![("ct_identity".into(), 1), ("ct_one".into(), 30), ("ct_two".into(), 30)]);
        Ok(())
    }).unwrap();
}

#[test]
fn refresh_writer_hold_by_payload_size() {
    use prefrontal_core::write_ledger::with_store_label;
    use std::time::Instant;

    let db = TestDb::new("refresh-writer-hold");
    let store = db.open();
    create(&store, "ct_refresh", 1);
    let mut minimum = attempt(
        "minimum",
        "ct_refresh",
        ConsultPhase::Classify,
        -1,
        "minimum",
        1,
        0,
    );
    minimum.next_action_at = 2;
    store.prepare_llm_attempt(&minimum, 1).unwrap();
    store.prepare_consult_snapshot_indexes().unwrap();

    for (id, prompt_bytes) in [("small", 1024), ("large", 1024 * 1024)] {
        let mut input = attempt(id, "ct_refresh", ConsultPhase::Classify, -1, id, 1, 0);
        input.send_payload_json = json!({"prompt": "x".repeat(prompt_bytes)}).to_string();
        input.payload_digest =
            prefrontal_core::consult::evidence::payload_digest(&input.send_payload_json).unwrap();
        store.prepare_llm_attempt(&input, 1).unwrap();
        const REPEATS: usize = 40;
        let started = Instant::now();
        for _ in 0..REPEATS {
            store
                .with_read(|conn| {
                    assert!(
                        attempt_refresh_clock(conn, REFRESH_ATTEMPT_CLOCK_COVERING_SQL, id)?
                            .is_some()
                    );
                    Ok(())
                })
                .unwrap();
        }
        let lookup_us = started.elapsed().as_micros();
        for (kind, delta) in [("changed", 1), ("unchanged", 0)] {
            let writer_hold = || {
                store
                    .access_timing
                    .totals_for_probe()
                    .into_iter()
                    .find(|(name, _, _, _)| name == "consult_recovery:refresh_llm_attempt")
                    .map(|(_, _, total, _)| total)
                    .unwrap_or_default()
            };
            let before = store.writer_access_call_count();
            let hold_before = writer_hold();
            let start = if delta == 1 { 10 } else { 50 };
            with_store_label("consult_recovery", || {
                for n in 1..=REPEATS {
                    assert!(store
                        .refresh_llm_attempt(id, start + delta * n as i64, 999)
                        .unwrap());
                }
            });
            let writes = store.writer_access_call_count() - before;
            assert_eq!(writes, if delta == 1 { REPEATS } else { 0 });
            println!("refresh payload_bytes={} {kind}: calls={REPEATS} writer_entries={writes} indexed_lookup_total_us={lookup_us} writer_hold_total_us={}", input.send_payload_json.len(), (writer_hold() - hold_before).as_micros());
        }
        let stored = store.get_llm_attempt(id).unwrap().unwrap();
        assert_eq!(stored.next_action_at, 50);
        assert_eq!(stored.send_payload_json, input.send_payload_json);
    }
}
