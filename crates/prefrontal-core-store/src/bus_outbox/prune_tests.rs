use super::*;

fn fixture(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

#[test]
fn outbox_prune_deletes_oldest_in_small_batches_before_expiring_quarantine_evidence() {
    let (_dir, store) = fixture("outbox-prune-batches");
    // Insert newest first so deleting by row id alone doesn't pass the ordering check.
    // Each expired outbox row also has evidence in bus_quarantine.
    const ROWS: usize = 1_003;
    const CUTOFF: i64 = ROWS as i64 + 1;
    store.with_conn(|conn| {
        conn.execute(
            "WITH RECURSIVE n(age) AS (VALUES(?1) UNION ALL SELECT age-1 FROM n WHERE age>1)
             INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at,published_at,stream_seq,quarantined_at)
             SELECT 'published-'||age,'room','ck.room','room_events','room',1,age,age,NULL FROM n
             UNION ALL SELECT 'quarantined-'||age,'room',NULL,'room_events','room',1,NULL,NULL,age FROM n
             UNION ALL SELECT 'at-cutoff','room','ck.room','room_events','room',1,?1+1,?1+1,NULL
             UNION ALL SELECT 'pending','room',NULL,'room_events','room',1,NULL,NULL,NULL",
            [ROWS as i64],
        )?;
        conn.execute_batch(
            "INSERT INTO bus_quarantine(msg_id,family,reason,created_at)
             SELECT msg_id,'room','bad',coalesce(published_at,quarantined_at)
             FROM bus_outbox WHERE msg_id!='pending';
             CREATE TEMP TABLE prune_audit(kind TEXT, age INTEGER, msg_id TEXT UNIQUE);
             CREATE TEMP TRIGGER audit_outbox_prune AFTER DELETE ON bus_outbox BEGIN
               INSERT INTO prune_audit VALUES (CASE WHEN old.published_at IS NULL THEN 'terminal' ELSE 'published' END,
                   coalesce(old.published_at,old.quarantined_at),old.msg_id);
             END;
             CREATE TEMP TRIGGER audit_quarantine_prune AFTER DELETE ON bus_quarantine BEGIN
               SELECT RAISE(ABORT,'outbox evidence pruned before its row') WHERE EXISTS (
                 SELECT 1 FROM bus_outbox WHERE msg_id=old.msg_id);
               INSERT INTO prune_audit VALUES ('evidence',old.created_at,'evidence-'||old.msg_id);
             END;",
        )
    }).unwrap();

    let before = store.writer_access_call_count();
    assert_eq!(store.bus_prune(OUTBOX_RETENTION_MS).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), before);
    store
        .with_read(|conn| {
            for (sql, index) in [
                (PRUNE_OUTBOX_SQL, "bus_outbox_published_range"),
                (WARM_OUTBOX_SQL, "bus_outbox_published_range"),
                (WARM_OUTBOX_SQL, "sqlite_autoindex_bus_outbox_1"),
                (WARM_OUTBOX_SQL, "bus_outbox_object"),
                (PRUNE_QUARANTINED_OUTBOX_SQL, "bus_outbox_quarantined_prune"),
                (PRUNE_QUARANTINE_SQL, "bus_quarantine_created_at"),
            ] {
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(params![CUTOFF, PRUNE_BATCH], |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter()
                        .any(|step| step.starts_with("SEARCH ") && step.contains(index)),
                    "missing seek on {index}: {plan:?}"
                );
                assert!(
                    !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                    "batch uses a sort: {plan:?}"
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.bus_prune(OUTBOX_RETENTION_MS + CUTOFF).unwrap(),
        4 * ROWS
    );
    // Two outbox passes, then one evidence pass of twice the size. Stating the
    // limit independently makes this fail if pruning returns to batches of 512 rows.
    const LIMIT: usize = 32;
    assert_eq!(
        store.writer_access_call_count() - before,
        2 * ROWS.div_ceil(LIMIT) + (2 * ROWS).div_ceil(LIMIT)
    );
    store
        .with_conn(|conn| {
            let mut stmt = conn.prepare("SELECT kind,age FROM prune_audit ORDER BY rowid")?;
            let audit = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut offset = 0;
            for (kind, copies) in [("published", 1), ("terminal", 1), ("evidence", 2)] {
                let ages = (1..=ROWS as i64)
                    .flat_map(|age| std::iter::repeat_n(age, copies))
                    .collect::<Vec<_>>();
                for expected in ages.chunks(LIMIT) {
                    let mut actual = audit[offset..offset + expected.len()]
                        .iter()
                        .map(|(phase, age)| {
                            assert_eq!(phase, kind);
                            *age
                        })
                        .collect::<Vec<_>>();
                    // SQLite can delete by rowid within a batch. Only the choice of
                    // rows in each independently committed batch is ordered.
                    actual.sort_unstable();
                    assert_eq!(actual, expected);
                    offset += expected.len();
                }
            }
            assert_eq!(audit.len(), offset);
            assert_eq!(
                conn.query_row("SELECT count(*) FROM bus_outbox", [], |r| r
                    .get::<_, i64>(0))?,
                2
            );
            assert_eq!(
                conn.query_row("SELECT msg_id FROM bus_quarantine", [], |r| r
                    .get::<_, String>(0))?,
                "at-cutoff"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(store.bus_pending().unwrap().unwrap().msg_id, "pending");
}

#[test]
#[ignore = "measurement: writes several hundred MiB of outbox bodies to disk"]
fn outbox_prune_measures_writer_holds_at_max_payload_size() {
    const ROWS: usize = 545;
    let payload = crate::fed_handoff::MAX_BODY_BYTES;
    for batch in [512, PRUNE_BATCH] {
        let (_dir, store) = fixture("outbox-prune-max-body");
        store
            .with_conn(|conn| {
                conn.execute(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,
                   created_at,published_at,stream_seq,payload_json)
                 SELECT 'published-'||i,'fed_handoff','ck.test','handoff','test',1,
                   ((i * 13) % ?1) + 1,i,json_quote(printf('%.*c',?2-2,'x')) FROM n",
                    params![ROWS as i64, payload as i64],
                )?;
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            })
            .unwrap();
        let mut removed = 0;
        let mut holds = Vec::new();
        while removed < ROWS {
            let start = std::time::Instant::now();
            let count = store
                .prune_batch(PRUNE_OUTBOX_SQL, ROWS as i64 + 1, batch)
                .unwrap();
            holds.push(start.elapsed());
            assert_ne!(count, 0);
            removed += count;
        }
        assert_eq!(removed, ROWS);
        holds.sort_unstable();
        println!("{ROWS} rows of {payload} bytes, limit {batch}: {} holds; median {:?}, max {:?}, total {:?}",
            holds.len(), holds[holds.len()/2], holds.last().unwrap(), holds.iter().sum::<std::time::Duration>());
    }
}
