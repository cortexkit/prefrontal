use super::*;
use rusqlite::ffi;
use std::collections::BTreeMap;
use std::ffi::{c_void, CStr};

const POSTS: i64 = 23_000;

fn seed_history(store: &AlfonsoCoreStore, room: &str) -> (i64, u64) {
    seed_members(store, room);
    let first_post = seed_old_posts(store, room, POSTS, 1_000);
    let last_post = first_post + POSTS - 1;
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        tx.execute(
            "UPDATE room_events SET hub_seq=seq WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3",
            params![room, first_post, last_post],
        )?;
        tx.execute(
            "INSERT INTO room_hub_receipt(room_id,event_id,hub_seq,outcome)
             SELECT room_id,event_id,hub_seq,'applied' FROM room_events
             WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3",
            params![room, first_post, last_post],
        )?;
        tx.execute(
            "INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome,finished_at)
             SELECT room_id,author_session_id,event_id,event_id,'fingerprint','committed',created_at
             FROM room_events WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3 AND seq % 7 = 0",
            params![room, first_post, last_post],
        )?;
        // Keep both recipient approvals and the inbox history they produced.
        tx.execute(
            "WITH offsets(n) AS (VALUES(1),(2),(3),(4),(5),(6),(7),(8),(9))
             INSERT INTO room_hub_recipient(room_id,seq,agent_id,hub_seq,posted_at,deferred_at,
                 wake,break_through,urgent,urgent_user_mention,status)
             SELECT room_id,seq,'agent-'||((seq+n)%39),hub_seq,created_at,created_at,0,0,0,0,'approved'
             FROM room_events CROSS JOIN offsets WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3",
            params![room, first_post, last_post],
        )?;
        tx.execute(
            "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                 family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,terminal_at_ms)
             SELECT 'room-item-'||id,'system','room_post','head',agent_id,'room_post','room-key-'||id,
                 '{}','ride',posted_at,'landed',posted_at,posted_at
             FROM room_hub_recipient WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3",
            params![room, first_post, last_post],
        )?;
        tx.execute(
            "INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,
                 idempotency_key,equality_hash,item_id,result_json)
             SELECT principal,delegated_source,target_kind,target_id,idempotency_key,'hash',item_id,'{}'
             FROM inbox_item",
            [],
        )?;
        tx.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<70)
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                 author_session_id,body_json,created_at,author_agent_id,hub_seq)
             SELECT ?1,?2+i,'signal','member','opencode','seat-1',json_object('kind','ACK'),1600,'agent-1',?2+i FROM n",
            params![room, last_post],
        )?;
        let head: i64 = tx.query_row(crate::rooms::ROOM_HEAD_SEQ_SQL, [room], |r| r.get(0))?;
        tx.execute(
            "INSERT INTO room_hub_subject(room_id,subject,received_through) VALUES (?1,?2,?3)",
            params![room, hub_room_subject(room)?, head],
        )?;
        tx.execute("UPDATE room_hub_store SET received_through=?1 WHERE singleton=1", [head])?;
        tx.execute_batch("ANALYZE")?;
        tx.commit()?;
        Ok((first_post, u64::try_from(head).unwrap()))
    }).unwrap()
}

struct StatementSample {
    sql: String,
    expanded: String,
    ns: u64,
    vm_steps: i32,
    fullscan_steps: i32,
}

unsafe extern "C" fn sample_statement(
    _: u32,
    samples: *mut c_void,
    statement: *mut c_void,
    elapsed: *mut c_void,
) -> i32 {
    let stmt = statement.cast();
    let sql = ffi::sqlite3_sql(stmt);
    if sql.is_null() {
        return 0;
    }
    let expanded = ffi::sqlite3_expanded_sql(stmt);
    if !expanded.is_null() {
        (*samples.cast::<Vec<StatementSample>>()).push(StatementSample {
            sql: CStr::from_ptr(sql).to_string_lossy().into_owned(),
            expanded: CStr::from_ptr(expanded).to_string_lossy().into_owned(),
            ns: *elapsed.cast::<u64>(),
            vm_steps: ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_VM_STEP, 1),
            fullscan_steps: ffi::sqlite3_stmt_status(stmt, ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP, 1),
        });
        ffi::sqlite3_free(expanded.cast());
    }
    0
}

fn profile_delivery(
    store: &AlfonsoCoreStore,
    delivery: &HubRoomDelivery,
    opened: &HubRoomOpen,
    samples: &mut Vec<StatementSample>,
) {
    let context = (samples as *mut Vec<StatementSample>).cast();
    let set_trace = |conn: &Connection, enable| {
        let (mask, callback) = if enable {
            (
                ffi::SQLITE_TRACE_PROFILE,
                Some(sample_statement as unsafe extern "C" fn(_, _, _, _) -> _),
            )
        } else {
            (0, None)
        };
        let result =
            unsafe { ffi::sqlite3_trace_v2(conn.handle(), mask as u32, callback, context) };
        assert_eq!(result, ffi::SQLITE_OK);
        Ok(())
    };
    store
        .with_conn(|conn| {
            // SQLite VM counters survive statement reset. Discard the seed
            // statements so their work cannot get charged to the delivery.
            conn.flush_prepared_statement_cache();
            set_trace(conn, true)
        })
        .unwrap();
    store.take_max_writer_hold_for_rehearsal();
    let outcome = store.hub_room_intake(delivery, opened, 20_000);
    let hold = store.take_max_writer_hold_for_rehearsal();
    store.with_conn(|conn| set_trace(conn, false)).unwrap();
    assert_eq!(outcome.unwrap(), HubIntake::Applied);
    println!("writer hold: {hold:?}");
}

fn explain_delivery(store: &AlfonsoCoreStore, samples: &[StatementSample]) {
    // Expand the actual bindings before EXPLAIN so partial indexes and any
    // value-specific plans are visible. Group identical plans for readability.
    store.with_conn(|conn| {
        let rc = unsafe {
            ffi::sqlite3_db_config(conn.handle(), ffi::SQLITE_DBCONFIG_TRIGGER_EQP, 1, std::ptr::null_mut::<i32>())
        };
        assert_eq!(rc, ffi::SQLITE_OK);
        let mut statements = BTreeMap::new();
        for sample in samples {
            let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {}", sample.expanded))?
                .query_map([], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let (count, ns, vm_steps, fullscan_steps) = statements
                .entry((&sample.sql, plan)).or_insert((0, 0, 0, 0));
            *count += 1;
            *ns += sample.ns;
            *vm_steps += i64::from(sample.vm_steps);
            *fullscan_steps += i64::from(sample.fullscan_steps);
        }
        for ((sql, plan), (count, ns, vm_steps, fullscan_steps)) in statements {
            let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
            println!("{count} × {sql}: {:.3} ms total, {vm_steps} VM steps, {fullscan_steps} fullscan steps; {plan:?}", ns as f64 / 1e6);
        }
        Ok(())
    }).unwrap();
}

#[test]
fn hub_post_writer_work_is_bounded_with_retained_receipts_and_inbox_history() {
    // Drop the writer before its callback buffer, including on panic.
    let mut samples = Vec::new();
    let (_dir, store, owner) = fixture("hub-intake-delivery-profile", 170);
    let room = room_id(0);
    let (first_post, previous) = seed_history(&store, &room);
    let (delivery, opened) = message(&room, previous + 1, previous, post(owner, Some(first_post)));
    profile_delivery(&store, &delivery, &opened, &mut samples);
    assert!(samples.iter().any(|sample| sample.sql == "COMMIT"));
    explain_delivery(&store, &samples);

    let steps: i64 = samples
        .iter()
        .map(|sample| i64::from(sample.vm_steps))
        .sum();
    assert!(
        steps < 50_000,
        "one hub post ran {steps} VM steps under the writer"
    );
    assert_eq!(store.hub_room_checkpoint().unwrap(), delivery.stream_seq);
    store.with_read(|conn| {
        let (receipt_seq, outcome): (u64, String) = conn.query_row(
            "SELECT hub_seq,outcome FROM room_hub_receipt WHERE room_id=?1 AND event_id=?2",
            params![room, format!("event-{}", delivery.stream_seq)],
            |r| Ok((crate::sql_int::get(r, 0)?, r.get(1)?)),
        )?;
        assert_eq!((receipt_seq, outcome.as_str()), (delivery.stream_seq, "applied"));
        let recipients: i64 = conn.query_row(
            "SELECT count(*) FROM room_hub_recipient WHERE room_id=?1 AND seq=?2 AND status='unknown'",
            params![room, i64::try_from(delivery.stream_seq).unwrap()],
            |r| r.get(0),
        )?;
        assert_eq!(recipients, 39);
        Ok(())
    }).unwrap();
}
