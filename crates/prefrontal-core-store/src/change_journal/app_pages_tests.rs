use super::*;

#[test]
fn room_list_journal_pages_for_named_and_shared_inputs() {
    let store = Arc::new(crate::app_read_pages_tests::migrated_store());
    store
        .seed_board_boot_agent_for_tests("head", "seat", crate::agent_registry::AgentRole::Head)
        .unwrap();
    store.with_conn(|conn| {
        crate::app_read_pages_tests::print_plan(
            conn, "SELECT r.room_id FROM json_each(?1) ids CROSS JOIN rooms r ON r.room_id=ids.value",
            [r#"["rm_pages_047"]"#],
        );
        conn.execute_batch(
            "BEGIN;
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<240)
             INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                 min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                 max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
             SELECT printf('rm_pages_%03d',i),CASE i WHEN 240 THEN 'board' ELSE 'channel' END,
                 printf('%0800d',i),'opencode','seat','active',1,0,0,0,0,1000,'start_without',1,1,1
               FROM n;
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                 SELECT room_id,1,'post','member','opencode','seat','{\"text\":\"post\"}',1 FROM rooms;
             INSERT INTO room_hub_subject(room_id,subject) VALUES ('rm_pages_047','subject/room');
             COMMIT;",
        )
    }).unwrap();
    store.prepare_room_unread_index().unwrap();
    // Measure the keyed journal read after coverage is warm; otherwise the
    // bounded warmup also publishes changes for unrelated cold rooms.
    store.warm_all_room_person_mentions(&mut 240).unwrap();
    let fast = store.watch_journal_manually(JournalOp::RoomList);
    let full = store.watch_journal_manually_full_enumeration(JournalOp::RoomList);
    for watch in [&full, &fast] {
        watch.evaluate_now(|_| ()).unwrap();
    }
    assert_eq!(fast.baseline_digests().unwrap().len(), 240);
    let measure = |watch: &JournalWatch| {
        crate::measure_pooled_reads_for_test(|| watch.evaluate_now(|_| ()).unwrap()).1
    };
    for (name, sql) in [
        ("post", "BEGIN;
            INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                VALUES('rm_pages_047',2,'post','member','opencode','seat','{\"text\":\"new\"}',2);
            INSERT INTO room_person_mention(room_id,seq,names_json,mentions)
                SELECT room_id,2,names_json,0 FROM room_person_mention_state WHERE room_id='rm_pages_047';
            UPDATE rooms SET updated_at=2 WHERE room_id='rm_pages_047';
            COMMIT;"),
        ("read mark", "INSERT INTO room_operator_read_position VALUES('rm_pages_047',2,3)"),
        ("board", "UPDATE rooms SET title='Board edited',updated_at=4 WHERE room_id='rm_pages_240'"),
        ("all", "INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active,replay_through,live_through)
                   VALUES('rm_pages_047','Repair','box',1,1,1,1)"),
    ] {
        store.with_conn(|conn| conn.execute_batch(sql)).unwrap();
        let before = measure(&full);
        let after = measure(&fast);
        assert_eq!(fast.baseline_digests(), full.baseline_digests(), "{name}");
        eprintln!("room list {name}: {before:?} -> {after:?}");
        match name {
            "post" | "read mark" => assert!(after.pages < 20 && after.pages < before.pages, "{name}: {after:?}"),
            "board" => assert!(after.pages < before.pages, "{after:?}"),
            _ => assert_eq!((after.pages, after.statements), (before.pages, before.statements)),
        }
    }
}

#[test]
fn journal_write_capture_adds_no_sql_or_page_reads() {
    let store = crate::app_read_pages_tests::migrated_store();
    store
        .with_conn(|conn| {
            conn.execute(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
                 VALUES('ask','user','seat','Question',1)", [],
    )
        })
        .unwrap();
    let measure = || {
        store.with_conn(|conn| {
        let ((steps, sql), pages) = crate::app_read_pages_tests::cold_read(conn, || {
            crate::app_read_pages_tests::traced(conn, || {
                let mut stmt = conn.prepare(
                    "UPDATE ask_requests SET context=CASE context WHEN 'one' THEN 'two' ELSE 'one' END WHERE request_id='ask'",
                ).unwrap();
                assert_eq!(stmt.execute([]).unwrap(), 1);
                stmt.get_status(rusqlite::StatementStatus::VmStep)
            })
        });
        Ok((sql.len(), pages, steps))
    }).unwrap()
    };

    let none = measure();
    let active = store
        .change_feed()
        .capture_app_ids(JournalOp::PendingAsks)
        .unwrap();
    let running = measure();
    drop(active);

    // Measure the previous table-only callback on the same writer and schema.
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "DROP TRIGGER temp.core_change_feed_touch_u_ask_requests;
         CREATE TEMP TRIGGER core_change_feed_touch_u_ask_requests AFTER UPDATE ON main.ask_requests
         BEGIN SELECT core_change_feed_touch('ask_requests'); END;",
            )
        })
        .unwrap();
    let before = measure();
    eprintln!("journal write (statements, page misses, VM steps): before {before:?}, inactive {none:?}, active {running:?}");
    assert_eq!((none.0, none.1), (before.0, before.1));
    assert_eq!((running.0, running.1), (before.0, before.1));
}
