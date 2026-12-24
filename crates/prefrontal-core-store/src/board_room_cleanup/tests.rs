use super::*;
use crate::board_test_fixture::Fixture;

const CHAT_TEXTS: usize = CLEANUP_BATCH_ROWS * 2 + 5;
const LEDGER_ROWS: usize = CLEANUP_BATCH_ROWS + 3;

fn store_with(sql: &str) -> (Fixture, AlfonsoCoreStore) {
    let fixture = Fixture::fresh();
    let store = crate::open_migrated_for_tests(&fixture.descriptor).unwrap();
    // Creates the conversion's tables; there is no board room to convert.
    store.run_board_history_conversion().unwrap();
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute_batch(sql)?;
            tx.commit()
        })
        .unwrap();
    (fixture, store)
}

fn room(id: &str, mode: &str) -> String {
    format!(
        "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
            min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
            max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
         VALUES('{id}','{mode}','{id}','opencode','session-{id}','active',1,0,0,0,0,7200000,'start_without',1,1,1);"
    )
}

/// An agent's imported board room: verified, with chat texts that no board
/// record exists for.
fn converted_room(id: &str) -> String {
    format!(
        "{room}
         INSERT INTO board_cutover_room(room_id,agent,cutoff,has_blocks,opaque_lane_revisions) VALUES('{id}','head',9,1,0);
         INSERT INTO board_cutover_inventory VALUES('{id}',0,'block_post','chat','text','held',0);
         INSERT INTO board_history_room VALUES('{id}','verified',NULL);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{CHAT_TEXTS})
         INSERT INTO room_events(room_id,seq,kind,lane,author_kind,body_json,created_at)
         SELECT '{id}',i,'block_post','chat','member',
                json_object('blockId','blk-chat-'||i,'kind','text','props',json_object('text','old text')),1 FROM n;
         INSERT INTO board_send_ids SELECT room_id,'send-'||seq,seq FROM room_events WHERE room_id='{id}';
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{LEDGER_ROWS})
         INSERT INTO board_history_ledger SELECT '{id}',i,1 FROM n;
         INSERT INTO board_history_occurrence VALUES('{id}','lane','key',0,1,1,NULL,'item');",
        room = room(id, "board"),
    )
}

fn resting() -> String {
    format!(
        "{} INSERT INTO board_room_cleanup VALUES(1,'held');",
        include_str!("679_board_room_cleanup.sql")
    )
}

fn count(store: &AlfonsoCoreStore, sql: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

fn leftover_tables(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name IN
                 ('board_live_blocks','board_send_ids','board_history_ledger','board_history_occurrence')
                 ORDER BY name",
            )?
            .query_map([], |row| row.get(0))?
            .collect()
        })
        .unwrap()
}

#[test]
fn a_held_clean_up_goes_on_and_deletes_a_converted_room_with_held_chat_texts() {
    let (_fixture, store) = store_with(&format!(
        "{}{}{}",
        resting(),
        converted_room("old-board"),
        room("channel", "channel")
    ));
    drive(&store, |rows| {
        assert!((1..=CLEANUP_BATCH_ROWS).contains(&rows), "{rows}");
        Ok(())
    })
    .unwrap();
    assert_eq!(store.with_read(phase).unwrap(), Some(Phase::Complete));
    assert_eq!(count(&store, "SELECT count(*) FROM room_events"), 0);
    assert_eq!(
        count(&store, "SELECT count(*) FROM rooms WHERE mode='board'"),
        0
    );
    assert!(leftover_tables(&store).is_empty());
    // What a move of the agent checks to know that its old board is converted.
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM board_history_room WHERE status='verified'"
        ),
        1
    );
    assert_eq!(
        count(&store, "SELECT count(*) FROM rooms"),
        1,
        "a channel stays"
    );
    // Nothing brings the dropped tables back.
    store.run_board_history_conversion().unwrap();
    drive(&store, |_| panic!("a complete clean-up ran again")).unwrap();
    assert!(leftover_tables(&store).is_empty());
}

#[test]
fn a_board_room_outside_the_import_stays_and_keeps_the_clean_up_held() {
    let (_fixture, store) = store_with(&format!(
        "{}{}{}
         INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
         VALUES('unknown',1,'post','member','{{\"text\":\"never converted\"}}',1);",
        resting(),
        converted_room("old-board"),
        room("unknown", "board")
    ));
    for _ in 0..2 {
        store.run_board_room_cleanup().unwrap();
        assert_eq!(store.with_read(phase).unwrap(), Some(Phase::Held));
        assert_eq!(
            store
                .with_read(|conn| conn.query_row(
                    "SELECT group_concat(room_id) FROM rooms WHERE mode='board'",
                    [],
                    |row| row.get::<_, String>(0)
                ))
                .unwrap(),
            "unknown"
        );
        assert_eq!(
            count(
                &store,
                "SELECT count(*) FROM room_events WHERE room_id='unknown'"
            ),
            1
        );
        assert_eq!(
            leftover_tables(&store),
            [
                "board_history_ledger",
                "board_history_occurrence",
                "board_live_blocks",
                "board_send_ids"
            ]
        );
    }
}

#[test]
fn a_store_that_finished_earlier_still_drops_the_conversion_records() {
    let (_fixture, store) = store_with(&format!(
        "{}{}
         DELETE FROM room_events; DELETE FROM rooms;
         DROP TABLE board_live_blocks; DROP TABLE board_send_ids;
         UPDATE board_room_cleanup SET phase='complete';",
        resting(),
        converted_room("old-board"),
    ));
    let mut batches = Vec::new();
    drive(&store, |rows| {
        batches.push(rows);
        Ok(())
    })
    .unwrap();
    assert_eq!(batches, [CLEANUP_BATCH_ROWS, 3, 1]);
    assert!(leftover_tables(&store).is_empty());
}

#[test]
fn a_waiting_writer_gets_in_between_two_batches() {
    let (_fixture, store) = store_with(&format!(
        "{}{}{}",
        resting(),
        converted_room("old-board"),
        converted_room("older-board")
    ));
    let batches = std::sync::atomic::AtomicUsize::new(0);
    let done = |order| batches.load(order);
    use std::sync::atomic::Ordering::SeqCst;
    let seen_by_message = std::thread::scope(|scope| {
        let (go, start) = std::sync::mpsc::channel();
        let store = &store;
        let message = scope.spawn(move || {
            start
                .recv_timeout(std::time::Duration::from_secs(30))
                .unwrap();
            store
                .with_conn(|conn| {
                    conn.execute("UPDATE room_wake_read_revision SET revision=revision+1", [])?;
                    Ok(())
                })
                .unwrap();
            done(SeqCst)
        });
        drive(store, |_| {
            if batches.fetch_add(1, SeqCst) == 0 {
                go.send(()).unwrap();
            }
            Ok(())
        })
        .unwrap();
        message.join().unwrap()
    });
    assert!(
        seen_by_message < done(SeqCst),
        "the message waited for all {seen_by_message} batches"
    );
}
