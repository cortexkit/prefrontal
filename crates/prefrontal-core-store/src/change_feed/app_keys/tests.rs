use super::*;

#[test]
fn change_feed_keyed_inputs_do_not_use_sqlite_replace() {
    use std::path::Path;

    fn candidate(sql: &str) -> bool {
        sql.split(|c: char| !c.is_ascii_alphabetic())
            .any(|word| word.eq_ignore_ascii_case("replace"))
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut violations = Vec::new();
    let mut visit = |source: &Path, sql: &str| {
        let upper = sql.to_ascii_uppercase();
        let tokens: Vec<_> = upper
            .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '.'))
            .filter(|token| !token.is_empty())
            .collect();
        for (i, token) in tokens.iter().enumerate() {
            let tail = match (*token, tokens.get(i + 1..)) {
                ("INSERT", Some(["OR", "REPLACE", "INTO", rest @ ..]))
                | ("REPLACE", Some(["INTO", rest @ ..]))
                | ("UPDATE", Some(["OR", "REPLACE", rest @ ..])) => rest,
                _ => continue,
            };
            if let Some(table) = tail.first() {
                // Quoting each part of a qualified name can leave a separate dot token.
                let table = if tail.get(1) == Some(&".") {
                    tail.get(2).unwrap_or(table)
                } else {
                    table
                };
                let table = table
                    .rsplit('.')
                    .next()
                    .unwrap_or(table)
                    .to_ascii_lowercase();
                if app_input_is_keyed(&table) {
                    violations.push(format!("{}: {table}", source.display()));
                }
            }
        }
    };
    for folder in ["src", "migrations"] {
        crate::forced_index_tests::scan_sql_literals(
            root,
            Path::new(folder),
            candidate,
            candidate,
            &mut visit,
        );
    }
    assert!(violations.is_empty(),
        "SQLite conflict replacement can delete a different entity without firing its delete trigger; use an explicit delete or an upsert:\n{}",
        violations.join("\n"));
}

fn fixture() -> (ChangeFeed, Connection) {
    let feed = ChangeFeed::new();
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE ask_requests(request_id TEXT PRIMARY KEY NOT NULL);
         CREATE TABLE ask_kept_for_later(request_id TEXT PRIMARY KEY NOT NULL
             REFERENCES ask_requests(request_id) ON DELETE CASCADE ON UPDATE CASCADE) WITHOUT ROWID;
         CREATE TABLE review_round(review_id TEXT NOT NULL, number INTEGER NOT NULL,
                                   PRIMARY KEY(review_id, number));
         CREATE TABLE room_members(room_id TEXT NOT NULL, agent_id TEXT,
             member_key TEXT NOT NULL DEFAULT 'member', created_at INTEGER NOT NULL DEFAULT 0,
             inbox_backfill_seq INTEGER NOT NULL DEFAULT 0,
             inbox_backfill_through_seq INTEGER NOT NULL DEFAULT 0);
         CREATE TABLE room_operator_read_position(room_id TEXT PRIMARY KEY);
         CREATE TRIGGER read_position_on_member AFTER INSERT ON room_members BEGIN
             INSERT INTO room_operator_read_position VALUES(NEW.room_id || ':trigger');
         END;",
    )
    .unwrap();
    feed.install(&mut conn, &crate::change_journal::feed_observed_tables())
        .unwrap();
    (feed, conn)
}

fn ids(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn change_feed_app_keys_coalesce_old_new_cascades_and_inbox_touch() {
    let (feed, conn) = fixture();
    let _asks_active = feed.capture_app_ids(JournalOp::PendingAsks).unwrap();
    let _rooms_active = feed.capture_app_ids(JournalOp::RoomList).unwrap();
    let asks = feed.subscribe_journal(JournalOp::PendingAsks);
    let rooms = feed.subscribe_journal(JournalOp::RoomList);
    let public = feed.subscribe(None);
    conn.execute_batch(
        "BEGIN;
         INSERT INTO ask_requests VALUES('old');
         INSERT INTO ask_kept_for_later VALUES('old');
         INSERT INTO review_round VALUES('review-old', 1);
         INSERT INTO room_members(room_id,agent_id,inbox_backfill_through_seq) VALUES('room-old', 'head', 1);
         COMMIT;
         BEGIN;
         UPDATE ask_requests SET request_id='new' WHERE request_id='old';
         UPDATE review_round SET review_id='review-new' WHERE review_id='review-old';
         UPDATE room_members SET room_id='room-new' WHERE room_id='room-old';
         COMMIT;",
    )
    .unwrap();
    assert!(asks.take().is_none());
    feed.publish_committed(&conn);

    let ask_wake = asks.take().unwrap();
    assert_eq!(ask_wake.through_seq, 2);
    assert_eq!(
        ask_wake.tables,
        ids(&["ask_requests", "ask_kept_for_later", "review_round"])
    );
    assert_eq!(ask_wake.app_ids.entities, ids(&["old", "new"]));
    assert_eq!(ask_wake.app_ids.reviews, ids(&["review-old", "review-new"]));
    assert!(!ask_wake.app_ids.all);
    let room_wake = rooms.take().unwrap();
    assert_eq!(
        room_wake.tables,
        ids(&["room_members", "room_operator_read_position"])
    );
    assert_eq!(
        room_wake.app_ids.entities,
        ids(&["room-old", "room-new", "room-old:trigger"])
    );
    assert!(!room_wake.app_ids.all);
    assert!(feed.take_inbox_marks().targets.contains("head:head"));
    assert_eq!(public.take().unwrap().app_ids, AppIds::default());

    conn.execute_batch("DELETE FROM ask_requests WHERE request_id='new'")
        .unwrap();
    feed.publish_committed(&conn);
    let gone = asks.take().unwrap();
    assert_eq!(gone.tables, ids(&["ask_requests", "ask_kept_for_later"]));
    assert_eq!(gone.app_ids.entities, ids(&["new"]));
}

#[test]
fn change_feed_app_keys_rollback_overflow_and_unknown_writes() {
    let (feed, conn) = fixture();
    let asks = feed.subscribe_journal(JournalOp::PendingAsks);
    conn.execute_batch("BEGIN; INSERT INTO ask_requests VALUES('before');")
        .unwrap();
    let active = feed.capture_app_ids(JournalOp::PendingAsks).unwrap();
    conn.execute_batch("INSERT INTO ask_requests VALUES('after'); COMMIT;")
        .unwrap();
    feed.publish_committed(&conn);
    assert!(
        asks.take().unwrap().app_ids.all,
        "capture started partway through the transaction"
    );

    conn.execute_batch("BEGIN; INSERT INTO ask_requests VALUES('abandoned'); ROLLBACK;")
        .unwrap();
    feed.publish_committed(&conn);
    assert!(asks.take().is_none());

    conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<256)
         INSERT INTO ask_requests SELECT printf('q%d', i) FROM n;",
    )
    .unwrap();
    feed.publish_committed(&conn);
    // Test the bound at the subscription as well as within a transaction.
    conn.execute_batch("INSERT INTO ask_requests VALUES('q257');")
        .unwrap();
    feed.publish_committed(&conn);
    let overflow = asks.take().unwrap().app_ids;
    assert!(overflow.all);
    assert!(overflow.entities.is_empty());
    conn.execute_batch("UPDATE ask_requests SET request_id=request_id;")
        .unwrap();
    feed.publish_committed(&conn);
    assert!(asks.take().unwrap().app_ids.all);

    conn.execute_batch("INSERT INTO ask_requests VALUES('kept');")
        .unwrap();
    feed.publish_committed(&conn);
    let kept = asks.take().unwrap().app_ids;
    assert_eq!(kept.entities, ids(&["kept"]));
    assert!(!kept.all);
    feed.publish(ids(&["ask_requests"]));
    assert!(
        asks.take().unwrap().app_ids.all,
        "a publish without capture is not complete"
    );

    drop(active);
    conn.execute_batch("INSERT INTO ask_requests VALUES('idle');")
        .unwrap();
    assert!(feed
        .capture
        .lock()
        .unwrap()
        .app
        .open
        .iter()
        .all(Option::is_none));
    feed.publish_committed(&conn);
    assert!(asks.take().unwrap().app_ids.all);
}
